/*
 * Copyright (C) 2026 EloqData Inc.
 * SPDX-License-Identifier: Apache-2.0
 */
#include <algorithm>
#include <chrono>

#include "../storage/engine/archive_state.h"
#include "absl/strings/str_cat.h"
#include "bycorf/io/storage.h"
#include "bycorf/runtime/worker.h"
#include "generation_impl.h"
#include "lavik/fault_pause.h"
#include "lavik/net/http_client.h"
#include "raw_archive.h"

namespace lavik::object_store {
using namespace storage;
namespace {
// An error returned to the storage engine stops its writer until a restart.
// Object services refuse requests and drop connections in normal operation and
// expect the client to repeat them. Flushes wait meanwhile, so memory stays
// bounded and clients see slow writes instead of errors.
constexpr auto kRetryWindow = std::chrono::minutes(2);
constexpr auto kFirstRetryDelay = std::chrono::milliseconds(50);
constexpr auto kLongestRetryDelay = std::chrono::milliseconds(5000);

// needed is the weakest classification that makes it safe to repeat attempt.
template <typename Attempt>
bycorf::Task<absl::Status> Retry(std::string what, net::HttpRetry needed,
                                 Attempt attempt) {
  const auto give_up = std::chrono::steady_clock::now() + kRetryWindow;
  auto delay = kFirstRetryDelay;
  for (unsigned failures = 0;; ++failures) {
    absl::Status status = co_await attempt();
    if (status.ok()) {
      if (failures != 0)
        spdlog::info("object storage: {} succeeded after {} failed attempts",
                     what, failures);
      co_return status;
    }
    const auto retry = net::GetHttpRetry(status);
    if (retry == net::HttpRetry::kNo || retry < needed ||
        std::chrono::steady_clock::now() + delay >= give_up) {
      spdlog::error("object storage: {} failed: {}", what, status.message());
      co_return status;
    }
    if (failures == 0)
      spdlog::warn("object storage: {} failed, trying again: {}", what,
                   status.message());
    auto slept = co_await bycorf::SleepFor(*bycorf::ThisWorker().self_, delay);
    if (!slept.ok()) co_return status;
    delay = std::min(delay * 2, kLongestRetryDelay);
  }
}
}  // namespace

void DatabaseArchive::Attach(StorageEngineOptions& options) {
  auto flush = [this](RecordBlockFlush part) { return Flush(part); };
  options.record_block_flush_ = flush;
  options.transaction_block_flush_ = flush;
  options.dependency_block_flush_ = flush;
  options.archive_ = this;
}

bycorf::Task<absl::Status> DatabaseArchive::MarkBlock(std::uint64_t id) const {
  // A late duplicate only makes the next start check one more block.
  const auto key = MarkerKey(id);
  co_return co_await Retry(absl::StrCat("PUT ", key),
                           net::HttpRetry::kIfRepeatable,
                           [&]() -> bycorf::Task<absl::Status> {
                             co_return (co_await client_.Put(key, "")).status();
                           });
}
std::string DatabaseArchive::MarkerKey(std::uint64_t id) const {
  return absl::StrCat(generation_->BlockPrefix(), "wal/", run_id_, "/",
                      DeviceIdForBlock(id), "/", LocalBlockId(id));
}
bycorf::Task<absl::Status> DatabaseArchive::UnmarkBlock(
    std::uint64_t id) const {
  LAVIK_FAULT_INJECT({
    auto paused = co_await fault_injection::PauseWhileFileExists(
        "LAVIK_HOLD_ARCHIVE_MARKER_DELETE");
    if (!paused.ok()) co_return paused;
  });
  co_return co_await DeleteObject(MarkerKey(id));
}
bycorf::Task<absl::Status> DatabaseArchive::DeleteObject(
    std::string key) const {
  // The next owner of the slot uses the same keys. A DELETE without an answer
  // could remove its object later, so only a finished attempt is repeated.
  co_return co_await Retry(
      absl::StrCat("DELETE ", key), net::HttpRetry::kAlways,
      [&]() -> bycorf::Task<absl::Status> {
        auto status = co_await client_.Delete(key);
        co_return absl::IsNotFound(status) ? absl::OkStatus() : status;
      });
}
bycorf::Task<absl::Status> DatabaseArchive::RetireRemoteBlock(
    std::uint64_t block_id) const {
  LAVIK_FAULT_INJECT({
    auto paused = co_await fault_injection::PauseWhileFileExists(
        "LAVIK_HOLD_ARCHIVE_RETIRE_DELETE");
    if (!paused.ok()) co_return paused;
  });
  // The same steps as RetireBlock. A block can have two thousand fragments, so
  // the retry window has to apply to each request and not to all of them.
  const auto prefix = generation_->FragmentPrefix(block_id);
  auto status = co_await DeleteObject(absl::StrCat(prefix, kBlockHeaderBytes));
  if (!status.ok()) co_return status;
  std::vector<std::string> keys;
  do {
    status = co_await Retry(
        absl::StrCat("GET list of ", prefix), net::HttpRetry::kAlways,
        [&]() -> bycorf::Task<absl::Status> {
          generation_internal::ListCursor cursor;
          auto page = co_await cursor.Next(client_, prefix, 1000);
          if (!page.ok()) co_return page.status();
          keys = *std::move(page);
          co_return absl::OkStatus();
        });
    if (!status.ok()) co_return status;
    for (auto& key : keys) {
      status = co_await DeleteObject(std::move(key));
      if (!status.ok()) co_return status;
    }
  } while (!keys.empty());
  co_return co_await UnmarkBlock(block_id);
}
bycorf::Task<absl::Status> DatabaseArchive::WriteDevicePage(
    std::uint64_t device_id, std::uint64_t offset,
    std::span<const std::byte> page) const {
  const auto key = PageKey(*generation_, device_id, offset);
  const std::string_view bytes(reinterpret_cast<const char*>(page.data()),
                               page.size());
  if (!conditional_put_) {
    // Later versions of the page overwrite the same key, so an old PUT must
    // not be left in flight.
    co_return co_await Retry(
        absl::StrCat("PUT ", key), net::HttpRetry::kAlways,
        [&]() -> bycorf::Task<absl::Status> {
          co_return (co_await client_.Put(key, bytes)).status();
        });
  }
  // Each PUT names the version it replaces. An attempt without an answer can
  // then only take effect while that version is still the current one.
  auto version = PageVersion(key);
  co_return co_await Retry(
      absl::StrCat("PUT ", key), net::HttpRetry::kIfRepeatable,
      [&]() -> bycorf::Task<absl::Status> {
        if (version.empty()) {
          auto current = co_await client_.Get(key, &version);
          if (current.ok() && *current == bytes) {
            // An earlier attempt did arrive.
            SetPageVersion(key, version);
            co_return absl::OkStatus();
          }
          if (!current.ok() && !absl::IsNotFound(current.status()))
            co_return current.status();
        }
        auto put = version.empty() ? co_await client_.PutIfAbsent(key, bytes)
                                   : co_await client_.Put(key, bytes, version);
        if (put.ok()) {
          SetPageVersion(key, *std::move(put));
          co_return absl::OkStatus();
        }
        version.clear();
        // 412, or 409 for a concurrent request: an earlier attempt was faster.
        if (absl::IsFailedPrecondition(put.status()) ||
            absl::IsAborted(put.status()))
          co_return net::MarkHttpRetry(put.status(), net::HttpRetry::kAlways);
        co_return put.status();
      });
}
std::string DatabaseArchive::PageVersion(const std::string& key) const {
  absl::MutexLock lock(&page_versions_mutex_);
  const auto found = page_versions_.find(key);
  return found == page_versions_.end() ? std::string() : found->second;
}
void DatabaseArchive::SetPageVersion(const std::string& key,
                                     std::string etag) const {
  absl::MutexLock lock(&page_versions_mutex_);
  page_versions_.insert_or_assign(key, std::move(etag));
}
bycorf::Task<absl::Status> DatabaseArchive::ProbeConditionalPut(
    std::string key) {
  constexpr std::string_view kContents = "if-match";
  auto version = co_await client_.Put(key, kContents);
  // Access rules that cover only the keys of the archive refuse this object.
  // That must not stop a server that can write its archive.
  absl::Status match = version.status(), mismatch = version.status();
  if (version.ok()) {
    // The current version must be accepted and a tag that no version has must
    // be refused.
    match = (co_await client_.Put(key, kContents, *version)).status();
    mismatch =
        (co_await client_.Put(key, kContents, "\"no-such-version\"")).status();
    // Nothing reads the object, so one that stays behind does no harm.
    (co_await client_.Delete(key)).IgnoreError();
  }
  conditional_put_ = match.ok() && absl::IsFailedPrecondition(mismatch);
  if (conditional_put_) co_return absl::OkStatus();
  // A transient failure does not answer the question.
  for (const auto& put : {match, mismatch})
    if (net::GetHttpRetry(put) != net::HttpRetry::kNo) co_return put;
  // The answers show if the service lacks If-Match or, say, a permission.
  spdlog::warn(
      "object storage: cannot use If-Match for PUT (answer to the current "
      "version: {}, to a wrong one: {}); the server stops writing if the PUT "
      "of a metadata page gets no answer",
      match.ToString(), mismatch.ToString());
  co_return absl::OkStatus();
}
bycorf::Task<absl::Status> DatabaseArchive::Flush(RecordBlockFlush part) const {
  auto key = absl::StrCat(generation_->FragmentPrefix(part.source_block_id_),
                          part.offset_);
  // Every attempt writes the same bytes, which the caller keeps pinned. An
  // unanswered one could only do harm if it arrived after this block has been
  // retired and its slot reused.
  // Not PutFlush: its own second attempt after a timeout would start outside
  // the retry window, and nothing would log the first one.
  const std::string_view header(
      reinterpret_cast<const char*>(part.header_.data()), part.header_.size());
  const std::string_view data(reinterpret_cast<const char*>(part.data_.data()),
                              part.data_.size());
  co_return co_await Retry(
      absl::StrCat("PUT ", key), net::HttpRetry::kIfRepeatable,
      [&]() -> bycorf::Task<absl::Status> {
        co_return (co_await client_.PutParts(key, header, data)).status();
      });
}
absl::Status DatabaseArchive::Prepare(StorageEngine& storage, unsigned workers,
                                      const std::vector<std::string>& paths,
                                      const ArchiveOptions& options,
                                      bool reset_devices) {
  auto status = CheckArchivePaths(paths);
  if (!status.ok()) return status;
  // The previous owner can publish CURRENT until it releases its lock. Read
  // CURRENT only after that: it decides whether the local data may be reset.
  status = storage.LockDataFiles();
  if (!status.ok()) return status;
  OfflineNetwork net;
  status = net.Start();
  if (!status.ok()) return status;
  GenerationCatalog<ArchiveClient> catalog(client_);
  std::string etag;
  auto current = net.Run(catalog.Current(&etag));
  const bool fresh = absl::IsNotFound(current.status());
  if (!fresh && !current.ok()) return current.status();
  if (fresh) {
    status = storage.Prepare(workers);
    if (!status.ok()) return status;
  } else if (reset_devices) {
    return absl::FailedPreconditionError(
        "replacing a local storage set requires a fresh object namespace");
  }
  auto disks = ReadRawSet(paths);
  if (!disks.ok()) return disks.status();
  auto local = MakeLayout(*disks, options.weights);
  if (!local.ok()) return local.status();
  const auto& anchor = ArchiveAnchor(*disks);
  auto state = ReadArchiveState(anchor.path, anchor.label);
  if (!state.ok()) return state.status();
  const auto& uuid = state->stamp.generation;
  const bool matches =
      !fresh && std::string_view(uuid.data(), uuid.size()) == current->str();
  if (!fresh) {
    auto key = absl::StrCat(current->BlockPrefix(), "meta/storage-set");
    auto binding = net.Run(client_.Get(key));
    if (!binding.ok()) return binding.status();
    if (*binding != SetIdentity(*disks))
      return absl::FailedPreconditionError(
          "different local storage set; use offline object restore");
    auto published = net.Run(catalog.LoadDeviceLayout(*current));
    if (!published.ok()) return published.status();
    if (!CompatibleLayout(*local, *published, !options.weights.empty()))
      return absl::FailedPreconditionError(
          "published layout differs; convert to a new generation");
    local = std::move(published);
    if (state->stamp.phase == ArchivePhase::kRestoreAndPublish) {
      // CURRENT can only name this candidate after all target data is durable.
      if (!matches)
        return absl::FailedPreconditionError(
            "incomplete object restore; rerun --object-restore-and-publish");
      status = WriteArchiveState(anchor.path, anchor.label, *state,
                                 ArchivePhase::kBound, current->str());
      if (!status.ok()) return status;
    }
    status = storage.Prepare(workers);
    if (!status.ok()) return status;
  }
  auto run = GenerationId::Random();
  if (!run.ok()) return run.status();
  run_id_ = run->str();
  // An unanswered request of this check can take effect after a later start has
  // written new data, so it must not use a key of the archive. Check before the
  // first CURRENT is published: --load-rdb-replace cannot be repeated after it.
  status = net.Run(ProbeConditionalPut(absl::StrCat("probe/", run_id_)));
  if (!status.ok()) return status;
  if (!matches || state->stamp.phase == ArchivePhase::kDetached) {
    // WAL covers writes made with this generation attached. Keep the old
    // binding until the full local baseline has been published.
    current = PublishLocalGeneration(net, client_, *local, *disks, etag);
    if (!current.ok()) return current.status();
    if (!fresh) {
      status = net.Run(catalog.Collect());
      if (!status.ok()) return status;
    }
    status = WriteArchiveState(anchor.path, anchor.label, *state,
                               ArchivePhase::kBound, current->str());
    if (!status.ok()) return status;
  } else {
    spdlog::info("reconciling local blocks with the object archive");
    status = Reconcile(net, client_, *current, *local, *disks);
    if (!status.ok()) return status;
  }
  generation_.emplace(*std::move(current));
  return absl::OkStatus();
}
absl::Status DatabaseArchive::FinishCleanShutdown(
    const std::vector<std::string>& paths) const {
  auto disks = ReadRawSet(paths);
  if (!disks.ok()) return disks.status();
  OfflineNetwork net;
  auto status = net.Start();
  if (!status.ok()) return status;
  GenerationCatalog<ArchiveClient> catalog(client_);
  auto current = net.Run(catalog.Current());
  if (!current.ok()) return current.status();
  if (*current != *generation_)
    return absl::FailedPreconditionError(
        "published generation changed during server run");
  // Native shutdown can update checkpoint fields in the epoch pages after
  // the last data flush. Remote-only restore needs these final pages.
  status = PublishRawMetadata(net, client_, *current, *disks, false);
  if (!status.ok()) return status;
  // Workers are stopped and all local writes and uploads have drained.
  return net.Run(client_.Drain(absl::StrCat(current->BlockPrefix(), "wal/")));
}
}  // namespace lavik::object_store
