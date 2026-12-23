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
#include "lavik/fault_pause.h"
#include "lavik/net/http_client.h"
#include "raw_archive.h"
#include "record_block_objects_impl.h"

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
  // The next owner of the slot opens the same key. A DELETE without an answer
  // could remove that marker later, so only a finished attempt is repeated.
  const auto key = MarkerKey(id);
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
  // The slot is reused under the same keys, see UnmarkBlock.
  const auto prefix = generation_->FragmentPrefix(block_id);
  auto status = co_await Retry(absl::StrCat("removal of ", prefix),
                               net::HttpRetry::kAlways,
                               [&] { return RetireBlock(client_, prefix); });
  if (!status.ok()) co_return status;
  co_return co_await UnmarkBlock(block_id);
}
bycorf::Task<absl::Status> DatabaseArchive::WriteDevicePage(
    std::uint64_t device_id, std::uint64_t offset,
    std::span<const std::byte> page) const {
  // Later versions of the page overwrite the same key, so an old PUT must not
  // be left in flight.
  const auto key = PageKey(*generation_, device_id, offset);
  co_return co_await Retry(
      absl::StrCat("PUT ", key), net::HttpRetry::kAlways,
      [&]() -> bycorf::Task<absl::Status> {
        auto put = co_await client_.Put(
            key, {reinterpret_cast<const char*>(page.data()), page.size()});
        co_return put.status();
      });
}
bycorf::Task<absl::Status> DatabaseArchive::Flush(RecordBlockFlush part) const {
  auto key = absl::StrCat(generation_->FragmentPrefix(part.source_block_id_),
                          part.offset_);
  // Every attempt writes the same bytes, which the caller keeps pinned. An
  // unanswered one could only do harm if it arrived after this block has been
  // retired and its slot reused.
  co_return co_await Retry(
      absl::StrCat("PUT ", key), net::HttpRetry::kIfRepeatable,
      [&] { return record_block_internal::PutFlush(client_, key, part); });
}
absl::Status DatabaseArchive::Prepare(StorageEngine& storage, unsigned workers,
                                      const std::vector<std::string>& paths,
                                      const ArchiveOptions& options,
                                      bool reset_devices) {
  OfflineNetwork net;
  auto status = net.Start();
  if (!status.ok()) return status;
  GenerationCatalog<ArchiveClient> catalog(client_);
  std::string etag;
  auto current = net.Run(catalog.Current(&etag));
  const bool fresh = absl::IsNotFound(current.status());
  if (!fresh && !current.ok()) return current.status();
  status = CheckArchivePaths(paths);
  if (!status.ok()) return status;
  status = storage.LockDataFiles();
  if (!status.ok()) return status;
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
  auto run = GenerationId::Random();
  if (!run.ok()) return run.status();
  run_id_ = run->str();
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
