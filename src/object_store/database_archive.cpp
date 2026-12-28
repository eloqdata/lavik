/*
 * Copyright (C) 2026 EloqData Inc.
 * SPDX-License-Identifier: Apache-2.0
 */
#include <algorithm>
#include <chrono>

#include "../storage/engine/archive_state.h"
#include "absl/strings/str_cat.h"
#include "archive_epoch.h"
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

namespace {
// A 412 can be an earlier attempt with a lost response, or another slot
// sharing this page. Always rebuild the update from the service's bytes.
absl::Status ConditionalFailure(absl::Status status) {
  if (absl::IsFailedPrecondition(status) || absl::IsAborted(status))
    return net::MarkHttpRetry(status, net::HttpRetry::kAlways);
  return status;
}
}  // namespace

bycorf::Task<absl::StatusOr<std::pair<std::uint64_t, std::uint64_t>>>
DatabaseArchive::ReserveEpochs(std::uint64_t device,
                               std::uint64_t minimum) const {
  const auto key = WatermarkKey(*generation_, device);
  std::pair<std::uint64_t, std::uint64_t> range;
  auto status = co_await Retry(
      absl::StrCat("PUT ", key), net::HttpRetry::kIfRepeatable,
      [&]() -> bycorf::Task<absl::Status> {
        std::string tag;
        auto bytes = co_await client_.Get(key, &tag);
        if (!bytes.ok()) co_return bytes.status();
        if (tag.empty())
          co_return absl::DataLossError("missing epoch watermark ETag");
        Watermark watermark;
        auto decoded = watermark.Decode(*bytes, device);
        if (!decoded.ok()) co_return decoded;
        constexpr auto limit = RecordLocation::kAllocationEpochMask;
        if (watermark.epochs[0] >= limit || minimum > limit ||
            watermark.sequence == UINT64_MAX)
          co_return absl::ResourceExhaustedError(
              "archive allocation epochs exhausted");
        // Never adopt an ambiguous reservation. If it arrived, skip that
        // range on retry just as on restart.
        range.first = std::max(minimum, watermark.epochs[0] + 1);
        range.second = std::min(limit, range.first + (1u << 18) - 1);
        watermark.epochs[0] = range.second;
        ++watermark.sequence;
        auto body = watermark.Encode(device);
        auto result = co_await client_.Put(key, body, tag);
        co_return ConditionalFailure(result.status());
      });
  if (!status.ok()) co_return status;
  co_return range;
}

namespace {
struct CachedTomb {
  bycorf::AsyncMutex mutex;
  TombPage page;
  std::string tag;
};

bycorf::Task<absl::Status> UpdateTomb(const ArchiveClient& client,
                                      const GenerationId& gen,
                                      std::uint64_t block, std::uint64_t epoch,
                                      CachedTomb& cache) {
  const auto key = TombKey(gen, block);
  const auto index = LocalBlockId(block) / kTombEntries;
  co_return co_await Retry(
      absl::StrCat("PUT ", key), net::HttpRetry::kIfRepeatable,
      [&]() -> bycorf::Task<absl::Status> {
        if (cache.tag.empty()) {
          std::string tag;
          auto bytes = co_await client.Get(key, &tag);
          if (!bytes.ok()) co_return bytes.status();
          if (tag.empty())
            co_return absl::DataLossError("missing tombstone ETag");
          auto decoded = cache.page.Decode(*bytes, index);
          if (!decoded.ok()) co_return decoded;
          cache.tag = std::move(tag);
        }
        auto& retired = cache.page.epochs[LocalBlockId(block) % kTombEntries];
        if (retired >= epoch) co_return absl::OkStatus();
        if (cache.page.sequence == UINT64_MAX)
          co_return absl::ResourceExhaustedError(
              "tombstone sequence exhausted");
        retired = epoch;
        ++cache.page.sequence;
        auto body = cache.page.Encode(index);
        auto result = co_await client.Put(key, body, cache.tag);
        if (!result.ok()) {
          // Discard the tentative update. A timeout or 412 must reread
          // the page before deciding whether to retry or acknowledge it.
          cache.tag.clear();
          co_return ConditionalFailure(result.status());
        }
        cache.tag = *std::move(result);
        co_return absl::OkStatus();
      });
}
}  // namespace

struct DatabaseArchive::Tombstones {
  std::map<std::uint32_t, CachedTomb> pages;
};

DatabaseArchive::DatabaseArchive(ArchiveClient client)
    : client_(std::move(client)) {}
DatabaseArchive::~DatabaseArchive() = default;

bycorf::Task<absl::Status> PublishTombstone(const ArchiveClient& client,
                                            const GenerationId& gen,
                                            std::uint64_t block,
                                            std::uint64_t epoch) {
  CachedTomb cache;
  co_return co_await UpdateTomb(client, gen, block, epoch, cache);
}

bycorf::Task<absl::Status> DatabaseArchive::RetireRemoteBlock(
    std::uint64_t block_id, std::uint64_t epoch) const {
  LAVIK_FAULT_INJECT({
    auto paused = co_await fault_injection::PauseWhileFileExists(
        "LAVIK_HOLD_ARCHIVE_RETIRE");
    if (!paused.ok()) co_return paused;
  });
  // Different slots on the same owner can suspend concurrently. Hold
  // only the affected page across network awaits, never the allocator.
  auto& tomb = tombstones_[DeviceIdForBlock(block_id)]
                   ->pages[LocalBlockId(block_id) / kTombEntries];
  co_await tomb.mutex.Lock();
  UnlockGuard unlock(&tomb.mutex, bycorf::ThisWorker().self_);
  co_return co_await UpdateTomb(client_, *generation_, block_id, epoch, tomb);
}
bycorf::Task<absl::Status> DatabaseArchive::DeleteObject(
    std::string key) const {
  // The prefix belongs exclusively to an already tombstoned epoch.
  co_return co_await Retry(
      absl::StrCat("DELETE ", key), net::HttpRetry::kIfRepeatable,
      [&]() -> bycorf::Task<absl::Status> {
        auto status = co_await client_.Delete(key);
        co_return absl::IsNotFound(status) ? absl::OkStatus() : status;
      });
}
bycorf::Task<absl::Status> DatabaseArchive::CollectFragments(
    std::uint64_t block_id, std::uint64_t epoch) const {
  const auto prefix = generation_->FragmentPrefix(block_id, epoch);
  absl::Status status;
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
  co_return absl::OkStatus();
}
bycorf::Task<absl::Status> DatabaseArchive::WriteDevicePage(
    std::uint64_t device_id, std::uint64_t offset,
    std::span<const std::byte> page) const {
  const auto key = PageKey(*generation_, device_id, offset);
  const std::string_view bytes(reinterpret_cast<const char*>(page.data()),
                               page.size());
  if (device_id >= device_page_etags_.size() || offset < kEpochMetadataOffset ||
      offset >= kScanBitmapMetadataOffset || offset % kDirectIoAlignment != 0)
    co_return absl::InvalidArgumentError("invalid archive metadata page");
  const auto slot = (offset - kEpochMetadataOffset) / kDirectIoAlignment;
  // Each PUT names the version it replaces. An attempt without an answer can
  // then only take effect while that version is still the current one.
  auto& version = device_page_etags_[device_id][slot];
  co_return co_await Retry(
      absl::StrCat("PUT ", key), net::HttpRetry::kIfRepeatable,
      [&]() -> bycorf::Task<absl::Status> {
        if (version.empty()) {
          auto current = co_await client_.Get(key, &version);
          if (current.ok() && *current == bytes) {
            // An earlier attempt arrived. GET also refreshed the cached ETag.
            co_return absl::OkStatus();
          }
          if (!current.ok() && !absl::IsNotFound(current.status()))
            co_return current.status();
        }
        // Await only the selected request. GCC can submit both branches
        // when two co_await expressions share a conditional operator.
        auto request = version.empty() ? client_.PutIfAbsent(key, bytes)
                                       : client_.Put(key, bytes, version);
        auto put = co_await std::move(request);
        if (put.ok()) {
          version = *std::move(put);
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
bycorf::Task<absl::Status> ProbeConditionalPut(const ArchiveClient& client) {
  // An unanswered request can arrive after a later start. Use an isolated
  // key so even a service that ignores conditions cannot alter archive data.
  auto run = GenerationId::Random();
  if (!run.ok()) co_return run.status();
  auto key = absl::StrCat("probe/", run->str());
  constexpr std::string_view kContents = "if-match";
  auto version = co_await client.Put(key, kContents);
  absl::Status match = version.status(), mismatch = version.status();
  if (version.ok()) {
    // The current version must be accepted and a tag that no version has must
    // be refused.
    match = (co_await client.Put(key, kContents, *version)).status();
    mismatch =
        (co_await client.Put(key, kContents, "\"no-such-version\"")).status();
    // Nothing reads the object, so one that stays behind does no harm.
    (co_await client.Delete(key)).IgnoreError();
  }
  if (!match.ok()) co_return match;
  if (!absl::IsFailedPrecondition(mismatch))
    co_return absl::FailedPreconditionError(
        "archive requires conditional PUT with If-Match");
  co_return absl::OkStatus();
}
bycorf::Task<absl::Status> DatabaseArchive::Flush(RecordBlockFlush part) const {
  BlockHeader decoded;
  if (!DecodeBlockHeader(part.header_, &decoded) || !decoded.allocation_epoch_)
    co_return absl::DataLossError("invalid archive allocation header");
  auto key = absl::StrCat(generation_->FragmentPrefix(
                              part.source_block_id_, decoded.allocation_epoch_),
                          part.offset_);
  // Immutable within an epoch, including retries after an ambiguous PUT.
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
  if (!fresh && reset_devices)
    return absl::FailedPreconditionError(
        "replacing a local storage set requires a fresh object namespace");
  // Probe before upgrading labels or publishing the first CURRENT.
  status = net.Run(ProbeConditionalPut(client_));
  if (!status.ok()) return status;
  if (fresh) {
    status = storage.Prepare(workers);
    if (!status.ok()) return status;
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
  bool legacy = false;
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
    legacy = !published->epoch_keys();
    if (legacy)
      local = DeviceLayout::Create(published->devices(), true);
    else
      local = std::move(published);
    if (!local.ok()) return local.status();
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
  if (legacy || !matches || state->stamp.phase == ArchivePhase::kDetached) {
    // Never mix the old key space with epoch-qualified data. The original
    // disks are authoritative for conversion, including unuploaded tails.
    current = PublishLocalGeneration(net, client_, *local, *disks, etag);
    if (!current.ok()) return current.status();
    // Bind immediately after publication. Offline conversion owns generation
    // cleanup so a failed deletion cannot force another baseline on restart.
    status = WriteArchiveState(anchor.path, anchor.label, *state,
                               ArchivePhase::kBound, current->str());
    if (!status.ok()) return status;
  } else {
    // A previous offline conversion may have timed out while publishing
    // CURRENT. Fence it before repairing this generation or admitting writes.
    status = net.Run(catalog.RefreshCurrent(*current, etag));
    if (!status.ok()) return status;
    spdlog::info("reconciling local blocks with the object archive");
    status = Reconcile(net, client_, *current, *local, *disks);
    if (!status.ok()) return status;
  }
  device_page_etags_.resize(disks->size());
  for (std::size_t i = 0; i < disks->size(); ++i)
    tombstones_.push_back(std::make_unique<Tombstones>());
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
  return PublishRawMetadata(net, client_, *current, *disks, false);
}
}  // namespace lavik::object_store
