/*
 * Copyright (C) 2026 EloqData Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#pragma once
#include <fcntl.h>
#include <linux/fs.h>

#include "lavik/latency_diagnostics.h"
#include "lavik/storage/engine.h"
#ifdef BLOCK_SIZE
#undef BLOCK_SIZE
#endif
#include <sys/ioctl.h>
#include <sys/random.h>
#include <sys/stat.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <cassert>
#include <cerrno>
#include <charconv>
#include <chrono>
#include <coroutine>
#include <cstdlib>
#include <cstring>
#include <deque>
#include <limits>
#include <map>
#include <new>
#include <optional>
#include <string>
#include <tuple>
#include <utility>
#include <variant>
#include <vector>

#include "../../replication/log_block.h"
#include "../ring_buffer.h"
#include "absl/container/flat_hash_map.h"
#include "absl/container/flat_hash_set.h"
#include "bycorf/base/local_shared_ptr.h"
#include "bycorf/io/spdk_storage.h"
#include "bycorf/io/storage.h"
#include "bycorf/runtime/concurrentqueue.h"
#include "bycorf/runtime/cross_core.h"
#include "bycorf/runtime/sync.h"
#include "bycorf/runtime/worker.h"
#include "lavik/fault_injection.h"
#include "lavik/fault_pause.h"
#include "lavik/memory.h"
#include "lavik/replication_history.h"
#include "lavik/storage/detail/compact_write.h"
#include "lavik/storage/detail/grouped/lock.h"
#include "lavik/storage/detail/grouped/object_index.h"
#include "lavik/storage/detail/hash_codec.h"
#include "lavik/storage/detail/ordered_index.h"
#include "lavik/storage/detail/record_index.h"
#include "lavik/storage/detail/record_payload_cursor.h"
#include "lavik/storage/detail/replica_collection_stage.h"
#include "lavik/storage/detail/tx_block_leases.h"
#include "lavik/storage/device_writes.h"
#include "lavik/storage/format.h"
#include "lavik/storage/scan_hash_map.h"
#include "lavik/tx/tx_shard.h"
#include "record_types.h"
#include "recovery/decisions.h"
#include "recovery/types.h"
#include "recovery/worker_state.h"
#include "spdlog/spdlog.h"

namespace lavik::storage {

using bycorf::AsyncMutex;
using bycorf::AsyncNotification;
using bycorf::CoroutineBarrier;
using bycorf::FixedBuffer;
using bycorf::FixedFile;
using bycorf::Task;
using bycorf::Worker;

class GroupReadLimiter;
struct HashFieldLookup;

// A selected operation owns its mutable physical sidecars. Parallel pages and
// shards share only the root's worker-local recorder, never these payloads.
// Keep allocation and initialization out of every unsampled caller, including
// under LTO. A branch hint alone does not prevent these bodies being inlined.
template <typename Trace>
[[gnu::cold, gnu::noinline]] std::unique_ptr<Trace> MakePhysicalTrace(
    OnlineLatencyTrace* root) {
  auto trace = std::make_unique<Trace>();
  trace->diagnostics_ = root;
  return trace;
}

inline std::unique_ptr<ReadLatencyTrace> MakeReadTrace(
    OnlineLatencyTrace* root) {
  if (!root) [[likely]]
    return nullptr;
  return MakePhysicalTrace<ReadLatencyTrace>(root);
}
inline std::unique_ptr<SetLatencyTrace> MakeSetTrace(OnlineLatencyTrace* root) {
  if (!root) [[likely]]
    return nullptr;
  return MakePhysicalTrace<SetLatencyTrace>(root);
}

// Storage operations occasionally pin immutable physical state, release the
// worker-local metadata mutex across IO, then reacquire it for publication.
class UnlockGuard {
 public:
  UnlockGuard(AsyncMutex* mutex, Worker* worker)
      : mutex_(mutex), worker_(worker) {}
  UnlockGuard(const UnlockGuard&) = delete;
  UnlockGuard& operator=(const UnlockGuard&) = delete;
  ~UnlockGuard() { Unlock(); }

  void Unlock() {
    if (!owns_) return;
    mutex_->Unlock(*worker_);
    owns_ = false;
  }
  void Adopt() { owns_ = true; }

 private:
  AsyncMutex* mutex_;
  Worker* worker_;
  bool owns_ = true;
};

// These waits yield only the owner coroutine. Remote readers never suspend
// while registered, so draining does not depend on store-state/key locks held
// by the caller. Call before resolving entries, and revalidate after any wait.
inline Task<RecordIndex::WriteGuard> AwaitIndexWrite(RecordIndex& index,
                                                     const Digest& digest) {
  auto guard = index.CloseForWrite(digest);
  bool waited = false;
  while (!guard.ready()) {
    waited = true;
    co_await tx::CurrentTxShard().WaitForReaders();
  }
  // Another owner coroutine may have changed capacity during the wait.
  // Without suspension CloseForWrite's decision is still current. Avoid
  // walking the same bucket chain again on every uncontended write.
  // No entry pointer has been obtained yet; upgrade before resolving it.
  if (waited && index.NeedsStructuralWrite(digest)) {
    guard.Reset();
    guard = index.CloseAllReaders();
    while (!guard.ready()) co_await tx::CurrentTxShard().WaitForReaders();
  }
  co_return std::move(guard);
}

inline Task<RecordIndex::WriteGuard> AwaitIndexValueWrite(RecordIndex& index,
                                                          std::uint64_t hash) {
  auto guard = index.CloseForValueUpdate(hash);
  while (!guard.ready()) co_await tx::CurrentTxShard().WaitForReaders();
  co_return std::move(guard);
}

inline Task<RecordIndex::WriteGuard> AwaitAllIndexReaders(RecordIndex& index) {
  auto guard = index.CloseAllReaders();
  while (!guard.ready()) co_await tx::CurrentTxShard().WaitForReaders();
  co_return std::move(guard);
}

// A physical record and a suspended request on one worker share one global
// reference. The weak directory never pins an unused UUID or delays GC.
// The address is stable while pinned, including across registry rehashes.
struct LocalIndirectKey;
using LocalIndirectKeyHandle = bycorf::LocalSharedPtr<LocalIndirectKey>;
using LocalIndirectKeyIndex =
    absl::flat_hash_map<const IndirectKey*,
                        bycorf::LocalWeakPtr<LocalIndirectKey>>;

struct LocalIndirectKey {
  LocalIndirectKey(LocalIndirectKeyIndex& index, const IndirectKeyHandle& key)
      : index_(index), key_(key) {}
  ~LocalIndirectKey() { index_.erase(key_.get()); }
  LocalIndirectKey(const LocalIndirectKey&) = delete;
  LocalIndirectKey& operator=(const LocalIndirectKey&) = delete;

  LocalIndirectKeyIndex& index_;
  const IndirectKeyHandle key_;
};

inline LocalIndirectKeyHandle PinIndirectKey(LocalIndirectKeyIndex& index,
                                             const IndirectKeyHandle& key) {
  const auto found = index.find(key.get());
  if (found != index.end()) return found->second.lock();
  auto pin = bycorf::MakeLocalShared<LocalIndirectKey>(index, key);
  index.emplace(key.get(), pin);
  return pin;
}

#if LAVIK_FAULTS_ENABLED
// Deterministic write-fault injection for rollback tests: a tagged write of
// the key named in LAVIK_FAIL_TX_WRITE fails instead of appending.
inline bool MaybeFailTxWrite(std::string_view key) noexcept {
  static const char* const armed = std::getenv("LAVIK_FAIL_TX_WRITE");
  if (armed == nullptr || key != armed) return false;
  static const char* const after_text =
      std::getenv("LAVIK_FAIL_TX_WRITE_AFTER");
  if (after_text == nullptr) return true;
  static const std::uint64_t fail_index = [] {
    std::uint64_t parsed = 0;
    const char* begin = after_text;
    const char* end = begin + std::strlen(begin);
    const auto result = std::from_chars(begin, end, parsed);
    return result.ec == std::errc{} && result.ptr == end ? parsed
                                                         : std::uint64_t{0};
  }();
  static std::atomic<std::uint64_t> matches{0};
  return matches.fetch_add(1, std::memory_order_relaxed) == fail_index;
}
#define LAVIK_MAYBE_FAIL_TX_WRITE(key) ::lavik::storage::MaybeFailTxWrite(key)
#else
#define LAVIK_MAYBE_FAIL_TX_WRITE(key) false
#endif

inline std::uint64_t UnixTimeMillis() noexcept {
  const auto value = std::chrono::duration_cast<std::chrono::milliseconds>(
                         std::chrono::system_clock::now().time_since_epoch())
                         .count();
  return value > 0 ? static_cast<std::uint64_t>(value) : 0;
}

inline bool IsExpired(const RecordLocation& location,
                      std::uint64_t now_ms) noexcept {
  return location.kind() == RecordKind::kValue && location.expire_at_ms_ != 0 &&
         location.expire_at_ms_ <= now_ms;
}

inline std::uint64_t ExpireAt(const RecordIndex::Entry& entry) noexcept {
  const auto* expiry = entry.optional_extra();
  assert(entry.value_.has_expiry() == (expiry != nullptr));
  return expiry == nullptr ? 0 : static_cast<std::uint64_t>(*expiry);
}

inline bool IsExpired(const RecordIndex::Entry& entry,
                      std::uint64_t now_ms) noexcept {
  const std::uint64_t expire_at_ms = ExpireAt(entry);
  return entry.value_.kind() == RecordKind::kValue && expire_at_ms != 0 &&
         expire_at_ms <= now_ms;
}

// The compact index already says whether an expiry word exists. Keep the
// clock read behind that bit: non-expiring keys dominate foreground traffic,
// while expiring keys retain the exact same millisecond comparison.
[[gnu::always_inline]] inline bool IsExpiredNow(
    const RecordIndex::Entry& entry) noexcept {
  return entry.value_.has_expiry() && IsExpired(entry, UnixTimeMillis());
}

[[gnu::always_inline]] inline bool IsExpiredNow(
    const RecordLocation& location) noexcept {
  return location.has_expiry() && IsExpired(location, UnixTimeMillis());
}

// Same decision for a caller that fixed one time for several lookups. Zero
// means that it did not.
[[gnu::always_inline]] inline bool IsExpiredAt(const RecordIndex::Entry& entry,
                                               std::uint64_t now_ms) noexcept {
  return entry.value_.has_expiry() &&
         IsExpired(entry, now_ms != 0 ? now_ms : UnixTimeMillis());
}

inline absl::StatusOr<std::shared_ptr<const std::vector<ExtentRef>>>
DecodeManifest(std::span<const std::byte> payload, std::uint64_t logical_size,
               bool validate_logical_bytes = true) {
  if (payload.size() < sizeof(ExtentManifestHeader)) {
    return absl::Status(absl::StatusCode::kInternal,
                        "external value manifest is truncated");
  }
  ExtentManifestHeader header{};
  std::memcpy(&header, payload.data(), sizeof(header));
  if (header.magic_ != kExtentManifestMagic ||
      header.version_ != kCommonFormatVersion || header.extent_count_ == 0 ||
      header.extent_count_ > kMaxStringExtents ||
      payload.size() !=
          sizeof(header) + static_cast<std::size_t>(header.extent_count_) *
                               sizeof(ExtentRef)) {
    return absl::Status(absl::StatusCode::kInternal,
                        "invalid external value manifest");
  }
  auto refs = std::make_shared<std::vector<ExtentRef>>(header.extent_count_);
  std::memcpy(refs->data(), payload.data() + sizeof(header),
              refs->size() * sizeof(ExtentRef));
  std::uint64_t total = 0;
  for (const ExtentRef& ref : *refs) {
    if (ref.block_id_ == kInvalidBlockId || ref.allocation_epoch_ == 0 ||
        ref.payload_bytes_ == 0 || ref.payload_bytes_ > kExtentPayloadBytes ||
        total > kMaxRecordPayloadBytes - ref.payload_bytes_) {
      return absl::Status(absl::StatusCode::kInternal,
                          "invalid extent reference");
    }
    total += ref.payload_bytes_;
  }
  if ((validate_logical_bytes && total != logical_size) ||
      total > kMaxRecordPayloadBytes) {
    return absl::Status(absl::StatusCode::kInternal,
                        "extent manifest logical size mismatch");
  }
  return std::shared_ptr<const std::vector<ExtentRef>>(std::move(refs));
}

inline std::string EncodeManifest(std::span<const ExtentRef> refs) {
  ExtentManifestHeader header{
      .magic_ = kExtentManifestMagic,
      .version_ = kCommonFormatVersion,
      .extent_count_ = static_cast<std::uint32_t>(refs.size())};
  std::string output(sizeof(header) + refs.size_bytes(), '\0');
  std::memcpy(output.data(), &header, sizeof(header));
  std::memcpy(output.data() + sizeof(header), refs.data(), refs.size_bytes());
  return output;
}

inline std::int64_t SteadyNanos() noexcept {
  return std::chrono::duration_cast<std::chrono::nanoseconds>(
             std::chrono::steady_clock::now().time_since_epoch())
      .count();
}

// Append/flush metadata survives a temporary return of an active block's
// write buffer. Only active or still-staged blocks need it; keeping it in a
// side table avoids charging every allocated block for this state.
struct StagingSlot {
  // Snapshot references retain the allocation, never the staging bytes. The
  // slot is itself protected from reclaim while active or awaiting flush.
  // Move these references to BlockState before detaching the sealed slot.
  std::uint32_t snapshot_pins_ = 0;
  std::uint16_t write_buffer_id_ = 0;
  // A rebound buffer contains only this tail, not the durable prefix on disk.
  std::uint32_t buffer_begin_ = kBlockHeaderBytes;
  // Stop appending until all dirty bytes and existing readers have drained.
  bool yield_requested_ = false;
  bool archive_dirty_ = false;
  // Owner-local flush cursor. Starts after the reserved header and advances
  // alongside BlockState's published record boundary on each successful flush.
  std::uint32_t durable_bytes_ = kBlockHeaderBytes;
  // Current append boundary, including direct-I/O padding inserted by an
  // in-flight flush. Keeping it beside durable_bytes_ lets INFO aggregate
  // dirty staging bytes without walking every allocated block.
  std::uint32_t committed_bytes_ = kBlockHeaderBytes;
  std::uint32_t record_count_ = 0;
  std::uint64_t max_lsn_ = 0;
  // Sequence stamped into the last header write. Its parity picks the slot,
  // so the header slot needs no field of its own.
  std::uint32_t header_sequence_ = 0;
  std::uint16_t next_free_ = 0;
  // Steady-clock nanoseconds of the oldest record that no flush has taken yet
  // and of the oldest one in the running flush. Zero means there is none.
  std::int64_t dirty_since_ns_ = 0;
  std::int64_t flushing_since_ns_ = 0;
};

inline constexpr std::uint16_t kUnownedBlock =
    std::numeric_limits<std::uint16_t>::max();

// These live in a dense per-device array, so aligning to 32 keeps every entry
// inside one cache line rather than letting some straddle two.
//
// The array is shared: any worker can address any entry. A key-index owner may
// read the immutable allocation epoch after acquiring `owner`; all other
// non-atomic fields are the physical owner's exclusive property, reached only
// after FindBlockState has confirmed ownership.
struct alignas(32) BlockState {
  // Reset initializes this before publishing owner_ with release semantics.
  // Live-byte accounting keeps the allocation live while an index entry
  // references it, so the epoch is immutable until no reader can materialize
  // such an entry and the block can be retired.
  std::uint64_t allocation_epoch_ = 0;
  std::uint32_t committed_bytes_ = 0;
  std::uint32_t live_bytes_ = 0;
  // A remote record reader can inspect the prefix without touching owner-local
  // staging slots. Append and flush may overlap, so only the completed
  // snapshot advances this boundary. Reset starts a new allocation at zero.
  std::atomic<std::uint32_t> durable_bytes_{0};
  void PublishDurableBytes(std::uint32_t bytes) noexcept {
    assert(bytes >= durable_bytes_.load(std::memory_order_relaxed));
    assert(bytes <= kStorageBlockBytes);
    durable_bytes_.store(bytes, std::memory_order_release);
  }
  // The caller protects the allocation identity via an index guard or pin,
  // or validates the epoch on the owner without suspending.
  bool IsDurable(const RecordLocationCore& location) const noexcept {
    return location.record_offset() + location.total_disk_bytes() <=
           durable_bytes_.load(std::memory_order_acquire);
  }
  static constexpr std::uint32_t kRemoteClosed = std::uint32_t{1} << 31;
  static constexpr std::uint32_t kPinMask = kRemoteClosed - 1;
  std::atomic<std::uint32_t> pins_{kRemoteClosed};
  std::uint32_t pin_count() const noexcept {
    return pins_.load(std::memory_order_acquire) & kPinMask;
  }
  // The owner already validated allocation/freeing state without suspending.
  // Local fallback reads may pin during defrag; only remote admission closes.
  void PinLocal() noexcept {
    [[maybe_unused]] const auto old =
        pins_.fetch_add(1, std::memory_order_relaxed);
    assert((old & kPinMask) != kPinMask);
  }
  bool TryRemotePin() noexcept {
    auto state = pins_.load(std::memory_order_relaxed);
    return !(state & kRemoteClosed) && (state & kPinMask) != kPinMask &&
           pins_.compare_exchange_strong(state, state + 1,
                                         std::memory_order_acquire,
                                         std::memory_order_relaxed);
  }
  // Whether the owner may take a pin in the same step. A record or key block
  // whose release has begun is destroyed by its owner in the step that finds no
  // pin left, so a snapshot that holds one can still read it.
  // Extents never get there with a pin: they stay closed once freeing.
  bool AcceptsLocalPin() const noexcept {
    return allocated_ && (!freeing_ || (kind_ != BlockKind::kPayloadExtent &&
                                        pin_count() != 0));
  }
  void CloseRemotePins() noexcept {
    pins_.fetch_or(kRemoteClosed, std::memory_order_acq_rel);
  }
  void OpenRemotePins() noexcept {
    pins_.fetch_and(kPinMask, std::memory_order_release);
  }
  // Written only by the owner as it claims or releases the block; read by
  // anyone that needs to know where to dispatch. kUnownedBlock means free.
  std::atomic<std::uint16_t> owner_{kUnownedBlock};
  // Append/flush metadata, retained even if an active block yields its buffer.
  // Zero means no append metadata; ids are 1-based.
  std::uint16_t staging_slot_ = 0;
  // Bitfields rather than bools: eight of these would otherwise cost a byte
  // each and push the struct past a cache line.
  bool allocated_ : 1 = false;
  bool defrag_queued_ : 1 = false;
  bool defragging_ : 1 = false;
  bool freeing_ : 1 = false;
  bool in_memory_ : 1 = false;
  bool flush_queued_ : 1 = false;
  bool flush_in_progress_ : 1 = false;
  bool release_pending_ : 1 = false;
  BlockKind kind_ = BlockKind::kRecords;
  // Physical-slot state, independent of the allocation. A retirement can
  // reach the device owner after Reset has discarded the writing owner.
  std::atomic<std::uint16_t> archive_clear_owner_{kUnownedBlock};

  // The atomic owner makes this non-assignable. Initialization and clearing
  // publish the new owner last so an acquire load never observes a
  // half-reset identity.
  void Reset(std::uint16_t new_owner,
             std::uint64_t new_allocation_epoch = 0) noexcept {
    allocation_epoch_ = new_allocation_epoch;
    committed_bytes_ = 0;
    live_bytes_ = 0;
    pins_.store(new_owner == kUnownedBlock ? kRemoteClosed : 0,
                std::memory_order_release);
    durable_bytes_.store(0, std::memory_order_relaxed);
    staging_slot_ = 0;
    allocated_ = false;
    defrag_queued_ = false;
    defragging_ = false;
    freeing_ = false;
    in_memory_ = false;
    flush_queued_ = false;
    flush_in_progress_ = false;
    release_pending_ = false;
    kind_ = BlockKind::kRecords;
    owner_.store(new_owner, std::memory_order_release);
  }
};

// Every allocated block carries one of these for its whole life, and cold
// paths scan them in bulk, so keep two per cache line. Anything that only
// matters while a block is staged in memory belongs in StagingSlot. Recovery
// checks extent ordinals and checksums directly against the durable header.
static_assert(sizeof(BlockState) == 32);
static_assert(alignof(BlockState) == 32);

// Rebuild the self-contained runtime identity from a compact index entry. The
// acquire owner load observes the epoch initialized before publication; live-
// byte accounting prevents either field from changing while the entry is
// current.
template <bool Primary>
inline RecordLocation MaterializePublishedIndexLocation(
    const BasicRecordIndexPrefix<Primary>& value, const BlockState& state,
    const RecordIndexExpiry* expiry,
    RecordIndexEntryPolicy::Decoded decoded) noexcept {
  const std::uint16_t owner = state.owner_.load(std::memory_order_acquire);
  const std::uint64_t allocation_epoch = state.allocation_epoch_;
  assert(owner < kMaxMemoryWorkers);
  assert(allocation_epoch != 0);
  assert(RecordLocation::CanEncodeBlockIdentity(decoded.block_id_,
                                                allocation_epoch));
  return RecordIndexEntryPolicy::Load(value, expiry, allocation_epoch, owner,
                                      decoded);
}

template <bool Primary>
inline RecordLocation MaterializePublishedIndexLocation(
    const BasicRecordIndexPrefix<Primary>& value, const BlockState& state,
    const RecordIndexExpiry* expiry = nullptr) noexcept {
  return MaterializePublishedIndexLocation(
      value, state, expiry, RecordIndexEntryPolicy::DecodeStored(value));
}

// Top-level keys may carry an expiry word; grouped auxiliary values never do.
inline RecordLocation MaterializePublishedIndexLocation(
    const RecordIndex::Entry& entry, const BlockState& state) noexcept {
  return MaterializePublishedIndexLocation(entry.value_, state,
                                           entry.optional_extra());
}

// A relocated record cannot make its source block reclaimable until the
// destination block header durably covers this boundary. Keeping the fence
// independent of the in-memory index also makes later overwrites harmless:
// once this version is durable, recovery always has at least this copy or a
// newer relocation to choose from.
struct RelocationDurabilityFence {
  std::uint64_t block_id_ = 0;
  std::uint64_t allocation_epoch_ = 0;
  std::uint16_t block_owner_ = 0;
  std::uint32_t committed_bytes_ = 0;
};

// The accounting handle for a superseded record: enough to subtract it from
// its block's live_bytes once its replacement no longer needs it as the
// durable copy.
struct RetiredRecord {
  std::uint64_t block_id_ = 0;
  std::uint64_t allocation_epoch_ = 0;
  std::uint32_t total_disk_bytes_ = 0;
  std::uint16_t block_owner_ = 0;
  std::uint32_t record_offset_ = 0;
  bool tx_tagged_ = false;
  bool dependency_pinned_ = false;
  ExtentManifest dependent_extents_;
  ExtentManifest immediate_extents_;
  std::shared_ptr<const std::vector<ExtentManifest>> extra_dependent_extents_;
  // Grouped batches carry their retained allocation charge through undo,
  // transaction receipts and final flush without enlarging ordinary
  // retirements.
  std::shared_ptr<const void> retained_owner_ = nullptr;
};

// Ordinary writes only need one dependent extent owner while waiting for the
// replacement record to flush. Keep this common staging representation apart
// from RetiredRecord: transaction commits and FLUSHDB need its additional
// ownership forms, but charging those three shared_ptr slots to every SET
// increases cache traffic on both the append and flush paths.
struct StagedRetiredRecord {
  ExtentManifest dependent_extents_;
  std::uint64_t block_id_ = 0;
  std::uint64_t allocation_epoch_ = 0;
  std::uint32_t total_disk_bytes_ = 0;
  std::uint16_t block_owner_ = 0;
  std::uint32_t record_offset_ = 0;
  bool tx_tagged_ = false;
  bool present_ = false;

  RetiredRecord Materialize() const {
    assert(present_);
    return RetiredRecord{
        .block_id_ = block_id_,
        .allocation_epoch_ = allocation_epoch_,
        .total_disk_bytes_ = total_disk_bytes_,
        .block_owner_ = block_owner_,
        .record_offset_ = record_offset_,
        .tx_tagged_ = tx_tagged_,
        .dependency_pinned_ = false,
        .dependent_extents_ = dependent_extents_,
        .immediate_extents_ = nullptr,
        .extra_dependent_extents_ = nullptr,
    };
  }
};

static_assert(sizeof(StagedRetiredRecord) == 48);

// One owner-local spare shared by all append tails. Settlement may suspend
// on a remote owner, so only a completely settled batch can offer its storage.
class RetiredRecordSpare {
 public:
  using Records = std::vector<StagedRetiredRecord>;
  using Clock = std::chrono::steady_clock;

  void Take(Records& batch) {
    assert(batch.capacity() == 0);
    if (!spare_.capacity()) return;
    batch.swap(spare_);
    charge_.Reset();
  }

  void Offer(Records& settled) {
    // Covers an 8 MiB block of 1 KiB overwrites (8192 receipts at 48 B).
    constexpr std::size_t kMaxBytes = 512 * 1024;
    if (spare_.capacity() || settled.empty() ||
        settled.capacity() > kMaxBytes / sizeof(StagedRetiredRecord))
      return;
    const auto bytes = AllocatorUsableSizeForRequest(
        settled.capacity() * sizeof(StagedRetiredRecord));
    if (bytes > kMaxBytes) return;
    auto reservation = TryReserveMemory(bytes);
    if (!reservation) return;
    settled.clear();  // Drop the old records' extent owners before reuse.
    spare_.swap(settled);
    charge_.Adopt(&*reservation, bytes);
    expires_ = Clock::now() + std::chrono::seconds(1);
  }

  void Trim(Clock::time_point now) {
    if (spare_.capacity() && (now >= expires_ || WouldExceedMemoryLimit(0))) {
      Records{}.swap(spare_);
      charge_.Reset();
    }
  }

 private:
  Records spare_;
  RetainedMemoryCharge charge_;
  Clock::time_point expires_{};
};

struct TxCleanerBlock {
  std::uint64_t block_id_ = 0;
  std::uint64_t allocation_epoch_ = 0;
  std::uint64_t live_tagged_bytes_ = 0;
  std::uint32_t dependency_pins_ = 0;
  std::vector<std::uint64_t> txids_;
  // Runtime commits store their exact append boundary; recovered decisions
  // use zero because their selected block header was already validated.
  std::vector<std::pair<std::uint64_t, std::uint32_t>> commit_decisions_;
  bool active_transaction_ = false;
  bool sealed_and_durable_ = false;
  bool pending_relocation_ = false;
};

using TxCleanerLocalState = std::vector<TxCleanerBlock>;

// The index state a defrag relocation observed when it validated its source
// record. WriteRecordLocked can release the store-state lock while it waits
// for a block allocation. A client write can replace this key, or FLUSHDB and
// replica reset can replace the whole index, during that gap. Re-checking both
// the physical record and the population epochs before the append prevents a
// stale relocation from resurrecting either one.
struct RelocationSource {
  std::uint64_t db_epoch_ = 0;
  std::uint64_t replication_epoch_ = 0;
  std::uint64_t index_generation_ = 0;
  std::uint64_t block_id_ = 0;
  std::uint64_t allocation_epoch_ = 0;
  std::uint32_t record_offset_ = 0;
  // Present only for an already-verified inline string whose immutable
  // payload is copied unchanged. Relocation can reuse its CRC instead of
  // scanning the destination bytes a second time; other writes compute it.
  std::optional<std::uint32_t> verified_payload_checksum_ = std::nullopt;

  bool Matches(const RecordLocationCore& location) const noexcept {
    return location.block_id() == block_id_ &&
           location.allocation_epoch() == allocation_epoch_ &&
           location.record_offset() == record_offset_;
  }
};

// Pages of a version that an ordinary write replaced after it had joined a
// pending transaction. They are free once the replacement is durable and the
// transaction has committed.
struct JoinedRetirements {
  TransactionPredecessor transaction_;
  std::vector<RetiredRecord> records_;
};

// Move the retirements into the immutable flush snapshot before writers
// can append another tail. Fresh inserts have no retirement bookkeeping.
struct StagedRecordBatch {
  // Until the replacement is durable, the superseded version remains the
  // recoverable copy. Retiring it earlier could free its block and lose data.
  std::vector<StagedRetiredRecord> retired_records_;
  std::vector<ExtentManifest> retired_extents_;
  // Transaction retirements enter the batch with kTxCommit, never with the
  // tagged data records. Grouped child retirements similarly follow the root
  // publishing their replacement. These retain the richer ownership forms
  // that ordinary single-record replacements do not need.
  std::vector<RetiredRecord> publication_retirements_;
  std::vector<JoinedRetirements> joined_retirements_;
  // Transactions whose commit record is in this batch.
  std::vector<std::shared_ptr<TransactionLease>> commit_leases_;
};

// One journaled write of an in-flight multi-key transaction, enough to put
// the index back exactly as it was. Multiple writes to one key share a stable
// handle so replacing its concrete Entry object never requires editing every
// earlier undo item.
struct TxUndoEntry {
  std::uint32_t entry_handle_ = 0;
  std::optional<RecordLocation> previous_;
  PinnedString::Ref previous_pin_{};
  ExtentManifest previous_extents_;
  GroupedObject::Handle previous_grouped_ = nullptr;
  bool previous_dependency_pinned_ = false;
  std::shared_ptr<const std::vector<RetiredRecord>>
      previous_grouped_retirements_ = nullptr;
  // Prepared before root publication so an OOM-triggered abort never needs
  // fresh graph-retirement allocation merely to restore the previous view.
  std::shared_ptr<const std::vector<RetiredRecord>>
      applied_grouped_retirements_ = nullptr;
  std::uint8_t db_id_ = 0;
};

struct TxUndoLog {
  // Pull-based restore admits and reserves this before replacing any record,
  // so joining its one squashed entry back to a suspended prefix cannot OOM.
  void ReserveOneEntry() {
    entries_.reserve(entries_.size() + 1);
    current_entries_.reserve(current_entries_.size() + 1);
    handle_by_address_.reserve(current_entries_.size() + 1);
  }
  // Production callers hold the worker store mutex. Replace retargets the
  // stable slot before the old Entry is destroyed, so current_entries_ never
  // exposes a stale pointer to rollback even when the allocator later reuses
  // that address.
  bool CanTrack(const RecordIndex::Entry* entry) const noexcept {
    if (current_entries_.size() < std::numeric_limits<std::uint32_t>::max()) {
      return true;
    }
    return entry != nullptr &&
           (handle_by_address_.contains(
                reinterpret_cast<std::uintptr_t>(entry)) ||
            std::find(current_entries_.begin(), current_entries_.end(),
                      entry) != current_entries_.end());
  }

  // Null means the 32-bit handle namespace is full. Physical allocation
  // failure is deliberately not represented here and remains process-fatal.
  std::optional<std::uint32_t> Track(RecordIndex::Entry* entry) {
    assert(entry != nullptr);
    const std::uintptr_t address = reinterpret_cast<std::uintptr_t>(entry);
    if (auto found = handle_by_address_.find(address);
        found != handle_by_address_.end()) {
      return found->second;
    }
    // An isolated ingest can retarget a suspended prefix without allocating
    // while aborting. Its reverse-address cache is rebuilt only on this miss;
    // the stable handle is unchanged for every earlier undo record. A cache of
    // full size misses no entry, so new keys do not search all earlier ones.
    if (handle_by_address_.size() != current_entries_.size()) {
      const auto found =
          std::find(current_entries_.begin(), current_entries_.end(), entry);
      if (found != current_entries_.end()) {
        const auto handle =
            static_cast<std::uint32_t>(found - current_entries_.begin());
        handle_by_address_.emplace(address, handle);
        return handle;
      }
    }
    if (current_entries_.size() >= std::numeric_limits<std::uint32_t>::max()) {
      return std::nullopt;
    }
    const std::uint32_t handle =
        static_cast<std::uint32_t>(current_entries_.size());
    current_entries_.push_back(entry);
    [[maybe_unused]] const bool inserted =
        handle_by_address_.emplace(address, handle).second;
    assert(inserted);
    return handle;
  }

  RecordIndex::Entry* Current(std::uint32_t handle) const noexcept {
    assert(handle < current_entries_.size());
    return current_entries_[handle];
  }

  void Replace(RecordIndex::Entry* previous, RecordIndex::Entry* current) {
    assert(previous != nullptr);
    assert(current != nullptr);
    const std::uintptr_t previous_address =
        reinterpret_cast<std::uintptr_t>(previous);
    auto found = handle_by_address_.find(previous_address);
    if (found == handle_by_address_.end()) {
      // As in Track, a cache of full size misses no entry. The first write of
      // each key ends here if it replaces the entry, for example to drop a TTL.
      if (handle_by_address_.size() == current_entries_.size()) return;
      for (auto& entry : current_entries_)
        if (entry == previous) entry = current;
      return;
    }
    const std::uint32_t handle = found->second;
    assert(handle < current_entries_.size());
    current_entries_[handle] = current;
    handle_by_address_.erase(found);
    [[maybe_unused]] const bool inserted =
        handle_by_address_
            .emplace(reinterpret_cast<std::uintptr_t>(current), handle)
            .second;
    assert(inserted);
  }

  // Prefix restoration runs on error paths where no new metadata may be
  // allocated. Drop only the address cache; Track's miss path recovers it.
  void NoAllocReplace(RecordIndex::Entry* previous,
                      RecordIndex::Entry* current) noexcept {
    assert(current != nullptr);
    for (auto& entry : current_entries_)
      if (entry == previous) entry = current;
    handle_by_address_.erase(reinterpret_cast<std::uintptr_t>(previous));
  }

  std::vector<TxUndoEntry> entries_;

 private:
  std::vector<RecordIndex::Entry*> current_entries_;
  absl::flat_hash_map<std::uintptr_t, std::uint32_t> handle_by_address_;
};

struct ReplicaCollectionStage;

struct ReplicaValueStage {
  std::uint8_t db_id_ = 0;
  std::uint64_t db_epoch_ = 0;
  std::uint64_t mutation_sequence_ = 0;
  std::uint64_t expire_at_ms_ = 0;
  // Redis logical bytes/cardinality and portable encoded byte size differ
  // for collection values, so framed replication tracks both.
  std::uint64_t logical_size_ = 0;
  std::uint64_t encoded_size_ = 0;
  std::uint32_t next_chunk_ = 0;
  std::uint32_t chunk_count_ = 0;
  ValueType value_type_ = ValueType::kNone;
  std::string key_;
  std::string value_;
  // Collection frames are decoded and persisted page by page. The separate
  // state owns their transaction/key hold and must be explicitly settled
  // before this stage is destroyed; ordinary String/Stream framing is
  // unchanged.
  std::shared_ptr<ReplicaCollectionStage> collection_;
  // The staged key/value survives multiple received frames, so its
  // conservative reservation becomes retained ownership until commit, abort,
  // or session teardown destroys this object.
  RetainedMemoryCharge memory_charge_;
};

// One partition's worth of entries taken out of service by FLUSHDB or replica
// reset. The entries are unreachable to readers the moment the index is
// detached, but the blocks they occupy still count them as live until the
// reclaimer subtracts them.
struct DetachedIndex {
  RecordIndex index_;
  std::uint8_t db_id_ = 0;
  // Sparse collection metadata follows the same detached population. Retain
  // the complete graph until its records/extents have been subtracted; a
  // compact-only population allocates no grouped side index here.
  std::optional<GroupedObjectIndex> grouped_;
};

inline bool IsZero(std::span<const std::byte> bytes) noexcept {
  return std::all_of(bytes.begin(), bytes.end(),
                     [](std::byte value) { return value == std::byte{0}; });
}

// Header writes alternate between the two slots, so the sequence a write
// stamps also names the slot it lands in. The first write of an allocation
// carries sequence 1 and goes to slot 0.
constexpr std::uint8_t HeaderSlot(std::uint32_t header_sequence) noexcept {
  return static_cast<std::uint8_t>(1 - (header_sequence & 1));
}

// Every flush pads its tail out to a direct-I/O page and restarts the next
// record on the following page, so committed data can contain zero-filled
// holes. Returns where the next record starts, or nullopt when the bytes are
// neither a record header nor valid padding.
inline std::optional<std::uint32_t> NextRecordOffset(
    const std::byte* block, std::uint32_t record_offset,
    std::uint32_t committed_bytes) noexcept {
  std::uint64_t magic = 0;
  std::memcpy(&magic, block + record_offset, sizeof(magic));
  if (magic == kRecordMagic) {
    return record_offset;
  }
  const std::uint32_t next_page =
      static_cast<std::uint32_t>(AlignDirect(record_offset + 1));
  if (next_page > committed_bytes ||
      !IsZero(std::span<const std::byte>(block + record_offset,
                                         next_page - record_offset))) {
    return std::nullopt;
  }
  return next_page;
}

inline void AtomicMax(std::atomic<std::uint64_t>* target,
                      std::uint64_t value) noexcept {
  std::uint64_t current = target->load(std::memory_order_relaxed);
  while (current < value && !target->compare_exchange_weak(
                                current, value, std::memory_order_relaxed)) {
  }
}

inline absl::Status ReadExactlyAt(int fd, std::span<std::byte> output,
                                  std::uint64_t offset) {
  std::size_t done = 0;
  while (done < output.size()) {
    const ssize_t read = ::pread(fd, output.data() + done, output.size() - done,
                                 static_cast<off_t>(offset + done));
    if (read < 0 && errno == EINTR) {
      continue;
    }
    if (read <= 0) {
      return absl::Status(absl::StatusCode::kInternal,
                          read == 0 ? "short device-label read"
                                    : "device-label read failed: " +
                                          std::string(std::strerror(errno)));
    }
    done += static_cast<std::size_t>(read);
  }
  return absl::OkStatus();
}

inline absl::Status WriteExactlyAt(int fd, std::span<const std::byte> input,
                                   std::uint64_t offset) {
  std::size_t done = 0;
  while (done < input.size()) {
    const ssize_t written =
        ::pwrite(fd, input.data() + done, input.size() - done,
                 static_cast<off_t>(offset + done));
    if (written < 0 && errno == EINTR) {
      continue;
    }
    if (written <= 0) {
      return absl::Status(
          absl::StatusCode::kInternal,
          "device-label write failed: " + std::string(std::strerror(errno)));
    }
    done += static_cast<std::size_t>(written);
  }
  return absl::OkStatus();
}

// SPDK bootstrap calls must borrow an existing DMA read workspace. File I/O
// needs no bounce buffer; the optional workspace keeps file-only tools/tests
// usable before storage pools exist. Never allocate DMA on this path.
inline absl::Status ReadExactlyAt(const std::string& path,
                                  std::span<std::byte> output,
                                  std::uint64_t offset,
                                  FixedBuffer scratch = {}) {
  if (bycorf::IsSpdkStoragePath(path)) {
    if (scratch.data_ == nullptr || scratch.size_ == 0) {
      return absl::FailedPreconditionError(
          "SPDK startup read buffer is missing");
    }
    for (std::size_t done = 0; done < output.size();) {
      const std::size_t bytes = std::min(scratch.size_, output.size() - done);
      absl::Status status = bycorf::spdk::sync::ReadDma(
          path, std::span<std::byte>(scratch.data_, bytes), offset + done);
      if (!status.ok()) return status;
      if (output.data() + done != scratch.data_)
        std::memcpy(output.data() + done, scratch.data_, bytes);
      done += bytes;
    }
    return absl::OkStatus();
  }
  const int fd = ::open(path.c_str(), O_RDWR | O_CLOEXEC);
  if (fd < 0) {
    return absl::Status(absl::StatusCode::kInternal,
                        "open storage path for read failed: " + path + ": " +
                            std::strerror(errno));
  }
  // The engine writes with O_DIRECT. On a block device that does not remove a
  // page that another program, such as udev, read while the write was still in
  // flight. Drop the cache, so that this reads the device. The kernel keeps
  // pages that a range covers only in part, and they can be larger than 4 KiB.
  ::posix_fadvise(fd, 0, 0, POSIX_FADV_DONTNEED);
  absl::Status status = ReadExactlyAt(fd, output, offset);
  const int close_error = ::close(fd);
  if (status.ok() && close_error != 0) {
    status = absl::Status(absl::StatusCode::kInternal,
                          "close storage path after read failed: " + path);
  }
  return status;
}

inline absl::Status WriteExactlyAt(const std::string& path,
                                   std::span<const std::byte> input,
                                   std::uint64_t offset, bool flush,
                                   FixedBuffer scratch = {}) {
  if (bycorf::IsSpdkStoragePath(path)) {
    if (scratch.data_ == nullptr || scratch.size_ == 0 || input.empty()) {
      return absl::FailedPreconditionError(
          "SPDK startup write buffer is missing or empty");
    }
    for (std::size_t done = 0; done < input.size();) {
      const std::size_t bytes = std::min(scratch.size_, input.size() - done);
      if (input.data() + done != scratch.data_)
        std::memcpy(scratch.data_, input.data() + done, bytes);
      absl::Status status = bycorf::spdk::sync::WriteDma(
          path, std::span<const std::byte>(scratch.data_, bytes), offset + done,
          flush && done + bytes == input.size());
      if (!status.ok()) return status;
      done += bytes;
    }
    return absl::OkStatus();
  }
  const int fd = ::open(path.c_str(), O_RDWR | O_CLOEXEC);
  if (fd < 0) {
    return absl::Status(absl::StatusCode::kInternal,
                        "open storage path for write failed: " + path + ": " +
                            std::strerror(errno));
  }
  absl::Status status = WriteExactlyAt(fd, input, offset);
  if (status.ok() && flush && ::fdatasync(fd) != 0) {
    status = absl::Status(
        absl::StatusCode::kInternal,
        "storage fdatasync failed: " + path + ": " + std::strerror(errno));
  }
  const int close_error = ::close(fd);
  if (status.ok() && close_error != 0) {
    status = absl::Status(absl::StatusCode::kInternal,
                          "close storage path after write failed: " + path);
  }
  return status;
}

// System extents always carry a checksum, including when user payload CRCs
// are disabled. Check the allocation and ordinal before following the root.
inline bool MatchesSystemExtent(const BlockHeader& header, const ExtentRef& ref,
                                std::size_t index) {
  return header.kind_ == BlockKind::kPayloadExtent && !header.extent_no_crc_ &&
         header.allocation_epoch_ == ref.allocation_epoch_ &&
         header.extent_index_ == index &&
         header.extent_payload_bytes_ == ref.payload_bytes_ &&
         header.extent_payload_checksum_ == ref.payload_checksum_;
}

// Zero and sync the fixed metadata prefix of a disk selected for
// initialization.
absl::Status ResetStorageMetadata(const std::string& path,
                                  std::uint64_t capacity_blocks,
                                  FixedBuffer write_buffer);

// Archive preflight must see the same label as native startup, even after
// a crash between writing the upgrade shadow and replacing the primary.
absl::StatusOr<std::optional<DeviceLabel>> ReadDeviceLabel(
    const std::string& path, std::uint64_t physical_blocks, FixedBuffer scratch,
    bool& recovered_upgrade);

inline absl::Status WriteDeviceLabel(const std::string& path,
                                     const DeviceLabel& label,
                                     FixedBuffer scratch = {}) {
  std::array<std::byte, kDirectIoAlignment> page{};
  EncodeDeviceLabel(label, page);
  return WriteExactlyAt(path, page, kDeviceLabelOffset, true, scratch);
}

struct MetadataPageState {
  std::uint64_t generation_ = 0;
  std::uint8_t active_slot_ = 0;
};

struct LoadedMetadataPage {
  std::vector<std::byte> payload_;
  MetadataPageState state_{};
  MetadataPageKind kind_{};
};

inline absl::StatusOr<LoadedMetadataPage> ReadMetadataPagePair(
    const std::string& path, std::uint64_t base_offset, MetadataPageKind kind,
    std::uint32_t page_index, std::size_t payload_bytes,
    FixedBuffer scratch = {}) {
  LoadedMetadataPage selected;
  selected.payload_.resize(payload_bytes, std::byte{0});
  bool saw_nonzero = false;
  bool selected_valid = false;
  for (unsigned slot = 0; slot < 2; ++slot) {
    std::array<std::byte, kDirectIoAlignment> page{};
    absl::Status read = ReadExactlyAt(
        path, page, MetadataPageSlotOffset(base_offset, page_index, slot),
        scratch);
    if (!read.ok()) {
      return read;
    }
    if (IsZero(page)) {
      continue;
    }
    saw_nonzero = true;
    std::vector<std::byte> payload(payload_bytes, std::byte{0});
    std::uint64_t generation = 0;
    // These roles share one sequence space. Filtering by the expected
    // role before comparing generations could hide a newer dirty page.
    auto actual = kind;
    if (!DecodeMetadataPage(page, kind, page_index, &generation, payload)) {
      if (kind != MetadataPageKind::kCheckpointBitmap) continue;
      actual = MetadataPageKind::kArchiveDirtyBitmap;
      if (!DecodeMetadataPage(page, actual, page_index, &generation, payload))
        continue;
    }
    if (kind == MetadataPageKind::kCheckpointBitmap) {
      MetadataPageHeader header;
      std::memcpy(&header, page.data(), sizeof(header));
      if (header.payload_bytes_ != payload_bytes ||
          (selected_valid && generation == selected.state_.generation_ &&
           (actual != selected.kind_ || payload != selected.payload_)))
        return absl::DataLossError("ambiguous checkpoint or archive bitmap");
    }
    if (!selected_valid || generation > selected.state_.generation_) {
      selected.kind_ = actual;
      selected.payload_ = std::move(payload);
      selected.state_.generation_ = generation;
      selected.state_.active_slot_ = static_cast<std::uint8_t>(slot);
      selected_valid = true;
    }
  }
  if (saw_nonzero && !selected_valid) {
    return absl::DataLossError("both fixed-metadata page slots are corrupt");
  }
  return selected;
}

inline absl::StatusOr<std::uint64_t> RandomStorageSetId() {
  std::uint64_t value = 0;
  while (value == 0) {
    const ssize_t bytes = ::getrandom(&value, sizeof(value), 0);
    if (bytes < 0 && errno == EINTR) {
      continue;
    }
    if (bytes != static_cast<ssize_t>(sizeof(value))) {
      return absl::Status(absl::StatusCode::kInternal,
                          "getrandom for storage-set id failed: " +
                              std::string(std::strerror(errno)));
    }
  }
  return value;
}

struct StorageDevice {
  std::string path_;
  std::string controller_id_;
  std::uint64_t id_ = 0;
  std::uint64_t capacity_blocks_ = 0;
  unsigned io_queue_count_ = 0;
  std::uint32_t data_block_begin_ = 1;
  std::uint64_t data_block_count_ = 0;
  std::uint32_t file_index_ = 0;
  bool is_block_device_ = false;
};

inline constexpr std::size_t kCacheLineBytes = 64;

struct ReservedBlock {
  std::uint64_t block_id_ = 0;
  std::uint64_t allocation_epoch_ = 0;
  ReserveTier tier_ = ReserveTier::kForeground;
};

enum class AllocationPurpose : std::uint8_t {
  kForeground,
  // Let deletions use most of the reserve to create reclaimable space.
  // Their tombstones can consume that space before defrag frees a block.
  kDelete,
  // A commit record is small and completes data that is already stored. Until
  // it is written, the cleaner cannot free the blocks of its transaction, so it
  // may use all of the reserve but the blocks that relocations still need.
  kCommit,
  // A rollback that finds no space stops the server, so it may use any block.
  kRollback,
  // Copies that free their source as soon as they are durable.
  kDefrag,
  // The cleaner frees the sources of its copies only at the end of a round.
  // Several copies at the same time leave the last block: if all of the sources
  // have to wait for commit records, the cleaner needs it to move these.
  kPromotion,
  // Export-only history may fail without stalling foreground writes or taking
  // blocks protected for defragmentation.
  kRedisExportBacklog,
  // Shutdown recovery proof and checkpoint metadata may allocate after writes
  // have been frozen, but it never waits for reclamation or consumes the
  // reserve that guarantees defrag can make progress.
  kShutdownMetadata,
};
inline constexpr std::size_t kAllocationPurposes =
    static_cast<std::size_t>(AllocationPurpose::kShutdownMetadata) + 1;

// Whether an allocation that finds no space may have fuller blocks compacted.
enum class CompactFullerBlocks : std::uint8_t {
  // For callers that hold store state: they would block the compaction.
  kNever,
  // Not while the transaction cleaner frees blocks, which costs less.
  kAfterCleaner,
  kAlways,
};

struct CheckpointRoot {
  std::uint64_t generation_ = 0;
  std::uint64_t consumed_generation_ = 0;
  std::uint64_t block_count_ = 0;
  std::uint64_t entry_count_ = 0;

  bool operator==(const CheckpointRoot&) const noexcept = default;
};

struct CheckpointShardResult {
  absl::Status status_ = absl::OkStatus();
  std::vector<std::uint64_t> blocks_;
  std::uint64_t entry_count_ = 0;
  std::uint64_t accounting_entry_count_ = 0;
};

struct CheckpointIndexCapacity {
  std::uint64_t entry_count_ = 0;
  std::uint64_t mutation_sequence_ = 0;
  std::uint16_t partition_id_ = 0;
  std::uint16_t shard_id_ = 0;
  std::uint8_t db_id_ = 0;
};

struct CheckpointBodyBlock {
  std::uint64_t sequence_ = 0;
  std::uint64_t block_id_ = 0;
  std::uint16_t shard_id_ = 0;
};

// Every physical reference survives logical deletion until its records block
// is retired. Restored after the KeyRecord pass has reconstructed UUID owners.
struct CheckpointIndirectReference {
  std::uint64_t block_id_ = 0;
  std::uint64_t allocation_epoch_ = 0;
  IndirectKeyId key_id_{};
  std::uint32_t record_offset_ = 0;
  std::uint32_t reserved_ = 0;
};

struct CheckpointLoadResult {
  // Keep the validated identity of each UUID chunk until the KeyRecord
  // registry is ready. The physical references themselves stay on disk.
  struct ReferenceBlock {
    std::uint64_t block_id_;
    BlockHeader header_;
  };
  std::vector<ReferenceBlock> reference_blocks_;
  absl::Status status_ = absl::OkStatus();
  std::vector<std::uint64_t> blocks_;
  std::uint64_t entry_count_ = 0;
  std::uint64_t accounting_entry_count_ = 0;
  std::vector<bool> saw_shards_;
  std::vector<bool> saw_accounting_shards_;
  std::vector<std::uint32_t> capacity_chunks_by_shard_;
  std::vector<CheckpointIndexCapacity> index_capacities_;
  std::optional<DigestSeed> digest_seed_;
  // Discovery records the durable shard because the physical bitmap stripe
  // reader need not be the index owner. The preparation barrier redistributes
  // these descriptors before any 8 MiB body is read.
  std::vector<CheckpointBodyBlock> discovered_body_blocks_;
  // After redistribution this contains only blocks owned by this worker, so
  // their decode and index installation remain owner-local.
  std::vector<std::uint64_t> body_blocks_;
  // The durable accounting chunks contain one entry per live physical block.
  // Keep the decoded table bounded by block count while the header scan
  // establishes runtime ownership. A failed checkpoint discards these
  // tentative values and cold recovery accounts winners from the index.
  absl::flat_hash_map<std::uint64_t, RecoveryLiveReference> live_by_block_;
};

struct alignas(kCacheLineBytes) RecoveryDeviceCursor {
  std::atomic<std::uint64_t> next_local_{1};
  std::atomic<std::uint64_t> next_allocation_epoch_{1};
};

static_assert(sizeof(RecoveryDeviceCursor) % kCacheLineBytes == 0);

// One immutable I/O source per device-owner worker. Devices on that owner may
// submit concurrent clears without borrowing a mutable metadata workspace.
// The worker store retains it until worker I/O and coroutine teardown finish.
class ZeroHeaderBuffer {
 public:
  ZeroHeaderBuffer() = default;
  ~ZeroHeaderBuffer();
  ZeroHeaderBuffer(const ZeroHeaderBuffer&) = delete;
  ZeroHeaderBuffer& operator=(const ZeroHeaderBuffer&) = delete;

  // Prepare once after device ownership is resolved; failure prevents startup.
  absl::Status Init(bycorf::WorkerId owner);
  bool initialized() const noexcept { return data_ != nullptr; }
  std::span<const std::byte> bytes() const {
    assert(initialized());
    return {data_, kBlockHeaderBytes};
  }
  // Bycorf registration descriptors require a mutable pointer even for writes.
  // This descriptor is only for registration and write submission, never reads.
  FixedBuffer io_buffer() const {
    assert(initialized());
    return {.data_ = const_cast<std::byte*>(data_),
            .size_ = kBlockHeaderBytes,
            .index_ = registered_index_};
  }
  void SetRegisteredIndex(std::uint16_t index) { registered_index_ = index; }

 private:
  const std::byte* data_ = nullptr;
  std::uint16_t registered_index_ = 0;
  RetainedMemoryCharge charge_;
};

struct DeviceAllocator {
  ~DeviceAllocator();
  // Allocate once during Prepare, before workers can issue allocator I/O.
  // Failure prevents startup; no online path allocates fallback storage.
  absl::Status InitMetadataWriteBuffer(std::uint64_t device_id);

  bycorf::WorkerId owner_ = 0;
  AsyncMutex mutex_;
  // Metadata pages share this write-only workspace under mutex_. Engine
  // ownership outlives worker I/O and coroutine teardown.
  // Its owner registers it before ordinary buffers when memlock permits;
  // unregistered io_uring writes remain valid. SPDK requires DMA memory.
  FixedBuffer metadata_write_buffer_{};
  RetainedMemoryCharge metadata_write_buffer_charge_;
  std::uint32_t data_block_begin_ = 1;
  std::uint64_t next_pristine_ = 1;
  std::uint64_t next_allocation_epoch_ = 1;
  std::vector<std::uint64_t> ready_blocks_;
  std::vector<std::uint64_t> cold_free_;
  // Blocks removed from cold_free_/next_pristine_ and awaiting activation I/O.
  std::size_t activating_blocks_ = 0;
  // Updated by the owner; defrag_live_limit_ resets only when all devices are.
  std::atomic<bool> comfortable_{true};
  // One flag per block of the device: a read of it failed on the device. Any
  // worker sets it, normally under its read pin; the owner tests it before the
  // block can be allocated again. It describes the medium, not one allocation,
  // so nothing clears it before a restart.
  std::vector<std::atomic<bool>> read_failed_;
  // Blocks kept out of the free pools because of that flag. Owner-written.
  std::atomic<std::uint64_t> quarantined_blocks_{0};
  bool quarantine_full_ = false;
  // Blocks whose live records are being copied elsewhere. Only the owner
  // increments it.
  std::atomic<unsigned> active_relocations_{0};
  // Reclaim progress matters only on devices the waiting writer can use.
  std::atomic<unsigned> active_defrags_{0};
  std::atomic<unsigned> pending_defrags_{0};
  // On multi-device stores a worker can have candidates for this device
  // behind a different device's scheduled pass. Pending counts only workers.
  std::atomic<std::uint64_t> queued_defrag_blocks_{0};
  std::atomic<std::chrono::steady_clock::rep> defrag_starved_since_{0};

  // A successful copy can use output space on another device. Invalidate
  // the source's stall observation before waiting for destination durability.
  void NoteDefragProgress() noexcept {
    if (defrag_starved_since_.load(std::memory_order_relaxed) != 0) [[unlikely]]
      defrag_starved_since_.store(0, std::memory_order_release);
  }
  std::vector<std::byte> scan_bitmap_;
  std::vector<MetadataPageState> bitmap_pages_;
  // Shared by archive dirty bits during writes and checkpoint discovery
  // after the final drain. scan_bitmap_ remains allocation authority.
  std::uint64_t reserved_epoch_end_ = 0;
  std::vector<std::byte> checkpoint_bitmap_;
  std::vector<MetadataPageState> checkpoint_bitmap_pages_;
  bool checkpoint_bitmap_valid_ = true;
  std::vector<MetadataPageState> epoch_pages_;
  std::vector<std::uint64_t> epoch_values_;
  std::vector<std::uint64_t> durable_epoch_values_;
  std::optional<absl::Status> failed_;
  bool refill_pending_ = false;
};

struct BlockDeviceInfo {
  std::size_t io_alignment_ = 0;
  std::uint64_t size_bytes_ = 0;
};

struct StoragePathInfo {
  bool is_block_device_ = false;
  std::size_t io_alignment_ = kDirectIoAlignment;
  std::uint64_t size_bytes_ = 0;
  std::string controller_id_;
  unsigned io_queue_count_ = 0;
};

inline absl::StatusOr<BlockDeviceInfo> ProbeBlockDevice(
    const std::string& path) {
  const int fd = ::open(path.c_str(), O_RDONLY | O_CLOEXEC);
  if (fd < 0) {
    return absl::Status(absl::StatusCode::kInternal,
                        "open block device for probe failed: " + path + ": " +
                            std::strerror(errno));
  }

  int logical_block_bytes = 0;
  std::uint64_t size_bytes = 0;
  const int sector_error = ::ioctl(fd, BLKSSZGET, &logical_block_bytes);
  const int sector_errno = errno;
  const int size_error = ::ioctl(fd, BLKGETSIZE64, &size_bytes);
  const int size_errno = errno;
  const int close_error = ::close(fd);
  if (sector_error != 0) {
    return absl::Status(
        absl::StatusCode::kInternal,
        "BLKSSZGET failed: " + path + ": " + std::strerror(sector_errno));
  }
  if (size_error != 0) {
    return absl::Status(
        absl::StatusCode::kInternal,
        "BLKGETSIZE64 failed: " + path + ": " + std::strerror(size_errno));
  }
  if (close_error != 0) {
    return absl::Status(
        absl::StatusCode::kInternal,
        "close block device after alignment probe failed: " + path);
  }

  const auto alignment = static_cast<std::size_t>(logical_block_bytes);
  if (alignment == 0 || (alignment & (alignment - 1)) != 0) {
    return absl::Status(
        absl::StatusCode::kInternal,
        "block device logical sector size is not a power of two: " + path);
  }
  return BlockDeviceInfo{.io_alignment_ = alignment, .size_bytes_ = size_bytes};
}

inline absl::StatusOr<StoragePathInfo> ProbeStoragePath(
    const std::string& path) {
  if (bycorf::IsSpdkStoragePath(path)) {
    auto device = bycorf::ProbeSpdkStorage(path);
    if (!device.ok()) {
      return device.status();
    }
    return StoragePathInfo{.is_block_device_ = true,
                           .io_alignment_ = device->io_alignment_,
                           .size_bytes_ = device->size_bytes_,
                           .controller_id_ = device->controller_id_,
                           .io_queue_count_ = device->io_queue_count_};
  }
  struct stat file_info{};
  if (::stat(path.c_str(), &file_info) != 0) {
    return absl::Status(
        absl::StatusCode::kInternal,
        "stat storage path failed: " + path + ": " + std::strerror(errno));
  }
  if (S_ISBLK(file_info.st_mode)) {
    auto device = ProbeBlockDevice(path);
    if (!device.ok()) {
      return device.status();
    }
    return StoragePathInfo{
        .is_block_device_ = true,
        .io_alignment_ = device->io_alignment_,
        .size_bytes_ = device->size_bytes_,
        .controller_id_ = {},
        .io_queue_count_ = 0,
    };
  }
  if (!S_ISREG(file_info.st_mode)) {
    return absl::Status(
        absl::StatusCode::kInvalidArgument,
        "storage path is neither a regular file nor a block device: " + path);
  }
  if (file_info.st_size < 0) {
    return absl::Status(absl::StatusCode::kOutOfRange,
                        "storage file reports a negative size: " + path);
  }
  return StoragePathInfo{
      .is_block_device_ = false,
      .io_alignment_ = kDirectIoAlignment,
      .size_bytes_ = static_cast<std::uint64_t>(file_info.st_size),
      .controller_id_ = {},
      .io_queue_count_ = 0,
  };
}

inline bycorf::SizeIoAwaitable ReadStorageBuffer(Worker& worker, FixedFile file,
                                                 FixedBuffer buffer,
                                                 bool registered,
                                                 std::uint64_t offset) {
  if (registered) {
    return bycorf::ReadFixed(worker, file, buffer, offset);
  }
  return bycorf::Read(worker, file,
                      std::span<std::byte>(buffer.data_, buffer.size_), offset);
}

inline Task<absl::StatusOr<std::size_t>> WriteStorageBuffer(
    Worker& worker, FixedFile file, std::span<const std::byte> buffer,
    bool registered, FixedBuffer registered_buffer, std::uint64_t offset) {
  if (registered) {
    bycorf::FixedBuffer target = {
        .data_ = const_cast<std::byte*>(buffer.data()),
        .size_ = buffer.size(),
        .index_ = registered_buffer.index_,
    };
    // Registration state is explicit; index zero is a valid arena, independent
    // of the pool's zero release-id sentinel for overflow buffers.
    if (target.data_ == nullptr || target.size_ > registered_buffer.size_) {
      co_return absl::Status(absl::StatusCode::kInternal,
                             "invalid registered write buffer");
    }
    PendingDeviceWrites::Scope pending(PendingDeviceWrites::Local());
    co_return co_await bycorf::WriteFixed(worker, file, target, offset);
  }
  PendingDeviceWrites::Scope pending(PendingDeviceWrites::Local());
  co_return co_await bycorf::Write(worker, file, buffer, offset);
}

inline Task<absl::Status> SyncStorageFile(Worker& worker, FixedFile file) {
  PendingDeviceWrites::Scope pending(PendingDeviceWrites::Local());
  LAVIK_FAULT_INJECT({
    // A device that takes a request and does not answer.
    auto held = co_await fault_injection::PauseWhileFileExists(
        "LAVIK_DEVICE_SYNC_HOLD_FILE");
    if (!held.ok()) co_return held;
  });
  co_return co_await bycorf::Fdatasync(worker, file);
}

#if LAVIK_FAULTS_ENABLED
// Only the first matching write may wait: gating a second write as well would
// hide a broken key lock from concurrency tests. The fixture removes the hold
// file after checking progress and may re-arm only once those writes finish.
// A configured but unarmed gate returns immediately; it must not fall back to
// the timed pause on subsequent writes or external records.
inline Task<absl::Status> PauseWriteOnceForTest(const char* variable) {
  const char* path = std::getenv(variable);
  if (path == nullptr) co_return absl::OkStatus();
  const std::string arm = std::string(path) + ".arm";
  if (::unlink(arm.c_str()) != 0) co_return absl::OkStatus();
  co_return co_await fault_injection::PauseWhileFileExists(variable);
}

// Runs in the original write's key-lock lifetime, after store state is
// released. The whole call site is erased in Release, including the extra
// coroutine.
inline Task<absl::Status> PauseCompactWriteForTest(Worker& worker,
                                                   std::string_view key) {
  if (!LAVIK_FAULT_MATCHES("LAVIK_COMPACT_WRITE_PAUSE_KEY", key))
    co_return absl::OkStatus();
  if (std::getenv("LAVIK_COMPACT_WRITE_HOLD_FILE") != nullptr) {
    co_return co_await PauseWriteOnceForTest("LAVIK_COMPACT_WRITE_HOLD_FILE");
  }
  const char* configured = std::getenv("LAVIK_COMPACT_WRITE_PAUSE_MS");
  if (configured == nullptr) co_return absl::OkStatus();
  std::uint64_t milliseconds = 0;
  const char* end = configured + std::strlen(configured);
  const auto parsed = std::from_chars(configured, end, milliseconds);
  if (parsed.ec != std::errc{} || parsed.ptr != end || milliseconds == 0 ||
      milliseconds > 60000)
    co_return absl::OkStatus();
  spdlog::info("compact collection write pause armed key={} milliseconds={}",
               key, milliseconds);
  auto status = co_await bycorf::SleepFor(
      worker, std::chrono::milliseconds(milliseconds));
  if (!status.ok()) co_return status;
  spdlog::info("compact collection write pause complete key={}", key);
  co_return absl::OkStatus();
}

// Select a preparation/extent boundary without delaying unrelated writes.
// Markers let concurrency tests observe the unlocked interval
// deterministically.
inline Task<absl::Status> PauseGroupedWriteForTest(Worker& worker,
                                                   std::string_view key,
                                                   std::string_view phase) {
  if (!LAVIK_FAULT_MATCHES("LAVIK_GROUPED_WRITE_PAUSE_KEY", key))
    co_return absl::OkStatus();
  const char* selected = std::getenv("LAVIK_GROUPED_WRITE_PAUSE_PHASE");
  if (selected == nullptr || phase != selected) co_return absl::OkStatus();
  if (std::getenv("LAVIK_GROUPED_WRITE_HOLD_FILE") != nullptr) {
    co_return co_await PauseWriteOnceForTest("LAVIK_GROUPED_WRITE_HOLD_FILE");
  }
  spdlog::info("grouped write pause armed key={} phase={}", key, phase);
  const auto status =
      co_await bycorf::SleepFor(worker, std::chrono::seconds(3));
  if (!status.ok()) co_return status;
  spdlog::info("grouped write pause complete key={} phase={}", key, phase);
  co_return absl::OkStatus();
}
#endif

class StorageEngine::Impl {
 public:
  struct ExpirationAuthorityGrant {
    explicit ExpirationAuthorityGrant(
        std::chrono::nanoseconds deadline_since_boot)
        : deadline_since_boot_(deadline_since_boot) {}

    explicit ExpirationAuthorityGrant(std::shared_ptr<LeaseDeadline> lease)
        : deadline_since_boot_(std::chrono::nanoseconds::zero()),
          lease_(std::move(lease)) {}

    std::atomic<bool> active_{true};
    const std::chrono::nanoseconds deadline_since_boot_;
    const std::shared_ptr<LeaseDeadline> lease_;
  };

#if LAVIK_FAULTS_ENABLED
  enum class ExpirationTestPoint : std::uint8_t {
    kBeforeDurableAppend,
    kBeforeDiskFullFallback,
  };
  using ExpirationTestHook =
      std::function<std::optional<absl::Status>(ExpirationTestPoint point)>;
#endif

  explicit Impl(StorageEngineOptions options) : options_(std::move(options)) {
    shutdown_checkpoint_enabled_.store(options_.shutdown_checkpoint_,
                                       std::memory_order_relaxed);
    replication_publish_queue_bytes_.store(
        options_.replication_publish_queue_bytes_, std::memory_order_relaxed);
    replication_backlog_backpressure_.store(
        options_.replication_backlog_backpressure_, std::memory_order_relaxed);
    expiration_authority_.store(options_.expiration_authority_,
                                std::memory_order_relaxed);
    if (options_.expiration_authority_) {
      active_expiration_authority_.store(
          std::make_shared<ExpirationAuthorityGrant>(
              std::chrono::nanoseconds::max()),
          std::memory_order_relaxed);
    }
    const ActiveExpirationOptions& expiration = options_.active_expiration_;
    active_expiration_interval_ms_.store(expiration.interval_ms_,
                                         std::memory_order_relaxed);
    active_expiration_map_steps_per_cycle_.store(
        expiration.map_steps_per_cycle_, std::memory_order_relaxed);
    active_expiration_deletes_per_cycle_.store(expiration.deletes_per_cycle_,
                                               std::memory_order_relaxed);
    active_expiration_index_maintenance_steps_per_cycle_.store(
        expiration.index_maintenance_steps_per_cycle_,
        std::memory_order_relaxed);
    active_expiration_max_backlog_factor_.store(expiration.max_backlog_factor_,
                                                std::memory_order_relaxed);
    const TombRaiderMode mode = options_.tomb_raider_interval_ms_ != 0
                                    ? TombRaiderMode::kInterval
                                    : TombRaiderMode::kOff;
    tomb_raider_config_.mode_.store(mode, std::memory_order_relaxed);
    tomb_raider_config_.last_mode_.store(TombRaiderMode::kInterval,
                                         std::memory_order_relaxed);
    tomb_raider_config_.interval_ms_.store(options_.tomb_raider_interval_ms_,
                                           std::memory_order_relaxed);
    tomb_raider_config_.block_sleep_ms_.store(options_.tomb_raider_sleep_ms_,
                                              std::memory_order_relaxed);
    defrag_config_.max_active_per_device_.store(
        options_.defrag_max_active_per_device_, std::memory_order_relaxed);
    defrag_config_.block_sleep_ms_.store(options_.defrag_sleep_ms_,
                                         std::memory_order_relaxed);
    defrag_config_.record_sleep_us_.store(options_.defrag_record_sleep_us_,
                                          std::memory_order_relaxed);
    defrag_config_.paused_.store(options_.defrag_paused_,
                                 std::memory_order_relaxed);
    tx_cleaner_cooldown_ms_.store(options_.tx_cleaner_cooldown_ms_,
                                  std::memory_order_relaxed);
    const auto cleaner_now =
        std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::steady_clock::now().time_since_epoch())
            .count();
    tx_cleaner_next_run_ms_.store(
        cleaner_now + options_.tx_cleaner_cooldown_ms_,
        std::memory_order_relaxed);
  }

 private:
  std::size_t direct_io_alignment_ = kDirectIoAlignment;

 public:
  // Owner-only views into per-database arrays. A missing array is an empty
  // logical DB, not a disabled DB. Remote readers use the separately published
  // atomic base, never these owner-local pointers.
  template <typename T>
  struct PartitionIndexView {
    std::array<T*, kLogicalDatabaseCount>* bases_ = nullptr;
    std::size_t offset_ = 0;

    T* Get(std::uint8_t db) const noexcept {
      T* base = (*bases_)[db];
      return base ? base + offset_ : nullptr;
    }
    T& operator[](std::uint8_t db) const noexcept {
      T* index = Get(db);
      assert(index != nullptr);
      return *index;
    }
  };

  struct FullSyncCollection;
  struct WorkerStore {
    Impl* engine_ = nullptr;
    // Created only by grouped point writers; all access and waiter wakeups
    // stay on this key owner. The store outlives every request lock set.
    std::unique_ptr<GroupedLockTable> group_locks_;
    // Owner-local count controls optional within-command score-read fanout.
    // This retains neither decoded data nor completed read buffers.
    std::size_t active_zset_score_batches_ = 0;
    bycorf::AsyncNotification block_pin_progress_;
    // Only genuinely exhausted foreground allocations wait here. Notification
    // delivery remains on this owner; producers inspect just the atomic count.
    AsyncNotification tx_cleaner_capacity_progress_;
    std::atomic<unsigned> tx_cleaner_capacity_waiters_{0};
    std::atomic<bool> remote_reads_ready_{false};
    std::atomic<std::uint64_t> remote_population_generation_{0};
    unsigned remote_population_holds_ = 0;
    // Worker-owned, nestable population fence. Snapshot readers compare this
    // generation before/after lookup and after I/O; it never guards raw data.
    struct PopulationReadFence {
      WorkerStore& store_;
      explicit PopulationReadFence(WorkerStore& store) : store_(store) {
        if (store_.remote_population_holds_++ == 0)
          store_.remote_population_generation_.fetch_add(
              1, std::memory_order_release);
      }
      ~PopulationReadFence() {
        if (--store_.remote_population_holds_ == 0)
          store_.remote_population_generation_.fetch_add(
              1, std::memory_order_release);
      }
    };
    struct PendingTxCommit {
      std::uint64_t txid_ = 0;
      std::vector<TxShardWrites> writes_;
      // Worker that counts this receipt as active until it is finished.
      unsigned origin_ = 0;
      // One command of a transaction whose own commit is counted.
      bool command_batch_ = false;
    };

    struct ReplicationLogBlock : ::lavik::detail::ReplicationLogBlock {
      ReplicationLogBlock() = default;
      explicit ReplicationLogBlock(::lavik::detail::ReplicationLogBlock block)
          : ::lavik::detail::ReplicationLogBlock(std::move(block)) {}
      ReplicationHistory::PrimaryCharge history_charge_;
    };

    struct ReplicationLogRuntime {
      struct PublishFence {
        AsyncNotification ready_;
        absl::Status status_ =
            absl::UnknownError("replication publisher fence is pending");
        std::uint64_t next_lsn_ = 0;
        bool complete_ = false;
      };

      struct PendingCommand {
        std::uint64_t log_epoch_ = 0;
        std::size_t staging_bytes_ = 0;
        ReplicationCommandAppend append_;
        std::shared_ptr<PublishFence> fence_;
        std::shared_ptr<ReplicationTransaction> transaction_;
      };

      AsyncMutex mutex_;
      ReplicationLogState state_ = ReplicationLogState::kDisabled;
      std::uint64_t log_epoch_ = 0;
      std::uint64_t next_lsn_ = 1;
      std::size_t max_blocks_ = 0;
      // One publisher owns the current complete event. Runtime shrinkage may
      // lower max_blocks_, but cannot revoke the space needed to finish that
      // event or trim its fragments while a payload read is suspended.
      std::size_t append_min_blocks_ = 0;
      std::deque<ReplicationLogBlock> blocks_;
      // Only the raw append API prepares a complete event ahead of time.
      // Accepted dataset writes allocate on demand and repay temporary soft
      // budget borrowing by physically releasing ACK-safe history blocks.
      std::deque<ReplicationLogBlock> spare_blocks_;
      std::size_t borrowed_blocks_ = 0;
      bool append_admitted_ = false;
      // The initial block is admitted when the history is enabled; later
      // growth happens only when an append consumes another block.
      std::optional<ReplicationLogBlock> standby_block_;
      std::uint64_t coverage_revocations_ = 0;
      // ACK updates and publication are worker-local. Pressure stops new
      // admission while accepted commands continue publishing every flow.
      bool capacity_backpressured_ = false;
      std::uint64_t capacity_waits_ = 0;
      AsyncNotification retention_advanced_;
      // The fixed staging charge covers both payloads and retained ring
      // capacity. The allocator must therefore neither admit nor account the
      // same backing allocation a second time.
      RingBuffer<PendingCommand, RetainedAllocator<PendingCommand>>
          publish_queue_{RetainedAllocator<PendingCommand>(
              RetainedAllocationDomain{.externally_admitted_ = true,
                                       .externally_accounted_ = true})};
      RetainedMemoryCharge publisher_staging_charge_;
      std::size_t publish_queue_bytes_ = 0;
      std::size_t publisher_admitted_bytes_ = 0;
      // Each outstanding publisher admission owns one future ring slot. This
      // prevents several suspended commands from relying on the same spare
      // capacity before any of them has enqueued its marker.
      std::size_t publisher_admitted_items_ = 0;
      bool publisher_running_ = false;
      AsyncNotification publisher_capacity_ready_;
      absl::flat_hash_map<std::uint64_t, std::uint64_t>
          retained_lsn_by_session_;

      // Backlog chunks are process-local and intentionally disappear on
      // restart together with the replication history id.
    };

    // The connection owner stores one already-merged Redis command stream.
    // Source workers retain their native in-memory logs only until this spool
    // has consumed each event. These blocks are never part of defrag/indexes.
    struct RedisExportDiskBacklog {
      struct Block {
        std::uint64_t id_ = 0;
        std::uint64_t allocation_epoch_ = 0;
        std::uint64_t first_lsn_ = 0;
        std::uint64_t last_lsn_ = 0;
        std::uint32_t committed_bytes_ = kBlockHeaderBytes;
        std::uint32_t frame_count_ = 0;
        bool sealed_ = false;
      };
      AsyncMutex mutex_;
      std::uint64_t session_id_ = 0;
      std::uint64_t start_lsn_ = 0;
      std::uint64_t end_lsn_ = 0;
      std::uint64_t next_stream_lsn_ = 1;
      std::uint64_t active_event_lsn_ = 0;
      std::uint32_t next_fragment_index_ = 0;
      std::size_t max_blocks_ = 0;
      std::vector<Block> blocks_;
      // Borrowed from the engine for this session. Capture and replay are
      // serialized under mutex_; only an unsealed block sets active_buffer_.
      std::byte* buffer_ = nullptr;
      std::byte* active_buffer_ = nullptr;
      bool capturing_ = false;
      std::optional<absl::Status> failure_;
    };

    struct FullSyncCapture {
      enum class Phase : std::uint8_t {
        kCapturing,
        kTailing,
      };

      enum class KeyPhase : std::uint8_t {
        kBaselineInflight,
        kTailing,
        // The key returned from an override to coverage without returning its
        // full-key map credit. A later replacement can reuse that credit.
        kTailingWithOverrideCredit,
      };

      enum class DbPhase : std::uint8_t {
        kUnstarted,
        kScanning,
        kTailing,
      };

      std::uint64_t baseline_version_ = 0;
      std::map<std::uint64_t, SnapshotRecord> overrides_;
      // Database-local maps allow allocation-free string_view probes on the
      // write path. A combined "db byte + key" temporary would itself allocate
      // before the full-sync credit decision it is meant to protect.
      std::array<absl::flat_hash_map<std::string, std::uint64_t>,
                 kLogicalDatabaseCount>
          latest_by_key_;
      std::size_t replacement_credit_bytes_ = 0;
      // Logical coverage credit converted into live allocator bytes by this
      // partition. It is restored only after all capture containers are
      // cleared, allowing the session to reuse one largest-partition budget.
      std::size_t memory_credit_bytes_ = 0;
      bool arena_credit_consumed_ = false;
      using KeyPhaseMap = ScanHashMap<
          KeyPhase, std::numeric_limits<std::uint32_t>::digits,
          ScanHashMapInlineEntryPolicy<KeyPhase, kInlineKeyMaxBytes>>;
      KeyPhaseMap key_phases_;
      struct PendingSnapshotKey {
        std::string key_;
        ValueType value_type_ = ValueType::kNone;
        std::size_t value_bytes_ = 0;
      };
      std::deque<PendingSnapshotKey> pending_snapshot_keys_;
      std::uint64_t pending_snapshot_cursor_ = 0;
      struct PinnedValue {
        ExtentManifest extents_;
        std::shared_ptr<FullSyncCollection> collection_;
        std::uint64_t value_bytes_ = 0;
        // Oversized compact Hash/Set values can span extents. Their wire
        // header replaces the local prefix without materializing the body.
        std::uint32_t hash_count_ = 0;
        std::uint8_t hash_header_bytes_ = 0;
      };
      // Native grouped-source map capacity survives individual source ACKs.
      // Return its admission only when the capture releases the table itself.
      RetainedMemoryCharge pinned_values_charge_;
      absl::flat_hash_map<std::uint64_t, PinnedValue> pinned_values_;
      std::uint64_t next_pinned_value_id_ = 1;
      std::array<DbPhase, kLogicalDatabaseCount> db_phases_{};
      Phase phase_ = Phase::kCapturing;
    };

    struct FullSyncSessionState {
      struct PendingCommand {
        std::uint64_t id_ = 0;
        std::size_t staging_bytes_ = 0;
        std::shared_ptr<const ReplicationCommandAppend> command_;
        std::optional<SnapshotRecord> record_;
      };
      struct QueuedRecord {
        std::uint64_t id_ = 0;
        // Latest effect that the item stands for. A deleted key has no other
        // source for the sequence of its tombstone.
        std::uint64_t mutation_sequence_ = 0;
      };
      using QueuedRecordMap = absl::flat_hash_map<std::string, QueuedRecord>;

      std::array<std::uint64_t, kLogicalDatabaseCount> db_epochs_{};
      std::size_t reserved_memory_bytes_ = 0;
      std::size_t available_memory_bytes_ = 0;
      RingBuffer<PendingCommand, RetainedAllocator<PendingCommand>>
          publish_queue_{RetainedAllocator<PendingCommand>(
              RetainedAllocationDomain{.externally_admitted_ = true,
                                       .externally_accounted_ = true})};
      // The after-image of each key that waits in the FIFO and has not been
      // read yet. The read returns the value of that moment, so a later effect
      // on the key needs no item of its own. Without this, a collection that is
      // written faster than it is sent would cross the wire once per write.
      std::array<QueuedRecordMap, kLogicalDatabaseCount> queued_records_;
      // One fixed owner-local budget covers this session's FIFO, its key
      // lookup, shared command references, and retained ring high-water
      // capacity.
      RetainedMemoryCharge publisher_staging_charge_;
      std::size_t publish_queue_bytes_ = 0;
      std::size_t publisher_admitted_bytes_ = 0;
      std::size_t publisher_admitted_items_ = 0;
      std::uint64_t next_publish_id_ = 1;
      // Exact keyed admissions that observed this (partition,DB) before scan
      // start. BeginPartitionDbReplication waits for them to finish before
      // changing UNSTARTED to SCANNING, so a write can neither be skipped nor
      // enqueue without having reserved queue credit.
      absl::flat_hash_map<std::uint32_t, std::uint32_t> unstarted_admissions_;
      AsyncNotification publisher_capacity_ready_;
      bool db_epoch_invalidated_ = false;
      // The queue is final. Later writes belong to the backlog alone.
      bool sealed_ = false;
      struct SealedRecord {
        RetainedMemoryCharge charge_;
        SnapshotRecord record_;
      };
      // The after-images of a sealed queue, in its order.
      std::deque<SealedRecord> sealed_records_;

      bool Capturing() const noexcept {
        return !db_epoch_invalidated_ && !sealed_;
      }
    };

    struct PartitionStore {
      struct RdbSnapshotValue {
        enum class Phase : std::uint8_t {
          kOldValue,
          kAbsent,
          kInflight,
          kDone,
        };

        RecordLocation location_{};
        ExtentManifest extents_;
        GroupedObject::Handle grouped_;
        struct BlockPin {
          std::uint64_t block_id_ = 0;
          std::uint64_t allocation_epoch_ = 0;
          bool extent_ = false;
        };
        struct BlockPins {
          RetainedMemoryCharge charge_;
          std::vector<BlockPin> blocks_;
        };
        // Captured while the grouped view is current, before any suspension.
        // Compact child entries omit allocation epochs; re-materializing an
        // old view after GC could accidentally pin a reused block incarnation.
        // The admitted list also makes release allocation-free at maxmemory.
        std::shared_ptr<const BlockPins> block_pins_;
        Phase phase_ = Phase::kAbsent;
        bool pins_held_ = false;
      };

      struct RdbSnapshotCapture {
        std::uint64_t session_id_ = 0;
        std::uint64_t cut_sequence_ = 0;
        std::uint64_t snapshot_time_ms_ = 0;
        ScanHashMap<RdbSnapshotValue> dirty_keys_;
        std::uint32_t capture_admissions_ = 0;
        bool accepting_ = true;
      };

      struct ReplicaSyncState {
        std::array<std::uint64_t, kLogicalDatabaseCount> source_db_epochs_{};
        std::array<std::uint64_t, kLogicalDatabaseCount> local_db_epochs_{};
        std::uint64_t session_id_ = 0;
        std::uint64_t replication_epoch_ = 0;
        std::optional<std::uint64_t> command_sequence_;
        bool tailing_ = false;
        // A malformed/failed collection stream cannot become a promotable
        // candidate even after its in-memory stage has been rolled back.
        bool stream_failed_ = false;
      };

      std::uint16_t id_ = 0;
      // Prepare binds the views once. Each DB array is created on demand and
      // keeps its address until worker teardown, including across FLUSHDB.
      PartitionIndexView<RecordIndex> indexes_;
      // Sparse second-level metadata: compact String and collection
      // keys never consult this table. Its population follows the top-level
      // index through detach/reset; handles alone do not pin physical data.
      PartitionIndexView<GroupedObjectIndex> grouped_objects_;
      // A grouped view belongs to one partition/DB population. The worker's
      // broader index_generations_ invalidates ordinary suspended IO, but a
      // reset of an unrelated partition must not invalidate retained views
      // in this one. Advance only alongside this population's index detach.
      std::array<std::uint64_t, kLogicalDatabaseCount> grouped_generations_{};
      // Conservative full-sync coverage ownership for each index. The owner
      // worker updates this only when an index identity is created or erased;
      // value and TTL replacements leave it unchanged. Keeping the aggregate
      // beside the indexes lets session admission inspect a bounded
      // number of counters instead of synchronously scanning every key.
      std::array<std::uint64_t, kLogicalDatabaseCount>
          fullsync_coverage_bytes_{};
      std::array<std::size_t, kLogicalDatabaseCount> live_key_count_{};
      std::array<std::size_t, kLogicalDatabaseCount> expiring_key_count_{};
      std::uint64_t mutation_sequence_ = 0;
      std::uint64_t replication_epoch_ = 1;
      // Highest epoch reserved for an in-place replica rebuild. It may be
      // ahead after an aborted full sync and is never reused.
      std::uint64_t replica_candidate_epoch_ = 1;
      // Owner-local subscribers keyed by replication session. Writes inspect
      // this map through one [[unlikely]] branch and synchronously coalesce
      // the latest committed record for each (db,key).
      absl::flat_hash_map<std::uint64_t, FullSyncCapture> fullsync_subscribers_;
      std::optional<RdbSnapshotCapture> rdb_snapshot_;
      std::optional<ReplicaValueStage> replica_value_stage_;
      // Small protocol state only. Full sync destructively rebuilds indexes_
      // in place; no second data root is retained in the first version.
      std::unique_ptr<ReplicaSyncState> replica_sync_;
    };

    struct ExpireCandidate {
      std::uint16_t partition_id_ = 0;
      std::uint8_t db_id_ = 0;
      Digest digest_{};
      std::uint64_t mutation_sequence_ = 0;
      std::uint64_t expire_at_ms_ = 0;
      std::string key_;
      // Revoking or replacing the grant invalidates this exact queued work;
      // a later grant cannot authorize a candidate admitted by its predecessor.
      std::shared_ptr<ExpirationAuthorityGrant> expiration_authority_;
    };

    Worker* worker_ = nullptr;
    // Hot-path physical append ordinal. Recovery seeds every worker above the
    // greatest durable LSN; workers then advance disjoint striped sequences
    // by worker_count, so allocation is local and needs no atomic operation.
    std::uint64_t next_lsn_ = 0;
    ZeroHeaderBuffer zero_header_;
    RegisteredBufferPool buffers_;
    // Owner-local producers outlive cancelled request frames, but are reclaimed
    // after backend quiescence and before their buffer pool is destroyed.
    std::unique_ptr<ReadFlightRegistry> read_flights_;
    // Kept outside the optional registry so failed metadata admission remains
    // observable. Creation is attempted once: after failure every eligible
    // attempt bypasses, so diagnostics can derive that total without another
    // hot-path counter or check. Retrying creation would need separate counts.
    std::uint64_t read_flight_eligible_attempts_ = 0;
    bool read_flights_attempted_ = false;
    bool read_flight_metadata_failed_ = false;
    // Startup prefetch may outlive its decoder on checkpoint fallback. A
    // delegated SPDK completion can run on another worker; drain this count
    // before reusing the borrowed maintenance buffers in the next phase.
    std::atomic<unsigned> checkpoint_reads_in_flight_{0};
    std::vector<FixedFile> files_;
    // Primary indexes and the UUID registry share one worker handle namespace.
    // Declaring the arena before partitions and detached populations makes it
    // outlive every map during reverse-order WorkerStore destruction.
    std::shared_ptr<ScanHashMapEntryArena> record_index_entry_arena_;
    struct DatabaseIndexes {
      std::vector<RecordIndex, RetainedAllocator<RecordIndex>> primary_;
      std::vector<GroupedObjectIndex, RetainedAllocator<GroupedObjectIndex>>
          grouped_;
      // Until the first quiescent intent boundary, all readers use the owner.
      // This includes intents registered before the arrays existed: enabling
      // stripes at allocation time would lose those transaction closures.
      std::size_t unpublished_intents_ = 0;
      bool reads_published_ = false;
    };
    std::array<DatabaseIndexes, kLogicalDatabaseCount> database_indexes_;
    std::array<RecordIndex*, kLogicalDatabaseCount> index_bases_{};
    std::array<GroupedObjectIndex*, kLogicalDatabaseCount> grouped_bases_{};
    std::array<std::atomic<RecordIndex*>, kLogicalDatabaseCount>
        published_indexes_{};
    std::vector<PartitionStore> partitions_;
    // Present only while a shutdown checkpoint is being restored. Keeping the
    // exact counts owner-local permits a post-load equality check without
    // cross-thread reads of ScanHashMap state.
    std::vector<std::array<std::uint64_t, kLogicalDatabaseCount>>
        checkpoint_index_capacities_;
    struct RdbCollectionReadState {
      RetainedMemoryCharge charge_;
      PartitionStore* partition_ = nullptr;
      PartitionStore::RdbSnapshotValue* saved_ = nullptr;
      std::string key_;
      HashGroupMap<std::uint64_t>::const_iterator hash_cursor_;
      std::uint64_t token_ = 0;
      std::uint64_t cursor_ = 0;
      std::uint64_t emitted_ = 0;
      std::uint8_t db_id_ = 0;
      bool reading_ = false;
      bool done_ = false;
    };
    struct RdbSnapshotSession {
      std::uint64_t id_ = 0;
      std::uint64_t snapshot_time_ms_ = 0;
      bool invalidated_ = false;
      bool ending_ = false;
      std::uint32_t readers_ = 0;
      std::unique_ptr<RdbCollectionReadState> collection_;
    };
    std::optional<RdbSnapshotSession> rdb_snapshot_;
    // Serializes replica apply/reset work on this worker across sessions. A
    // disconnected session may still be suspended in storage IO; a new full
    // sync must not reset a partition until that stale apply has completed.
    AsyncMutex replica_apply_mutex_;
    // Owner-local full-sync lifetimes. FLUSHDB marks every active lifetime
    // invalid synchronously with the local epoch detach, including sessions
    // whose current partition has not yet installed a capture map.
    absl::flat_hash_map<std::uint64_t, FullSyncSessionState> fullsync_sessions_;
    // Stable worker-lifetime notification used by admission waiters. Session
    // objects themselves may be erased on disconnect, so waiters must never
    // suspend on a notification owned by one session.
    AsyncNotification fullsync_publisher_capacity_ready_;
    std::uint64_t fullsync_publisher_capacity_waits_ = 0;
    // Stable global priorities order only pending admission. Intrusive nodes
    // belong to coordinators and survive rollback, so younger small commands
    // cannot repeatedly bypass an older oversized request.
    ReplicationPublisherWaiter* replication_publisher_waiters_head_ = nullptr;
    ReplicationPublisherWaiter* replication_publisher_waiters_tail_ = nullptr;
    AsyncNotification replication_publisher_admission_ready_;
    absl::flat_hash_map<std::uint64_t, StagedRecordBatch> staged_records_;
    // Transactions whose commit record failed. They stay pending, so that no
    // successor can take the end of their lease for durability.
    std::vector<std::shared_ptr<TransactionLease>> failed_tx_leases_;
    // Their replacements are durable, their transactions are still pending.
    std::vector<JoinedRetirements> joined_retirements_;
    bool joined_retirement_runner_ = false;
    RetiredRecordSpare retired_record_spare_;
    // External manifests are exceptional and relatively large. Keeping them
    // here, keyed by the index entry (and migrated on a TTL type change),
    // avoids a shared_ptr in every ordinary key while preserving O(1) FLUSHDB
    // detachment.
    absl::flat_hash_map<const RecordIndex::Entry*, ExtentManifest>
        external_manifests_;
    // Bumped every time FLUSHDB detaches this database's partition indexes.
    // Every index for one database is detached together and without suspending,
    // so one counter per database describes all of them.
    std::array<std::uint64_t, kLogicalDatabaseCount> index_generations_{};
    // Populations detached by FLUSHDB, still holding their entries. Draining
    // this is what actually frees them and settles the block accounting.
    std::deque<DetachedIndex> detached_indexes_;
    bool detached_reclaim_running_ = false;
    std::array<std::size_t, kLogicalDatabaseCount> live_key_count_{};
    std::shared_ptr<lavik::ReplicationHistory> replication_history_;
    ReplicationLogRuntime replication_log_;
    RedisExportDiskBacklog redis_export_disk_backlog_;
    std::optional<ActiveBlock> active_block_;
    // Allocated lazily: workers serving only short keys never acquire a key
    // stream buffer or populate these maps.
    std::optional<ActiveBlock> active_indirect_key_block_;
    AsyncMutex indirect_key_allocation_mutex_;
    // UUIDs are complete 16-byte binary keys under ComputeDigest, independent
    // of the original-key digest used by the candidate map below.
    ScanHashMap<IndirectKeyHandle> indirect_keys_;
    absl::flat_hash_map<Digest, std::vector<IndirectKeyId>, DigestHash>
        indirect_key_candidates_;
    // Destroy record pins before the weak directory they unregister from.
    LocalIndirectKeyIndex local_indirect_keys_;
    absl::flat_hash_map<
        std::pair<std::uint64_t, std::uint64_t>,
        absl::flat_hash_map<std::uint32_t, LocalIndirectKeyHandle>>
        indirect_key_references_;
    absl::flat_hash_map<std::pair<std::uint64_t, std::uint64_t>,
                        std::vector<std::pair<IndirectKeyId, std::uint32_t>>>
        indirect_key_records_;
    std::unique_ptr<std::deque<IndirectKeyId>> indirect_key_gc_queue_;
    bool indirect_key_cleaner_running_ = false;
    // The ordinary stream prefetches only an ID; its 8 MiB staging buffer is
    // still acquired at rollover. The pending bit covers the complete task,
    // including returning a stale reservation, so shutdown can wait for the
    // detached coroutine before worker state is destroyed.
    std::optional<ReservedBlock> standby_block_;
    std::optional<std::uint64_t> standby_prefetch_for_block_;
    bool standby_prefetch_pending_ = false;
    // A missing ordinary append stream has exactly one allocator. Followers
    // drop store_state_mutex_ before waiting here, then revalidate the stream
    // after taking both locks. This prevents one rollover from fanning out
    // into many physical allocations without serializing ordinary appends.
    AsyncMutex active_block_allocation_mutex_;
    // Allocations that waited for space and were refused, by purpose.
    std::array<std::uint64_t, kAllocationPurposes> refused_allocations_{};
    // One Tx append stream per worker. Transaction leases stay with the
    // receipts and block records, so sealing this stream never ends a writer.
    std::optional<ActiveBlock> active_tx_block_;
    AsyncMutex active_tx_block_allocation_mutex_;
    // Owner-local MPSC is unnecessary: commands and the drain coroutine both
    // run on this worker. Keeping receipts here replaces one detached
    // coroutine frame per transaction with one bounded-size batch runner.
    std::deque<PendingTxCommit> tx_commit_queue_;
    bool tx_commit_runner_ = false;
    AsyncNotification tx_commit_capacity_;
    RecoveryWorkerState recovery_;
    // Undo journals of in-flight multi-key writes on this shard, keyed by
    // txid; written and consumed under store_state_mutex.
    absl::flat_hash_map<std::uint64_t, TxUndoLog> tx_undo_;
    // Relocation fences owed per source block. A salvage pass that fails
    // midway has already moved records whose copies are not yet durable; the
    // debt survives the pass here, and CleanBlockLocked settles every owed
    // fence before the block's bitmap bit may be durably cleared. Same-worker
    // access only.
    absl::flat_hash_map<std::uint64_t, std::vector<RelocationDurabilityFence>>
        pending_relocation_fences_;
    struct TxBlockRuntime {
      std::uint64_t allocation_epoch_ = 0;
      std::uint64_t live_tagged_bytes_ = 0;
      std::uint32_t dependency_pins_ = 0;
      // A complete promotion scan can leave obsolete copies charged until
      // their successors' decisions retire them. Retain that proof
      // until this allocation's accounting/dependencies or a rollback change.
      // These are owner-local runtime hints, never durable state.
      std::uint64_t promotion_generation_ = 1;
      std::uint64_t scanned_promotion_generation_ = 0;
      std::uint64_t scanned_rewind_generation_ = 0;
      void NotePromotionProgress() noexcept {
        if (++promotion_generation_ == 0) ++promotion_generation_;
        scanned_promotion_generation_ = 0;
      }
      // Time of the last scan that could not read or decode this block; 0 if
      // none. Cleaning leaves the block alone for one cooldown after it.
      std::int64_t scan_failed_ms_ = 0;
      std::int64_t last_append_ms_ = 0;
      bool counted_backlog_ = false;
      std::uint32_t backlog_bytes_ = 0;
      // Weak leases identify only transactions that wrote this block. Keeping
      // a strong lease here would itself prevent a block from settling.
      TxBlockLeases txids_;
      // The commit record is written once by its coordinator. Its block owns
      // the decision and the append boundary needed for a durability wait.
      absl::flat_hash_map<std::uint64_t, std::uint32_t> commit_ends_;
    };
    // Sparse because only transaction blocks need record/dependency accounting
    // beyond the dense BlockState. Recovery rebuilds it from Tx records.
    absl::flat_hash_map<std::uint64_t, TxBlockRuntime> tx_blocks_;
    std::atomic<std::uint64_t> tx_backlog_bytes_{0};
    // Deferred manifests carried by retirement receipts are released after
    // source bitmap retirement. UUID dependencies use the separate maps above.
    absl::flat_hash_map<std::uint64_t, std::vector<ExtentManifest>>
        deferred_dependent_extent_reclaims_;
    // Index 0 is the "no staging buffer" sentinel. A deque keeps references
    // stable as the table grows, since heap fallback buffers are unbounded.
    std::deque<StagingSlot> staging_slots_{1};
    std::uint16_t free_staging_slot_ = 0;
    // Minimum over the staging slots, zero if all are clean.
    std::int64_t oldest_unflushed_ns_ = 0;
    // Serializes this store's index, active append block, staging state, and
    // block accounting. Release it across block allocation and long I/O;
    // callers that do so must revalidate any state observed before the wait.
    // Preserve AsyncMutex's owner-local unlock/guard contract while counting
    // only acquisitions that actually suspend, for every storage caller.
    class StoreStateMutex : public AsyncMutex {
     public:
      auto Lock() noexcept {
        return LatencyWaitAwaiter(AsyncMutex::Lock(),
                                  LatencyResource::kStoreLock);
      }
    };
    StoreStateMutex store_state_mutex_;
    // Owner-local completion hint. A wake never proves durability: waiters
    // recheck their block/epoch/byte boundary under store_state_mutex_.
    AsyncNotification durability_progress_;
    std::deque<std::uint64_t> flush_queue_;
    // Ordinary allocations in append order, including the current block.
    // Durable sealed prefixes leave on rollover. Keeping allocation epochs
    // here makes physical slot reuse harmless without growing BlockState.
    RingBuffer<ReservedBlock> record_flush_window_;
    // Seal may detach the staging slot before the device owner clears its bit.
    unsigned archive_collections_ = 0;
    std::deque<std::uint64_t> archive_pending_clears_;
    AsyncNotification archive_bit_cleared_;
    std::deque<std::uint64_t> defrag_queue_;
    // Only a scheduled worker contributes queued candidates to device totals.
    bool defrag_queue_counted_ = false;
#if LAVIK_FAULTS_ENABLED
    unsigned defrag_enqueue_failures_for_test_ = 0;
#endif
    // Counts the calls of NoteRevivedBlocksLocal.
    std::uint64_t block_revivals_ = 0;
    std::vector<std::size_t> home_devices_;
    std::vector<std::uint64_t> home_device_allocations_;
    unsigned flush_running_ = 0;
    // Each of these streams publishes in append order. Independent streams
    // share the worker's flush depth and can make progress concurrently.
    bool tx_flush_running_ = false;
    bool indirect_flush_running_ = false;
    // Sealed or yielded buffers whose flush can still satisfy a FIFO waiter.
    // A buffer deferred to a reader pin does not promise an immediate return.
    std::size_t returning_write_buffers_ = 0;
    bool write_failed_ = false;
    bool defrag_running_ = false;
    // Runtime record-block removal precedes the durable allocation bitmap.
    // A sweep cannot snapshot a complete recovery population in that window.
    std::size_t pending_record_block_retirements_ = 0;
    bool defrag_waiting_ = false;
    std::size_t defrag_waiting_device_ = 0;
    std::size_t active_defrag_device_ = 0;
    std::size_t expiry_partition_cursor_ = 0;
    std::uint8_t expiry_db_cursor_ = 0;
    std::uint64_t expiry_scan_cursor_ = 0;
    // Independent of TTL candidates: tombstone reaping can leave a shrinking
    // index with no expiring keys and no subsequent foreground requests.
    std::size_t index_maintenance_partition_cursor_ = 0;
    std::uint8_t index_maintenance_db_cursor_ = 0;
    // True for the whole of one expiration cycle, scan through last tombstone.
    // QuiesceExpiration waits on it, which covers every suspension inside the
    // cycle's deletes — including block-allocation waits that release
    // store_state_mutex mid-append.
    bool expiry_cycle_running_ = false;
    // Cache ownership, never validity. Each worker aliases the shared grant
    // through its own control block so queued candidates and mutation guards
    // do not contend on the published grant's reference count.
    std::shared_ptr<ExpirationAuthorityGrant> expiration_authority_cache_;
    std::uint64_t expiration_authority_version_ = 0;
    std::deque<ExpireCandidate> expired_candidates_;
  };

  absl::Status LockDataFiles();
  absl::Status Prepare(unsigned worker_count);

  Task<absl::Status> InitializeWorker(Worker& worker);
  // Non-suspending owner-local activation. Admission failure leaves both
  // arrays absent and retryable; physical allocation failure remains fatal.
  absl::Status EnsureDatabaseIndexes(WorkerStore& store, std::uint8_t db_id);
  static void PublishDatabaseReads(WorkerStore& store, std::uint8_t db_id);
  static void NotifyIndexReaders(void* context) noexcept;
  static void ChangeReadIntent(void* context, const tx::KeyRef& key,
                               bool close);
  static bool ReadIntentReady(void* context, const tx::KeyRef& key);
  void UnpinBlock(WorkerStore& store, BlockState& state,
                  std::uint64_t block_id);
  void UnpinRemoteBlock(BlockState& state, unsigned owner,
                        std::uint64_t block_id);
  void PrepareRemoteRead(RemoteReadAwaitable& result, bool allow_local);
  void FinalizeWorker(unsigned worker_id) noexcept;
  bool AbandonWorkerStateForProcessExit() noexcept;

  unsigned OwnerForKey(std::string_view key) const noexcept {
    return StorageShardForKey(key) % worker_count_;
  }

  Task<absl::StatusOr<DiskValue>> Get(
      std::uint8_t db_id, std::string_view key, ReadLatencyTrace* trace,
      std::optional<std::uint16_t> routed_partition_id);

  // Caller holds this worker's key lock for `digest` (shared) and runs on
  // OwnerForKey(key). `digest` must equal ComputeDigest(key).
  Task<absl::StatusOr<DiskValue>> GetLocked(
      std::uint8_t db_id, std::string_view key, const Digest& digest,
      ReadLatencyTrace* trace,
      std::optional<std::uint16_t> routed_partition_id = std::nullopt,
      std::uint64_t now_ms = 0);

  // Shared implementation for ordinary and transaction-owned reads. Keeping
  // conditional lock acquisition in this coroutine avoids a nested Task frame
  // on every standalone GET while preserving the pre-locked public contract.
  Task<absl::StatusOr<DiskValue>> GetWithLockState(
      std::uint8_t db_id, std::string_view key, Digest digest,
      ReadLatencyTrace* trace, std::optional<std::uint16_t> routed_partition_id,
      bool acquire_key_lock, bool optimistic_read = false,
      std::uint64_t now_ms = 0);

  Task<std::vector<BatchGetValue>> BatchGetLocked(
      std::uint8_t db_id, std::span<const BatchGetRequest> requests,
      std::uint64_t now_ms = 0, OnlineLatencyTrace* diagnostics = nullptr);

  Task<absl::StatusOr<std::uint64_t>> StringLength(
      std::uint8_t db_id, std::string_view key,
      OnlineLatencyTrace* diagnostics = nullptr);

  // Caller holds the key lock (shared); see GetLocked.
  Task<absl::StatusOr<std::uint64_t>> StringLengthLocked(
      std::uint8_t db_id, std::string_view key, const Digest& digest,
      std::uint64_t now_ms = 0, OnlineLatencyTrace* diagnostics = nullptr);

  Task<absl::StatusOr<SetResult>> Set(
      std::uint8_t db_id, std::string_view key, std::string_view value,
      SetOptions options, ReplicationCommandAppend* replication,
      SetLatencyTrace* trace, std::optional<std::uint16_t> routed_partition_id,
      const MutationPrecondition* mutation_precondition);

  // Caller holds the key lock (exclusive); takes store_state_mutex internally.
  Task<absl::StatusOr<SetResult>> SetLocked(
      std::uint8_t db_id, std::string_view key, const Digest& digest,
      std::string_view value, SetOptions options, TxShardWrites* tx = nullptr,
      ReplicationCommandAppend* replication = nullptr,
      SetLatencyTrace* trace = nullptr,
      std::optional<std::uint16_t> routed_partition_id = std::nullopt,
      const MutationPrecondition* mutation_precondition = nullptr);

  // Own the digest and optional key guard in the common SET frame. Ordinary
  // SET avoids a wrapper coroutine allocation; pre-locked callers retain
  // their existing guard and both paths take store state in the same order.
  Task<absl::StatusOr<SetResult>> SetWithLockState(
      std::uint8_t db_id, std::string_view key, Digest digest,
      std::string_view value, SetOptions options, TxShardWrites* tx,
      ReplicationCommandAppend* replication, SetLatencyTrace* trace,
      std::optional<std::uint16_t> routed_partition_id,
      const MutationPrecondition* mutation_precondition, bool acquire_key_lock);

  Task<absl::StatusOr<std::uint64_t>> ListPush(
      std::uint8_t db_id, std::string_view key,
      std::span<const std::string_view> values,
      ReplicationCommandAppend* replication,
      const MutationPrecondition* mutation_precondition);

  // Caller holds the key lock (exclusive); takes store_state_mutex internally.
  Task<absl::StatusOr<std::uint64_t>> ListPushLocked(
      std::uint8_t db_id, std::string_view key, const Digest& digest,
      std::span<const std::string_view> values, TxShardWrites* tx = nullptr,
      ReplicationCommandAppend* replication = nullptr,
      const MutationPrecondition* mutation_precondition = nullptr);

  Task<absl::StatusOr<ListResult>> ExecuteList(
      std::uint8_t db_id, std::string_view key, const ListOperation& operation,
      ReplicationCommandAppend* replication,
      const MutationPrecondition* mutation_precondition);

  Task<absl::StatusOr<std::optional<ListResult>>> TryConcurrentListSet(
      std::uint8_t db_id, std::string_view key, const Digest& digest,
      const ListOperation& operation, ReplicationCommandAppend* replication,
      const MutationPrecondition* mutation_precondition);

  Task<absl::StatusOr<ListResult>> ExecuteListLocked(
      std::uint8_t db_id, std::string_view key, const Digest& digest,
      const ListOperation& operation, TxShardWrites* tx = nullptr,
      ReplicationCommandAppend* replication = nullptr,
      const MutationPrecondition* mutation_precondition = nullptr);

  Task<absl::StatusOr<HashResult>> ExecuteHash(
      std::uint8_t db_id, std::string_view key, const HashOperation& operation,
      ReplicationCommandAppend* replication,
      const MutationPrecondition* mutation_precondition);
  Task<absl::StatusOr<SortedSetResult>> ExecuteSortedSet(
      std::uint8_t db_id, std::string_view key,
      const SortedSetOperation& operation,
      ReplicationCommandAppend* replication,
      const MutationPrecondition* mutation_precondition);
  Task<absl::StatusOr<SortedSetResult>> ExecuteSortedSetLocked(
      std::uint8_t db_id, std::string_view key, const Digest& digest,
      const SortedSetOperation& operation, TxShardWrites* tx = nullptr,
      ReplicationCommandAppend* replication = nullptr,
      const MutationPrecondition* mutation_precondition = nullptr);

  Task<absl::StatusOr<HashResult>> ExecuteHashLocked(
      std::uint8_t db_id, std::string_view key, const Digest& digest,
      const HashOperation& operation, TxShardWrites* tx = nullptr,
      ReplicationCommandAppend* replication = nullptr,
      const MutationPrecondition* mutation_precondition = nullptr);

  Task<absl::StatusOr<HashResult>> ExecuteSet(
      std::uint8_t db_id, std::string_view key, const HashOperation& operation,
      ReplicationCommandAppend* replication,
      const MutationPrecondition* mutation_precondition);

  Task<absl::StatusOr<HashResult>> ExecuteSetLocked(
      std::uint8_t db_id, std::string_view key, const Digest& digest,
      const HashOperation& operation, TxShardWrites* tx = nullptr,
      ReplicationCommandAppend* replication = nullptr,
      const MutationPrecondition* mutation_precondition = nullptr);

  // Private Stream plans retain every page/input charge until publication.
  // Charges precede the plan so its owned strings die before credit returns.
  struct PreparedStreamMutation {
    std::vector<MemoryReservation> reservations_;
    OrderedCollectionMutationPlan plan_;
    std::uint64_t expire_at_ms_ = 0;
  };
  // A prepared output suppresses publication; the caller releases store state
  // while preparing and revalidates its retained logical view after reacquiring
  // it, including successful no-ops. Key intent remains held throughout.
  Task<absl::Status> ExecuteGroupedStreamGroupLocked(
      WorkerStore& store, WorkerStore::PartitionStore& partition,
      std::uint8_t db_id, std::string_view key, const Digest& digest,
      GroupedObject::Handle object, const CompactValueCallback& callback,
      const StreamGroupAccess& access, bool read_only, TxShardWrites* tx,
      ReplicationCommandAppend* replication,
      const MutationPrecondition* mutation_precondition,
      PreparedStreamMutation* prepared = nullptr,
      OnlineLatencyTrace* diagnostics = nullptr);

  struct StreamPageAccess;
  Task<absl::Status> ExecuteGroupedStreamInspect(
      WorkerStore& store, WorkerStore::PartitionStore& partition,
      std::uint8_t db_id, std::string_view key, const Digest& digest,
      GroupedObject::Handle object, const CompactValueCallback& callback,
      const StreamInspectAccess& access,
      OnlineLatencyTrace* diagnostics = nullptr);
  Task<absl::Status> ExecuteGroupedStreamHeaderLocked(
      WorkerStore& store, WorkerStore::PartitionStore& partition,
      std::uint8_t db_id, std::string_view key, const Digest& digest,
      GroupedObject::Handle object, const CompactValueCallback& callback,
      TxShardWrites* tx, ReplicationCommandAppend* replication,
      const MutationPrecondition* mutation_precondition,
      PreparedStreamMutation* prepared = nullptr,
      OnlineLatencyTrace* diagnostics = nullptr);

  Task<absl::Status> ExecuteGroupedStreamTrimLocked(
      WorkerStore& store, WorkerStore::PartitionStore& partition,
      std::uint8_t db_id, std::string_view key, const Digest& digest,
      GroupedObject::Handle object, const CompactValueCallback& callback,
      TxShardWrites* tx, ReplicationCommandAppend* replication,
      const MutationPrecondition* mutation_precondition,
      PreparedStreamMutation* prepared = nullptr,
      OnlineLatencyTrace* diagnostics = nullptr);

  Task<absl::Status> ExecuteGroupedStreamDeleteLocked(
      WorkerStore& store, WorkerStore::PartitionStore& partition,
      std::uint8_t db_id, std::string_view key, const Digest& digest,
      GroupedObject::Handle object, const CompactValueCallback& callback,
      const StreamDeleteAccess& access, TxShardWrites* tx,
      ReplicationCommandAppend* replication,
      const MutationPrecondition* mutation_precondition,
      PreparedStreamMutation* prepared = nullptr,
      OnlineLatencyTrace* diagnostics = nullptr);

  Task<absl::Status> ExecuteGroupedStreamAckLocked(
      WorkerStore& store, WorkerStore::PartitionStore& partition,
      std::uint8_t db_id, std::string_view key, const Digest& digest,
      GroupedObject::Handle object, const CompactValueCallback& callback,
      const StreamAckAccess& access, TxShardWrites* tx,
      ReplicationCommandAppend* replication,
      const MutationPrecondition* mutation_precondition,
      PreparedStreamMutation* prepared = nullptr,
      OnlineLatencyTrace* diagnostics = nullptr);

  Task<absl::Status> ExecuteGroupedStreamRange(
      WorkerStore& store, WorkerStore::PartitionStore& partition,
      std::uint8_t db_id, std::string_view key, const Digest& digest,
      GroupedObject::Handle object, const CompactValueCallback& callback,
      const StreamRangeAccess& range,
      OnlineLatencyTrace* diagnostics = nullptr);

  Task<absl::Status> ExecuteGroupedStreamAppendLocked(
      WorkerStore& store, WorkerStore::PartitionStore& partition,
      std::uint8_t db_id, std::string_view key, const Digest& digest,
      GroupedObject::Handle object, const CompactValueCallback& callback,
      std::uint32_t node_max_entries, TxShardWrites* tx,
      ReplicationCommandAppend* replication,
      const MutationPrecondition* mutation_precondition,
      PreparedStreamMutation* prepared = nullptr,
      OnlineLatencyTrace* diagnostics = nullptr);

  Task<absl::Status> ExecuteCompact(
      std::uint8_t db_id, std::string_view key, ValueType value_type,
      bool read_only, const CompactValueCallback& callback,
      std::uint64_t now_ms, ReplicationCommandAppend* replication,
      const MutationPrecondition* mutation_precondition,
      CompactAccessOptions access = {});
  // Validate a tentative grouped decision before consulting its expiry/type.
  absl::Status ValidateGroupedRead(WorkerStore::PartitionStore& partition,
                                   std::uint8_t db_id, std::string_view key,
                                   const RecordIndex::Entry* entry);
  Task<absl::StatusOr<StringSegmentResult>> ExecuteStringSegmentLocked(
      std::uint8_t db_id, std::string_view key, const Digest& digest,
      const StringSegmentOperation& operation, TxShardWrites* tx,
      ReplicationCommandAppend* replication,
      const MutationPrecondition* mutation_precondition);
  // Full-image callbacks reuse unchanged segments when the size does not
  // shrink. Replacement/shrinking values receive a fresh incarnation.
  Task<absl::Status> WriteGroupedStringLocked(
      WorkerStore& store, WorkerStore::PartitionStore& partition,
      std::uint8_t db_id, std::string_view key, const Digest& digest,
      std::string_view value, std::uint64_t expire_at_ms, TxShardWrites* tx,
      ReplicationCommandAppend* replication,
      const MutationPrecondition* mutation_precondition,
      GroupedObject::Handle previous = nullptr, std::string_view before = {},
      OnlineLatencyTrace* diagnostics = nullptr);
  Task<absl::Status> ExecuteCompactLocked(
      std::uint8_t db_id, std::string_view key, const Digest& digest,
      ValueType value_type, bool read_only,
      const CompactValueCallback& callback, TxShardWrites* tx = nullptr,
      std::uint64_t now_ms = 0, ReplicationCommandAppend* replication = nullptr,
      bool prepare_unlocked = false,
      const MutationPrecondition* mutation_precondition = nullptr,
      CompactAccessOptions access = {});

  // Standalone adapters choose IS/IX only for grouped operations whose group
  // set is known. Externally locked EXEC/Lua and multi-key calls bypass this.
  Task<absl::StatusOr<HashResult>> ExecuteHashLike(
      std::uint8_t db_id, std::string_view key, const HashOperation& operation,
      ValueType value_type, ReplicationCommandAppend* replication,
      const MutationPrecondition* mutation_precondition);
  // nullopt means every group hold has been released before one S/X fallback.
  Task<absl::StatusOr<std::optional<HashResult>>> TryConcurrentHashLike(
      std::uint8_t db_id, std::string_view key, const Digest& digest,
      const HashOperation& operation, ValueType value_type,
      ReplicationCommandAppend* replication,
      const MutationPrecondition* mutation_precondition);
  // With retry_exclusive, the caller holds IS/IX and point/scan leaf holds;
  // sampling acquires its leaves internally. True certifies that no mutation
  // was staged and permits a whole-key retry after releasing group holds.
  Task<absl::StatusOr<HashResult>> ExecuteHashLikeLocked(
      std::uint8_t db_id, std::string_view key, const Digest& digest,
      const HashOperation& operation, ValueType value_type,
      TxShardWrites* tx = nullptr,
      ReplicationCommandAppend* replication = nullptr,
      const MutationPrecondition* mutation_precondition = nullptr,
      bool* retry_exclusive = nullptr);

  // Pure private-page planning; no store lock is needed. The after-image owns
  // selected groups for point operations or all groups for full-image callers.
  // Only changed_groups are rewritten. Null previous builds a fresh graph
  // with a private placeholder incarnation; no durable revision is assigned.
  absl::StatusOr<HashGroupMutationPlan> PrepareGroupedHashMutation(
      const GroupedObject::Handle& previous, HashValue after_image,
      std::span<const GroupedRecordId> changed_groups,
      std::uint64_t field_count);
  // Allocate separately from transaction/batch decisions after logical page
  // preparation. The same recovery-seeded counter supplies both namespaces,
  // but a revision never doubles as a commit decision. Prepared batches assign
  // it after their resource waits and publish without yielding; ordinary
  // multi-append/extent writers retain key X through the remaining waits.
  static std::uint64_t AllocateGroupedRevision() noexcept;
  // Caller retains store state and key X, or IX plus X on changed groups.
  // retry_exclusive requires a prepared topology-preserving bounded batch;
  // true rejects before staging so the adapter can release groups and take X.
  // Such batches merge with the latest root and assign revision after waits.
  Task<absl::Status> CommitGroupedHashMutationLocked(
      WorkerStore& store, WorkerStore::PartitionStore& partition,
      std::uint8_t db_id, std::string_view key, const Digest& digest,
      GroupedObject::Handle previous, HashValue after_image,
      std::vector<GroupedRecordId> changed_groups, std::uint64_t field_count,
      ValueType value_type, std::uint64_t expire_at_ms, TxShardWrites* tx,
      ReplicationCommandAppend* replication,
      const MutationPrecondition* mutation_precondition = nullptr,
      HashGroupMutationPlan* prepared = nullptr,
      bool* retry_exclusive = nullptr,
      OnlineLatencyTrace* diagnostics = nullptr);

  // The plan contains complete changed ordered pages, not an append-only
  // mutation log. Null previous creates/promotes a collection; the adapter
  // assigns its fresh incarnation/revision before staging any auxiliary.
  // Existing non-structural standalone ZSET plans use a bounded prepared batch;
  // supplied member plans can merge disjoint changes into the current root.
  // IX callers retain changed groups and routing neighbours through commit,
  // and retry_exclusive forbids the yielding whole-key writer fallback. A
  // true output certifies rejection before publication, allowing one X retry.
  struct SortedSetMemberMutation;
  Task<absl::Status> CommitGroupedOrderedMutationLocked(
      WorkerStore& store, WorkerStore::PartitionStore& partition,
      std::uint8_t db_id, std::string_view key, const Digest& digest,
      GroupedObject::Handle previous, OrderedCollectionMutationPlan plan,
      std::uint64_t expire_at_ms, TxShardWrites* tx,
      ReplicationCommandAppend* replication = nullptr,
      const MutationPrecondition* mutation_precondition = nullptr,
      SortedSetMemberMutation* prepared_members = nullptr,
      bool* retry_exclusive = nullptr,
      OnlineLatencyTrace* diagnostics = nullptr);
  struct SortedSetMemberMutation {
    MemoryReservation scratch_;
    MemoryReservation leaves_;
    HashGroupMutationPlan plan_;
  };
  struct SortedSetMemberChange {
    std::string_view member_;
    std::optional<double> before_;
    std::optional<double> after_;
  };
  // A bounded absent-member probe can splice its checked after-image while
  // the original read lease is live. The request member outlives preparation;
  // its score and identity must match the eventual typed delta before use.
  struct SortedSetMemberInsertion {
    MemoryReservation admission_;
    std::string_view member_;
    double score_;
    HashGroupSnapshot replacement_;
  };
  // A single-member writer may hand its checked lookup leaf to index
  // preparation. Ownership is command-local, and the original admission
  // follows its bounded checked bytes or decoded fallback until the prepared
  // after-image is released. The encoded form owns no physical read lease.
  struct SortedSetMemberProbe {
    MemoryReservation admission_;
    GroupedObject::Handle source_;
    HashGroupSnapshot snapshot_;
    std::optional<HashGroupPointProbe> encoded_;
    std::optional<SortedSetMemberInsertion> insertion_ = std::nullopt;
  };
  // Full-image writers derive changes from complete ordered before/after
  // pages. Typed writers may supply exact changes after checking old members
  // against both graphs and generating the ordered plan from those changes.
  // group_locked requires IX and X on every changed member leaf, plus
  // checked_changes; unchanged root publications are resolved per group.
  // Borrowed names must outlive this coroutine; the result owns all index
  // writes. Only touched prefix leaves are loaded and retained scratch is
  // admitted. A probe must belong to this exact immutable predecessor and
  // the only changed leaf. Unlocked callers yield after a bounded page budget.
  Task<absl::StatusOr<SortedSetMemberMutation>> PrepareSortedSetMembers(
      WorkerStore& store, WorkerStore::PartitionStore& partition,
      std::uint8_t db_id, std::string_view key, const Digest& digest,
      GroupedObject::Handle previous,
      const OrderedCollectionMutationPlan& ordered, bool unlocked = false,
      std::optional<std::span<const SortedSetMemberChange>> checked_changes =
          std::nullopt,
      SortedSetMemberProbe* probe = nullptr, bool group_locked = false);
  Task<absl::Status> UpdateGroupedExpirationLocked(
      WorkerStore& store, WorkerStore::PartitionStore& partition,
      std::uint8_t db_id, std::string_view key, const Digest& digest,
      GroupedObject::Handle previous, std::uint64_t expire_at_ms,
      TxShardWrites* tx, ReplicationCommandAppend* replication,
      const MutationPrecondition* mutation_precondition = nullptr,
      OnlineLatencyTrace* diagnostics = nullptr);
  // Publishes a new root revision over an already retained predecessor graph;
  // the caller separately cancels retirements for reused physical groups.
  Task<absl::Status> RestoreGroupedViewLocked(
      WorkerStore& store, WorkerStore::PartitionStore& partition,
      std::uint8_t db_id, std::string_view key, const Digest& digest,
      GroupedObject::Handle previous, TxShardWrites* compensation,
      TxUndoLog* replacement_undo);
  // Page ownership and admission travel together from preparation through
  // publication. Declare charges first so pages die before credit is returned.
  struct PreparedOrderedMutation {
    MemoryReservation pages_;
    MemoryReservation inputs_;
    OrderedCollectionMutationPlan plan_;
    std::optional<SortedSetMemberMutation> members_;
  };
  // With an output, only prepare private pages; the caller owns store-lock
  // release/reacquisition, validation and commit (including successful no-ops).
  Task<absl::StatusOr<ListResult>> ExecuteGroupedListLocked(
      WorkerStore& store, WorkerStore::PartitionStore& partition,
      std::uint8_t db_id, std::string_view key, const Digest& digest,
      const ListOperation& operation, GroupedObject::Handle previous,
      TxShardWrites* tx, ReplicationCommandAppend* replication,
      const MutationPrecondition* mutation_precondition = nullptr,
      PreparedOrderedMutation* prepared = nullptr);
  // Command-local checked ordered pages. Retain only pages containing requested
  // members (or a destination boundary), with admission beside owned payloads.
  // Pop selection passes this cache into deletion under the same key intent;
  // it is never stored in the resident object or reused by another command.
  struct SortedSetOrderedProbe {
    struct Page {
      MemoryReservation admission_;
      LoadedOrderedGroup page_;
    };
    GroupedObject::Handle source_;
    std::map<std::size_t, Page> pages_;
  };
  // group_locked requires IS plus S on every accessed member/ordered group;
  // previous is the common logical cut captured after acquiring those holds.
  // Its aggregate counts may outlive unrelated root publications.
  // locked_rank_score reuses a completed member lookup, including a miss,
  // while its member S hold remains owned. It must outlive the awaited task.
  Task<absl::StatusOr<SortedSetResult>> ExecuteGroupedSortedSetLocked(
      WorkerStore& store, WorkerStore::PartitionStore& partition,
      std::uint8_t db_id, std::string_view key, const Digest& digest,
      const SortedSetOperation& operation, GroupedObject::Handle previous,
      TxShardWrites* tx, ReplicationCommandAppend* replication,
      const MutationPrecondition* mutation_precondition = nullptr,
      PreparedOrderedMutation* prepared = nullptr,
      SortedSetOrderedProbe* ordered_probe = nullptr, bool group_locked = false,
      const std::optional<double>* locked_rank_score = nullptr);

  // Caller holds key IX and database admission. A disengaged result requests
  // one X retry after releasing all groups and IX; errors are never retried.
  // Only bounded, topology-preserving single-member writes publish here.
  Task<absl::StatusOr<std::optional<SortedSetResult>>>
  TryConcurrentSortedSetPoint(
      std::uint8_t db_id, std::string_view key, const Digest& digest,
      const SortedSetOperation& operation,
      ReplicationCommandAppend* replication,
      const MutationPrecondition* mutation_precondition);

  // Immutable predecessor and predicate for a select-then-delete operation.
  // Relevant ordered revisions must still match after mutation locks are held;
  // those predicate holds survive through publication to prevent phantoms.
  struct SortedSetSelectionGuard {
    GroupedObject::Handle source_;
    SortedSetOperation operation_;
  };
  // Caller owns IX. Select with temporary S groups, release them, then acquire
  // mutation/predicate groups in the global order. Stale selections use one X
  // fallback; they are never retried in a loop or published partially.
  Task<absl::StatusOr<std::optional<SortedSetResult>>>
  TryConcurrentSortedSetSelection(
      std::uint8_t db_id, std::string_view key, const Digest& digest,
      const SortedSetOperation& operation,
      ReplicationCommandAppend* replication,
      const MutationPrecondition* mutation_precondition);

  // Caller owns IX. Acquire all member X holds before routing ordered X/S
  // holds; prepare both graphs privately, then publish once. Structural plans
  // return nullopt only before any externally visible mutation.
  Task<absl::StatusOr<std::optional<SortedSetResult>>>
  TryConcurrentSortedSetBatch(
      std::uint8_t db_id, std::string_view key, const Digest& digest,
      const SortedSetOperation& operation,
      ReplicationCommandAppend* replication,
      const MutationPrecondition* mutation_precondition,
      const SortedSetSelectionGuard* selection = nullptr);

  /// Projects owned scores in request order, preserving duplicates and misses.
  /// The caller retains key S/X, or key IS and every requested member-group S
  /// when group_locked is true. Borrowed leaf bytes never escape a read lease.
  Task<absl::StatusOr<SortedSetResult>> ReadGroupedSortedSetScores(
      WorkerStore& store, WorkerStore::PartitionStore& partition,
      std::uint8_t db_id, std::string_view key, const Digest& digest,
      const SortedSetOperation& operation, GroupedObject::Handle object,
      bool group_locked = false);

  Task<absl::StatusOr<SortedSetResult>> ReadGroupedSortedSetSingleScore(
      WorkerStore& store, WorkerStore::PartitionStore& partition,
      std::uint8_t db_id, std::string_view key, const Digest& digest,
      const SortedSetOperation& operation, GroupedObject::Handle object,
      bool group_locked);
  Task<absl::StatusOr<SortedSetResult>> ReadGroupedSortedSetScoreBatch(
      WorkerStore& store, WorkerStore::PartitionStore& partition,
      std::uint8_t db_id, std::string_view key, const Digest& digest,
      const SortedSetOperation& operation, GroupedObject::Handle object,
      bool group_locked);

  /// Caller retains IS. Member-score reads take all leaf S holds before their
  /// common view and retain them through IO. Nullopt requests whole-key S after
  /// releasing IS. Every exit destroys group holds; error results are not
  /// retried.
  Task<absl::StatusOr<std::optional<SortedSetResult>>>
  TryConcurrentSortedSetRead(std::uint8_t db_id, std::string_view key,
                             const Digest& digest,
                             const SortedSetOperation& operation);

  // Caller owns IS. Acquire selected payload S holds in identity order, then
  // validate routing and capture the common directory before projecting it.
  Task<absl::StatusOr<std::optional<SortedSetResult>>>
  TryConcurrentSortedSetPageRead(WorkerStore& store,
                                 WorkerStore::PartitionStore& partition,
                                 std::uint8_t db_id, std::string_view key,
                                 const Digest& digest,
                                 const SortedSetOperation& operation,
                                 GroupedObject::Handle object);

  // Caller retains member S and the selected ordered-page S under key IS.
  // page_index addresses the common logical cut validated by the lock planner;
  // score (including absence) remains protected until this task completes.
  Task<absl::StatusOr<SortedSetResult>> ReadLockedSortedSetRank(
      WorkerStore& store, WorkerStore::PartitionStore& partition,
      std::uint8_t db_id, std::string_view key, const Digest& digest,
      const SortedSetOperation& operation, GroupedObject::Handle object,
      std::optional<double> score, std::size_t page_index);

  // Projects already sampled ranks. Draws and caller-owned S group holds
  // (when group_locked) must outlive the awaited task and its reply copies.
  Task<absl::StatusOr<SortedSetResult>> ReadGroupedSortedSetRandom(
      WorkerStore& store, WorkerStore::PartitionStore& partition,
      std::uint8_t db_id, std::string_view key, const Digest& digest,
      const SortedSetOperation& operation, GroupedObject::Handle object,
      std::span<const std::pair<std::uint64_t, std::size_t>> draws,
      SortedSetResult result, bool group_locked = false);

  // Requires the member directory's seed to match the public scan cursor
  // seed. Retains one checked member leaf and admitted owned output at a time.
  Task<absl::StatusOr<SortedSetResult>> ScanGroupedSortedSetMembers(
      WorkerStore& store, WorkerStore::PartitionStore& partition,
      std::uint8_t db_id, std::string_view key, const Digest& digest,
      const SortedSetOperation& operation, GroupedObject::Handle object,
      bool group_locked = false);

  Task<ExpirationInfo> GetExpiration(std::uint8_t db_id, std::string_view key);

  // Caller holds the key lock (shared); see GetLocked.
  Task<absl::StatusOr<ExpirationInfo>> ReadKeyMetadata(
      std::uint8_t db_id, std::string_view key,
      OnlineLatencyTrace* diagnostics = nullptr);
  Task<absl::StatusOr<ExpirationInfo>> ReadKeyMetadataLocked(
      std::uint8_t db_id, std::string_view key, const Digest& digest,
      std::uint64_t now_ms = 0, OnlineLatencyTrace* diagnostics = nullptr);
  // Multi-field reads retain only requested output and one encoded group at a
  // time; the request views and immutable directory outlive the awaited call.
  Task<absl::StatusOr<HashResult>> ReadGroupedHashFields(
      WorkerStore& store, WorkerStore::PartitionStore& partition,
      std::uint8_t db_id, std::string_view key, const Digest& digest,
      GroupedObject::Handle object, std::span<const std::string_view> fields,
      bool group_locked = false, OnlineLatencyTrace* diagnostics = nullptr);

  // Full read-only replies retain only projected output under bounded owner
  // windows. Pages release their leases before joins, which recheck the view.
  // kReadSnapshot and opt-in full replies use packed blocks/offsets; each page
  // owns only its selected field/value bytes beyond the physical lease.
  Task<absl::StatusOr<HashResult>> ReadGroupedHashResult(
      WorkerStore& store, WorkerStore::PartitionStore& partition,
      std::uint8_t db_id, std::string_view key, const Digest& digest,
      GroupedObject::Handle object, HashOperationKind kind,
      bool with_values = false, bool packed_output = false,
      OnlineLatencyTrace* diagnostics = nullptr);

  // Under IS/IX, retry_exclusive makes the adapter acquire selected leaves
  // itself with store state released. A changed rank view or structural pop
  // releases those holds before requesting one whole-key retry.
  Task<absl::StatusOr<HashResult>> ExecuteGroupedHashRandomLocked(
      WorkerStore& store, WorkerStore::PartitionStore& partition,
      std::uint8_t db_id, std::string_view key, const Digest& digest,
      const HashOperation& operation, GroupedObject::Handle object,
      ValueType value_type, TxShardWrites* tx,
      ReplicationCommandAppend* replication,
      const MutationPrecondition* mutation_precondition = nullptr,
      bool* retry_exclusive = nullptr);
  Task<ExpirationInfo> GetExpirationLocked(std::uint8_t db_id,
                                           std::string_view key,
                                           const Digest& digest,
                                           std::uint64_t now_ms = 0);

  Task<absl::StatusOr<RawValue>> ReadRawValueLocked(
      std::uint8_t db_id, std::string_view key, const Digest& digest,
      std::uint64_t now_ms = 0, OnlineLatencyTrace* diagnostics = nullptr);
  Task<absl::StatusOr<RawValue>> ReadRawValue(std::uint8_t db_id,
                                              std::string_view key);
  Task<absl::StatusOr<TransferValue>> ReadValueForTransferLocked(
      std::uint8_t db_id, std::string_view key, const Digest& digest,
      std::optional<StreamRangeAccess> stream_range = std::nullopt,
      std::uint64_t now_ms = 0, OnlineLatencyTrace* diagnostics = nullptr);
  Task<absl::Status> WriteValueForTransferLocked(
      std::uint8_t db_id, std::string_view key, const Digest& digest,
      const TransferValue& value, TxShardWrites* tx = nullptr,
      ReplicationCommandAppend* replication = nullptr,
      const MutationPrecondition* mutation_precondition = nullptr,
      std::uint64_t now_ms = 0);
  Task<absl::StatusOr<RestoreRawResult>> RestoreRawValue(
      std::uint8_t db_id, std::string_view key, const RawValue& value,
      bool replace, ReplicationCommandAppend* replication,
      const MutationPrecondition* mutation_precondition, std::uint64_t now_ms);
  Task<absl::StatusOr<RestoreRawResult>> RestoreCollectionValue(
      std::uint8_t db_id, std::string_view key, ValueType type,
      std::uint64_t expire_at_ms, bool replace,
      std::optional<std::uint64_t> expected_items, CollectionPageReader reader,
      ReplicationCommandAppend* replication,
      const MutationPrecondition* mutation_precondition, std::uint64_t now_ms);
  Task<absl::StatusOr<RestoreRawResult>> RestoreCollectionValueLocked(
      std::uint8_t db_id, std::string_view key, const Digest& digest,
      ValueType type, std::uint64_t expire_at_ms, bool replace,
      std::optional<std::uint64_t> expected_items, CollectionPageReader reader,
      TxShardWrites* tx, ReplicationCommandAppend* replication,
      const MutationPrecondition* mutation_precondition,
      std::uint64_t now_ms = 0);
  Task<absl::StatusOr<RestoreRawResult>> RestoreRawValueLocked(
      std::uint8_t db_id, std::string_view key, const Digest& digest,
      const RawValue& value, bool replace, TxShardWrites* tx,
      ReplicationCommandAppend* replication,
      const MutationPrecondition* mutation_precondition = nullptr,
      std::uint64_t now_ms = 0);

  Task<absl::Status> WriteRawValueLocked(
      std::uint8_t db_id, std::string_view key, const Digest& digest,
      const RawValue& value, TxShardWrites* tx = nullptr,
      ReplicationCommandAppend* replication = nullptr,
      const MutationPrecondition* mutation_precondition = nullptr);

  Task<absl::StatusOr<bool>> UpdateExpiration(
      std::uint8_t db_id, std::string_view key, std::uint64_t expire_at_ms,
      ExpirationCondition condition, ReplicationCommandAppend* replication,
      const MutationPrecondition* mutation_precondition, std::uint64_t now_ms,
      OnlineLatencyTrace* diagnostics);

  // Caller holds the key lock (exclusive); takes store_state_mutex internally.
  Task<absl::StatusOr<bool>> UpdateExpirationLocked(
      std::uint8_t db_id, std::string_view key, const Digest& digest,
      std::uint64_t expire_at_ms, ExpirationCondition condition,
      TxShardWrites* tx = nullptr,
      ReplicationCommandAppend* replication = nullptr,
      const MutationPrecondition* mutation_precondition = nullptr,
      std::uint64_t now_ms = 0, OnlineLatencyTrace* diagnostics = nullptr);

  Task<absl::StatusOr<bool>> Delete(
      std::uint8_t db_id, std::string_view key,
      ReplicationCommandAppend* replication,
      const MutationPrecondition* mutation_precondition,
      OnlineLatencyTrace* diagnostics = nullptr);

  // Caller holds the key lock (exclusive); takes store_state_mutex internally.
  Task<absl::StatusOr<bool>> DeleteLocked(
      std::uint8_t db_id, std::string_view key, const Digest& digest,
      TxShardWrites* tx = nullptr,
      ReplicationCommandAppend* replication = nullptr,
      const MutationPrecondition* mutation_precondition = nullptr,
      std::uint64_t now_ms = 0, OnlineLatencyTrace* diagnostics = nullptr);

  // Freezes the keyspace against expiration writes for stable-count scans
  // (KEYS): client writes are already excluded by the closed database gate;
  // this stops the active-expiry loop and drains any in-flight append by
  // bouncing off every worker's store-state mutex. Pauses nest — the database
  // gates are per-db, so KEYS on two databases can overlap — and every
  // successful QuiesceExpiration must be paired with exactly one
  // ResumeExpiration.
  Task<absl::Status> QuiesceExpiration();

  TombRaiderTotals TombRaiderStats() const noexcept {
    TombRaiderTotals totals;
    std::uint64_t before = 0;
    std::uint64_t after = 0;
    do {
      before = tomb_raider_config_.generation_.load(std::memory_order_acquire);
      if ((before & 1) != 0) {
        continue;
      }
      totals.interval_ms_ =
          tomb_raider_config_.interval_ms_.load(std::memory_order_relaxed);
      totals.block_sleep_ms_ =
          tomb_raider_config_.block_sleep_ms_.load(std::memory_order_relaxed);
      totals.daily_second_ =
          tomb_raider_config_.daily_second_.load(std::memory_order_relaxed);
      totals.mode_ = tomb_raider_config_.mode_.load(std::memory_order_relaxed);
      std::atomic_thread_fence(std::memory_order_acquire);
      after = tomb_raider_config_.generation_.load(std::memory_order_acquire);
    } while (before != after || (after & 1) != 0);
    totals.rounds_ = tomb_raider_rounds_.load(std::memory_order_relaxed);
    totals.memory_rounds_ =
        tomb_raider_memory_rounds_.load(std::memory_order_relaxed);
    totals.space_rounds_ =
        tomb_raider_space_rounds_.load(std::memory_order_relaxed);
    totals.reaped_ = tomb_raider_reaped_.load(std::memory_order_relaxed);
    totals.refreshed_ = tomb_raider_refreshed_.load(std::memory_order_relaxed);
    totals.enabled_ = totals.mode_ != TombRaiderMode::kOff;
    totals.running_ = tomb_raider_running_.load(std::memory_order_relaxed);
    totals.blocked_reason_ = TombRaiderBlockedReason();
    if (totals.blocked_reason_ == "none" && !totals.enabled_)
      totals.blocked_reason_ = "user_off";
    totals.eligible_ = totals.blocked_reason_ == "none";
    return totals;
  }

  Task<absl::Status> ConfigureTombRaider(TombRaiderConfigUpdate update);

  // Storage owns maintenance generations. Protocol callers report their FULL
  // lifecycle; they never carry a Tomb Raider admission token.
  struct PopulationChangeToken {
    std::uint64_t session_id_ = 0;
    std::uint64_t generation_ = 0;
  };
  Task<absl::Status> CompleteStorageStartup();
  Task<absl::StatusOr<PopulationChangeToken>> BeginPopulationChange(
      std::uint64_t session_id);
  Task<absl::Status> CompletePopulationChange(PopulationChangeToken token);
  Task<absl::Status> CancelPopulationChange(PopulationChangeToken token);

  DefragTotals DefragStats() const noexcept {
    return DefragTotals{
        .paused_ = defrag_config_.paused_.load(std::memory_order_acquire),
        .max_active_per_device_ = defrag_config_.max_active_per_device_.load(
            std::memory_order_acquire),
        .block_sleep_ms_ =
            defrag_config_.block_sleep_ms_.load(std::memory_order_acquire),
        .record_sleep_us_ =
            defrag_config_.record_sleep_us_.load(std::memory_order_acquire),
        .active_ = active_defrags_.load(std::memory_order_acquire),
        .pending_ = PendingDefrags(),
        .live_limit_permille_ =
            defrag_live_limit_.load(std::memory_order_acquire),
    };
  }

  Task<absl::Status> ConfigureDefrag(DefragConfigUpdate update);

  std::uint32_t ActiveExpirationConfigValue(
      ActiveExpirationConfigKey key) const noexcept;
  absl::Status ConfigureActiveExpiration(ActiveExpirationConfigKey key,
                                         std::uint64_t value);

  bool ShutdownCheckpointEnabled() const noexcept {
    return shutdown_checkpoint_enabled_.load(std::memory_order_acquire);
  }
  void ConfigureShutdownCheckpoint(bool enabled) noexcept {
    shutdown_checkpoint_enabled_.store(enabled, std::memory_order_release);
  }

  TxCleanerTotals TxCleanerStats() const noexcept {
    TxCleanerTotals totals{
        .rounds_ = tx_cleaner_rounds_.load(std::memory_order_acquire),
        .failures_ = tx_cleaner_failures_.load(std::memory_order_acquire),
        .retired_blocks_ =
            tx_cleaner_retired_blocks_.load(std::memory_order_acquire),
        .cooldown_ms_ = tx_cleaner_cooldown_ms_.load(std::memory_order_acquire),
        .running_ = tx_cleaner_running_.load(std::memory_order_acquire),
    };
    for (const auto& store : stores_) {
      const auto backlog =
          store->tx_backlog_bytes_.load(std::memory_order_acquire);
      totals.tx_backlog_bytes_total_ += backlog;
      totals.tx_backlog_bytes_max_ =
          std::max(totals.tx_backlog_bytes_max_, backlog);
    }
    return totals;
  }
  std::uint32_t TxCleanerCooldownMs() const noexcept {
    return tx_cleaner_cooldown_ms_.load(std::memory_order_acquire);
  }
  absl::Status ConfigureTxCleanerCooldown(std::uint64_t cooldown_ms);
  bool HasSealedTxBacklog() const noexcept;
  void InitializeTxWrites(std::uint64_t txid, std::span<TxShardWrites> writes,
                          MutationPrecondition mutation_precondition);

  Task<StorageDurabilityStats> DurabilityStats() const;

  // Startup durability checks keep an uninterrupted owner-local scan.
  // Observability scans yield between bounded batches on the owner.
  std::uint64_t LocalDirtyStagingBytes() const;
  Task<std::uint64_t> CollectLocalDirtyStagingBytes() const;
  void UpdateDurabilityPending(StorageDurabilityStats& stats) const;

  // Full metrics collect per-worker detail in the same owner visits. INFO
  // leaves these null, avoiding per-worker vector allocation.
  Task<StorageDiagnosticsSnapshot> CollectDiagnostics(
      std::vector<StorageReplicationLogMetrics>* replication_logs = nullptr,
      std::vector<StorageReadFlightMetrics>* read_flights = nullptr) const;

  Task<StorageMetricsSnapshot> CollectMetrics() const;

  void ResumeExpiration() noexcept {
    expiration_pause_count_.fetch_sub(1, std::memory_order_acq_rel);
  }

  void SetExpirationAuthority(bool authority) noexcept;

  absl::Status SetExpirationAuthorityUntil(
      std::chrono::nanoseconds deadline_since_boot) noexcept;
  // Binds a shared finite lease once. Ordinary control-worker renewal updates
  // captured expiration capabilities without submitting work to data workers.
  absl::Status SetExpirationAuthorityUntil(
      std::shared_ptr<LeaseDeadline> lease) noexcept;

  std::shared_ptr<ExpirationAuthorityGrant> CurrentExpirationAuthority(
      WorkerStore& store) const noexcept;

  static bool ExpirationAuthorityIsValid(
      const ExpirationAuthorityGrant* authority) noexcept;

  static absl::Status ValidateExpirationAuthority(const void* context);

  static bool IsExpirationAuthorityCancellation(
      const absl::Status& status) noexcept;

  std::uint32_t ExpirationPauseCount() const noexcept {
    return expiration_pause_count_.load(std::memory_order_acquire);
  }

  Task<bool> KeyLive(std::uint8_t db_id, std::string_view key,
                     const Digest& digest, std::uint64_t now_ms = 0);

  Task<absl::StatusOr<bool>> StringPin(std::uint8_t db_id, std::string_view key,
                                       PinAction action);
  Task<bool> Exists(std::uint8_t db_id, std::string_view key);

  // Caller holds the key lock (shared); see GetLocked.
  Task<bool> ExistsLocked(std::uint8_t db_id, std::string_view key,
                          const Digest& digest, std::uint64_t now_ms = 0);

  // Owned by one commit drain. Only decisions already appended by that drain
  // may bypass a predecessor wait, and only within the same physical prefix.
  struct DeferredCommitBatch {
    absl::flat_hash_map<std::uint64_t, RelocationDurabilityFence> decisions_;
    std::optional<RelocationDurabilityFence> append_prefix_;
    bool flush_required_ = false;
    // Data of the whole batch, one entry for each block that nobody has awaited
    // yet.
    std::vector<RelocationDurabilityFence> data_fences_;
  };

  // A non-null retryable_capacity opts the queue into retaining grouped
  // decisions on pre-append foreground exhaustion. It is set false for all
  // other outcomes; direct callers retain the default terminal policy.
  // deferred_batch requires deferred_decision. An aborted append with
  // flush_required_ set retains the decision and has written no bytes; the
  // drain must flush its appended prefix before retrying the same receipt.
  Task<absl::Status> CommitTxWrites(
      std::uint64_t txid, std::vector<TxShardWrites*> shards,
      RelocationDurabilityFence* deferred_decision = nullptr,
      bool* retryable_capacity = nullptr,
      DeferredCommitBatch* deferred_batch = nullptr,
      OnlineLatencyTrace* diagnostics = nullptr);

  static constexpr std::size_t kTxCommitQueueHighWatermark = 4096;
  // The end of each transaction block that values may not use. Most of it is
  // only for new commit records and holds those of a full commit queue. The
  // rest is for the direct-I/O page that each flush pads, for deletions and for
  // the commit records that the cleaner moves.
  static constexpr std::uint64_t kTxCommitRoomBytes = 512 * 1024;
  static constexpr std::uint64_t kTxCommitQueueRoomBytes =
      kTxCommitRoomBytes * 3 / 4;
  static_assert(kTxCommitQueueHighWatermark *
                    RecordHeaderBytes(0, /*key_indirect=*/false,
                                      /*has_txid=*/true) <=
                kTxCommitQueueRoomBytes);

  [[nodiscard]] bool EnqueueTxCommit(std::uint64_t txid,
                                     std::vector<TxShardWrites> writes,
                                     bool command_batch = false);
  Task<absl::Status> WaitForTxCommitCapacity(
      OnlineLatencyTrace* diagnostics = nullptr);
  Task<absl::Status> DrainTxCommitQueue(WorkerStore* store);
  // Commit queue of transactions with a pending predecessor, else this
  // worker's.
  unsigned TxCommitQueueFor(std::span<const TxShardWrites> writes) const;
  void PushTxCommit(WorkerStore& store, WorkerStore::PendingTxCommit pending);
  // Appends the commit record of `pending` to the open transaction block of
  // another worker. Returns false if none has room.
  Task<absl::StatusOr<bool>> CommitTxElsewhere(
      WorkerStore::PendingTxCommit& pending);
  static bool HasTxCommitRoom(const WorkerStore& store) noexcept;
  Task<absl::Status> ForwardTxCommit(unsigned target,
                                     WorkerStore::PendingTxCommit pending);
  // A predecessor that is neither durable nor selected, or zero.
  static std::uint64_t UnmetTxPredecessor(
      const WorkerStore::PendingTxCommit& pending,
      const absl::flat_hash_set<std::uint64_t>& selected);
  // Removes a batch in commit order. Receipts that must wait stay queued.
  std::vector<WorkerStore::PendingTxCommit> TakeReadyTxCommits(
      WorkerStore& store) const;

  void PublishCommittedFullSyncEffects(TxShardWrites* shard);

  std::uint64_t ActiveTxCommits() const noexcept;
  TxCommitBatchTotals TxCommitBatchStats() const;

  // Without `compensation`, the transaction never commits. Recovery then drops
  // its records, so the rollback only restores the index and needs no space.
  Task<absl::Status> RollbackTxLocal(std::uint64_t txid,
                                     TxShardWrites* compensation = nullptr,
                                     TxUndoLog* retained_prefix = nullptr,
                                     bool grouped_root_only = false);
  // Rolls back a transaction that never commits and frees its records.
  Task<absl::Status> AbortTxLocal(TxShardWrites& writes);
  // Frees the auxiliary records of failed commands in a transaction that never
  // commits. No index entry names them, so only `writes` can find them.
  Task<absl::Status> DiscardAbortedAuxiliaries(TxShardWrites& writes);

  Task<absl::Status> DiscardTxUndoLocal(std::uint64_t txid);

  unsigned worker_count() const noexcept { return worker_count_; }
  std::uint8_t database_count() const noexcept {
    return options_.database_count_;
  }

  std::size_t LocalSize(std::uint8_t db_id) const noexcept {
    assert(db_id < kLogicalDatabaseCount);
    return CurrentStore().live_key_count_[db_id];
  }

  Task<absl::StatusOr<std::optional<std::string>>> RandomKeyLocal(
      std::uint8_t db_id);

  // These helpers never suspend. Call with store state held, before borrowing
  // any index entry across a wait. Eligibility does not infer single-key
  // intent: the command adapter must opt in only where its lifetime contract is
  // known.
  bool CanPrepareCompactWriteUnlocked(
      const WorkerStore& store, const WorkerStore::PartitionStore& partition,
      const RecordIndex::Entry* entry, const RecordLocation& location,
      const TxShardWrites* tx) const noexcept {
    (void)store;
    return tx == nullptr && entry != nullptr && entry->key_complete() &&
           location.kind() == RecordKind::kValue && !location.grouped() &&
           !location.external() && !location.key_indirect() &&
           location.total_disk_bytes() < kCompactWorkspaceInputBytes &&
           !partition.replica_sync_ &&
           !replica_loading_.load(std::memory_order_acquire);
  }

  // The command adapter must retain exclusive key intent and database
  // admission even when no live record exists. Multi-key/transaction and
  // candidate writers keep their separate lifetime contracts.
  bool CanPrepareCollectionCreateUnlocked(
      const WorkerStore::PartitionStore& partition,
      const TxShardWrites* tx) const noexcept {
    return tx == nullptr && !partition.replica_sync_ &&
           !replica_loading_.load(std::memory_order_acquire);
  }

  // Validate logical absence at the original command time, not the current
  // clock. An expired value or tombstone may be relocated/removed by GC, so
  // physical absence is not the invariant. The caller re-resolves the key
  // under store state, including full-key verification for external keys,
  // and passes only that freshly verified entry (or nullptr).
  absl::Status ValidateCollectionCreateSnapshot(
      const WorkerStore& store, const WorkerStore::PartitionStore& partition,
      std::uint8_t db_id, const RecordIndex::Entry* current,
      std::uint64_t now_ms, const CompactWriteSnapshot& snapshot,
      const MutationPrecondition* precondition) const {
    if (!CanPrepareCollectionCreateUnlocked(partition, nullptr) ||
        store.index_generations_[db_id] != snapshot.index_generation_ ||
        EffectiveRecordDbEpoch(partition, db_id) != snapshot.db_epoch_ ||
        partition.replication_epoch_ != snapshot.replication_epoch_)
      return absl::AbortedError(
          "collection population changed during creation");
    if (store.write_failed_ ||
        epoch_metadata_failed_.load(std::memory_order_acquire))
      return absl::FailedPreconditionError(
          "storage writer stopped during creation");
    if (current != nullptr && current->value_.kind() == RecordKind::kValue &&
        !IsExpired(*current, now_ms))
      return absl::AbortedError("collection key appeared during creation");
    return precondition != nullptr ? precondition->Validate()
                                   : absl::OkStatus();
  }

  CompactWriteSnapshot CaptureCompactWriteSnapshot(
      const WorkerStore& store, const WorkerStore::PartitionStore& partition,
      std::uint8_t db_id) const noexcept {
    return {.index_generation_ = store.index_generations_[db_id],
            .db_epoch_ = EffectiveRecordDbEpoch(partition, db_id),
            .replication_epoch_ = partition.replication_epoch_};
  }

  // The caller retains key intent and database admission. Candidate ingestion
  // has its own population lifetime and stays on its existing writer path.
  bool CanPrepareGroupedWriteUnlocked(
      const WorkerStore::PartitionStore& partition) const noexcept {
    return !partition.replica_sync_ &&
           !replica_loading_.load(std::memory_order_acquire);
  }

  // Call after reacquiring store state, including for no-ops and last-element
  // deletion. Retained directories own metadata, not physical allocations:
  // permit GC relocation but never publish a plan into another logical view.
  absl::Status ValidateGroupedWriteSnapshot(
      const WorkerStore& store, const WorkerStore::PartitionStore& partition,
      std::uint8_t db_id, std::string_view key,
      const GroupedObject::Handle& previous,
      const CompactWriteSnapshot& snapshot,
      const MutationPrecondition* precondition) const {
    if (!CanPrepareGroupedWriteUnlocked(partition) ||
        store.index_generations_[db_id] != snapshot.index_generation_ ||
        EffectiveRecordDbEpoch(partition, db_id) != snapshot.db_epoch_ ||
        partition.replication_epoch_ != snapshot.replication_epoch_)
      return absl::AbortedError(
          "grouped population changed during preparation");
    if (store.write_failed_ ||
        epoch_metadata_failed_.load(std::memory_order_acquire))
      return absl::FailedPreconditionError(
          "storage writer stopped during preparation");
    const auto current =
        partition.grouped_objects_[db_id].CurrentForMutation(key);
    if (!previous || !current)
      return absl::AbortedError(
          "grouped source disappeared during preparation");
    const auto& a = previous->version();
    const auto& b = current->version();
    if (a.db_epoch_ != b.db_epoch_ ||
        a.replication_epoch_ != b.replication_epoch_ ||
        a.index_generation_ != b.index_generation_ ||
        partition.grouped_generations_[db_id] != a.index_generation_ ||
        a.root_.mutation_sequence_ != b.root_.mutation_sequence_ ||
        a.root_.logical_size_ != b.root_.logical_size_ ||
        a.root_.expire_at_ms_ != b.root_.expire_at_ms_ ||
        a.root_.value_type() != b.root_.value_type() ||
        !previous->SameLogicalRoot(*current))
      return absl::AbortedError(
          "grouped logical version changed during preparation");
    auto status = current->ReadStatus();
    if (status.ok() && precondition != nullptr)
      status = precondition->Validate();
    return status;
  }

  // Reacquire store state before validating, even for successful no-ops. This
  // is not a general-purpose DB-epoch CAS: command database admission must also
  // cover AppendLocked's later allocation waits. No callback is retried here,
  // since its reply/canonical replication effect may already have been built.
  absl::Status ValidateCompactWriteSnapshot(
      const WorkerStore& store, const WorkerStore::PartitionStore& partition,
      std::uint8_t db_id, std::string_view key, const Digest& digest,
      const RecordLocation& location,
      const CompactWriteSnapshot& snapshot) const {
    if (store.index_generations_[db_id] != snapshot.index_generation_ ||
        EffectiveRecordDbEpoch(partition, db_id) != snapshot.db_epoch_ ||
        partition.replication_epoch_ != snapshot.replication_epoch_ ||
        partition.replica_sync_ ||
        replica_loading_.load(std::memory_order_acquire))
      return absl::AbortedError(
          "compact collection population changed while preparing update");
    if (store.write_failed_ ||
        epoch_metadata_failed_.load(std::memory_order_acquire))
      return absl::FailedPreconditionError(
          "storage writer is stopped after an IO failure");
    const auto* current = (partition.indexes_.Get(db_id)
                               ? partition.indexes_[db_id].Find(digest, key)
                               : nullptr);
    if (current == nullptr || !current->key_complete() ||
        current->value_.kind() != RecordKind::kValue ||
        current->value_.value_type() != location.value_type() ||
        current->value_.grouped() ||
        current->value_.mutation_sequence() != location.mutation_sequence_ ||
        current->value_.logical_size() != location.logical_size_ ||
        ExpireAt(*current) != location.expire_at_ms_)
      return absl::AbortedError(
          "compact collection logical version changed while preparing update");
    // Ignore GC/cleaner changes to block coordinates, staging flags and tx
    // tags. AppendLocked resolves its current physical predecessor after
    // allocation waits. Preserve command-time expiry rather than checking the
    // clock again.
    return absl::OkStatus();
  }

  std::uint64_t DbEpoch(std::uint8_t db_id) const noexcept {
    assert(db_id < kLogicalDatabaseCount);
    return db_epochs_[db_id].load(std::memory_order_acquire);
  }

  // A native replica builds its candidate partition under locally mapped
  // database epochs before those epochs become the globally served ones.
  // Physical records and the grouped side view must name that same population.
  std::uint64_t EffectiveRecordDbEpoch(
      const WorkerStore::PartitionStore& partition,
      std::uint8_t db_id) const noexcept {
    assert(db_id < kLogicalDatabaseCount);
    if (replica_loading_.load(std::memory_order_acquire) &&
        partition.replica_sync_ != nullptr) {
      return partition.replica_sync_->local_db_epochs_[db_id];
    }
    return DbEpoch(db_id);
  }

  Task<absl::Status> FlushDbDetach(
      std::uint8_t db_id, MutationPrecondition mutation_precondition = {});
  Task<absl::Status> FlushAllDetach(
      MutationPrecondition mutation_precondition = {});

  Task<absl::Status> FlushDbReclaim(bool wait) {
    return ReclaimDetachedAllWorkers(wait);
  }

  Task<absl::StatusOr<PreparedFlushPublication>> PrepareFlushReplication(
      std::optional<std::uint8_t> db_id,
      const std::array<std::uint64_t, kLogicalDatabaseCount>& db_epochs);
  Task<absl::Status> PublishFlushReplication(
      PreparedFlushPublication publication);

  Task<absl::Status> ApplyReplicatedFlushDb(std::uint8_t db_id,
                                            std::uint64_t source_db_epoch);
  Task<absl::Status> ApplyReplicatedFlushAll(
      const std::array<std::uint64_t, kLogicalDatabaseCount>& source_epochs);

  // Persists the new epoch, then takes the database out of service on every
  // worker. Callers hold the database gate across this and can drop it as soon
  // as it returns: the keyspace is empty and durably so, and what remains is
  // reclamation that no reader can observe. Bounded by the partition count.
  //
  // The epoch has to reach the device before any index is detached. Crashing in
  // the other order leaves records on disk whose epoch still matches, and
  // recovery would resurrect the whole flushed database.
  Task<absl::Status> DetachDbEpoch(
      std::uint8_t db_id, std::uint64_t next,
      MutationPrecondition mutation_precondition = {});
  Task<absl::Status> DetachDbEpochs(
      const std::array<std::uint64_t, kLogicalDatabaseCount>& next,
      MutationPrecondition mutation_precondition = {});

  // Retires what DetachDbEpoch took out of service. Runs with the gate open and
  // ordinary traffic flowing. `wait` is the difference between FLUSHDB SYNC and
  // FLUSHDB ASYNC: either way a reclaimer runs, only the reply waits or not.
  Task<absl::Status> ReclaimDetachedAllWorkers(bool wait);

  Task<absl::Status> AdvanceDbEpoch(std::uint8_t db_id, std::uint64_t next);

  struct ScanPartitionState {
    struct ExternalCandidate {
      std::uintptr_t entry_address_ = 0;
      RecordLocation location_{};
      Digest digest_{};
      std::uint32_t key_bytes_ = 0;
      std::uint8_t retries_ = 0;
      std::size_t value_bytes_ = 0;
    };

    RecordIndex* index_ = nullptr;
    std::uint64_t now_ms_ = 0;
    std::size_t count_ = 0;
    std::size_t max_bytes_ = 0;
    std::size_t max_iterations_ = 0;
    std::size_t iterations_ = 0;
    std::size_t bytes_ = 0;
    ScanBatch result_;
    std::vector<ExternalCandidate> external_;
  };

  ScanPartitionAwaitable ScanPartition(std::uint16_t partition_id,
                                       std::uint8_t db_id, std::uint64_t cursor,
                                       std::size_t count, std::uint64_t now_ms,
                                       std::size_t max_bytes = SIZE_MAX);

  ScanPartitionState::ExternalCandidate ExternalScanCandidate(
      const RecordIndex::Entry& entry);
  bool ScanPartitionInline(ScanPartitionState* state);
  Task<absl::StatusOr<ScanBatch>> ResumeScanPartition(ScanPartitionState state);

  std::uint64_t FullSyncCoverageEntryBytes(
      std::size_t logical_key_bytes) const noexcept;
  // Recovers the average key size from the sum of these estimates. The index
  // of the database must have entries.
  std::size_t AverageKeyBytes(const WorkerStore::PartitionStore& partition,
                              std::uint8_t db_id) const noexcept;
  void AddFullSyncCoverageEntry(WorkerStore::PartitionStore& partition,
                                std::uint8_t db_id,
                                std::size_t logical_key_bytes) noexcept;
  void RemoveFullSyncCoverageEntry(WorkerStore::PartitionStore& partition,
                                   std::uint8_t db_id,
                                   std::size_t logical_key_bytes) noexcept;

  absl::Status BeginRdbSnapshot(std::uint64_t session_id,
                                std::uint64_t snapshot_time_ms);
  Task<absl::StatusOr<RdbSnapshotBatch>> ReadRdbSnapshotBatch(
      std::uint64_t session_id, RdbSnapshotCursor cursor, std::size_t count,
      std::size_t max_bytes, unsigned read_concurrency);
  Task<absl::Status> EndRdbSnapshot(std::uint64_t session_id);
  Task<absl::StatusOr<CollectionPage>> ReadRdbCollectionPage(
      std::uint64_t session_id, std::uint64_t token, std::uint64_t cursor);
  Task<absl::Status> FinishRdbCollection(std::uint64_t session_id,
                                         std::uint64_t token);

  absl::StatusOr<FullSyncSessionStart> BeginFullSyncSession(
      std::uint64_t session_id);
  bool FullSyncSessionValid(std::uint64_t session_id) const noexcept;
  void EndFullSyncSession(std::uint64_t session_id);
  void SealFullSyncSession(std::uint64_t session_id);
  Task<absl::Status> ReadSealedFullSyncRecords(std::uint64_t session_id,
                                               std::function<bool()> cancelled);
  Task<absl::StatusOr<std::uint64_t>> MeasureFullSyncValue(
      std::uint64_t session_id, std::uint16_t partition_id,
      std::uint64_t source_id);

  absl::StatusOr<PartitionReplicationStart> BeginPartitionReplication(
      std::uint64_t session_id, std::uint16_t partition_id,
      std::uint8_t db_count);

  absl::StatusOr<bool> TrySkipEmptyPartitionDbReplication(
      std::uint64_t session_id, std::uint16_t partition_id, std::uint8_t db_id);

  absl::Status BeginPartitionDbReplication(std::uint64_t session_id,
                                           std::uint16_t partition_id,
                                           std::uint8_t db_id);

  void EndPartitionReplication(std::uint64_t session_id,
                               std::uint16_t partition_id);

  Task<absl::StatusOr<PartitionSnapshotBatch>> SnapshotPartition(
      std::uint64_t session_id, std::uint16_t partition_id, std::uint8_t db_id,
      std::uint64_t cursor, std::size_t count, std::size_t read_concurrency,
      std::size_t max_bytes);

  Task<absl::StatusOr<PartitionFullSyncBatch>> ReadPartitionFullSyncOverrides(
      std::uint64_t session_id, std::uint16_t partition_id, std::size_t count,
      std::size_t max_bytes);

  Task<absl::StatusOr<SnapshotRecord>> MaterializeFullSyncPublishRecord(
      std::uint64_t session_id, std::uint16_t partition_id,
      const SnapshotRecord& requested);
  Task<absl::StatusOr<std::string>> ReadFullSyncValueChunk(
      std::uint64_t session_id, std::uint16_t partition_id,
      std::uint64_t source_id, std::uint64_t offset, std::size_t max_bytes);
  void ReleaseFullSyncValue(std::uint64_t session_id,
                            std::uint16_t partition_id,
                            std::uint64_t source_id);

  Task<absl::Status> EnableReplicationLog(std::uint64_t log_epoch,
                                          std::size_t capacity_bytes);
  void SetReplicationHistory(
      unsigned worker_id, std::shared_ptr<lavik::ReplicationHistory> history) {
    stores_.at(worker_id)->replication_history_ = std::move(history);
  }
  Task<absl::Status> SetReplicationLogCapacity(std::size_t capacity_bytes);
  Task<absl::Status> SetReplicationBacklogBackpressure(bool enabled);
  Task<absl::Status> SetReplicationPublishQueueCapacity(
      std::size_t capacity_bytes);
  Task<absl::StatusOr<std::uint64_t>> AppendReplicationLog(
      ReplicationLogAppend event, bool already_admitted = false);
  Task<absl::StatusOr<std::uint64_t>> FenceReplicationLog(
      std::function<bool()> cancelled,
      std::optional<std::uint64_t> sealed_session);
  Task<absl::StatusOr<ReplicationLogBatch>> ReadReplicationLog(
      ReplicationLogCursor next, std::size_t max_bytes, std::size_t max_frames);
  Task<absl::Status> StartRedisExportDiskBacklog(std::uint64_t session_id,
                                                 std::size_t capacity_bytes);
  Task<absl::Status> AppendRedisExportDiskBytes(std::uint64_t session_id,
                                                std::string_view bytes);
  Task<absl::StatusOr<std::uint64_t>> StopRedisExportDiskBacklog(
      std::uint64_t session_id);
  Task<absl::StatusOr<ReplicationLogBatch>> ReadRedisExportDiskBacklog(
      std::uint64_t session_id, ReplicationLogCursor next,
      std::size_t max_bytes, std::size_t max_frames);
  Task<absl::Status> ReleaseRedisExportDiskBacklog(std::uint64_t session_id);
  Task<absl::Status> AppendRedisExportDiskFrame(
      WorkerStore& store, const ReplicationFrameHeader& source,
      std::span<const std::byte> payload);
  Task<absl::Status> SealRedisExportDiskBlock(WorkerStore& store);
  absl::Status RetainReplicationLog(std::uint64_t session_id,
                                    std::uint64_t keep_from_lsn);
  void ReleaseReplicationLogRetention(std::uint64_t session_id);
  Task<absl::Status> TrimReplicationLog(std::uint64_t keep_from_lsn);
  Task<absl::Status> DisableReplicationLog();
  ReplicationLogInfo LocalReplicationLogInfo() const;
  bool ReplicationRetentionBlocksPublication(std::uint64_t session_id) const;
  bool ReplicationLogActive() const noexcept;
  Task<absl::StatusOr<ReplicationPublisherAdmission>>
  AcquireReplicationPublisherAdmission(
      std::size_t logical_bytes,
      std::optional<ReplicationPublisherTarget> target);
  absl::StatusOr<std::optional<ReplicationPublisherAdmission>>
  TryGrantReplicationPublisherAdmission(
      std::size_t logical_bytes,
      std::optional<ReplicationPublisherTarget> target);
  absl::StatusOr<std::optional<ReplicationPublisherAdmission>>
  TryAcquireReplicationPublisherAdmission(
      ReplicationPublisherWaiter& waiter, std::size_t logical_bytes,
      std::optional<ReplicationPublisherTarget> target);
  Task<absl::Status> WaitReplicationPublisherAdmission(
      ReplicationPublisherWaiter& waiter, std::size_t logical_bytes,
      std::optional<ReplicationPublisherTarget> target);
  void FinishReplicationPublisherAdmission(ReplicationPublisherWaiter& waiter);
  void ReleaseReplicationPublisherAdmission(
      const ReplicationPublisherAdmission& admission,
      std::size_t logical_bytes);
  bool TryEnqueueReplicationCommand(ReplicationCommandAppend command);
  Task<absl::Status> PublishEphemeralReplicationCommand(
      std::uint16_t partition_id, std::vector<std::string> args,
      MutationPrecondition mutation_precondition);
  absl::StatusOr<PreparedReplicationCommandPublication>
  PrepareAdmittedReplicationCommand(
      const ReplicationPublisherAdmission& admission, ReplicationEventKind kind,
      std::uint16_t partition_id, std::vector<std::string> args,
      std::optional<std::vector<std::string>> fullsync_projection,
      std::shared_ptr<const void> retained_owner = {});
  absl::Status PublishPreparedReplicationCommand(
      const ReplicationPublisherAdmission& admission,
      PreparedReplicationCommandPublication publication);
  absl::Status PublishLateAdmittedReplicationCommand(
      const ReplicationPublisherAdmission& admission, ReplicationEventKind kind,
      std::uint16_t partition_id, std::vector<std::string> args,
      std::optional<std::vector<std::string>> fullsync_projection,
      std::shared_ptr<const void> retained_owner = {});
  bool TryEnqueueReplicationTransaction(
      std::shared_ptr<ReplicationTransaction> transaction);

  void AcknowledgePartitionFullSyncOverrides(
      std::uint64_t session_id, std::uint16_t partition_id,
      std::span<const SnapshotRecord> records);

  void AcknowledgePartitionSnapshotRecords(
      std::uint64_t session_id, std::uint16_t partition_id,
      std::span<const SnapshotRecord> records);

  absl::Status CompletePartitionReplication(std::uint64_t session_id,
                                            std::uint16_t partition_id);

  absl::Status CompletePartitionDbReplication(std::uint64_t session_id,
                                              std::uint16_t partition_id,
                                              std::uint8_t db_id);

  absl::StatusOr<std::vector<FullSyncPublishItem>> PeekFullSyncPublishItems(
      std::uint64_t session_id, std::size_t max_items);

  absl::StatusOr<FullSyncPublishQueueInfo> GetFullSyncPublishQueueInfo(
      std::uint64_t session_id) const;

  void AcknowledgeFullSyncPublishItem(std::uint64_t session_id,
                                      std::uint64_t item_id);

  Task<absl::StatusOr<std::vector<ReplicaPartitionEpoch>>>
  ResetReplicaPartitions(std::uint64_t session_id,
                         std::span<const ReplicaPartitionReset> resets);
  Task<absl::Status> ResetPartitionsDetach(
      std::span<const std::uint16_t> partition_ids);
  Task<absl::Status> ResetPartitionsDetachLocal(
      std::span<const std::uint16_t> partition_ids);
  Task<absl::Status> HandoffReplicaPartition(std::uint64_t session_id,
                                             std::uint16_t partition_id,
                                             std::uint64_t replication_epoch);
  Task<absl::Status> BeginReplicaTailCommand(std::uint64_t session_id,
                                             std::uint16_t partition_id,
                                             std::uint64_t partition_sequence);
  Task<absl::Status> EndReplicaTailCommand(std::uint64_t session_id,
                                           std::uint16_t partition_id,
                                           std::uint64_t partition_sequence);
  Task<absl::StatusOr<bool>> ReplicaCommandNeedsApply(
      std::uint64_t session_id, std::uint16_t partition_id,
      std::uint64_t partition_sequence, std::uint8_t db_id,
      std::string_view key);

  Task<absl::Status> ApplyReplicaRecords(
      std::uint64_t session_id, std::uint16_t partition_id,
      std::uint64_t replication_epoch, std::span<const SnapshotRecord> records);
  // The outer apply mutex spans validation, page writes, and abort settlement.
  Task<absl::Status> ApplyReplicaRecordsLocked(
      std::uint64_t session_id, std::uint16_t partition_id,
      std::uint64_t replication_epoch, std::span<const SnapshotRecord> records);
  Task<absl::Status> BeginReplicaCollection(
      WorkerStore& store, WorkerStore::PartitionStore& partition,
      ReplicaValueStage& stage);
  Task<absl::Status> ConsumeReplicaCollection(
      WorkerStore& store, WorkerStore::PartitionStore& partition,
      ReplicaValueStage& stage, std::string_view input, bool finish);
  Task<absl::Status> WriteReplicaCollectionPage(
      WorkerStore& store, WorkerStore::PartitionStore& partition,
      ReplicaValueStage& stage, CollectionPage page);
  absl::Status SquashReplicaCollectionUndo(WorkerStore& store,
                                           ReplicaCollectionStage& state);
  Task<absl::Status> AbortReplicaValueStage(
      WorkerStore& store, WorkerStore::PartitionStore& partition);
  Task<absl::Status> PromoteReplicaRoot(std::uint64_t session_id);
  Task<absl::Status> AbortReplicaRoot(std::uint64_t session_id);
  void SetReplicaLoading(bool loading) noexcept {
    replica_loading_.store(loading, std::memory_order_release);
  }
  Task<absl::Status> DrainReplicaRootWritesLocal(WorkerStore& store);

  absl::Status FlushForShutdown();
  void BeginShutdown() noexcept {
    shutdown_started_.store(true, std::memory_order_release);
  }
  bool DurabilityFailed() const noexcept {
    return tx_commit_failed_.load(std::memory_order_acquire) ||
           RuntimeFailureLatched();
  }

  Task<absl::StatusOr<CatalogDurabilityToken>> CommitFunctionCatalog(
      std::string_view dump, MutationPrecondition mutation_precondition);
  absl::StatusOr<std::optional<RecoveredFunctionCatalog>>
  RecoverFunctionCatalog() const;
  Task<absl::Status> MakeDurable(const DurabilityFrontier& frontier,
                                 std::string_view opaque_accumulator);
  Task<absl::Status> CommitPromotionBase(PromotionBase base);
  absl::StatusOr<std::optional<PromotionBase>> RecoverPromotionBase() const;
  Task<absl::Status> CommitPopulationIdentity(std::string identity);
  Task<absl::StatusOr<std::optional<PopulationRecoveryRecord>>>
  ConsumePopulationRecovery();
  void StageCleanShutdownProof(std::string proof);
  Task<absl::Status> PublishCleanShutdownProof();
  absl::StatusOr<PopulationToken> RecoverPopulationToken() const;
  Task<absl::Status> BeginReplicaFullSync(std::uint64_t session_id);
  Task<absl::Status> FinalizeReplicaFullSync(std::uint64_t session_id);
  Task<absl::Status> CompleteReplicaFullSync(std::uint64_t session_id,
                                             PopulationToken population);
  bool ReplicaCatalogReady() const noexcept {
    assert(bycorf::ThisWorker().id_ == 0);
    return system_state_.catalog_ready_;
  }
  bool ReplicaRecoveryFenced() const noexcept {
    return replica_recovery_fenced_.load(std::memory_order_acquire) ||
           request_serving_fenced_until_restart_.load(
               std::memory_order_acquire);
  }
  void FenceRequestServingUntilRestart() noexcept {
    request_serving_fenced_until_restart_.store(true,
                                                std::memory_order_release);
    replica_recovery_fenced_.store(true, std::memory_order_release);
    replica_loading_.store(true, std::memory_order_release);
    // Publish the monitor notification last. Its acquire load then proves the
    // immediate request/replication fence was already visible before worker
    // zero begins the asynchronous NodeControl barrier.
    const bool already_failed =
        runtime_failure_latched_.exchange(true, std::memory_order_acq_rel);
    const auto& current = bycorf::ThisWorker();
    if (!already_failed && current.cross_core_ != nullptr) {
      // Failure can originate on a different data/control worker. Keep each
      // notification on its owner, just like the normal flush completion.
      // Offline callers have no queued durability waits; PeriodicFlush also
      // observes the latch for calls originating outside the runtime.
      for (unsigned owner = 0; owner < worker_count_; ++owner) {
        bycorf::PostNotification(
            current.cross_core_, owner,
            bycorf::RemoteNotification{
                .context_ = this,
                .value_ = owner,
                .run_fn_ =
                    [](void* context, std::uint64_t owner) noexcept {
                      auto& engine = *static_cast<Impl*>(context);
                      if (owner < engine.stores_.size() &&
                          engine.stores_[owner]) {
                        auto& store = *engine.stores_[owner];
                        if (store.worker_ != nullptr)
                          store.durability_progress_.NotifyAll(*store.worker_);
                      }
                    },
            });
      }
    }
    if (!already_failed) NotifyTxCleanerCapacityWaiters();
  }
  bool RuntimeFailureLatched() const noexcept {
    return runtime_failure_latched_.load(std::memory_order_acquire);
  }
  // Worker-local write_failed_ preserves existing shutdown/drain diagnostics;
  // the process-wide latch closes every request path and lets worker zero join
  // NodeControl cleanup. Both are irreversible for this process.
  void LatchRuntimeFailure(WorkerStore& store) noexcept {
    store.write_failed_ = true;
    store.buffers_.FailWriteWaiters();
    LatchRuntimeFailure();
  }
  void LatchRuntimeFailure() noexcept { FenceRequestServingUntilRestart(); }

 private:
  friend class ExpirationAuthorityTestPeer;
  friend class TombRaiderTestPeer;
  friend class LoadValueAwaitableTestPeer;
  friend class RemoteGetTestPeer;
  friend class TxCleanerPipelineTestPeer;
  friend class WriteBufferTestPeer;
  friend class RedisExportBufferTestPeer;
  friend class StorageEngine::RemoteReadAwaitable;

  friend class StorageEngine;
  struct DurableSystemState {
    std::uint64_t generation_ = 0;
    CatalogDurabilityToken catalog_token_{};
    std::uint64_t catalog_bytes_ = 0;
    ExtentManifest catalog_extents_;
    ExtentManifest manifest_extents_;
    std::optional<PromotionBase> promotion_base_;
    std::string population_identity_;
    std::string clean_shutdown_proof_;
    PopulationToken population_token_{};
    std::uint64_t full_sync_session_id_ = 0;
    bool catalog_ready_ = false;
  };

  absl::Status LoadSystemState(FixedBuffer read_buffer);
  Task<absl::Status> CommitSystemState(
      DurableSystemState next, std::string_view catalog_dump,
      bool replace_catalog, bool shutdown_metadata = false,
      MutationPrecondition mutation_precondition = {});
  Task<absl::Status> WriteSystemStateRootOnDeviceLocal(
      std::size_t device_index, const SystemStateRoot& root,
      std::uint8_t target_slot, bool& root_write_started,
      const MutationPrecondition& mutation_precondition);
  static absl::StatusOr<std::string> EncodePromotionBase(
      const PromotionBase& base);
  static absl::StatusOr<PromotionBase> DecodePromotionBase(
      std::string_view encoded);
  static absl::StatusOr<std::string> EncodeSystemStateManifest(
      const DurableSystemState& state);
  static absl::StatusOr<DurableSystemState> DecodeSystemStateManifest(
      std::string_view encoded);

  // Single waiter on the owner worker. Snapshot lanes must all finish before
  // their parent can discard the batch, even if a sibling read failed.
  struct SnapshotReadJoin {
    std::size_t pending_ = 0;
    std::coroutine_handle<> waiter_;
    absl::Status error_;

    void Complete(absl::Status status) {
      if (!status.ok() && error_.ok()) {
        error_ = std::move(status);
      }
      assert(pending_ != 0);
      if (--pending_ == 0 && waiter_) {
        const auto waiter = std::exchange(waiter_, {});
        bycorf::ThisWorker().self_->Enqueue(waiter);
      }
    }

    auto Join() {
      struct Awaiter {
        SnapshotReadJoin* join_;
        bool await_ready() const noexcept { return join_->pending_ == 0; }
        void await_suspend(std::coroutine_handle<> waiter) const noexcept {
          join_->waiter_ = waiter;
        }
        void await_resume() const noexcept {}
      };
      return Awaiter{this};
    }
  };
  Task<absl::Status> ReadSnapshotRecord(
      WorkerStore& store, WorkerStore::PartitionStore& partition,
      RecordIndex& index, std::uint8_t db_id, const std::string* key,
      std::uint64_t session_id, std::uint64_t baseline_version,
      std::optional<SnapshotRecord>* output, SnapshotReadJoin* join);
  // Reads what an item of the publish queue stands for at this moment.
  Task<absl::StatusOr<SnapshotRecord>> ReadQueuedFullSyncRecord(
      std::uint64_t session_id, const SnapshotRecord& requested);
  Task<absl::StatusOr<SnapshotRecord>> ReadFullSyncOverrideRecord(
      WorkerStore& store, WorkerStore::PartitionStore& partition,
      std::uint64_t session_id, const SnapshotRecord& requested);

  Task<absl::Status> EnsureReplicationLogActiveBlock(
      WorkerStore& store, std::uint64_t protected_lsn);
  absl::StatusOr<WorkerStore::ReplicationLogBlock> AllocateReplicationLogBlock(
      bool already_admitted = false);
  absl::Status EnsureReplicationLogPool(WorkerStore& store,
                                        std::size_t required_blocks);
  void TrimReplicationLogPool(WorkerStore& store);
  void ReclaimReplicationLogDebt(WorkerStore& store);
  Task<absl::Status> SealReplicationLogActiveBlock(WorkerStore& store);
  Task<absl::Status> ReclaimReplicationLogPrefix(WorkerStore& store,
                                                 std::uint64_t keep_from_lsn,
                                                 bool force_all = false);
  Task<absl::Status> DrainReplicationPublishQueue(WorkerStore* store);

  static StagingSlot* StagingFor(WorkerStore& store, const BlockState& state);

  // Valid record offsets advance monotonically within a block allocation.
  // A flush preserves buffered pages until the owner returns the slot, but
  // a rebound buffer only contains records appended since that handoff.
  static bool HasBufferedRecord(WorkerStore& store, const BlockState& state,
                                std::uint32_t offset) {
    if (!state.in_memory_) return false;
    const auto* slot = StagingFor(store, state);
    return slot && offset >= slot->buffer_begin_;
  }

  static std::uint16_t AcquireStagingSlot(WorkerStore& store);

  FixedBuffer StagingBufferFor(WorkerStore& store,
                               const BlockState& state) const;

  static void ReleaseStagingBuffer(WorkerStore& store, BlockState& state,
                                   std::uint64_t block_id);
  // Returns a durable buffer after draining pins, preserving active metadata.
  void ReleaseFlushedStagingBuffer(WorkerStore& store, BlockState& state,
                                   std::uint64_t block_id);

  ReadFlightRegistry* ReadFlights(WorkerStore& store);

  struct LoadedValue {
    ReadResultBuffer lease_;
    std::size_t value_offset_ = 0;
    std::size_t value_bytes_ = 0;
    // The physical record tag is needed by defrag when it republishes a
    // value. It is deliberately not stored in RecordLocation: the tag is cold
    // metadata and widening every index entry would penalize all keys for a
    // relocation-only read.
    std::uint64_t txid_ = 0;

    // Detach checked value bytes before an awaited write/lock can require
    // another read. A fixed arena cannot grow to break a hold-and-wait cycle.
    absl::Status MakeOwned(RegisteredBufferPool& pool);

    std::span<const std::byte> value() const noexcept {
      const auto buffer = lease_.bytes();
      if (value_offset_ > buffer.size() ||
          value_bytes_ > buffer.size() - value_offset_) {
        return {};
      }
      return buffer.subspan(value_offset_, value_bytes_);
    }
  };

  // The awaitable lives in the caller's frame. Ordinary local reads suspend
  // that caller directly, including through pool backpressure. Multi-step
  // logical reads and oversized-allocation fallback use a lazy helper Task.
  // Local mode returns stale-location errors to its caller, while logical mode
  // resolves same-mutation relocations before returning.
  class LoadValueAwaitable final : public ReadFlightWaiter,
                                   private bycorf::RemoteWork {
   public:
    using Result = absl::StatusOr<LoadedValue>;
    LoadValueAwaitable(Impl& engine, WorkerStore& store,
                       WorkerStore::PartitionStore& partition,
                       std::uint8_t db_id, std::string_view key,
                       const Digest& digest, RecordLocation location,
                       ExtentManifest extents,
                       GroupedObject::Handle grouped_snapshot, bool coalesce,
                       ReadLatencyTrace* trace);
    LoadValueAwaitable(Impl& engine, WorkerStore& store, std::uint8_t db_id,
                       std::string_view key, RecordLocation location,
                       std::uint64_t replication_epoch,
                       std::optional<std::uint64_t> expected_db_epoch,
                       bool coalesce, ReadLatencyTrace* trace);
    ~LoadValueAwaitable();

    bool await_ready() const noexcept {
      return (ready_ || flight_completed()) && !slow_.valid();
    }
    std::coroutine_handle<> await_suspend(std::coroutine_handle<> awaiting);
    Result await_resume();
    void Complete(bycorf::Worker& worker, int result, unsigned flags) override;

   private:
    friend class LoadValueAwaitableTestPeer;
    struct Payload {
      std::uint64_t txid_;
      std::uint32_t offset_;
      std::uint32_t bytes_;
      std::uint32_t checksum_;
      bool no_crc_;
    };

    void PrepareLocal();
    // Hashing needs only the physical hash fields. Visible construction lets
    // the compiler discard unused comparison fields on a hash-only probe.
    [[gnu::always_inline]] ReadFlightKey FlightKey() const {
      return {
          .engine = reinterpret_cast<std::uintptr_t>(&engine_),
          .block = location_.block_id(),
          .allocation_epoch = location_.allocation_epoch(),
          .mutation_sequence = location_.mutation_sequence_,
          .aligned_offset = aligned_offset_,
          .read_bytes = read_bytes_,
          .db_epoch = expected_db_epoch_ ? *expected_db_epoch_
                                         : engine_.DbEpoch(db_id_),
          .replication_epoch = replication_epoch_,
          .population_generation = population_generation_,
          .file = store_.files_[file_id_].index_,
          .record_offset = location_.record_offset(),
          .record_bytes = location_.total_disk_bytes(),
          .block_owner = static_cast<std::uint16_t>(location_.block_owner()),
          .db = db_id_};
    }
    void Joined();
    void ReceiveRead(bycorf::Worker& worker, ReadResultBuffer&& buffer,
                     int result, unsigned flags) override;
    void FinishCompletion(bycorf::Worker& worker, int result, unsigned flags);
    void FinishBufferWait();
    static void BufferReady(bycorf::RemoteWork* work);
    std::coroutine_handle<> SuspendRead(std::coroutine_handle<> awaiting);
    absl::StatusOr<Payload> ParseRecord(const std::byte* data) const;
    Result FinishRecord(const std::byte* data, Payload payload, bool staged);
    Task<Result> ReadInChunks();
    bool PopulationChanged() const;
    void Unpin();
    void Retry(absl::Status failure);

    Impl& engine_;
    WorkerStore& store_;
    WorkerStore::PartitionStore* partition_ = nullptr;
    std::string_view key_;
    Digest digest_{};
    RecordLocation location_;
    ReadLatencyTrace* trace_;
    std::uint64_t replication_epoch_;
    std::optional<std::uint64_t> expected_db_epoch_;
    std::uint64_t aligned_offset_ = 0;
    std::size_t file_id_ = 0;
    std::size_t record_headroom_ = 0;
    std::size_t read_bytes_ = 0;
    std::uint8_t db_id_;
    bool coalesce_;
    BlockState* pinned_ = nullptr;
    ReadFlightRegistry* flights_ = nullptr;
    std::size_t flight_hash_ = 0;
    std::uint64_t population_generation_ = 0;
    ReadResultBuffer completed_buffer_;
    std::optional<Payload> payload_;
    std::optional<Result> ready_;
    // Runtime shutdown drains I/O before destroying suspended frames. The
    // waiter retains its assigned slot until the scheduled continuation runs.
    ReadBufferLease lease_;
    std::optional<RegisteredBufferPool::AcquireReadAwaiter> buffer_wait_;
    Task<Result> slow_;
  };

  // One physical extent read, including buffer waiting and slice validation,
  // embedded in the caller. Routing adds a runtime task bridge only when the
  // block belongs to another worker. If an arena range is unavailable, a
  // lazy child streams smaller chunks without dropping its pin.
  class ReadExtentAwaitable final : public bycorf::OneShotIoAwaitable {
   public:
    ReadExtentAwaitable(Impl& engine, WorkerStore& store, ExtentRef ref,
                        std::uint32_t extent_index, std::size_t source_offset,
                        std::span<std::byte> destination, bool route = false,
                        ReadLatencyTrace* trace = nullptr);
    ~ReadExtentAwaitable();
    bool await_ready() const noexcept { return ready_.has_value(); }
    std::coroutine_handle<> await_suspend(std::coroutine_handle<> awaiting);
    absl::Status await_resume();

   private:
    friend class LoadValueAwaitableTestPeer;
    struct RemoteRead {
      Impl* engine_;
      unsigned owner_;
      ExtentRef ref_;
      std::uint32_t extent_index_;
      std::size_t source_offset_;
      std::span<std::byte> destination_;
      ReadLatencyTrace* trace_ = nullptr;
      Task<absl::Status> operator()();
    };
    void PrepareBuffer();
    std::coroutine_handle<> SuspendRead(std::coroutine_handle<> awaiting);
    bool SubmitRead(std::coroutine_handle<> awaiting);
    bool DecodeHeader(std::span<const std::byte, kBlockHeaderBytes> bytes,
                      BlockHeader& header) const;
    Task<absl::Status> ReadInChunks();

    Impl& engine_;
    WorkerStore& store_;
    ExtentRef ref_;
    std::uint32_t extent_index_;
    std::size_t source_offset_;
    std::span<std::byte> destination_;
    ReadLatencyTrace* trace_ = nullptr;
    std::uint64_t io_start_ns_ = 0;
    std::size_t read_bytes_ = 0;
    BlockState* pinned_ = nullptr;
    std::optional<absl::Status> ready_;
    ReadBufferLease lease_;
    std::optional<bycorf::SubmitTaskAwaiter<RemoteRead>> remote_;
    Task<absl::Status> chunked_;
  };

  // Owns the page lease while a grouped reader inspects its checked envelope.
  // Views into loaded_.value() must not outlive this object.
  struct LoadedHashGroupPayload {
    LoadedValue loaded_;
    std::uint64_t sequence_ = 0;
    std::uint32_t field_count_ = 0;
  };

  // Move-only page ownership keeps every member view valid across coroutine
  // moves. Entries are destroyed before their owning physical read lease.
  struct LoadedSortedSetPage {
    LoadedValue loaded_;
    std::vector<OrderedCollectionEntryView> entries_;
    // Only opt-in point/range callers use this borrowed index. Full scans and
    // mutation preparation retain their checked, materialized entry vectors.
    std::optional<IndexedOrderedReader> indexed_;
  };

  std::size_t DirectGetValueLimit() const noexcept;

  absl::StatusOr<DiskValue> EncodeDiskValue(LoadedValue loaded);

  // Validates the pinned remote record in the connection task after I/O.
  // Remote admission/fallback is separate from owner-local relocation retries.
  absl::StatusOr<CompactReadValue> DecodeRemoteValue(
      ReadResultBuffer lease, std::uint8_t db_id, std::string_view key,
      RecordLocation location, std::uint64_t replication_epoch,
      std::size_t record_headroom, std::uint64_t expected_db_epoch);

  void QueueExpiredCandidate(WorkerStore& store, std::uint16_t partition_id,
                             std::uint8_t db_id,
                             const RecordIndex::Entry& entry,
                             std::string_view known_key = {});

  WorkerStore& CurrentStore() { return *stores_[bycorf::ThisWorker().id_]; }

  const WorkerStore& CurrentStore() const {
    return *stores_[bycorf::ThisWorker().id_];
  }

  absl::StatusOr<std::uint64_t> AllocateLsn(WorkerStore& store) {
    const std::uint64_t stride = worker_count_;
    const std::uint64_t lsn = store.next_lsn_;
    if (lsn == 0) {
      return absl::Status(absl::StatusCode::kResourceExhausted,
                          "physical LSN space is exhausted");
    }
    store.next_lsn_ = lsn > std::numeric_limits<std::uint64_t>::max() - stride
                          ? 0
                          : lsn + stride;
    return lsn;
  }

  WorkerStore::PartitionStore& PartitionFor(WorkerStore& store,
                                            std::uint16_t partition_id) const {
    assert(partition_id < kLogicalStorageShards);
    assert(partition_id % worker_count_ == store.worker_->id());
    auto& partition = store.partitions_[partition_id / worker_count_];
    assert(partition.id_ == partition_id);
    return partition;
  }

  const WorkerStore::PartitionStore& PartitionFor(
      const WorkerStore& store, std::uint16_t partition_id) const {
    assert(partition_id < kLogicalStorageShards);
    assert(partition_id % worker_count_ == store.worker_->id());
    const auto& partition = store.partitions_[partition_id / worker_count_];
    assert(partition.id_ == partition_id);
    return partition;
  }

  WorkerStore::PartitionStore& PartitionForKey(WorkerStore& store,
                                               std::string_view key) const {
    return PartitionFor(store, RedisSlot(key));
  }

  const WorkerStore::PartitionStore& PartitionForKey(
      const WorkerStore& store, std::string_view key) const {
    return PartitionFor(store, RedisSlot(key));
  }

  // Absent means unallocated or owned by another worker. Ownership is settled
  // from the atomic first, so a foreign entry is never read past that field.
  BlockState* FindBlockState(WorkerStore& store,
                             std::uint64_t block_id) noexcept {
    BlockState& state = BlockStateAt(block_id);
    if (state.owner_.load(std::memory_order_acquire) != store.worker_->id()) {
      return nullptr;
    }
    return state.allocated_ ? &state : nullptr;
  }

  const BlockState* FindBlockState(const WorkerStore& store,
                                   std::uint64_t block_id) const noexcept {
    const BlockState& state = const_cast<Impl*>(this)->BlockStateAt(block_id);
    if (state.owner_.load(std::memory_order_acquire) != store.worker_->id()) {
      return nullptr;
    }
    return state.allocated_ ? &state : nullptr;
  }

  BlockState& CreateBlockState(WorkerStore& store, std::uint64_t block_id,
                               std::uint64_t allocation_epoch) {
    BlockState& state = BlockStateAt(block_id);
    state.Reset(static_cast<std::uint16_t>(store.worker_->id()),
                allocation_epoch);
    return state;
  }

  void DestroyBlockState(WorkerStore& store, std::uint64_t block_id) {
    auto& state = BlockStateAt(block_id);
    state.CloseRemotePins();
    assert(state.pin_count() == 0);
    store.tx_blocks_.erase(block_id);
    state.Reset(kUnownedBlock);
  }

  // Walks this worker's blocks. The array is shared, so ownership is filtered
  // from the atomic and no other worker's fields are touched.
  template <typename Fn>
  void ForEachOwnedBlock(WorkerStore& store, Fn&& fn) {
    const std::uint16_t me = static_cast<std::uint16_t>(store.worker_->id());
    for (std::size_t device_index = 0; device_index < devices_.size();
         ++device_index) {
      const StorageDevice& device = devices_[device_index];
      std::vector<BlockState>& states = device_block_states_[device_index];
      for (std::size_t slot = 0; slot < states.size(); ++slot) {
        BlockState& state = states[slot];
        if (state.owner_.load(std::memory_order_acquire) != me ||
            !state.allocated_) {
          continue;
        }
        fn(MakeBlockId(device.id_, static_cast<std::uint32_t>(
                                       slot + device.data_block_begin_)),
           state);
      }
    }
  }

  std::size_t DeviceIndexForBlock(std::uint64_t block_id) const noexcept;

  std::pair<std::uint32_t, std::uint64_t> FileOffset(
      std::uint64_t block_id) const noexcept {
    const StorageDevice& device = devices_[DeviceIndexForBlock(block_id)];
    assert(LocalBlockId(block_id) >= device.data_block_begin_);
    assert(LocalBlockId(block_id) < device.capacity_blocks_);
    return {device.file_index_, LocalBlockOffset(block_id)};
  }

  static bool BitmapBit(const DeviceAllocator& allocator,
                        std::uint32_t local_block) noexcept;

  static void SetBitmapBit(DeviceAllocator& allocator,
                           std::uint32_t local_block) noexcept;

  static void ClearBitmapBit(DeviceAllocator& allocator,
                             std::uint32_t local_block) noexcept;

  Task<absl::Status> PersistBitmapPages(std::size_t device_index,
                                        DeviceAllocator& allocator,
                                        std::vector<std::size_t> page_indexes,
                                        bool archive = false);

  Task<absl::Status> InvalidateActivatedBlockHeadersLocal(
      std::size_t device_index, std::span<const std::uint64_t> block_ids);

  void MaybeRefillDeviceInBackground(std::size_t device_index,
                                     DeviceAllocator& allocator);

  Task<absl::Status> RefillDeviceInBackground(std::size_t device_index);

  Task<absl::Status> RefillReadyBlocksLocal(std::size_t device_index,
                                            DeviceAllocator& allocator);

  // Minimum total free blocks after allocation, including blocks that have
  // not been activated yet. Compare with FreeBlocks on the allocator owner.
  std::size_t ReservedBlocks(std::size_t device_index,
                             AllocationPurpose purpose) const noexcept;
  // For the allocator's owner only.
  std::size_t FreeBlocks(std::size_t device_index) const noexcept;
  // Moving the live records out of a block takes up to one new block, and the
  // old one becomes free only at the end. Waits until the device has a block
  // for each such copy in progress and for this one, so that none of them stops
  // half-way with nothing left to free. ReservedBlocks keeps these blocks from
  // other writes. The caller decrements `active_relocations_` when its copy
  // ends.
  Task<absl::Status> AdmitRelocation(WorkerStore& store,
                                     std::size_t device_index,
                                     AllocationPurpose purpose);
  // Whether the device of `block_id` still has all of them.
  Task<bool> ReserveIsWhole(std::uint64_t block_id, AllocationPurpose purpose);

  Task<absl::StatusOr<ReservedBlock>> AllocateFromDeviceLocal(
      std::size_t device_index, AllocationPurpose purpose);

  Task<absl::StatusOr<ReservedBlock>> AllocateFromDevice(
      std::size_t device_index, AllocationPurpose purpose);

  // Remembers that a read of this block failed. Only errors of the device
  // count; cancellation, exhausted resources and invalid requests have status
  // codes of their own.
  void NoteReadError(std::uint64_t block_id,
                     const absl::Status& status) noexcept {
    if (!absl::IsUnknown(status)) return;
    device_allocators_[DeviceIndexForBlock(block_id)]
        ->read_failed_[LocalBlockId(block_id)]
        .store(true, std::memory_order_release);
  }
  void NoteReadErrno(std::uint64_t block_id, int error) noexcept {
    switch (error) {
      case EAGAIN:
      case EBUSY:
      case ECANCELED:
      case EINVAL:
      case EBADF:
      case ENOSPC:
      case EMFILE:
      case ENFILE:
      case ENOMEM:
      case ENOENT:
        return;
      default:
        device_allocators_[DeviceIndexForBlock(block_id)]
            ->read_failed_[LocalBlockId(block_id)]
            .store(true, std::memory_order_release);
    }
  }
  std::uint64_t QuarantinedBlocks() const noexcept {
    std::uint64_t total = 0;
    for (const auto& allocator : device_allocators_)
      total += allocator->quarantined_blocks_.load(std::memory_order_relaxed);
    return total;
  }
  // Whether a free block must stay out of the free pools.
  bool QuarantineLocal(std::size_t device_index, DeviceAllocator& allocator,
                       std::uint64_t block_id);
  Task<absl::Status> ReturnColdBlocksLocal(std::size_t device_index,
                                           std::vector<ReservedBlock> blocks);

  Task<absl::Status> ReturnColdBlocks(std::vector<ReservedBlock> blocks);
  Task<absl::Status> ReturnUnarchivedBlocks(std::vector<std::uint64_t> ids);
  Task<absl::Status> SetArchiveDirty(std::uint64_t id, bool dirty);
  Task<absl::Status> SetArchiveDirtyLocal(std::uint64_t id, bool dirty);
  Task<absl::Status> CollectArchiveBlock(WorkerStore& store,
                                         ReservedBlock block);

  // Device tasks are joined serially, so this commit state has one owner at
  // a time. A successful first check makes later device writes non-cancellable.
  struct EpochMutation {
    MutationPrecondition precondition_;
    bool started_ = false;

    absl::Status BeginWrite() {
      if (started_) return absl::OkStatus();
      absl::Status status = precondition_.Validate();
      if (status.ok()) started_ = true;
      return status;
    }
  };

  Task<absl::Status> PersistEpochValueOnDeviceLocal(std::size_t device_index,
                                                    std::size_t value_index,
                                                    std::uint64_t epoch,
                                                    EpochMutation& mutation);
  Task<absl::Status> PersistEpochValuesOnDeviceLocal(
      std::size_t device_index,
      std::span<const std::pair<std::size_t, std::uint64_t>> values,
      EpochMutation& mutation);
  Task<absl::Status> PersistEpochValue(
      std::size_t value_index, std::uint64_t epoch,
      MutationPrecondition mutation_precondition = {});
  Task<absl::Status> PersistEpochValues(
      std::span<const std::pair<std::size_t, std::uint64_t>> values,
      MutationPrecondition mutation_precondition = {});

  Task<absl::Status> PersistCheckpointRootOnDeviceLocal(
      std::size_t device_index, const CheckpointRoot& root);

  Task<absl::Status> PersistCheckpointRoot(const CheckpointRoot& root);

  // Takes the database out of service on this worker. Everything here is O(the
  // partition count). Close/drain remote readers asynchronously before the
  // non-suspending population replacement, under the caller's FLUSHDB gate.
  // Retiring the detached entries is left to ReclaimDetachedIndexes.
  Task<absl::Status> DetachDbLocal(WorkerStore& store, std::uint8_t db_id);

  // Retires entries detached by database flush or a replica population
  // transition: subtracts what they contributed to their blocks, then frees
  // them. Readers can no longer reach any of it, so asynchronous callers do
  // not need to wait for this work before observing the new keyspace.
  //
  // Each block is credited once for the whole population rather than once per
  // record, which is the same total by construction and turns a per-record
  // cross-core hop into a per-block one. A block cannot be recycled underneath
  // an outstanding subtraction: whatever is still owed keeps its live_bytes
  // above zero, so it cannot reach the empty-block path until this settles.
  Task<absl::Status> ReclaimDetachedIndexes(WorkerStore& store);

  void QueueDetachedIndex(WorkerStore& store, RecordIndex& index,
                          std::uint8_t db_id,
                          GroupedObjectIndex* grouped = nullptr);

  // At most one reclaimer runs per store, so background and synchronous callers
  // cannot split the detached-index FIFO between them. Whichever runs picks up
  // work queued after it started, so an arriving caller only has to make sure
  // one is alive.
  void EnsureDetachedReclaim(WorkerStore& store);

  Task<absl::Status> RunDetachedReclaim(WorkerStore* store);

  // Waits for everything detached so far to be retired. The keyspace is already
  // unreachable; synchronous flush and replica lifecycle callers use this to
  // ensure index memory and live-block accounting have settled before success.
  Task<absl::Status> AwaitDetachedReclaim(WorkerStore& store);

  void Fail(const absl::Status& status);

  // Block states live in one dense array per device, indexed by local block
  // id. Each array is sized once at startup and never resized, so entries
  // never move and a BlockState* stays valid across suspension points.
  struct BlockStateLookup {
    BlockState* states_ = nullptr;
    std::uint32_t local_begin_ = 0;
    std::uint32_t local_end_ = 0;
  };

  BlockState& BlockStateAt(std::uint64_t block_id) noexcept {
    const std::size_t device_index = DeviceIdForBlock(block_id);
    assert(device_index < block_state_lookup_.size());
    const BlockStateLookup& lookup = block_state_lookup_[device_index];
    const std::uint32_t local = LocalBlockId(block_id);
    assert(local >= lookup.local_begin_ && local < lookup.local_end_);
    return lookup.states_[local - lookup.local_begin_];
  }

  // Which worker owns a block, or kUnownedBlock if it is free. Along with the
  // immutable allocation epoch, this is safe for a key owner to read directly.
  std::uint16_t BlockOwner(std::uint64_t block_id) const noexcept {
    const std::size_t device_index = DeviceIdForBlock(block_id);
    const std::uint32_t local = LocalBlockId(block_id);
    if (device_index >= block_state_lookup_.size()) return kUnownedBlock;
    const BlockStateLookup& lookup = block_state_lookup_[device_index];
    if (local < lookup.local_begin_ || local >= lookup.local_end_) {
      return kUnownedBlock;
    }
    return lookup.states_[local - lookup.local_begin_].owner_.load(
        std::memory_order_acquire);
  }

  // Materialize the self-contained identity only while the entry is known to
  // be current. Publication charges its record to an allocated BlockState,
  // and retirement cannot reset that state until the index stops referencing
  // it. The returned value then owns the epoch snapshot and is safe to carry
  // across suspension even if a later relocation replaces the index entry.
  template <bool Primary>
  RecordLocation MaterializeIndexLocation(
      const BasicRecordIndexPrefix<Primary>& value,
      const RecordIndexExpiry* expiry = nullptr) const noexcept {
    return MaterializeIndexLocation(
        value, expiry, RecordIndexEntryPolicy::DecodeStored(value));
  }

  template <bool Primary>
  RecordLocation MaterializeIndexLocation(
      const BasicRecordIndexPrefix<Primary>& value,
      const RecordIndexExpiry* expiry,
      RecordIndexEntryPolicy::Decoded decoded) const noexcept {
    const BlockState& state =
        const_cast<Impl*>(this)->BlockStateAt(decoded.block_id_);
    RecordLocation location =
        MaterializePublishedIndexLocation(value, state, expiry, decoded);
    assert(location.block_owner() < worker_count_);
    return location;
  }

  RecordLocation MaterializeIndexLocation(
      const RecordIndex::Entry& entry) const noexcept {
    return MaterializeIndexLocation(entry.value_, entry.optional_extra());
  }

  std::uint16_t RecoveredBlockOwner(const BlockHeader& block,
                                    std::uint64_t block_id) const noexcept;

  // `allocated` marks blocks the scan bitmap said were in use — the only ones
  // that cost I/O. Free blocks are skipped without a read, so ETA and percent
  // are computed over allocated blocks; the capacity-wide sweep count only
  // detects completion.
  void ReportRecoveryProgress(std::uint64_t records, bool allocated);
  Task<absl::Status> ResolveRecoveryKeyIdentities(WorkerStore& store);
  Task<absl::Status> ScanAssignedBlocks(
      WorkerStore& store, std::vector<RecoveryBatch>* batches,
      std::vector<std::uint64_t>* zero_blocks, RecoveryPass pass,
      RecoveryVector<RecoveryGroupBlock>& group_blocks,
      RecoveryDecisions* prerequisite_decisions = nullptr,
      RecoveryGroupWindow window = {});
  Task<absl::Status> ApplyRecoveryBatches(WorkerStore& store,
                                          std::vector<RecoveryBatch>* batches);
  Task<absl::Status> ApplyRecoveryLiveReferenceBatches(
      WorkerStore& store,
      std::vector<std::vector<RecoveryLiveReference>>* batches);

  struct RecoveryLsnWindow;
  absl::Status ApplyRecovery(unsigned target, RecoveryBatch& batch,
                             std::size_t& next, RecoveryLsnWindow& window);
  // The returned bytes are borrowed until the scanner's next header read.
  Task<absl::StatusOr<std::span<const std::byte>>> ReadRecoveryHeaders(
      WorkerStore& scanner, std::uint64_t block_id, std::size_t start,
      std::size_t bytes);
  Task<absl::Status> ResolveRecoveryTxids(
      WorkerStore& scanner, std::span<RecoveryLiveReference> roots);
  absl::Status ApplyRecoveredGroup(WorkerStore& store,
                                   RecoveryRecord& recovered);

  absl::Status ApplyRecoveredRecord(WorkerStore& store,
                                    const RecoveryRecord& record,
                                    RecoveryLsnWindow& window);
  absl::Status ApplyRecoveredRecord(WorkerStore& store,
                                    WorkerStore::PartitionStore& partition,
                                    const RecoveryRecordView& record,
                                    RecoveryLsnWindow* window = nullptr);
  RecoveryExpiredTombstone ExpiredWinner(const RecordIndex::Entry& entry,
                                         std::uint8_t db_id,
                                         bool detached) const;
  Task<absl::Status> PinRecoveryExpiryKeys(
      WorkerStore& store, std::span<RecoveryExpiredTombstone> batch);
  // Returns false if there is no room for the tombstone of a key that cannot be
  // dropped without one here. That key and the rest of the batch then stay
  // indexed.
  Task<absl::StatusOr<bool>> RepairRecoveryExpirations(
      WorkerStore& store, std::span<RecoveryExpiredTombstone> batch,
      std::uint64_t recovery_now_ms);
  Task<absl::Status> RecoverGroupedObjects(
      WorkerStore& store, std::optional<std::uint64_t> expiration_now_ms,
      std::vector<RecoveryExpiredTombstone>& expired_tombstones);
  Task<absl::StatusOr<GroupedObject::Handle>> RecoverOrderedObject(
      WorkerStore& store, const OrderedCollectionRoot& root,
      GroupedObjectVersion version, RecoveryAuxiliaryRecords& records);
  // Validate only root-selected external groups. Obsolete value-only extents
  // can already be gone while their containing records block remains live.
  Task<absl::Status> ValidateRecoveredGroup(
      WorkerStore& store, const RecoveryAuxiliaryRecord& record);

  static ExtentManifest ExtentsFor(const WorkerStore& store,
                                   const RecordIndex::Entry* entry) {
    if (entry == nullptr || !entry->value_.external()) {
      return {};
    }
    const auto found = store.external_manifests_.find(entry);
    return found == store.external_manifests_.end() ? ExtentManifest{}
                                                    : found->second;
  }

  // The local pin must stay on the physical owner. Its shared UUID handle
  // may cross workers and remains valid after record relocation.
  absl::StatusOr<LocalIndirectKeyHandle> PinRecordKey(
      WorkerStore& store, const RecordLocation& location);
  Task<absl::StatusOr<std::string>> LoadOutOfIndexKey(
      WorkerStore& store, const RecordLocation& location,
      std::size_t key_bytes);
  Task<absl::StatusOr<std::string>> LoadExternalKeyForRecovery(
      WorkerStore& store, ExtentManifest extents, std::size_t key_bytes);
  Task<absl::Status> ReadRecoveryExtentInto(
      WorkerStore& store, ExtentRef ref, std::uint32_t extent_index,
      FixedBuffer scratch, std::span<std::byte> destination,
      OrderedGroupMetadataDecoder* ordered = nullptr);
  // Read a bounded prefix while validating every extent in the manifest. Used
  // for group envelopes so an indivisible large field does not become a large
  // recovery allocation merely to reconstruct resident routing metadata.
  // Optional ordered decoding observes all payload bytes during that same
  // pass, not just the returned prefix. Its caller-owned state outlives the
  // task.
  Task<absl::StatusOr<std::string>> LoadRecoveryPayloadPrefix(
      WorkerStore& store, ExtentManifest extents, std::size_t bytes,
      OrderedGroupMetadataDecoder* ordered = nullptr);

  Task<absl::StatusOr<RecordIndex::Entry*>> FindVerifiedEntry(
      WorkerStore& store, RecordIndex& index, const Digest& digest,
      std::string_view key, std::size_t max_attempts = 0);

  // Reuse a completed full-key check only for the same immutable physical
  // record. The caller must have verified this key at that location,
  // retain the location across this task, and fence population changes before
  // calling. Without a matching physical candidate, fall back to full key IO.
  Task<absl::StatusOr<RecordIndex::Entry*>> FindVerifiedEntry(
      WorkerStore& store, RecordIndex& index, const Digest& digest,
      std::string_view key, const RecordLocation& verified_location);

  // coalesce controls Flight admission only, not source mutability. Default
  // bypass keeps mutation preparation and maintenance off the registry path;
  // read entry points opt in where overlapping requests can reuse physical IO.
  // Routing and relocation retain this choice. Actual followers determine
  // whether the result owns an exclusive buffer or a shared read-only handle.
  LoadValueAwaitable LoadValue(WorkerStore& key_store,
                               WorkerStore::PartitionStore& partition,
                               std::uint8_t db_id, std::string_view key,
                               const Digest& digest, RecordLocation location,
                               ExtentManifest extents,
                               GroupedObject::Handle grouped_snapshot = nullptr,
                               bool coalesce = false,
                               ReadLatencyTrace* trace = nullptr);

  // Used only for multi-step reads or an aborted direct read. A supplied
  // failure enters relocation resolution without reading the stale bytes again.
  Task<absl::StatusOr<LoadedValue>> LoadValueSlow(
      WorkerStore& key_store, WorkerStore::PartitionStore& partition,
      std::uint8_t db_id, std::string_view key, Digest digest,
      RecordLocation location, ExtentManifest extents,
      std::optional<absl::Status> failure = std::nullopt, bool coalesce = false,
      ReadLatencyTrace* trace = nullptr);

  // The synchronous decoder must consume its checked payload before the
  // lease and optional owner permit are released, or move the owning lease
  // into its result. Snapshot decoders release pages before a window joins.
  template <typename Result, typename Decode>
  Task<absl::StatusOr<Result>> LoadHashGroup(
      WorkerStore& store, WorkerStore::PartitionStore& partition,
      std::uint8_t db_id, std::string_view key, const Digest& digest,
      GroupedObject::Handle object, GroupedRecordId id, bool pinned,
      Decode decode, GroupReadLimiter* limiter = nullptr,
      bool group_locked = false, OnlineLatencyTrace* diagnostics = nullptr);
  // Requires parent IS/IX plus this group's S/X hold. Refresh physical metadata
  // across GC without rejecting publications to unrelated groups. No pin is
  // implied: each physical read still owns its usual allocation lease.
  // On success, entry optionally borrows the checked record from the returned
  // handle so immediate admission/loading need not repeat its index lookup.
  absl::StatusOr<GroupedObject::Handle> RefreshLockedGroup(
      WorkerStore::PartitionStore& partition, std::uint8_t db_id,
      std::string_view key, const GroupedObject::Handle& source,
      GroupedRecordId id, const RecordIndexValue** entry = nullptr);
  // The optional snapshot view must already own physical pins. Ordinary
  // reads instead retry GC relocation against the same logical root version.
  Task<absl::StatusOr<LoadedHashGroupPayload>> LoadHashGroupPayload(
      WorkerStore& store, WorkerStore::PartitionStore& partition,
      std::uint8_t db_id, std::string_view key, const Digest& digest,
      GroupedObject::Handle object, GroupedRecordId id, bool pinned = false,
      bool group_locked = false, OnlineLatencyTrace* diagnostics = nullptr);
  // Requests address one member leaf and distinct reply positions. Decode
  // scalars into the caller's admitted output before releasing the leaf and
  // its owner permit; all borrowed storage must outlive every started task.
  Task<absl::StatusOr<std::size_t>> LoadSortedSetMemberScores(
      WorkerStore& store, WorkerStore::PartitionStore& partition,
      std::uint8_t db_id, std::string_view key, const Digest& digest,
      GroupedObject::Handle object, std::span<HashFieldLookup> requests,
      std::span<std::optional<double>> scores, GroupReadLimiter* limiter,
      bool group_locked, OnlineLatencyTrace* diagnostics);
  Task<absl::StatusOr<LoadedHashGroup>> LoadHashGroupSnapshot(
      WorkerStore& store, WorkerStore::PartitionStore& partition,
      std::uint8_t db_id, std::string_view key, const Digest& digest,
      GroupedObject::Handle object, GroupedRecordId id, bool pinned = false,
      GroupReadLimiter* limiter = nullptr, bool group_locked = false,
      OnlineLatencyTrace* diagnostics = nullptr);
  // Strict full materialization for mutation, import and legacy raw-value
  // consumers. Callers admit the decoded image; query replies instead consume
  // encoded pages through ReadGroupedHashResult or selected-entry helpers.
  Task<absl::StatusOr<HashValue>> LoadGroupedHashValue(
      WorkerStore& store, WorkerStore::PartitionStore& partition,
      std::uint8_t db_id, std::string_view key, const Digest& digest,
      GroupedObject::Handle object, bool pinned = false,
      OnlineLatencyTrace* diagnostics = nullptr);
  enum class GroupedValueEncoding : bool { kLogicalStream, kPhysicalStorage };
  // Logical consumers retain the streaming-compatible v1 image. Physical
  // demotion requests the current List/Sorted Set format directly, avoiding
  // an intermediate logical image and a second conversion allocation.
  Task<absl::StatusOr<LoadedValue>> LoadGroupedValue(
      WorkerStore& store, WorkerStore::PartitionStore& partition,
      std::uint8_t db_id, std::string_view key, const Digest& digest,
      RecordLocation location, GroupedObject::Handle snapshot,
      GroupedValueEncoding encoding, ReadLatencyTrace* trace = nullptr);

  // Reads an entire extent on its physical owner into caller-owned storage.
  // Local routing returns the physical awaitable without a wrapper task.
  ReadExtentAwaitable ReadExtentOnOwner(ExtentRef ref,
                                        std::uint32_t extent_index,
                                        std::byte* destination,
                                        ReadLatencyTrace* trace = nullptr);
  ReadExtentAwaitable ReadExtentSlice(WorkerStore& store, ExtentRef ref,
                                      std::uint32_t extent_index,
                                      std::size_t source_offset,
                                      std::span<std::byte> destination,
                                      ReadLatencyTrace* trace = nullptr);

  Task<absl::StatusOr<LoadedValue>> LoadExternalValueLocal(
      WorkerStore& store, const RecordLocation& location,
      ExtentManifest extents, bool grouped_payload = false,
      ReadLatencyTrace* trace = nullptr);

  LoadValueAwaitable LoadValueLocal(
      WorkerStore& store, std::uint8_t db_id, std::string_view key,
      RecordLocation location, std::uint64_t replication_epoch,
      std::optional<std::uint64_t> expected_db_epoch = std::nullopt,
      bool coalesce = false, ReadLatencyTrace* trace = nullptr);

  std::uint64_t ForegroundBlocksForDevice(
      std::size_t device_index) const noexcept {
    const std::uint64_t data_blocks = devices_[device_index].data_block_count_;
    const std::size_t reserve = DefragReserveForDevice(device_index);
    return data_blocks > reserve ? data_blocks - reserve : 0;
  }

  void ConfigureDefragReserves(unsigned worker_count) {
    defrag_reserve_blocks_.clear();
    const std::size_t open_blocks =
        (2 * std::size_t{worker_count} + devices_.size() - 1) / devices_.size();
    for (const StorageDevice& device : devices_) {
      // Deletions can use most of the reserve. A share of the capacity lets
      // them free enough of a large full device for defrag to find blocks worth
      // compacting. Each worker may also have to open two blocks of its own
      // when the device is full: one for transactions and one for relocated
      // records. This matters on small devices.
      const std::size_t blocks = device.data_block_count_;
      defrag_reserve_blocks_.push_back(
          std::max({kDefragReserveBlocksPerDevice, blocks / 128,
                    std::min(open_blocks, blocks / 4)}));
    }
  }

  absl::Status ConfigureWorkerDeviceAffinity();

  // Without `wait`, a device that has no block at the moment refuses at once.
  Task<absl::StatusOr<ReservedBlock>> AllocateBlock(
      WorkerStore& store, AllocationPurpose purpose,
      CompactFullerBlocks compact = CompactFullerBlocks::kAfterCleaner,
      bool wait = true);

  std::size_t DefragReserveForDevice(std::size_t device_index) const noexcept {
    assert(device_index < defrag_reserve_blocks_.size());
    return defrag_reserve_blocks_[device_index];
  }

  absl::Status MarkRecordDeadLocal(unsigned owner, const RetiredRecord& record);

  Task<absl::Status> MarkRecordDead(const RetiredRecord& record);

  // Own both receipt arrays until this durable snapshot has settled. Ordinary
  // receipts stay compact; only the record currently being consumed expands.
  Task<absl::Status> MarkRetiredRecordsDead(
      WorkerStore* store, std::vector<StagedRetiredRecord> staged_records,
      std::vector<RetiredRecord> publication_records);
  // Retires the records in `joined_retirements_` as their transactions commit.
  // One runs per worker while there are any.
  Task<absl::Status> SettleJoinedRetirements(WorkerStore* store);

  // Captures child physical epochs synchronously while old/replacement views
  // are current or protected by pending transaction retirement. The root's
  // existing receipt is separate; unchanged groups and reused extents never
  // enter this child-only batch. The admitted shared charge follows copies
  // through undo/transaction/flush receipts via retained_owner_.
  absl::StatusOr<std::vector<RetiredRecord>> CollectGroupedRetirements(
      const GroupedObject::Handle& previous,
      const GroupedObject::Handle& replacement,
      std::optional<std::span<const GroupedRecordId>> touched,
      MemoryAdmission admission);
  Task<absl::Status> ClearGroupedUndoSlots(WorkerStore& store,
                                           const TxUndoLog& undo);
  struct GroupedRetirementPins {
    GroupedRetirementPins(Impl* engine, WorkerStore* store)
        : engine_(engine), store_(store) {}
    ~GroupedRetirementPins();
    GroupedRetirementPins(const GroupedRetirementPins&) = delete;
    GroupedRetirementPins& operator=(const GroupedRetirementPins&) = delete;
    void Sort();
    bool Contains(const RetiredRecord& record) const;
    bool Take(const RetiredRecord& record);
    Impl* engine_;
    WorkerStore* store_;
    RetainedMemoryCharge charge_;
    std::vector<RetiredRecord> pins_;
    std::size_t sorted_count_ = 0;
  };
  Task<absl::Status> PrepinGroupedRetirementsLocked(
      WorkerStore& store, const GroupedObject::Handle& previous,
      std::optional<std::span<const GroupedRecordId>> touched,
      bool include_root, MemoryAdmission admission,
      std::unique_ptr<GroupedRetirementPins>* pins);
  Task<absl::Status> ReleaseGroupedRetirementPins(
      WorkerStore* store, std::vector<RetiredRecord> pins);

  static RetiredRecord RetiredRecordOf(const RecordLocation& location,
                                       ExtentManifest dependent_extents = {}) {
    return RetiredRecord{
        .block_id_ = location.block_id(),
        .allocation_epoch_ = location.allocation_epoch(),
        .total_disk_bytes_ = location.total_disk_bytes(),
        .block_owner_ = location.block_owner(),
        .record_offset_ = location.record_offset(),
        .tx_tagged_ = location.tx_tagged(),
        .dependency_pinned_ = false,
        .dependent_extents_ = std::move(dependent_extents),
        .immediate_extents_ = nullptr,
        .extra_dependent_extents_ = nullptr,
    };
  }

  static StagedRetiredRecord StagedRetiredRecordOf(
      const RecordLocation& location, ExtentManifest dependent_extents = {}) {
    return StagedRetiredRecord{
        .dependent_extents_ = std::move(dependent_extents),
        .block_id_ = location.block_id(),
        .allocation_epoch_ = location.allocation_epoch(),
        .total_disk_bytes_ = location.total_disk_bytes(),
        .block_owner_ = location.block_owner(),
        .record_offset_ = location.record_offset(),
        .tx_tagged_ = location.tx_tagged(),
        .present_ = true,
    };
  }

  void NoteTxRecordLocal(WorkerStore& store, std::uint64_t block_id,
                         std::uint64_t allocation_epoch, std::uint64_t txid,
                         std::uint32_t bytes, bool commit,
                         const std::shared_ptr<TransactionLease>& lease = {},
                         std::uint32_t record_end = 0,
                         std::uint64_t dependency_txid = 0,
                         std::uint32_t record_offset = 0);

  // The transaction that wrote this record, while a crash can still drop it.
  static std::pair<std::uint64_t, std::shared_ptr<TransactionLease>>
  PendingTxWriterLocal(const WorkerStore& store,
                       const RecordLocation& location);

  void DropTaggedRecordLocal(WorkerStore& store, std::uint64_t block_id,
                             std::uint64_t allocation_epoch,
                             std::uint32_t bytes) noexcept;

  bool PinTxDependencyLocal(WorkerStore& store,
                            const RecordLocation& location) noexcept;
  void UnpinTxDependencyLocal(WorkerStore& store, std::uint64_t block_id,
                              std::uint64_t allocation_epoch) noexcept;

  // force_crc is reserved for system-state/catalog metadata, whose integrity
  // policy is independent of the startup data-record setting.
  Task<absl::StatusOr<std::shared_ptr<const std::vector<ExtentRef>>>>
  WriteExtentValueLocked(
      WorkerStore& store, std::string_view first, std::string_view second = {},
      RecordPayloadCursor* cursor = nullptr, std::string_view fault_key = {},
      AllocationPurpose purpose = AllocationPurpose::kForeground,
      bool force_crc = false);

  struct GroupMutationWrite;
  // Keep tracing last and omit its argument entirely in non-tracing builds.
  Task<absl::Status> AppendLocked(
      WorkerStore& store, WorkerStore::PartitionStore& partition,
      std::uint8_t db_id, std::string_view key, const Digest& digest,
      std::string_view value, RecordKind kind, ValueType value_type,
      std::uint64_t expire_at_ms, TxShardWrites* tx = nullptr,
      std::uint64_t logical_size = std::numeric_limits<std::uint64_t>::max(),
      std::unique_ptr<std::vector<RetiredRecord>> commit_retirements = nullptr,
      std::uint64_t* committed_sequence = nullptr,
      ReplicationCommandAppend* replication = nullptr,
      bool capture_fullsync = true, TxUndoLog* replacement_undo = nullptr,
      const MutationPrecondition* mutation_precondition = nullptr,
      GroupMutationWrite* grouped = nullptr,
      const InlineRecordPayload* inline_payload = nullptr,
      SetLatencyTrace* trace = nullptr, bool expiration = false);

  Task<absl::Status> CaptureRdbSnapshotBeforeWriteLocked(
      WorkerStore& store, WorkerStore::PartitionStore& partition,
      std::uint8_t db_id, std::string_view key, const Digest& digest);
  // These run without suspension on the physical owner. Extents have no
  // staging slot and always use the ordinary block pin count.
  static bool TryPinSnapshotBlock(WorkerStore& store, BlockState& state);
  void UnpinSnapshotBlock(WorkerStore& store, BlockState& state,
                          std::uint64_t block_id);
  Task<absl::Status> PinRdbSnapshotValue(
      WorkerStore::PartitionStore::RdbSnapshotValue* value);
  // Capture compact child epochs before suspension while the view is current.
  // PinRdbSnapshotValue validates this admitted list; it never lazily creates
  // identities from a potentially stale retained metadata view.
  absl::Status PrepareGroupedSnapshotPins(
      WorkerStore::PartitionStore::RdbSnapshotValue* value);
  // A Stream range retains only pages its reader can reach; the root itself
  // is always pinned by the common helper.
  absl::Status PrepareOrderedRangeSnapshotPins(
      WorkerStore::PartitionStore::RdbSnapshotValue* value,
      std::size_t first_page, std::size_t end_page);
  Task<absl::Status> ReleaseRdbSnapshotValue(
      WorkerStore::PartitionStore::RdbSnapshotValue* value);
  struct RdbBatchBudget;
  Task<absl::StatusOr<std::optional<storage::RdbSnapshotValue>>>
  MaterializeRdbSnapshotKey(WorkerStore& store,
                            WorkerStore::PartitionStore& partition,
                            std::uint64_t session_id, std::uint8_t db_id,
                            std::string key, RdbBatchBudget* budget);

  // Whether a full sync still takes the writes to this partition. A session
  // whose queue is final keeps its subscribers only for the values they pin.
  static bool CapturesFullSync(
      const WorkerStore& store,
      const WorkerStore::PartitionStore& partition) noexcept;
  void FullSyncOnCommit(
      WorkerStore& store, WorkerStore::PartitionStore& partition,
      const SnapshotRecord& record, const Digest& digest,
      std::shared_ptr<const ReplicationCommandAppend> command = nullptr);
  void FullSyncCaptureOnCommit(
      WorkerStore& store, std::uint64_t session_id,
      WorkerStore::FullSyncCapture& capture, const SnapshotRecord& record,
      const Digest& digest,
      std::shared_ptr<const ReplicationCommandAppend> command = nullptr);
  bool TryEnqueueFullSyncCommand(
      WorkerStore& store, std::uint64_t session_id,
      std::shared_ptr<const ReplicationCommandAppend> command);
  static void EraseQueuedFullSyncRecord(
      WorkerStore::FullSyncSessionState& session, std::uint8_t db_id,
      WorkerStore::FullSyncSessionState::QueuedRecordMap::iterator queued);
  // Queues the after-image of one key, or lets the item that already waits for
  // this key stand for the new effect too.
  bool TryEnqueueFullSyncRecord(WorkerStore& store, std::uint64_t session_id,
                                const SnapshotRecord& record);
  bool TryConsumeFullSyncCoverageCredit(WorkerStore& store,
                                        std::uint64_t session_id,
                                        WorkerStore::FullSyncCapture& capture,
                                        std::size_t key_bytes,
                                        bool allocates_arena_entry);
  bool TryConsumeFullSyncCredit(WorkerStore& store, std::uint64_t session_id,
                                WorkerStore::FullSyncCapture& capture,
                                std::size_t bytes);
  bool TryConsumeFullSyncArenaCredit(WorkerStore& store,
                                     std::uint64_t session_id,
                                     WorkerStore::FullSyncCapture& capture);
  void InvalidateFullSyncSession(WorkerStore& store, std::uint64_t session_id);
  void RestoreFullSyncCoverageCredit(WorkerStore& store,
                                     std::uint64_t session_id,
                                     WorkerStore::FullSyncCapture& capture);
  void ClearFullSyncCapture(WorkerStore& store, std::uint64_t session_id,
                            WorkerStore::FullSyncCapture& capture);
  Task<absl::Status> PinFullSyncExtents(ExtentManifest extents);
  Task<absl::Status> ReleaseFullSyncExtents(ExtentManifest extents);
  absl::Status PrepareFullSyncPinnedValueInsert(
      WorkerStore::FullSyncCapture& capture);
  Task<absl::StatusOr<std::uint64_t>> PinFullSyncCollection(
      WorkerStore& store, std::uint64_t session_id,
      WorkerStore::PartitionStore& partition, std::uint8_t db_id,
      std::string_view key, const Digest& digest, RecordLocation location,
      ExtentManifest root_extents);
  // Reads a pinned collection once to learn its wire length, which has to be
  // known before the first chunk. The pins keep the value, so writes to the key
  // may go on meanwhile.
  Task<absl::StatusOr<std::uint64_t>> MeasureFullSyncCollection(
      std::shared_ptr<FullSyncCollection> collection);
  Task<absl::StatusOr<std::string>> ReadFullSyncCollectionChunk(
      std::shared_ptr<FullSyncCollection> collection, std::uint64_t offset,
      std::size_t max_bytes);
  // Register active_settlements_ before spawning this release. It cancels and
  // joins an in-flight reader before unpinning its exact captured graph.
  Task<absl::Status> ReleaseFullSyncCollection(
      std::shared_ptr<FullSyncCollection> collection);
  Task<absl::StatusOr<CollectionPage>> NextFullSyncCollectionPage(
      std::shared_ptr<FullSyncCollection> collection);
  Task<absl::StatusOr<std::uint64_t>> PinFullSyncValue(
      WorkerStore& store, std::uint64_t session_id,
      WorkerStore::PartitionStore& partition, RecordLocation location,
      ExtentManifest extents);

  // Distinguish exhausted foreground disk capacity from index/memory
  // admission failures without depending on a human-readable error message.
  static constexpr absl::string_view kDiskSpaceExhaustionTypeUrl =
      "type.googleapis.com/lavik.storage.DiskSpaceExhaustion";
  static absl::Status DiskSpaceExhausted();

  Task<absl::StatusOr<ReservedBlock>> AcquireWriteBlock(
      WorkerStore& store, AllocationPurpose purpose, bool unlock_writer,
      bool wait = true);

  // Locks the allocation gate of an append stream. Returns whether the caller
  // may wait for space. If another allocator of this worker was refused in the
  // meantime, it may not: otherwise all writers in the queue would wait for
  // the full time, one after the other. Deletions always may, because they are
  // what frees space.
  static Task<bool> LockAllocationGate(WorkerStore& store, AsyncMutex& gate,
                                       AllocationPurpose purpose);

  Task<absl::Status> ReturnReservedBlock(ReservedBlock block);

  // Called once after publishing each ordinary active block. It maintains one
  // reserved successor without adding an occupancy check to every append.
  void EnsureStandbyBlock(WorkerStore& store);

  Task<absl::Status> PrefetchStandbyBlock(WorkerStore* store,
                                          std::uint64_t source_block_id,
                                          std::uint64_t source_epoch);

  struct ExplicitWriteRoot {
    RecordIndex* index_ = nullptr;
    std::size_t* live_key_count_ = nullptr;
    std::size_t* store_live_key_count_ = nullptr;
    std::size_t* expiring_key_count_ = nullptr;
    std::uint64_t replication_epoch_ = 0;
    std::uint64_t db_epoch_ = 0;
    bool reject_older_sequence_ = false;
    // Snapshot records reject equal sequence duplicates. A serialized replay
    // command envelope may intentionally mutate one key repeatedly at the
    // same sequence, and uses physical publication LSN to order those writes.
    bool allow_equal_sequence_ = false;
  };

  // Auxiliary snapshots share the parent's durable key/epochs, but never
  // compete in its top-level RecordIndex or affect Redis key/expiry counts.
  // The caller owns their publication and retirement through the grouped
  // object view. All foreground auxiliaries require a transaction receipt.
  // A bounded, existing-incarnation update stages all auxiliaries and its root
  // in one append range. Encoders borrow command-owned pages until publication;
  // nothing in this batch is durable or visible while append capacity waits.
  struct PreparedGroupRecord {
    GroupedRecordId id_;
    std::uint64_t logical_size_ = 0;
    InlineRecordPayload payload_;
    std::size_t disk_bytes_ = 0;
    RecordLocation location_;
  };
  struct PreparedGroupBatch {
    std::vector<PreparedGroupRecord> records_;
    std::size_t disk_bytes_ = 0;
    std::uint64_t revision_ = 0;
    std::uint64_t sequence_ = 0;
    std::uint64_t logical_size_ = 0;
    // Runs after the last resource wait, before index admission and encoding.
    // Revalidates touched pages, merges into the current root, attaches its
    // decision dependency and assigns publication order. May be retried before
    // any bytes are staged; must not consume the encoders.
    std::function<absl::Status()> prepare_;
  };
  struct GroupRecordWrite {
    bool auxiliary_ = false;
    std::uint64_t incarnation_ = 0;
    GroupedRecordId id_{};
    bool retired_ = false;
    std::uint64_t batch_txid_ = 0;
    // Pre-admitted before any durable root write. The root and its side view
    // become visible in one non-suspending publication section.
    GroupedObject::PreparedHandle* prepared_root_ = nullptr;
    GroupedObjectIndex::Publication* publication_ = nullptr;
    // Invoked after the last possible storage/index wait but before staging
    // any root bytes. It rebuilds against current physical GC locations and
    // performs all remaining fallible metadata admission.
    std::function<absl::Status(const GroupedObjectVersion&)> prepare_root_;
    // Every complete page or split marker written by this mutation. Borrowed
    // for this call; only these prior ids need dependency pins/retirement.
    std::span<const GroupedRecordId> changed_groups_;
    // Foreground root after-image identity, known before the late builder.
    // A new incarnation replaces the complete prior graph, even when its
    // newly written ids happen to match a subset of the old directory.
    std::uint64_t root_incarnation_ = 0;
    PreparedGroupBatch* batch_ = nullptr;
    // Complete String page after-images borrowed through root publication.
    std::span<const OrderedGroupSnapshot> string_pages_{};
  };

  struct GroupMutationWrite {
    std::uint64_t sequence_ = 0;
    GroupRecordWrite* root_ = nullptr;
  };

  // local_completion requires commit/failure to finish on this worker. Only
  // standalone grouped receipts have that guarantee, not borrowed EXEC/Lua.
  absl::StatusOr<std::shared_ptr<GroupedCommitDecision>> PrepareGroupedDecision(
      TxShardWrites& tx, bool local_completion = false,
      MemoryAdmission admission = MemoryAdmission::kGrowth);
  // Retains the existing store mutex contract: releases it only while
  // awaiting a prior independent transaction's durable commit, then restores
  // ownership on every return. Caller revalidates key/population afterward.
  // Called with the key and store locks held. A null receipt checks admission
  // without retaining a predecessor; the second call attaches it before writes.
  Task<absl::Status> PrepareGroupedDependencyLocked(
      WorkerStore& store, const GroupedObject::Handle& object,
      TxShardWrites* successor);
  // Owner-local dependency attachment without suspension. A pending remote
  // coordinator needs the ordinary awaited path before publication begins.
  absl::Status RetainGroupedDependency(WorkerStore& store,
                                       const GroupedObject::Handle& object,
                                       TxShardWrites* successor);

  Task<absl::Status> AwaitGroupedDependencyLocked(
      WorkerStore& store, const GroupedObject::Handle& object,
      std::uint64_t successor_txid);

  // Hands the staged command batch of an EXEC or script to this owner's commit
  // queue, and makes `outer` depend on its decision. The command does not wait
  // for the disk. Called with the store lock held, which it may release while
  // the queue is full.
  Task<absl::Status> QueueCommandBatchLocked(WorkerStore& store,
                                             std::string_view key,
                                             TxShardWrites& outer,
                                             TxShardWrites batch,
                                             OnlineLatencyTrace* diagnostics);

  // Shared inline/extent publication for prefix and ordered groups. Wrappers
  // return the task directly; the snapshot/encoder lifetime contract below
  // also applies to this implementation.
  template <typename Snapshot, typename Encoder>
  Task<absl::StatusOr<GroupedRecordLocation>> WriteGroupRecordLocked(
      WorkerStore& store, WorkerStore::PartitionStore& partition,
      std::uint8_t db_id, std::string_view key, const Digest& digest,
      const Snapshot& snapshot, Encoder encoder, std::uint64_t sequence,
      TxShardWrites& tx, ValueType value_type, std::uint64_t batch_txid);

  // Writes one unpublished complete group snapshot. The receipt prevents its
  // transaction block from retiring; the caller must either publish it
  // with the root's decision or reclaim it when that batch is abandoned.
  // Pass an unconsumed encoder from the batch's complete preflight. Its exact
  // snapshot must stay alive, unmoved and immutable through the awaited write.
  Task<absl::StatusOr<GroupedRecordLocation>> WriteHashGroupRecordLocked(
      WorkerStore& store, WorkerStore::PartitionStore& partition,
      std::uint8_t db_id, std::string_view key, const Digest& digest,
      const HashGroupSnapshot& snapshot, HashGroupEncoder encoder,
      std::uint64_t sequence, TxShardWrites& tx,
      ValueType value_type = ValueType::kHash, std::uint64_t batch_txid = 0);

  // The synchronous decoder consumes the checked payload while its read lease
  // is live and may move that lease into its result to retain borrowed views.
  // Specializations share physical lifetime/GC validation without an extra
  // coroutine frame; views must never escape without their owning lease.
  template <typename Result, typename Decode>
  Task<absl::StatusOr<Result>> LoadOrderedGroup(
      WorkerStore& store, WorkerStore::PartitionStore& partition,
      std::uint8_t db_id, std::string_view key, const Digest& digest,
      GroupedObject::Handle object, std::uint64_t id, bool pinned,
      Decode decode, GroupReadLimiter* limiter = nullptr,
      ReadLatencyTrace* trace = nullptr, bool group_locked = false,
      OnlineLatencyTrace* diagnostics = nullptr);
  Task<absl::StatusOr<ListResult>> LoadOrderedListRange(
      WorkerStore& store, WorkerStore::PartitionStore& partition,
      std::uint8_t db_id, std::string_view key, const Digest& digest,
      GroupedObject::Handle object, std::uint64_t id, std::size_t first,
      std::size_t count, GroupReadLimiter* limiter = nullptr,
      bool packed_output = false, OnlineLatencyTrace* diagnostics = nullptr);
  // Returns owned entries after releasing the physical lease. An optional
  // caller-owned limiter accounts against the refreshed physical owner until
  // decoding finishes; it must outlive this task, including cancellation.
  // Only read-only consumers may trust stored Sorted Set member uniqueness.
  // group_locked requires a retained S/X hold on this page. It validates the
  // page revision while allowing unrelated root publications; it is not a pin.
  Task<absl::StatusOr<LoadedOrderedGroup>> LoadOrderedGroupSnapshot(
      WorkerStore& store, WorkerStore::PartitionStore& partition,
      std::uint8_t db_id, std::string_view key, const Digest& digest,
      GroupedObject::Handle object, std::uint64_t id, bool pinned = false,
      GroupReadLimiter* limiter = nullptr,
      SortedSetMemberValidation validation =
          SortedSetMemberValidation::kVerifyUnique,
      bool group_locked = false, OnlineLatencyTrace* diagnostics = nullptr);
  // Returns a fully validated encoded_sorted_set_ with entries_ empty, after
  // releasing the physical lease. The snapshot and any copies remain on the
  // key owner worker; a supplied limiter must outlive the task, including
  // cancellation.
  Task<absl::StatusOr<LoadedOrderedGroup>> LoadEncodedSortedSetGroupSnapshot(
      WorkerStore& store, WorkerStore::PartitionStore& partition,
      std::uint8_t db_id, std::string_view key, const Digest& digest,
      GroupedObject::Handle object, std::uint64_t id,
      GroupReadLimiter* limiter = nullptr, bool group_locked = false,
      OnlineLatencyTrace* diagnostics = nullptr);
  enum class SortedSetPageReadMode : bool { kFullDecode, kIndexedProjection };
  // Indexed projection applies only to v2 pages with kTrustStored; v1 and
  // kVerifyUnique retain full decoding. Both modes check identity/CRC and
  // directory score bounds before returning views that borrow the read lease.
  Task<absl::StatusOr<LoadedSortedSetPage>> LoadSortedSetPage(
      WorkerStore& store, WorkerStore::PartitionStore& partition,
      std::uint8_t db_id, std::string_view key, const Digest& digest,
      GroupedObject::Handle object, std::uint64_t id,
      SortedSetMemberValidation validation =
          SortedSetMemberValidation::kVerifyUnique,
      SortedSetPageReadMode mode = SortedSetPageReadMode::kFullDecode,
      bool group_locked = false, OnlineLatencyTrace* diagnostics = nullptr);
  // Copies one checked page into a contiguous member block before releasing
  // its lease. The caller admits page scratch/output before launch.
  static absl::StatusOr<PackedSortedSetValues> PackSortedSetPage(
      std::span<const OrderedCollectionEntryView> entries);
  Task<absl::StatusOr<PackedSortedSetValues>> LoadPackedSortedSetPage(
      WorkerStore& store, WorkerStore::PartitionStore& partition,
      std::uint8_t db_id, std::string_view key, const Digest& digest,
      GroupedObject::Handle object, std::uint64_t id,
      GroupReadLimiter* limiter = nullptr, bool group_locked = false,
      OnlineLatencyTrace* diagnostics = nullptr);
  Task<absl::StatusOr<std::vector<OrderedCollectionEntry>>>
  LoadGroupedOrderedValue(WorkerStore& store,
                          WorkerStore::PartitionStore& partition,
                          std::uint8_t db_id, std::string_view key,
                          const Digest& digest, GroupedObject::Handle object,
                          bool pinned = false,
                          OnlineLatencyTrace* diagnostics = nullptr);
  // Assemble checked String segments into the returned lease without
  // retaining decoded pages or a second whole-value image. Admitted readers
  // overlap up to 16 groups per physical owner and join before releasing
  // output. A private, precharged destination lets PIN materialize directly
  // into the resident allocation, avoiding another full-size output.
  Task<absl::StatusOr<LoadedValue>> LoadGroupedStringValue(
      WorkerStore& store, WorkerStore::PartitionStore& partition,
      std::uint8_t db_id, std::string_view key, const Digest& digest,
      GroupedObject::Handle object, bool pinned,
      ReadLatencyTrace* trace = nullptr,
      PinnedString* resident_output = nullptr);
  // Consumes an unstarted preflight encoder with the same snapshot lifetime
  // contract as WriteHashGroupRecordLocked, including across extent IO.
  Task<absl::StatusOr<GroupedRecordLocation>> WriteOrderedGroupRecordLocked(
      WorkerStore& store, WorkerStore::PartitionStore& partition,
      std::uint8_t db_id, std::string_view key, const Digest& digest,
      const OrderedGroupSnapshot& snapshot, OrderedGroupEncoder encoder,
      std::uint64_t revision, TxShardWrites& tx, std::uint64_t batch_txid = 0);

  // Caller-owned metadata borrowed for the entire awaited write. The request
  // must stay alive, unmoved and immutable until WriteRecordLocked completes;
  // its views and pointees retain their existing lifetime contracts. Own the
  // digest so keyless records can initialize it from a temporary safely.
  struct RecordWriteRequest {
    std::string_view key_{};
    std::string_view value_{};
    // Optional preflighted compact/auxiliary encoder, mutually exclusive with
    // value_ and external_. Borrowed through allocation waits, then consumed
    // synchronously into the unpublished staging tail after final validation.
    const InlineRecordPayload* inline_payload_ = nullptr;
    Digest digest_{};
    std::uint64_t expire_at_ms_ = 0;
    std::uint64_t mutation_sequence_ = 0;
    std::uint64_t logical_size_ = std::numeric_limits<std::uint64_t>::max();
    RecordLocation* written_location_ = nullptr;
    const RelocationSource* relocation_ = nullptr;
    // Tagged writes take their transaction ID only from this live receipt.
    TxShardWrites* tx_ = nullptr;
    const ExplicitWriteRoot* explicit_root_ = nullptr;
    TxUndoLog* replacement_undo_ = nullptr;
    WorkerStore::PartitionStore* known_partition_ = nullptr;
    const GroupRecordWrite* group_ = nullptr;
    const MutationPrecondition* mutation_precondition_ = nullptr;
    std::uint8_t db_id_ = 0;
    RecordKind kind_ = RecordKind::kValue;
    ValueType value_type_ = ValueType::kNone;
    // The request lives in the caller's coroutine frame. Pack these local
    // flags into one byte rather than adding another aligned word to it.
    bool for_defrag_ : 1 = false;
    // Controls physical-block allocation and its foreground gate. Relocation
    // bypasses that gate, but always unlocks for fixed write-buffer waiting;
    // its source is revalidated before publishing the copied record.
    bool unlock_writer_while_waiting_ : 1 = true;
    bool external_ : 1 = false;
    bool key_indirect_ : 1 = false;
    bool mark_watched_ : 1 = false;
    bool indirect_key_record_ : 1 = false;
    // Expiration of a key that shields no older value has a fallback that needs
    // no space, so it leaves the reserve to deletions.
    bool expiration_ : 1 = false;
    // With for_defrag_: a copy out of a transaction block.
    bool promotion_ : 1 = false;
    // Fail with ResourceExhausted instead of opening a new block when the
    // active stream cannot hold the record.
    bool no_allocate_ : 1 = false;
  };
  static_assert(sizeof(RecordWriteRequest) == 144);

  // Validate grouped metadata after resolving the logical-size sentinel and
  // the transaction receipt's effective txid.
  static bool ValidGroupedWrite(const RecordWriteRequest& request,
                                std::uint64_t logical_size,
                                std::uint64_t txid) noexcept;

  // Keep owning handles in the callee so success, failure and cancellation
  // retain the same release/transfer boundary as the awaited write. Tracing
  // is absent from non-tracing builds. deferred_batch is only for a keyless
  // commit: its append_prefix_ forbids yielding or rolling the append stream
  // before the drain has completed the predecessor decisions.
  Task<absl::Status> WriteRecordLocked(
      WorkerStore& store, const RecordWriteRequest& request,
      std::shared_ptr<const std::vector<ExtentRef>> extents = nullptr,
      std::unique_ptr<std::vector<RetiredRecord>> commit_retirements = nullptr,
      SetLatencyTrace* trace = nullptr,
      DeferredCommitBatch* deferred_batch = nullptr,
      bool* persistent_predecessor = nullptr,
      std::string_view external_payload = {});

  Task<absl::StatusOr<LocalIndirectKeyHandle>> EnsureIndirectKey(
      WorkerStore& store, std::string_view key, const Digest& digest,
      TxShardWrites* tx, bool for_defrag, bool unlock_writer_while_waiting);
  Task<absl::StatusOr<IndirectKeyHandle>> FindIndirectKey(IndirectKeyId id);
  // Admit and install a new identity without suspending. Foreground callers
  // do this before writing its KeyRecord; recovery uses the same memory gate.
  absl::Status InsertIndirectKey(WorkerStore& store,
                                 const IndirectKeyHandle& handle);
  Task<absl::StatusOr<std::string>> LoadIndirectKey(const IndirectKey& key);
  Task<absl::Status> WriteIndirectKey(WorkerStore& store,
                                      IndirectKeyHandle handle,
                                      std::string_view key, bool for_defrag,
                                      bool unlock_writer_while_waiting);
  void RequestIndirectKeyCleaning(WorkerStore& store);
  Task<absl::Status> CleanIndirectKeys(WorkerStore* store);
  Task<absl::Status> ReleaseIndirectKeyReferences(
      WorkerStore& store, std::uint64_t block_id,
      std::uint64_t allocation_epoch);
  Task<absl::Status> SalvageIndirectKeys(WorkerStore& store,
                                         std::uint64_t block_id);
  Task<absl::Status> RelocateIndirectKey(IndirectKeyId id,
                                         std::uint64_t block_id,
                                         std::uint32_t offset);

  absl::StatusOr<RecordIndex::Entry*> ReplaceIndexLocation(
      WorkerStore& store, RecordIndex& index, RecordIndex::Entry* entry,
      const Digest& digest, IndexUpdate update, TxUndoLog* tx_undo = nullptr,
      const RecordIndex::EntryPlan* plan = nullptr);

  void SealAppendStream(WorkerStore& store, std::optional<ActiveBlock>& active);
  void RequestBufferReturn(WorkerStore& store, BlockState& state,
                           std::uint64_t block_id);
  // Pause at most one append stream if outstanding returns fall short of
  // demand.
  void YieldOneWriteBuffer(WorkerStore& store, std::size_t demand);
  static void RefreshOldestUnflushed(WorkerStore& store) noexcept;
  static std::uint64_t OldestUnflushedMs(const WorkerStore& store) noexcept;
  void SealActiveBlocks(WorkerStore& store);

  // Make the active block's tail durable without retiring it. The block stays
  // open for appends, so a slow writer no longer burns a whole 8 MiB block per
  // flush interval; it pays at most one padding page instead.
  void FlushActiveBlock(WorkerStore& store);

  void SealDeadActiveBlock(WorkerStore& store);

  Task<absl::Status> FlushWorkerForShutdown(WorkerStore* store);

  Task<absl::Status> BuildShutdownCheckpointShard(WorkerStore& store,
                                                  std::uint64_t generation);

  Task<absl::Status> PersistCheckpointBitmapOnDeviceLocal(
      std::size_t device_index, std::vector<std::uint64_t> block_ids);

  Task<absl::Status> PersistCheckpointBitmap(
      std::span<const std::uint64_t> block_ids);

  Task<absl::Status> PublishShutdownCheckpoint(std::uint64_t generation);

  class CheckpointPrefetchSlot;

  Task<absl::Status> DiscoverCheckpoint(WorkerStore& store,
                                        CheckpointLoadResult* result);

  Task<absl::Status> DrainCheckpointReads(WorkerStore& store);

  Task<absl::Status> PrepareCheckpointIndexes();

  absl::Status PreallocateCheckpointIndexes(WorkerStore& store);

  enum class CheckpointPass { kInstall, kAttachReferences };
  Task<absl::Status> LoadCheckpoint(WorkerStore& store,
                                    CheckpointLoadResult* result,
                                    CheckpointPass pass);

  absl::Status ValidateCheckpointIndexSizes(const WorkerStore& store) const;

  void CompleteShutdownFlush(const absl::Status& status);

  void AdvanceExpiryMap(WorkerStore& store);

  // Drops every invalid exact-capability prefix before replication admission.
  // These are cancelled attempts rather than delete work and consume none of
  // the cycle's mutation budget.
  std::size_t DiscardStaleExpirationCandidates(
      WorkerStore& store, std::size_t max_candidates) noexcept;

  Task<absl::Status> ExpireCandidate(WorkerStore& store,
                                     WorkerStore::ExpireCandidate candidate);

  Task<absl::Status> ActiveExpiration(WorkerStore* store);

  // Tomb raider: a full-disk sweep that retires tombstones nothing on disk
  // needs any more, and re-validates stale shielding bits along the way.
  // Any surviving older value, even an expired one on another worker,
  // exempts the entry for the round.
  struct TombClaim {
    std::uint64_t mutation_sequence_ = 0;
    std::uint64_t replication_epoch_ = 0;
    std::uint64_t block_id_ = 0;
    std::uint32_t record_offset_ = 0;
    Digest digest_{};
    std::string key_;
    std::uint8_t db_id_ = 0;
    bool transaction_ = false;
  };

  // Captured before marking. No task outlives the round; cross-worker claims
  // carry this same immutable proof context, never a refreshed epoch.
  struct TombRaiderRound {
    std::uint64_t population_generation_ = 0;
    std::uint64_t index_generation_ = 0;
    std::array<std::uint64_t, kLogicalDatabaseCount> db_epochs_{};
    std::vector<std::array<std::uint64_t, kLogicalDatabaseCount>> indexes_;
    std::atomic<bool> cancelled_{false};
  };

#if LAVIK_FAULTS_ENABLED
  enum class TombRaiderTestPoint : std::uint8_t {
    kAfterMark,
    kAfterClaimLookup,
    kBeforeReapKeyLoad,
    kAfterReapKeyLoad,
    kBeforeReapLock,
    kAfterSweepSnapshot,
    kAfterStagingPin,
    kAfterStagingSweep,
    kAfterSweepRead,
    kRecordBlockRead,
    kTransactionBlockRead,
    kBeforeRetirementWait,
    // An error stands for tombstones under memory pressure.
    kAfterMemoryCheck,
  };
  using TombRaiderTestHook =
      std::function<Task<absl::Status>(TombRaiderTestPoint)>;
  TombRaiderTestHook tomb_raider_test_hook_;
#endif

  Task<absl::Status> TombRaiderLoop(WorkerStore* store);
  struct TombstoneTotals {
    std::size_t count_ = 0;
    // An estimate of their size on the device.
    std::uint64_t disk_bytes_ = 0;
  };
  Task<TombstoneTotals> CountTombstonesLocal(WorkerStore& store);
  // Tombstones on workers that are close to their memory limit and have enough
  // of them for a round to make room for writes. Zero if there is no such
  // worker.
  Task<std::size_t> TombstonesUnderMemoryPressure();
  // A free block helps only writers that can allocate on that device.
  struct FullDevices {
    std::vector<bool> devices_;
    std::vector<unsigned> workers_;
    bool refuses_deletions_ = false;
  };
  Task<FullDevices> FindFullDevices();
  // No value means ordinary allocations can proceed. Zero means the device
  // is still full but further deletes can make a sweep worthwhile.
  Task<std::optional<std::size_t>> TombstonesOnFullDevice();
  struct FullDeviceSchedule {
    std::chrono::steady_clock::time_point next_{};
    // Last refusal observed before a completed check or cleanup.
    std::uint64_t refused_writes_ = 0;
  };
  // Runs rounds if writes were refused since the last ones, and tombstones and
  // the values they guard keep the device full. Returns whether it did.
  Task<bool> MakeRoomOnFullDevice(WorkerStore& store,
                                  FullDeviceSchedule& schedule);
  absl::Status ApplyTombRaiderConfig(TombRaiderConfigUpdate update);
  void NoteTombRaiderResult(WorkerStore& store, const absl::Status& result);
  // A space-pressure follow-up lets defrag retire old copies before marking.
  Task<absl::Status> RunTombRaider(bool compact = false);
  // Does not include user OFF: operator reconfiguration lets an admitted
  // round finish, whereas population replacement and shutdown must drain it.
  std::string_view TombRaiderBlockedReason() const noexcept;
  bool TombRaiderShouldForfeit() const noexcept {
    return TombRaiderBlockedReason() != "none";
  }
  bool TombRaiderRoundValid(TombRaiderRound& round,
                            const WorkerStore* store = nullptr) const noexcept;
  Task<absl::Status> TombMarkLocal(WorkerStore& store, TombRaiderRound& round);
  Task<absl::Status> TombSweepLocal(WorkerStore& store, TombRaiderRound& round);
  Task<absl::Status> TombClaimLocal(WorkerStore& store, TombRaiderRound& round,
                                    std::vector<TombClaim> claims);
  Task<absl::Status> TombReapLocal(WorkerStore& store, TombRaiderRound& round);

  Task<absl::Status> PeriodicFlush(WorkerStore* store);

  // Called before acquiring a standalone grouped transaction's lease. Request
  // background maintenance and propagate its latest serious error without
  // suspending or imposing a second disk-capacity admission policy.
  absl::Status BeforeGroupedTransaction(WorkerStore& store);
  Task<absl::Status> MaybeRunTxCleaner(bool force = false);
  // Called without store_state_mutex_ after a real foreground FULL. Joins a
  // running physical round. Between two rounds, waits for the next one to start
  // until `next_round_deadline` while there is a sealed backlog.
  Task<bool> AwaitRunningTxCleanerForCapacity(
      WorkerStore& store, std::uint64_t completed_before,
      std::uint64_t space_before,
      std::chrono::steady_clock::time_point next_round_deadline = {});
  // Whether no transaction can still append to the open transaction block.
  bool ActiveTxBlockIdle(WorkerStore& store);
  // Closes the open transaction block with the fewest live records, if one is
  // almost empty and idle, so that the cleaner can free it for another worker.
  Task<bool> SealSparseTxBlock();
  static constexpr std::uint64_t kSparseTxBlockBytes = kStorageBlockBytes / 8;
  // Longer than the pause of the driver after a round without progress.
  static constexpr std::chrono::milliseconds kCleanerRoundGap{100};
  static constexpr std::chrono::milliseconds kMaxCleanerWait{1000};
  void NotifyTxCleanerCapacityWaiters() noexcept;
  // The coroutine parameter owns the scheduled flag even if Spawn discards
  // a task before its first resume. Shutdown joins both queued and running
  // work.
  using TxCleanerRequest = std::unique_ptr<Impl, void (*)(Impl*)>;
  void RequestTxCleaner(bool force);
  Task<absl::Status> RunRequestedTxCleaner(TxCleanerRequest request,
                                           bool force);
  // Called with the owning worker's store-state mutex held by periodic flush.
  void SealIdleTxBlocksLocal(WorkerStore& store);
  void NoteTxBlockSealedLocal(WorkerStore& store, std::uint64_t block_id);
  Task<absl::Status> RunTxCleaner(bool shutdown_drain = false);
  // Moves the commit records `txids`, which other blocks still need, out of
  // `block`. Its own records are all gone, so it can be freed after that.
  Task<absl::Status> MoveTxCommits(unsigned owner, const TxCleanerBlock& block,
                                   std::span<const std::uint64_t> txids);
  // Appends commit records to the open transaction block of this worker and
  // waits until they are durable. Without `may_allocate`, it stops when that
  // block has no room. Returns how many it wrote.
  Task<absl::StatusOr<std::size_t>> CopyTxCommitsLocal(
      WorkerStore& store, std::span<const std::uint64_t> txids,
      bool may_allocate);

  // Shutdown has stopped new transaction admission and drained commit chains.
  // Force Tx-block promotion regardless of the online cooldown so a
  // checkpoint never needs to encode transaction-tagged winners.
  Task<absl::Status> DrainTxCleanerForShutdown();
  Task<absl::StatusOr<TxCleanerLocalState>> InspectTxBlocksLocal(
      WorkerStore& store, bool seal);
  Task<absl::Status> PromoteTxBlockLocal(
      WorkerStore& store, const TxCleanerBlock& block,
      std::shared_ptr<const absl::flat_hash_set<std::uint64_t>> committed,
      bool shutdown_drain);
  // Restoring an old index/graph can make a previously skipped physical
  // record current again on any owner. Only inverse publication invalidates
  // scans globally; ordinary writes use per-allocation progress instead.
  void InvalidateTxPromotionAfterRewind() noexcept {
    tx_promotion_rewind_generation_.fetch_add(1, std::memory_order_release);
  }
  Task<absl::Status> RetireTxBlockLocal(WorkerStore& store,
                                        const TxCleanerBlock& block);

  // Spawn an asynchronous extent reclaim, counted from before the spawn so
  // the block allocator's full-device check always sees it in flight.
  void SpawnExtentReclaim(
      WorkerStore& store,
      std::shared_ptr<const std::vector<ExtentRef>> extents);

  Task<absl::Status> ReclaimExtentsCounted(
      WorkerStore* store,
      std::shared_ptr<const std::vector<ExtentRef>> extents);

  // Retires one extent block. Runs on that block's owner, which after a
  // worker-count change is unrelated to the owner of the manifest that
  // referenced it. Reports whether the block became free.
  Task<absl::StatusOr<bool>> ReclaimExtentLocal(WorkerStore& store,
                                                ExtentRef ref);

  Task<absl::Status> ReclaimExtents(
      WorkerStore* store,
      std::shared_ptr<const std::vector<ExtentRef>> extents);

  void RequestFlush(WorkerStore& store, std::uint64_t block_id);

  bool RecordFlushWindowHasRoom(WorkerStore& store);
  void StartPendingFlush(WorkerStore& store);
  Task<absl::Status> FlushPendingBlocks(WorkerStore* store);
  void QueueArchiveClear(WorkerStore& store, std::uint64_t block_id);
  Task<absl::Status> ClearArchiveBits(WorkerStore& store);
  Task<absl::Status> WaitForArchiveClear(std::uint64_t block_id);

  bool IsActiveBlock(const WorkerStore& store,
                     std::uint64_t block_id) const noexcept;

  // Queues blocks whose records a rollback made current again. Meanwhile a
  // defrag pass may have skipped these records as replaced, and nothing else
  // would queue their blocks once more.
  void NoteRevivedBlocksLocal(WorkerStore& store,
                              const absl::flat_hash_set<std::uint64_t>& blocks);

  // A sealed block qualifies up to this share of live bytes, in permille.
  static constexpr std::uint64_t kDefragMaxLivePermille = 500;
  void MaybeQueueDefrag(
      WorkerStore& store, std::uint64_t block_id,
      std::uint64_t max_live_permille = kDefragMaxLivePermille);
  // Queues all blocks that qualify with a higher share. This frees less space
  // for each byte written, so it is for callers that need the garbage gone.
  Task<absl::Status> QueueDefragUpTo(std::uint64_t max_live_permille);
  // Lets defrag take fuller blocks and queues those that now qualify. Returns
  // false only at the highest limit with no candidate discovery in progress.
  Task<absl::StatusOr<bool>> RaiseDefragLiveLimit(std::uint32_t limit,
                                                  std::uint32_t* raised_to);

  bool TryAcquireDefragPermit(std::size_t device_index);

  void ReleaseDefragPermit(std::size_t device_index);

  Task<absl::Status> StartQueuedDefrag(unsigned worker_id,
                                       std::size_t device_index);

  Task<absl::Status> WakeQueuedDefrags(std::size_t device_index);

  // Publish candidates until their source device has an active permit.
  void QueueDefragBlock(WorkerStore& store, std::uint64_t block_id);
  std::uint64_t PopDefragBlock(WorkerStore& store);
  bool PublishDefragRequest(WorkerStore& store, std::size_t device_index,
                            std::uint16_t worker_id);
  void RequestDefrag(WorkerStore& store);

  // `starved`: the pass found no free block for its output.
  void FinishDefragPass(WorkerStore& store, bool starved = false);
  // Whether a runnable pass can still free a block for this allocation.
  bool DefragCanReclaim(std::span<const std::size_t> devices) const noexcept;
  unsigned PendingDefrags() const noexcept;

  // Pressure candidates are admitted one at a time so they cannot outlive
  // the round or keep the ordinary queue busy after space returns.
  Task<absl::Status> DefragForSpace(WorkerStore& store, TombRaiderRound& round);
  Task<absl::Status> DefragOne(WorkerStore* store,
                               TombRaiderRound* round = nullptr,
                               std::uint64_t candidate = 0);

  Task<absl::Status> DefragRecordCheckpoint(WorkerStore& store);

  // A relocation can publish on a different owner. The source cannot inspect
  // that owner's write_failed_ flag when deciding whether to retry a read.
  static constexpr absl::string_view kRelocationWriteFailure =
      "type.googleapis.com/lavik.storage.RelocationWriteFailure";
  static absl::Status RelocationWriteError(const WorkerStore& destination,
                                           absl::Status failure);

  Task<absl::StatusOr<std::optional<RelocationDurabilityFence>>>
  RelocateIfCurrent(unsigned key_owner, std::string_view key,
                    std::string_view value, const RecordHeader& record,
                    const RecordLocation& source_location,
                    bool clear_txid = false);

  Task<absl::Status> AwaitRelocationDurableLocal(
      WorkerStore& store, const RelocationDurabilityFence& fence);

  Task<absl::Status> AwaitRelocationDurable(
      const RelocationDurabilityFence& fence);

  Task<absl::Status> CleanBlockLocked(WorkerStore& store,
                                      std::uint64_t block_id,
                                      TombRaiderRound* round = nullptr);

  // Rewrites every record in the block that is still current, so the block ends
  // up with no reachable data and the caller can free it. Clears `defragging`
  // on each failure path so the block stays eligible for a later pass.
  // The caller lends its dedicated maintenance buffer through all relocation
  // awaits; defrag and TxCleaner must never share the same workspace.
  Task<absl::Status> SalvageBlockRecords(
      WorkerStore& store, std::uint64_t block_id, BlockState& source,
      std::uint32_t source_file_id, std::uint64_t source_block_offset,
      FixedBuffer block_data,
      std::shared_ptr<const absl::flat_hash_set<std::uint64_t>>
          committed_txids = nullptr,
      bool stop_on_shutdown = false, TombRaiderRound* round = nullptr);

  // Drains readers and hands the block back to the allocator. The caller must
  // have observed live_bytes == 0 under store_state_mutex and set `freeing`,
  // which stops LoadValueLocal from taking new pins.
  Task<absl::Status> ReleaseEmptyBlock(WorkerStore& store,
                                       std::uint64_t block_id,
                                       BlockState& source);

  StorageEngineOptions options_;
  // A single exporter owns this process-wide workspace from capture through
  // disk replay. The atomic transfers exclusive use between connection owners
  // without a cross-worker blocking mutex. It outlives the worker stores and
  // is charged to shared startup accounting, including between sessions.
  struct RedisExportBuffer {
    absl::Status Init();
    ~RedisExportBuffer();
    std::byte* data_ = nullptr;
    RetainedMemoryCharge charge_;
    std::atomic<bool> in_use_{false};
  } redis_export_buffer_;
  // CONFIG SET updates the next-shutdown policy without visiting workers.
  // FlushForShutdown snapshots it before publishing shutdown_flush_requested_,
  // so every worker enters the same barrier path for that shutdown.
  std::atomic<bool> shutdown_checkpoint_enabled_{false};
  bool shutdown_checkpoint_for_flush_ = false;
  // One runtime setting shared by all workers. Queue occupancy and waiters
  // remain worker-local; CONFIG SET stores this atomically and then visits each
  // worker only to wake publishers that may now fit under a larger limit.
  std::atomic<std::size_t> replication_publish_queue_bytes_{0};
  // The append path samples this only at an 8 MiB block rollover. CONFIG
  // visits each worker after changing it so a disabled policy wakes sleepers.
  std::atomic<bool> replication_backlog_backpressure_{true};
  unsigned worker_count_ = 0;
  std::uint64_t total_data_blocks_ = 0;
  std::vector<StorageDevice> devices_;
  // Populated only for SPDK: sorted qpair workers for each device's controller.
  // Includes spare-qpair readers beyond the weighted home write assignment.
  std::vector<std::vector<std::uint16_t>> device_owners_;
  // Which worker owns each block, by device and local block id. A record
  // carries its block's owner in its index entry, but an extent reference has
  // no such field, so this is how a worker holding a manifest finds the worker
  // to dispatch to. Written only by the owner as it allocates or frees a
  // block, read by anyone.
  // One dense array per device, indexed by local block id less the device's
  // data_block_begin. Shared across workers; each entry names its owner and
  // only that worker touches anything but the owner field.
  std::vector<std::vector<BlockState>> device_block_states_;
  // Combines the immutable begin and data pointer used by every point lookup.
  // The owning vectors above are never resized after initialization, so these
  // pointers stay valid for the engine lifetime.
  std::vector<BlockStateLookup> block_state_lookup_;
  std::vector<std::unique_ptr<DeviceAllocator>> device_allocators_;
  std::vector<std::size_t> defrag_reserve_blocks_;
  std::unique_ptr<moodycamel::ConcurrentQueue<std::uint16_t>[]>
      defrag_ready_by_device_;
  std::unique_ptr<RecoveryDeviceCursor[]> recovery_device_cursors_;
  std::vector<std::uint64_t> epoch_values_;
  CheckpointRoot checkpoint_root_{};
  bool checkpoint_root_coherent_ = true;
  std::atomic<bool> checkpoint_active_{false};
  std::vector<CheckpointShardResult> checkpoint_shards_;
  std::vector<CheckpointLoadResult> checkpoint_load_results_;
  absl::Status checkpoint_tx_cleanup_status_ = absl::OkStatus();
  absl::Status checkpoint_publish_status_ = absl::OkStatus();
  // A successful root publication makes the clean-shutdown snapshot the next
  // process's recovery authority. Only then may the server deliberately leave
  // worker memory to kernel process teardown instead of walking a billion-key
  // index during an otherwise complete shutdown.
  std::atomic<bool> shutdown_checkpoint_published_{false};
  std::atomic<bool> abandon_worker_state_on_finalize_{false};
  std::atomic<bool> epoch_metadata_failed_{false};
  std::atomic<bool> runtime_failure_latched_{false};
  // Cold branch on every logical write. It is set only while this node is
  // destructively rebuilding its single data root; foreground commands are
  // rejected above the engine, while tail commands stamp the pending epochs.
  std::atomic<bool> replica_loading_{false};
  std::atomic<bool> replica_recovery_fenced_{false};
  // Unlike the durable full-sync fence, no in-process transition may clear
  // this flag; a new process must recover the authoritative system state and
  // create a fresh replication history first.
  std::atomic<bool> request_serving_fenced_until_restart_{false};
  // All catalog and promotion updates serialize through worker zero and this
  // mutex. The manifest is always rewritten from the current state so one
  // field update cannot erase the other.
  AsyncMutex system_state_mutex_;
  DurableSystemState system_state_;
  std::string staged_clean_shutdown_proof_;
  std::optional<std::string> recovered_catalog_dump_;
  std::optional<absl::Status> system_state_failure_;
  std::atomic<bool> system_state_root_failure_injected_{false};
  // Permanent and finite authority govern active expiration only. Physical
  // maintenance admission follows the independent local population lifecycle.
  std::atomic<bool> expiration_authority_{true};
  std::atomic<std::shared_ptr<ExpirationAuthorityGrant>>
      active_expiration_authority_;
  // An invalidation counter, not an authority token. Increment after each
  // replacement publication, including removal. Ordinary shared-lease renewal
  // does not change the grant or this counter. Zero denotes an unfilled cache.
  std::atomic<std::uint64_t> expiration_authority_version_{1};
#if LAVIK_FAULTS_ENABLED
  // Unit tests use this synchronous hook to revoke an exact grant after the
  // early check without relying on scheduler timing. It is absent from
  // production builds and never supplies production behavior.
  ExpirationTestHook expiration_test_hook_;
#endif
  // Immutable once the workers run.
  void (*stream_removed_callback_)(std::uint8_t db_id,
                                   std::string_view key) = nullptr;
  std::atomic<std::uint32_t> expiration_pause_count_{0};
  // Independent process-wide knobs; no worker cursor or candidate queue is
  // mutated by CONFIG. A cycle keeps its sampled budgets across suspensions.
  // The constructor takes the initial values from options_.
  std::atomic<std::uint32_t> active_expiration_interval_ms_;
  std::atomic<std::uint32_t> active_expiration_map_steps_per_cycle_;
  std::atomic<std::uint32_t> active_expiration_deletes_per_cycle_;
  std::atomic<std::uint32_t>
      active_expiration_index_maintenance_steps_per_cycle_;
  std::atomic<std::uint32_t> active_expiration_max_backlog_factor_;
  // Background tasks that settle accounting through cross-worker hops
  // (retired-record settlement, detached-index reclaim, a tomb raider
  // round). A frame parked on such a hop is registered with the remote
  // worker; tearing its own worker down under it lets the remote resume a
  // destroyed frame. The shutdown drain waits for this to reach zero, so
  // every one of these tasks must be short-lived or abort promptly once
  // shutdown_flush_requested_ is set.
  std::atomic<std::uint32_t> active_settlements_{0};
  struct alignas(64) DefragRuntimeConfig {
    std::atomic<bool> paused_{false};
    std::atomic<unsigned> max_active_per_device_{1};
    std::atomic<std::uint32_t> block_sleep_ms_{0};
    std::atomic<std::uint32_t> record_sleep_us_{0};
  } defrag_config_;
  // The share that currently qualifies for every caller. It rises only when an
  // allocation would otherwise be refused.
  static constexpr std::array<std::uint32_t, 4> kDefragLiveLimits{
      kDefragMaxLivePermille, 625, 750, 875};
  std::atomic<std::uint32_t> defrag_live_limit_{kDefragLiveLimits.front()};
  std::atomic<bool> defrag_limit_raising_{false};
  struct alignas(64) TombRaiderRuntimeConfig {
    // Even values are stable scheduler generations; odd means a worker-0
    // configuration update is publishing new fields.
    std::atomic<std::uint64_t> generation_{2};
    std::atomic<std::uint64_t> interval_ms_{0};
    std::atomic<std::uint32_t> block_sleep_ms_{0};
    std::atomic<std::uint32_t> daily_second_{0};
    std::atomic<TombRaiderMode> mode_{TombRaiderMode::kOff};
    std::atomic<TombRaiderMode> last_mode_{TombRaiderMode::kInterval};
  } tomb_raider_config_;
  static_assert(sizeof(TombRaiderRuntimeConfig) == 64);
  AsyncNotification tomb_raider_round_finished_;
  std::atomic<bool> tomb_raider_running_{false};
  std::atomic<bool> tomb_raider_startup_complete_{false};
  std::atomic<bool> tomb_raider_population_complete_{true};
  std::atomic<std::uint64_t> tomb_raider_population_generation_{0};
  std::atomic<std::size_t> tomb_raider_population_holds_{0};
  // Index replacement on any worker invalidates a whole-engine proof, even
  // source-local Redis Cluster FLUSH that does not advance a global DB epoch.
  std::atomic<std::uint64_t> tomb_raider_index_generation_{0};
  // Worker 0 owns session -> generation holds. Only the newest successful
  // replacement may certify completeness; cancelling an older hold cannot
  // reopen admission underneath a newer one.
  absl::flat_hash_map<std::uint64_t, std::uint64_t>
      tomb_raider_population_changes_;
  std::atomic<std::uint64_t> tomb_raider_rounds_{0};
  std::atomic<std::uint64_t> tomb_raider_memory_rounds_{0};
  std::atomic<std::uint64_t> tomb_raider_space_rounds_{0};
  // Writes and deletions that found no free block.
  std::atomic<std::uint64_t> refused_writes_{0};
  std::atomic<std::uint64_t> tomb_raider_reaped_{0};
  std::atomic<std::uint64_t> tomb_raider_refreshed_{0};
  std::vector<std::unique_ptr<WorkerStore>> stores_;
  std::unique_ptr<CoroutineBarrier> open_barrier_;
  std::unique_ptr<CoroutineBarrier> checkpoint_consumed_barrier_;
  std::unique_ptr<CoroutineBarrier> checkpoint_capacity_loaded_barrier_;
  std::unique_ptr<CoroutineBarrier> checkpoint_capacity_ready_barrier_;
  std::unique_ptr<CoroutineBarrier> checkpoint_indexes_preallocated_barrier_;
  std::unique_ptr<CoroutineBarrier> checkpoint_indexes_ready_barrier_;
  std::unique_ptr<CoroutineBarrier> checkpoint_loaded_barrier_;
  std::unique_ptr<CoroutineBarrier> checkpoint_index_validated_barrier_;
  std::unique_ptr<CoroutineBarrier> metadata_barrier_;
  std::unique_ptr<CoroutineBarrier> checkpoint_retired_barrier_;
  std::unique_ptr<CoroutineBarrier> indirect_key_recovery_barrier_;
  std::unique_ptr<CoroutineBarrier> indirect_key_identity_barrier_;
  std::unique_ptr<CoroutineBarrier> recovery_barrier_;
  // First-pass counts become immutable at recovery_barrier_. A window
  // finishes on every worker before the next can deliver more candidates.
  std::unique_ptr<std::atomic<std::uint64_t>[]> recovery_group_counts_;
  std::atomic<std::uint64_t> recovery_group_arrivals_{0};
  std::atomic<bool> recovery_group_failed_{false};
  std::unique_ptr<CoroutineBarrier> recovery_groups_barrier_;
  std::unique_ptr<CoroutineBarrier> recovery_accounting_barrier_;
  std::unique_ptr<CoroutineBarrier> free_list_barrier_;
  std::unique_ptr<CoroutineBarrier> orphan_extent_barrier_;
  std::unique_ptr<CoroutineBarrier> shutdown_recovery_ready_barrier_;
  std::unique_ptr<CoroutineBarrier> shutdown_recovery_published_barrier_;
  std::unique_ptr<CoroutineBarrier> shutdown_checkpoint_ready_barrier_;
  std::unique_ptr<CoroutineBarrier> shutdown_checkpoint_tx_cleaned_barrier_;
  std::unique_ptr<CoroutineBarrier> shutdown_checkpoint_refrozen_barrier_;
  std::unique_ptr<CoroutineBarrier> shutdown_checkpoint_built_barrier_;
  std::unique_ptr<CoroutineBarrier> shutdown_checkpoint_published_barrier_;
  std::atomic<std::uint64_t> recovery_scanned_blocks_{0};
  std::atomic<std::uint64_t> recovery_scanned_records_{0};
  std::atomic<std::uint64_t> recovery_max_txid_{0};
  // Cold-path reduction over every scanned record/block. After the recovery
  // barrier it seeds each worker's non-atomic striped LSN sequence.
  std::atomic<std::uint64_t> recovery_max_lsn_{0};
  // The queue owner is the sole writer. Keep these observations until engine
  // destruction so shutdown and diagnostics can read them across worker
  // teardown.
  struct alignas(kCacheLineBytes) TxCommitCounters {
    std::atomic<std::uint64_t> active_{0};
    std::atomic<std::uint64_t> depth_{0};
    std::atomic<std::uint64_t> peak_{0};
  };
  std::vector<TxCommitCounters> tx_commit_counters_;
  std::atomic<std::uint64_t> tx_commit_batches_{0};
  std::atomic<std::uint64_t> tx_commit_batch_transactions_{0};
  std::atomic<std::uint64_t> tx_commit_input_fences_{0};
  std::atomic<std::uint64_t> tx_commit_merged_fences_{0};
  std::atomic<std::uint64_t> tx_commit_backpressure_waits_{0};
  std::atomic<std::uint64_t> tx_commit_retries_{0};
  std::atomic<bool> tx_commit_failed_{false};
  std::atomic<bool> shutdown_started_{false};
  // Each scanner owns one slot until the prerequisite barrier. Worker 0
  // merges them before the identity barrier publishes the read-only index.
  std::vector<RecoveryDecisions> scanner_decisions_;
  RecoveryDecisions recovery_decisions_;
  std::atomic<std::uint64_t> recovery_scanned_allocated_{0};
  // Blocks the loaded scan bitmaps mark as allocated, summed over all devices
  // in Prepare. This is the recovery scan's real workload.
  std::uint64_t recovery_allocated_blocks_ = 0;
  std::atomic<std::int64_t> recovery_next_log_ms_{0};
  std::atomic<bool> recovery_complete_logged_{false};
  // A structurally invalid checkpoint can leave a validated prefix installed
  // before ordinary recovery takes over. Workers use this flag to materialize
  // winner-order markers for that prefix before scanning record bodies.
  std::atomic<bool> checkpoint_load_fell_back_{false};
  std::int64_t recovery_started_ms_ = 0;
  static constexpr std::size_t kDefragReserveBlocksPerDevice = 8;
  std::array<std::atomic<std::uint64_t>, kLogicalDatabaseCount> db_epochs_{};
  std::array<std::atomic<std::uint64_t>, kLogicalStorageShards>
      remote_replication_epochs_{};
  // Runtime translation installed with a promoted replica root. Source DB
  // epochs can be lower than this node's pre-existing local epoch.
  std::array<std::atomic<std::uint64_t>, kLogicalDatabaseCount>
      replica_source_db_epochs_{};
  // Allocates one identity for each cross-flow DB control barrier. It is
  // scoped to the in-memory replication history; a restart changes history
  // id, so it does not need persistence.
  std::atomic<std::uint64_t> next_replication_control_id_{1};
  std::atomic<std::uint64_t> next_replication_ephemeral_id_{1};
  // Replica control rendezvous collapses all source-flow copies before
  // entering storage. Per-DB async gates serialize the resulting epoch
  // installation against another control apply; they are cold-path and not a
  // global mutex.
  std::array<AsyncMutex, kLogicalDatabaseCount> replica_db_epoch_mutexes_;
  std::atomic<unsigned> active_defrags_{0};
#if LAVIK_FAULTS_ENABLED
  // Synchronous owner-side injection after a staging-release pin snapshot.
  // Models a remote unpin without OS scheduling; absent in production builds.
  std::function<void()> staging_release_count_test_hook_;
#endif
  std::atomic<unsigned> active_flushes_{0};
  // FlushForShutdown watches for successful writes and syncs of both data
  // and headers. Only changes in the count during shutdown matter.
  std::atomic<std::uint64_t> flush_progress_{0};
  // Extent reclaims in flight (from the moment they are spawned): the block
  // allocator must not report the device full while one may still free space.
  std::atomic<unsigned> active_extent_reclaims_{0};
  std::atomic<unsigned> active_archive_retirements_{0};
  std::atomic<std::uint64_t> space_reclaim_generation_{0};
  std::atomic<std::uint32_t> tx_cleaner_cooldown_ms_{60'000};
  // Actual round results remain visible to grouped writes until a later
  // successful or retryable round clears them; this is not a permanent fence.
  std::atomic<absl::StatusCode> tx_cleaner_error_{absl::StatusCode::kOk};
  std::atomic<std::uint64_t> tx_promotion_rewind_generation_{0};
#if LAVIK_FAULTS_ENABLED
  // Substitute only the physical round, preserving its scheduling, retry,
  // result publication and lifecycle behavior in deterministic runtime tests.
  std::function<Task<absl::Status>()> tx_cleaner_round_for_test_;
  // Observe the runner's planned retry delay without replacing its timers or
  // round execution. Also reports a runtime configuration shortening a wait.
  std::function<void(std::uint64_t)> tx_cleaner_retry_delay_for_test_;
  // Replace only the physical scan, retaining promotion validation, progress
  // tracking and destination durability waits in deterministic runtime tests.
  std::function<Task<absl::Status>()> tx_promotion_scan_for_test_;
#endif
  std::atomic<std::int64_t> tx_cleaner_next_run_ms_{0};
  std::atomic<bool> tx_cleaner_dirty_{true};
  // The current round left a block in place because its records are unreadable.
  std::atomic<bool> tx_cleaner_unreadable_{false};
  std::atomic<bool> tx_cleaner_running_{false};
  // Completion changes even if another physical round starts immediately;
  // allocator waiters must not mistake running false->true for the same round.
  std::atomic<std::uint64_t> tx_cleaner_completed_rounds_{0};
  // Whether the last completed round retired a block.
  std::atomic<bool> tx_cleaner_progressed_{false};
  // A writer needs space or a block was sealed while the driver pauses.
  std::atomic<bool> tx_cleaner_wanted_{false};
  // The driver pauses longer than after a round that freed something.
  std::atomic<bool> tx_cleaner_long_pause_{false};
  // A deletion waits for the block that SealSparseTxBlock has closed.
  std::atomic<bool> tx_block_handover_{false};
  std::atomic<std::uint64_t> tx_cleaner_capacity_generation_{0};
  std::atomic<bool> tx_cleaner_scheduled_{false};
  std::atomic<std::uint64_t> tx_cleaner_rounds_{0};
  std::atomic<std::uint64_t> tx_cleaner_failures_{0};
  std::atomic<std::uint64_t> tx_cleaner_retired_blocks_{0};
  std::atomic<bool> shutdown_flush_requested_{false};
  std::atomic<unsigned> shutdown_flush_completed_{0};
  std::atomic<bool> shutdown_flush_failed_{false};
};

}  // namespace lavik::storage
