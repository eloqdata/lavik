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

#include <array>
#include <atomic>
#include <cassert>
#include <chrono>
#include <coroutine>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "absl/container/inlined_vector.h"
#include "absl/status/statusor.h"
#include "bycorf/runtime/task.h"
#include "lavik/lease_deadline.h"
#include "lavik/memory.h"
#include "lavik/read_trace.h"
#include "lavik/set_trace.h"
#include "lavik/storage/buffer_pool.h"
#include "lavik/storage/collection_page.h"
#include "lavik/storage/data_file_lock.h"
#include "lavik/storage/detail/record_location.h"
#include "lavik/storage/detail/transaction_lease.h"
#include "lavik/storage/expiration_options.h"
#include "lavik/storage/flush_policy.h"
#include "lavik/storage/format.h"
#include "lavik/storage/packed_values.h"
#include "lavik/storage/read_flight.h"
#include "lavik/storage/record_block_flush.h"
#include "lavik/storage/sorted_set.h"

namespace bycorf {
class Worker;
}  // namespace bycorf

namespace lavik {
class ReplicationHistory;
struct OnlineLatencyTrace;
}  // namespace lavik

namespace lavik::object_store {
class DatabaseArchive;
}  // namespace lavik::object_store

namespace lavik::storage {

class InlineRecordPayload;

struct StorageEngineOptions {
  // Runtime databases [0, database_count_). Cluster servers use only DB0;
  // durable and replication epoch metadata retain all 16 database slots.
  std::uint8_t database_count_ = kLogicalDatabaseCount;
  std::vector<std::string> data_files_{"lavik.data"};
  // Locks on data_files_ when the caller already took them. Otherwise the
  // engine takes them, waiting this long for a previous owner. The wait covers
  // writes that a killed process left in the kernel; past it, startup fails.
  std::shared_ptr<const DataFileLocks> data_file_locks_;
  std::chrono::milliseconds data_file_lock_wait_{10'000};
  // Logically resets every configured device by erasing its fixed metadata
  // before assigning a fresh storage-set identity. Data blocks are left
  // physically intact but become unreachable.
  bool reset_data_files_ = false;
  // Startup-only write policy for data records and value/key extents. Readers
  // use each persisted object's CRC flag, including after a policy change.
  bool record_crc_ = false;
  // Initial value for the runtime checkpoint setting. It controls checkpoint
  // consumption during startup and can be changed before the next clean
  // shutdown through CONFIG once request serving begins.
  bool shutdown_checkpoint_ = false;
  // Maximum partial-block age before periodic flushing requests submission.
  std::uint32_t flush_max_ms_ = 100;
  // Client writes wait while the worker's oldest unflushed record is older
  // than this. Zero never waits for age, only for write buffers.
  std::uint32_t unflushed_write_max_ms_ = 0;
  // Delay between idle transaction-cleaner checks. Sealed work keeps draining
  // independently, with bounded retries when pins or leases prevent progress.
  // Zero disables online cleaning; runtime CONFIG can change this setting.
  std::uint32_t tx_cleaner_cooldown_ms_ = 60'000;
  // Dirty bytes that request a flush without waiting for the age timer. A
  // ready snapshot submits its available bytes, up to the independent I/O cap;
  // timer, durability and shutdown flushes also submit smaller dirty prefixes.
  // Also bounds each awaited record-block read during defrag and transaction
  // cleaning. Startup validates power-of-two direct-I/O alignment.
  std::size_t flush_size_bytes_ = 128 * 1024;
  // Bound each data submission in a block or payload extent flush. The
  // commit header remains a single, separate write after data is durable.
  std::size_t max_flush_write_bytes_ = kDefaultMaxFlushWriteBytes;
  // Maximum concurrent record, transaction and indirect-key flushes per
  // worker. One additional ordinary block can accept appends during rollover.
  unsigned flush_depth_ = 1;
  // Bounded, per-worker staging memory for commands waiting to enter the
  // shared in-memory replication backlog.
  std::size_t replication_publish_queue_bytes_ = 16ULL * 1024 * 1024;
  // Initial retention policy for a backlog pinned by an online consumer.
  // Runtime CONFIG changes wake any publisher waiting under the old policy.
  bool replication_backlog_backpressure_ = true;
  bool expiration_authority_ = true;
  ActiveExpirationOptions active_expiration_;
  // Full-disk sweep retiring tombstones no surviving record needs. Zero
  // disables it.
  std::uint32_t tomb_raider_interval_ms_ = 86'400'000;
  // Pause after each block the sweep reads, capping its share of disk
  // bandwidth so online traffic keeps its latency.
  std::uint32_t tomb_raider_sleep_ms_ = 10;
  // Maximum number of block relocations allowed to run concurrently on one
  // device. This cannot exceed the eight-block per-device defrag reserve.
  unsigned defrag_max_active_per_device_ = 8;
  // Asynchronous cooldown after a relocation pass. The pass keeps its device
  // permit while suspended so another worker cannot bypass device pacing.
  std::uint32_t defrag_sleep_ms_ = 0;
  // Asynchronous pacing between records within one block relocation. Zero
  // keeps the cooperative-yield-only behavior.
  std::uint32_t defrag_record_sleep_us_ = 0;
  // Queue candidates without starting relocation jobs. Runtime DEFRAG RESUME
  // releases the queued work.
  bool defrag_paused_ = false;
  RegisteredBufferPoolOptions buffers_{};
  // Optional ordinary-block mirror, invoked after both local syncs and before
  // flush completion, with the store lock released. Fragments of a block
  // arrive in order. When flush_depth_ exceeds one, callbacks for
  // different ordinary blocks can overlap on their owner worker.
  // A terminal error latches the writer's existing flush failure.
  std::function<bycorf::Task<absl::Status>(RecordBlockFlush)>
      record_block_flush_;
  // Optional publisher for the transaction stream (tagged participant values
  // and commit decisions). Route every transaction allocation to its own
  // writer. Its acknowledgement participates in the native durability fence.
  std::function<bycorf::Task<absl::Status>(RecordBlockFlush)>
      transaction_block_flush_;
  // Publishes indirect-key blocks and payload extents while their buffers are
  // pinned. Completion precedes the referencing user record or system root.
  std::function<bycorf::Task<absl::Status>(RecordBlockFlush)>
      dependency_block_flush_;
  // The server owns the configured archive until all workers have stopped.
  // Epoch and system-root pages are published after their local sync.
  const object_store::DatabaseArchive* archive_ = nullptr;
};

// Runtime pacing for the worker-local expiration/index-maintenance coroutine.
enum class ActiveExpirationConfigKey : std::uint8_t {
  kIntervalMs,
  kMapStepsPerCycle,
  kDeletesPerCycle,
  kIndexMaintenanceStepsPerCycle,
  kMaxBacklogFactor,
};

enum class DefragConfigAction : std::uint8_t {
  kPause,
  kResume,
  kMaxActivePerDevice,
  kBlockSleep,
  kRecordSleep,
};

struct DefragConfigUpdate {
  DefragConfigAction action_ = DefragConfigAction::kMaxActivePerDevice;
  std::uint64_t value_ = 0;
};

struct DefragTotals {
  bool paused_ = false;
  unsigned max_active_per_device_ = 0;
  std::uint32_t block_sleep_ms_ = 0;
  std::uint32_t record_sleep_us_ = 0;
  unsigned active_ = 0;
  unsigned pending_ = 0;
  // Share of live bytes up to which a block is compacted.
  std::uint32_t live_limit_permille_ = 0;
};

// Cold-path observability for tests and operators that need to know whether
// quiescent acknowledged writes crossed their crash-durability boundary.
// Dirty bytes include queued and in-flight block flushes. Pending transaction
// commits cover the interval between acknowledging a tagged write and
// appending its commit decision (and awaiting deferred/grouped decisions).
// Completion requires !pending() && !failed_; snapshots during writes are
// observations rather than a per-command durability barrier.
struct StorageDurabilityStats {
  std::uint64_t dirty_staging_bytes_ = 0;
  // Age of the oldest record counted in dirty_staging_bytes_, over all workers.
  std::uint64_t oldest_unflushed_ms_ = 0;
  // Active per-worker flush runners, not queued blocks or individual I/Os.
  unsigned flushes_pending_ = 0;
  std::uint64_t tx_commits_pending_ = 0;
  // Latched for this engine's lifetime; zero pending alone is not success.
  bool failed_ = false;

  bool pending() const noexcept {
    return dirty_staging_bytes_ != 0 || flushes_pending_ != 0 ||
           tx_commits_pending_ != 0;
  }
};

inline constexpr std::size_t kMaxFunctionCatalogBytes =
    1ULL * 1024 * 1024 * 1024;

// A process-local reference to one crash-durable catalog generation. It is
// deliberately not a replication identity: peers continue to exchange the
// original Redis Function command and derive their own local generation.
struct CatalogDurabilityToken {
  std::uint64_t catalog_generation_ = 0;
  std::uint64_t dump_crc64_ = 0;

  bool operator==(const CatalogDurabilityToken&) const noexcept = default;
};

struct RecoveredFunctionCatalog {
  std::string dump_;
  CatalogDurabilityToken token_{};
};

// The frontier is the next incomplete event on every flow. Storage treats the
// context and accumulator as opaque bytes while enforcing the durability
// barrier that promotion needs before authority can move.
struct DurabilityFrontier {
  std::string history_context_;
  std::vector<std::uint64_t> flow_cursors_;

  bool operator==(const DurabilityFrontier&) const = default;
};

struct PopulationToken {
  // Identifies the locally durable key population installed by a completed
  // full sync. Zero is the sentinel for "no population eligible to promote".
  std::uint64_t generation_ = 0;
  std::uint64_t digest_ = 0;

  bool operator==(const PopulationToken&) const noexcept = default;
};

struct PromotionBase {
  // All fields describe one atomically captured parent state. The storage
  // commit accepts it only while the referenced local population and catalog
  // tokens are still current.
  std::string group_id_;
  std::string parent_history_id_;
  DurabilityFrontier parent_frontier_;
  PopulationToken population_token_{};
  CatalogDurabilityToken catalog_token_{};
  std::string storage_accumulator_;

  bool operator==(const PromotionBase&) const = default;
};

// Durable population scope and a one-use clean-shutdown certificate. Both
// payloads belong to Replication; Storage binds them to its atomically selected
// population/catalog roots. An empty proof permits operator recovery only.
struct PopulationRecoveryRecord {
  std::string identity_;
  std::string clean_proof_;
  PopulationToken population_token_{};
  CatalogDurabilityToken catalog_token_{};

  bool operator==(const PopulationRecoveryRecord&) const = default;
};

enum class TombRaiderMode : std::uint8_t {
  kOff,
  kInterval,
  kDaily,
};

enum class TombRaiderConfigAction : std::uint8_t {
  kOff,
  kOn,
  kInterval,
  kBlockSleep,
  kDaily,
};

struct TombRaiderConfigUpdate {
  TombRaiderConfigAction action_ = TombRaiderConfigAction::kOff;
  std::uint64_t value_ = 0;
};

struct TombRaiderTotals {
  std::uint64_t rounds_ = 0;
  // Rounds started outside the schedule because memory was nearly full.
  std::uint64_t memory_rounds_ = 0;
  // Rounds started outside the schedule because the device was full.
  std::uint64_t space_rounds_ = 0;
  std::uint64_t reaped_ = 0;
  std::uint64_t refreshed_ = 0;
  std::uint64_t interval_ms_ = 0;
  std::uint32_t block_sleep_ms_ = 0;
  std::uint32_t daily_second_ = 0;
  TombRaiderMode mode_ = TombRaiderMode::kOff;
  bool enabled_ = false;
  bool running_ = false;
  // Eligibility includes operator configuration, but not the next due time.
  bool eligible_ = false;
  std::string_view blocked_reason_ = "startup";
};

struct TxCleanerTotals {
  std::uint64_t rounds_ = 0;
  std::uint64_t failures_ = 0;
  std::uint64_t retired_blocks_ = 0;
  std::uint32_t cooldown_ms_ = 0;
  // Occupied Tx-record bytes in sealed, unreclaimed blocks across workers.
  std::uint64_t tx_backlog_bytes_total_ = 0;
  // Largest such backlog on one worker. Neither byte gauge is an admission
  // threshold, block count, or estimate of retained metadata memory.
  std::uint64_t tx_backlog_bytes_max_ = 0;
  bool running_ = false;
};

struct TxCommitBatchTotals {
  // Counted when dequeued for processing, before durability succeeds.
  std::uint64_t batches_ = 0;
  std::uint64_t transactions_ = 0;
  std::uint64_t input_fences_ = 0;
  std::uint64_t merged_fences_ = 0;
  // Process-wide queued receipts; dequeued, in-flight batches are excluded.
  std::uint64_t queue_depth_ = 0;
  // Historical depth per queue owner, indexed by worker ID, since startup.
  std::vector<std::uint64_t> worker_queue_peaks_;
  // Enqueues that encountered the local watermark, not time spent waiting.
  std::uint64_t backpressure_waits_ = 0;
  // Additional commit attempts after a foreground capacity failure.
  std::uint64_t retries_ = 0;
  // Per-worker threshold: not a denominator for the process-wide depth.
  std::uint64_t queue_high_watermark_ = 0;
};

// Shared cold-path diagnostics for INFO and Prometheus. Each field retains its
// source's observation semantics; this is not an atomic cross-worker cut.
// Storage counters are reinitialized with the engine; CONFIG RESETSTAT does
// not clear them. An initialized idle engine reports zero pending work.
struct StorageDiagnosticsSnapshot {
  TxCleanerTotals tx_cleaner_;
  TxCommitBatchTotals tx_commit_batches_;
  StorageDurabilityStats durability_;
  ReadFlightStats read_flights_;
  std::uint64_t read_flights_pending_ = 0;
  std::uint64_t read_flight_waiters_pending_ = 0;
  std::uint64_t read_flight_eligible_attempts_ = 0;
  std::uint64_t read_flight_metadata_bypass_ = 0;
  std::uint64_t shared_read_bytes_ = 0;
  // Sum of owner high-water marks, not a simultaneous process-wide peak.
  std::uint64_t shared_read_peak_bytes_ = 0;
  // Current nesting depth of explicit expiration pauses, not pause events.
  std::uint32_t expiration_pause_count_ = 0;
};

struct StorageDeviceMetrics {
  std::string path_;
  std::uint64_t device_id_ = 0;
  std::uint64_t capacity_bytes_ = 0;
  // Space available to foreground writes after preserving the defrag reserve.
  std::uint64_t available_bytes_ = 0;
  // Free blocks that stay unused until a restart because of a read error.
  std::uint64_t quarantined_blocks_ = 0;
  std::optional<std::uint64_t> filesystem_available_bytes_;
};

struct StorageReplicationLogMetrics {
  unsigned worker_id_ = 0;
  std::uint64_t floor_lsn_ = 1;
  std::uint64_t tail_lsn_ = 0;
  std::uint64_t coverage_revocations_ = 0;
  std::uint64_t backpressure_waits_ = 0;
  std::size_t chunk_count_ = 0;
  std::size_t capacity_bytes_ = 0;
  std::size_t publish_queue_bytes_ = 0;
  std::size_t publish_queue_capacity_bytes_ = 0;
  std::size_t fullsync_publish_queue_bytes_ = 0;
  std::size_t fullsync_publisher_admitted_bytes_ = 0;
  std::size_t fullsync_publish_queue_capacity_bytes_ = 0;
  std::size_t fullsync_session_count_ = 0;
  std::size_t pinned_cursors_ = 0;
  std::uint64_t fullsync_backpressure_waits_ = 0;
  bool active_ = false;
  bool backpressured_ = false;
};

// Copied on the submitting worker during the existing diagnostics visit.
// Hot-path counters remain worker-local; collection adds no shared atomics.
struct StorageReadFlightMetrics {
  unsigned worker_id_ = 0;
  ReadFlightStats stats_;
  std::uint64_t pending_ = 0;
  std::uint64_t waiters_pending_ = 0;
  std::uint64_t eligible_attempts_ = 0;
  std::uint64_t metadata_bypass_ = 0;
  std::uint64_t shared_bytes_ = 0;
  std::uint64_t shared_peak_bytes_ = 0;
};

struct StorageMetricsSnapshot {
  std::vector<StorageDeviceMetrics> devices_;
  std::vector<StorageReplicationLogMetrics> replication_logs_;
  std::vector<StorageReadFlightMetrics> read_flights_;
  StorageDiagnosticsSnapshot diagnostics_;
};

struct ScanBatch {
  std::uint64_t cursor_ = 0;
  std::vector<std::string> keys_;
  std::vector<ValueType> value_types_;
  std::vector<std::size_t> value_bytes_;
};

// Completes inline when a partition scan only touches the in-memory index.
// A nested Task is created only for the uncommon path that must materialize
// an out-of-index key from storage.
class ScanPartitionAwaitable {
 public:
  using Result = absl::StatusOr<ScanBatch>;
  using PendingTask = bycorf::Task<Result>;

  explicit ScanPartitionAwaitable(Result ready) : ready_(std::move(ready)) {}
  explicit ScanPartitionAwaitable(PendingTask pending)
      : pending_(std::move(pending)) {}

  ScanPartitionAwaitable(ScanPartitionAwaitable&&) noexcept = default;
  ScanPartitionAwaitable& operator=(ScanPartitionAwaitable&&) noexcept =
      default;
  ScanPartitionAwaitable(const ScanPartitionAwaitable&) = delete;
  ScanPartitionAwaitable& operator=(const ScanPartitionAwaitable&) = delete;

  bool await_ready() const noexcept { return ready_.has_value(); }

  std::coroutine_handle<> await_suspend(
      std::coroutine_handle<> awaiting) noexcept {
    assert(pending_.has_value());
    pending_awaiter_.emplace(std::move(*pending_).operator co_await());
    return pending_awaiter_->await_suspend(awaiting);
  }

  Result await_resume() {
    if (ready_.has_value()) return std::move(*ready_);
    assert(pending_awaiter_.has_value());
    return pending_awaiter_->await_resume();
  }

 private:
  std::optional<Result> ready_;
  std::optional<PendingTask> pending_;
  std::optional<typename PendingTask::Awaiter> pending_awaiter_;
};

struct SnapshotRecord {
  enum class Kind : std::uint8_t {
    kValue = 1,
    kDelete = 2,
    kValueBegin = 3,
    kValueChunk = 4,
    kValueCommit = 5,
  };

  Kind kind_ = Kind::kValue;
  std::uint8_t db_id_ = 0;
  std::uint64_t db_epoch_ = 0;
  std::uint64_t mutation_sequence_ = 0;
  std::uint64_t expire_at_ms_ = 0;
  ValueType value_type_ = ValueType::kNone;
  std::uint64_t logical_size_ = 0;
  std::uint32_t chunk_index_ = 0;
  std::uint32_t chunk_count_ = 0;
  // Source-only handle for pinned external bytes or an immutable grouped
  // collection graph. The latter streams its compatible compact wire image
  // one admitted page at a time; no aggregate value buffer is retained.
  // This handle is never serialized; the sender reads sequential chunks.
  std::uint64_t source_id_ = 0;
  std::uint64_t source_value_bytes_ = 0;
  // Source-local snapshot metadata. This is deliberately not encoded on the
  // replication wire; carrying it through the send ACK avoids hashing every
  // baseline key a second time when coverage advances to TAILING.
  Digest key_digest_{};
  std::string key_;
  std::string value_;
};

// Full-sync values use the same 2 MiB transfer granularity as the ONLINE
// backlog reader. kMaxDataFrame remains only a protocol validation ceiling.
inline constexpr std::size_t kReplicationTransferBytes = 2ULL * 1024 * 1024;
inline constexpr std::size_t kFullSyncReplacementMetadataBytes = 320;

struct PartitionReplicationStart {
  std::uint64_t baseline_version_ = 0;
  std::array<std::uint64_t, 16> db_epochs_{};
};

struct FullSyncSessionStart {
  std::array<std::uint64_t, kLogicalDatabaseCount> db_epochs_{};
};

struct PartitionSnapshotBatch {
  std::uint64_t cursor_ = 0;
  std::vector<SnapshotRecord> records_;
};

struct PartitionFullSyncBatch {
  std::vector<SnapshotRecord> records_;
};

struct ReplicaPartitionReset {
  std::uint16_t partition_id_ = 0;
  std::array<std::uint64_t, kLogicalDatabaseCount> db_epochs_{};
};

struct ReplicaPartitionEpoch {
  std::uint16_t partition_id_ = 0;
  std::uint64_t replication_epoch_ = 0;
};

enum class ReplicationLogState : std::uint8_t {
  kDisabled,
  kActive,
  // The backlog has a gap or an encoding/allocation failure. Primary storage
  // may continue serving, but replicas must use a new full synchronization.
  kInvalid,
};

class ReplicationLogPayloadSource {
 public:
  virtual ~ReplicationLogPayloadSource() = default;
  virtual std::uint64_t size() const noexcept = 0;
  // Must fill output exactly or return an error. The source and any storage it
  // references remain alive until AppendReplicationLog completes.
  virtual bycorf::Task<absl::Status> Read(std::uint64_t offset,
                                          std::span<std::byte> output) = 0;
};

struct ReplicationLogAppend {
  ReplicationEventKind kind_ = ReplicationEventKind::kMutation;
  std::uint16_t partition_id_ = 0;
  std::uint64_t partition_sequence_ = 0;
  // Exactly one payload form is used. A source allows a future external-value
  // extent reader to stream directly into replication blocks; string_view is
  // the zero-extra-copy path for values already resident in the write call.
  std::string_view payload_;
  ReplicationLogPayloadSource* payload_source_ = nullptr;
};

struct ReplicationLogCursor {
  std::uint64_t lsn_ = 1;
  std::uint32_t fragment_index_ = 0;

  bool operator==(const ReplicationLogCursor&) const noexcept = default;
};

struct ReplicationLogFrame {
  ReplicationFrameHeader header_{};
  std::string payload_;
};

struct ReplicationLogBatch {
  ReplicationLogCursor next_{};
  std::vector<ReplicationLogFrame> frames_;
  bool at_tail_ = false;
};

struct ReplicationLogInfo {
  ReplicationLogState state_ = ReplicationLogState::kDisabled;
  std::uint64_t log_epoch_ = 0;
  std::uint64_t floor_lsn_ = 1;
  std::uint64_t tail_lsn_ = 0;
  std::size_t block_count_ = 0;
  std::size_t capacity_bytes_ = 0;
  std::size_t publish_queue_bytes_ = 0;
  std::size_t publish_queue_capacity_bytes_ = 0;
  std::size_t fullsync_publish_queue_bytes_ = 0;
  std::size_t fullsync_publisher_admitted_bytes_ = 0;
  std::size_t fullsync_publish_queue_capacity_bytes_ = 0;
  std::size_t fullsync_session_count_ = 0;
  std::size_t retained_cursor_count_ = 0;
  std::uint64_t coverage_revocations_ = 0;
  std::uint64_t backpressure_waits_ = 0;
  std::uint64_t fullsync_backpressure_waits_ = 0;
  bool capacity_backpressured_ = false;
};

// A value backed by a storage read buffer or a heap assembly output.
// Exclusive results retain a contiguous RESP frame. Shared results retain an
// immutable payload and use per-send framing via network_parts(). Ownership
// lasts through all partial writes and the final network send CQE.
class DiskValue {
 public:
  DiskValue() = default;
  DiskValue(ReadBufferLease lease, std::size_t network_offset,
            std::size_t network_size) noexcept
      : lease_(std::move(lease)),
        network_offset_(static_cast<std::uint32_t>(network_offset)),
        network_size_(static_cast<std::uint32_t>(network_size)) {
    // A direct string GET is bounded by kMaxRecordPayloadBytes (1 GiB);
    // narrowing these offsets keeps the move-only result small as it crosses
    // command coroutine frames without reducing the supported string limit.
    // Collections span multiple records and never use DiskValue for their
    // aggregate encoded size.
    assert(network_offset <= std::numeric_limits<std::uint32_t>::max());
    assert(network_size <= std::numeric_limits<std::uint32_t>::max());
  }

  DiskValue(const DiskValue&) = delete;
  DiskValue& operator=(const DiskValue&) = delete;
  DiskValue(DiskValue&&) noexcept = default;
  DiskValue& operator=(DiskValue&&) noexcept = default;

  // Whether this object owns a read buffer and can be sent as a direct reply.
  bool valid() const noexcept { return lease_.valid(); }
  bool shared() const noexcept { return lease_.shared(); }

  // Exclusive offsets describe an already framed RESP reply. Shared offsets
  // describe only immutable payload; network_parts supplies each sender's
  // header. Keeping the result handle avoids converting exclusive leases twice.
  DiskValue(ReadResultBuffer&& buffer, std::size_t offset,
            std::size_t size) noexcept
      : lease_(std::move(buffer)),
        network_offset_(static_cast<std::uint32_t>(offset)),
        network_size_(static_cast<std::uint32_t>(size)) {
    assert(offset <= std::numeric_limits<std::uint32_t>::max());
    assert(size <= std::numeric_limits<std::uint32_t>::max());
  }

  // Exclusive contiguous-frame fast path. Shared consumers use network_parts.
  std::span<const std::byte> network_bytes() const noexcept {
    assert(!shared());
    auto bytes = lease_.bytes();
    return {bytes.data() + network_offset_, network_size_};
  }

  std::span<const std::byte> value_bytes() const noexcept {
    if (shared()) return lease_.bytes().subspan(network_offset_, network_size_);
    const std::span<const std::byte> frame = network_bytes();
    assert(frame.size() >= 6 && frame.front() == std::byte{'$'});
    std::size_t value_offset = 1;
    while (value_offset < frame.size() &&
           frame[value_offset] != std::byte{'\r'}) {
      ++value_offset;
    }
    assert(value_offset + 3 < frame.size());
    assert(frame[value_offset + 1] == std::byte{'\n'});
    value_offset += 2;
    assert(frame[frame.size() - 2] == std::byte{'\r'});
    assert(frame.back() == std::byte{'\n'});
    return frame.subspan(value_offset, frame.size() - value_offset - 2);
  }

  // The caller keeps header, these views, and this DiskValue alive until the
  // entire vectored write finishes. Exclusive results return one nonempty span.
  std::array<std::span<const std::byte>, 3> network_parts(
      std::span<std::byte, 32> header) const noexcept;
  // Aggregating consumers explicitly own a copy; direct GET never uses this.
  void AppendNetworkBytes(std::string& output) const;

 private:
  ReadResultBuffer lease_;
  std::uint32_t network_offset_ = 0;
  std::uint32_t network_size_ = 0;
};

// The two offsets describe an exclusive frame or a shared payload. Keep this
// move-only carrier small as it crosses GET's coroutine chain; framing a shared
// reply uses storage in the send coroutine instead of enlarging every result.
static_assert(sizeof(DiskValue) == 40);

// One string lookup in a pre-locked, worker-local batch. BatchGetLocked keeps
// the storage pipeline inside one coroutine and fans ordinary disk reads into
// one completion barrier instead of spawning one coroutine per key.
struct BatchGetRequest {
  std::string_view key_;
  Digest digest_{};
};

using BatchGetValue = absl::StatusOr<std::optional<std::string>>;

enum class SetCondition : std::uint8_t {
  kNone,
  kIfAbsent,
  kIfPresent,
};

struct SetOptions {
  // Group the flags before the timestamps to keep this object compact in
  // the storage command coroutine shared by SET and GET.
  SetCondition condition_ = SetCondition::kNone;
  bool keep_ttl_ = false;
  bool return_old_value_ = false;
  // Absolute Unix time in milliseconds. Zero clears the TTL unless
  // keep_ttl_ is set.
  std::uint64_t expire_at_ms_ = 0;
  // Time at which the old value must be live. Zero uses the current clock.
  std::uint64_t now_ms_ = 0;
};
static_assert(sizeof(SetOptions) <= 24);

struct SetResult {
  bool applied_ = false;
  std::optional<DiskValue> old_value_;
};

// An owned command handed from command dispatch to the per-worker asynchronous
// replication publisher. A large canonical argument may require one owned
// staging string; that string is subsequently moved into the queue.
struct ReplicationCommandAppend {
  ReplicationEventKind kind_ = ReplicationEventKind::kMutation;
  std::uint8_t db_id_ = 0;
  std::uint16_t partition_id_ = 0;
  // Set by in-place mutations that observed a live, persistent predecessor
  // under key admission. Retries must use the new incarnation's observation.
  bool persistent_predecessor_ = false;
  // Set by the same mutations when they found no live key. A replica can still
  // hold an expired one, so the event has to delete it first.
  bool absent_predecessor_ = false;
  std::uint64_t partition_sequence_ = 0;
  // Lifetime-only ownership of already-admitted canonical storage. Shared
  // full-sync copies keep the same charge alive without re-admitting it;
  // declare it before the arguments so their buffers die before the charge.
  std::shared_ptr<const void> retained_owner_{};
  std::vector<std::string> args_;
};

// Accounts an accepted command's vector/string capacities without another
// soft-budget admission. Existing captured ownership is preserved. A physical
// copy must clear retained_owner_ before calling this for its distinct buffers.
void AccountReplicationCommand(ReplicationCommandAppend* command);

// Conservative owner/ring metadata included in each command's fixed staging
// waterline. Compile-time checks beside both queue types keep this allowance
// from silently falling below their inline node footprint.
inline constexpr std::size_t kReplicationPublisherItemMetadataBytes = 256;

// Returns the queue-budget footprint of one staged replication command.
// This deliberately uses stable C++ object sizes rather than allocator size
// classes: the fixed queue budget absorbs allocator rounding while high-arity
// commands still pay for every owned string element. nullopt means overflow.
std::optional<std::size_t> ReplicationCommandStagingBytes(
    std::span<const std::string> args) noexcept;
std::optional<std::size_t> ReplicationCommandStagingBytes(
    std::span<const std::string_view> args) noexcept;
// Equivalent estimate for packed arguments, without materializing a view array.
// argument_bytes is the sum of payload lengths, excluding wire framing.
std::optional<std::size_t> ReplicationCommandStagingBytes(
    std::size_t argument_count, std::size_t argument_bytes) noexcept;

struct FullSyncPublishItem {
  std::uint64_t id_ = 0;
  std::shared_ptr<const ReplicationCommandAppend> command_;
  std::optional<SnapshotRecord> record_;
};

struct FullSyncPublishQueueInfo {
  std::size_t queued_items_ = 0;
  // The part of `queued_items_` that has to be read before it can be sent.
  std::size_t queued_records_ = 0;
  // Includes the credit of replacements that are still outside the queue.
  std::size_t queued_bytes_ = 0;
  std::size_t admitted_bytes_ = 0;
  std::size_t capacity_bytes_ = 0;
};

struct ReplicationPublisherAdmission {
  struct UnstartedGuard {
    std::uint64_t session_id_ = 0;
    std::uint16_t partition_id_ = 0;
    std::uint8_t db_id_ = 0;
  };

  std::uint64_t log_epoch_ = 0;
  std::vector<std::uint64_t> fullsync_session_ids_;
  std::vector<UnstartedGuard> fullsync_unstarted_guards_;
};

// One stable priority is shared by every participant of an admission attempt
// and retained across retries. Uncontended single-worker admission needs none.
absl::StatusOr<std::uint64_t> NextReplicationPublisherPriority();

// Intrusive, worker-local admission intent. The coordinator owns this node and
// must keep its address stable until FinishReplicationPublisherAdmission and
// every outstanding call using the node have returned.
// A granted tentative reservation retains its intent until all participants
// have granted, or its token is returned before waiting and retrying.
struct ReplicationPublisherWaiter {
  std::uint64_t priority_ = 0;
  ReplicationPublisherWaiter* previous_ = nullptr;
  ReplicationPublisherWaiter* next_ = nullptr;
  bool queued_ = false;
};

// One command whose backlog-owned and full-sync-owned copies were allocated
// before the associated mutation became durable. Publishing only moves these
// values into queue slots already reserved by ReplicationPublisherAdmission.
struct PreparedReplicationCommandPublication {
  std::optional<ReplicationCommandAppend> backlog_command_;
  std::shared_ptr<const ReplicationCommandAppend> fullsync_command_;

  PreparedReplicationCommandPublication() = default;
  PreparedReplicationCommandPublication(
      const PreparedReplicationCommandPublication&) = delete;
  PreparedReplicationCommandPublication& operator=(
      const PreparedReplicationCommandPublication&) = delete;
  PreparedReplicationCommandPublication(
      PreparedReplicationCommandPublication&&) noexcept = default;
  PreparedReplicationCommandPublication& operator=(
      PreparedReplicationCommandPublication&&) noexcept = default;
};

// A history-bound FLUSH barrier prepared before the first epoch write. Each
// worker receives its own payload; publication consumes the value once.
struct PreparedFlushPublication {
  struct Flow {
    std::uint64_t log_epoch_ = 0;
    ReplicationCommandAppend command_;
  };
  std::vector<Flow> flows_;

  PreparedFlushPublication() = default;
  PreparedFlushPublication(const PreparedFlushPublication&) = delete;
  PreparedFlushPublication& operator=(const PreparedFlushPublication&) = delete;
  PreparedFlushPublication(PreparedFlushPublication&&) noexcept = default;
  PreparedFlushPublication& operator=(PreparedFlushPublication&&) noexcept =
      default;
};

// Optional owner-local scope for publisher admission. A simple keyed command
// supplies its exact logical destination so full-sync sessions that have not
// started that (partition, DB) do not backpressure an unrelated write. Complex
// multi-key/control operations omit the scope and reserve conservatively.
struct ReplicationPublisherTarget {
  std::uint16_t partition_id_ = 0;
  std::uint8_t db_id_ = 0;
};

enum class ReplicationTransactionResolution : std::uint8_t {
  kPending,
  kPublish,
  kDiscard,
  // The primary mutation may already be visible, but its canonical payload
  // could not be represented. Every participant invalidates incremental
  // history instead of silently omitting the committed mutation.
  kInvalidate,
};

// Shared by the source workers participating in one cross-key command. Each
// worker queues a reference to the same canonical command while the command
// holds its shard locks; resolution publishes its final contents. A publisher
// then derives one payload record and participant-local marker records from
// the binary metadata. This object is not wire-level commit state.
struct ReplicationTransaction {
  // Charges outlive their buffers and retain the original accounting owner,
  // even when another participant drops the last transaction reference.
  RetainedMemoryCharge retained_charge_;
  std::uint64_t id_ = 0;
  std::uint8_t db_id_ = 0;
  std::vector<unsigned> participants_;
  unsigned payload_flow_ = 0;
  std::string envelope_metadata_;
  std::vector<std::string> command_args_;
  std::atomic<ReplicationTransactionResolution> resolution_{
      ReplicationTransactionResolution::kPending};
};

// Returns the retained footprint of a materialized transaction, including
// both vectors' allocated capacities and heap storage owned by its strings.
std::optional<std::size_t> ReplicationTransactionAllocationBytes(
    std::size_t participant_capacity, std::span<const std::string> prefix,
    const std::vector<std::string>& command_args) noexcept;

enum class ListOperationKind : std::uint8_t {
  kPushLeft,
  kPushRight,
  kPushLeftIfExists,
  kPushRightIfExists,
  kPopLeft,
  kPopRight,
  kLength,
  kIndex,
  kRange,
  kSet,
  kInsertBefore,
  kInsertAfter,
  kRemove,
  kTrim,
  kPosition,
  kMoveWithin,
};

// One single-key List operation. Views remain owned by the command request for
// the lifetime of the awaited call.
struct ListOperation {
  ListOperationKind kind_ = ListOperationKind::kLength;
  // Borrowed by this awaited operation only; never retained by stored values.
  OnlineLatencyTrace* diagnostics_ = nullptr;
  // Single-element pushes need no separate operand allocation. Larger batches
  // spill normally; the bytes remain owned by the awaited command request.
  absl::InlinedVector<std::string_view, 1> values_;
  std::string_view value_;
  std::string_view pivot_;
  std::int64_t first_ = 0;
  std::int64_t second_ = 0;
  std::uint64_t count_ = 0;
  std::int64_t rank_ = 1;
  std::uint64_t max_length_ = 0;
  // Zero uses the current clock.
  std::uint64_t now_ms_ = 0;
  bool count_provided_ = false;
  bool max_length_provided_ = false;
  // Only a single-key command retaining its key intent and database admission
  // may opt into preparing a new value or an existing small inline value
  // outside store state. New values may be prepared directly as grouped pages.
  // Multi-key callers leave this false even when they have no durable tx;
  // storage independently excludes transactions and native candidate/loading.
  bool prepare_unlocked_ = false;
  // A push treats the key as missing and replaces its value of any type, and
  // its deadline, with one write. A refused push leaves the old value alone.
  bool replace_existing_ = false;
  // Only read-only range consumers may opt into immutable page blocks.
  // Internal mutable consumers retain the owned-string representation.
  bool packed_output_ = false;
};

struct ListResult {
  // Grouped results can outlive their source worker's scratch reservation.
  // Destroy reply buffers before returning their retained allowance.
  RetainedMemoryCharge retained_charge_;
  bool key_exists_ = false;
  bool changed_ = false;
  std::uint64_t length_ = 0;
  std::int64_t integer_ = 0;
  std::vector<std::string> values_;
  std::vector<std::int64_t> positions_;
  std::unique_ptr<PackedValues> packed_values_;

  std::size_t value_count() const noexcept {
    return packed_values_ ? packed_values_->values_.size() : values_.size();
  }
  // Views borrow this result and are valid until it is moved or destroyed.
  std::string_view value_view(std::size_t index) const {
    return packed_values_ ? packed_values_->view(index) : values_[index];
  }
};

enum class HashOperationKind : std::uint8_t {
  kSet,
  // Replace an existing Hash's complete field set, preserving its absolute
  // expiry. Missing/expired keys return key_exists_=false without a write.
  kReplaceOnly,
  kSetIfAbsent,
  kGet,
  kGetMany,
  kDelete,
  kLength,
  kExists,
  kGetAll,
  kKeys,
  kValues,
  kStringLength,
  kIncrementInteger,
  kIncrementFloat,
  kRandomFields,
  // One complete routing leaf per call, or the entire compact value. The
  // returned cursor is the next hash prefix, zero at the end. COUNT is a hint.
  kScan,
  kPopRandom,
  // Capture immutable projected bytes for replies that outlive the key hold.
  // with_values_ includes values; the result uses snapshot_ instead of values_.
  kReadSnapshot,
  // Project one encoded leaf (or the complete compact record) in stored order.
  // with_values_ includes values. cursor_ starts at zero and returns the next
  // leaf prefix, or zero when done. Callers must retain the same key hold and
  // nonzero now_ms_ across the entire traversal; this is not a public SCAN
  // cursor.
  kReadPage,
};

// Views remain owned by the command request for the lifetime of the awaited
// call. Writes with values (set, replace and increment) use parallel
// fields_/values_ arrays; field-only operations leave values_ empty.
struct HashOperation {
  HashOperationKind kind_ = HashOperationKind::kLength;
  OnlineLatencyTrace* diagnostics_ = nullptr;
  // Point commands dominate this interface. Inline the common operand pair
  // without retaining a worker-wide scratch buffer across coroutine waits.
  absl::InlinedVector<std::string_view, 1> fields_;
  absl::InlinedVector<std::string_view, 1> values_;
  std::int64_t count_ = 0;
  std::uint64_t cursor_ = 0;
  std::uint64_t scan_count_ = 10;
  // Zero uses the current clock. Streamed commands pin one nonzero timestamp
  // across all batches so a TTL cannot change the announced RESP cardinality.
  std::uint64_t now_ms_ = 0;
  std::string_view match_ = "*";
  bool count_provided_ = false;
  bool with_values_ = false;
  // Like ListOperation::replace_existing_, for kSet.
  bool replace_existing_ = false;
  // Full kKeys/kValues/kGetAll projections may own packed bytes instead of
  // one string per component. Consumers must use HashResult's view accessors.
  // Other operations keep their existing representation, including kReadPage.
  bool packed_output_ = false;
};

// Hash/Set snapshots retain only requested field/value bytes. Keep the name
// for existing snapshot consumers while sharing the byte holder with ranges.
using HashReadSnapshot = PackedValues;

struct HashResult {
  // Page replies can cross worker/coroutine ownership boundaries. Keep this
  // first so the output buffers die before their retained allowance returns.
  RetainedMemoryCharge retained_charge_;
  bool key_exists_ = false;
  bool changed_ = false;
  std::uint64_t length_ = 0;
  std::uint64_t integer_ = 0;
  std::int64_t signed_integer_ = 0;
  std::uint64_t cursor_ = 0;
  std::string scalar_;
  // HGET/HMGET use nullopt for a missing field. HGETALL returns alternating
  // field/value entries; HKEYS and HVALS return one entry per element.
  std::vector<std::optional<std::string>> values_;
  // Used by kReadSnapshot and full projections with packed_output_. The two
  // output representations are mutually exclusive. retained_charge_ owns the
  // snapshot allocation, vector capacities and blocks across worker handoffs.
  std::unique_ptr<HashReadSnapshot> snapshot_;

  // Counts projected components, including missing-field slots. HGETALL has
  // two components per field, regardless of the owned output representation.
  std::size_t value_count() const noexcept {
    return snapshot_ ? snapshot_->values_.size() : values_.size();
  }

  // index must be below value_count(). A missing field remains nullopt; an
  // empty field/value is a present empty view. Views borrow this immutable
  // result and must be consumed before it is moved, mutated or destroyed.
  std::optional<std::string_view> value_view(std::size_t index) const {
    assert(index < value_count());
    if (snapshot_) return snapshot_->view(index);
    if (!values_[index]) return std::nullopt;
    return std::string_view(*values_[index]);
  }
};

// A compact collection is persisted as one type-tagged value record. Sorted
// sets and Streams use this generic callback path. The callback runs while the
// key's exclusive/shared intent
// lock is held, making a decode/modify/encode cycle one atomic Redis command.
// Derived inspection counts accompany a partial image. They are never encoded
// as replacement group contents and are borrowed only during the callback.
struct StreamGroupSummary {
  std::string name_;
  std::uint64_t consumers_ = 0;
  std::uint64_t pending_ = 0;
  std::optional<std::array<std::uint64_t, 2>> first_pending_, last_pending_;
  std::map<std::string, std::uint64_t> consumer_pending_;
};
struct StreamInspection {
  std::uint64_t nodes_ = 0, groups_ = 0;
  std::vector<StreamGroupSummary> summaries_;
};

struct CompactValueView {
  std::string_view encoded_;
  std::uint64_t logical_size_ = 0;
  std::uint64_t expire_at_ms_ = 0;
  // Partial Stream group views retain global length/first-ID for lag estimates.
  std::optional<std::uint64_t> stream_length_ = std::nullopt;
  std::optional<std::array<std::uint64_t, 2>> stream_first_id_ = std::nullopt;
  // Trimming is planned by storage against the complete logical graph after
  // the callback validates syntax and, for XADD, selects the new message ID.
  bool stream_incremental_trim_ = false;
  const StreamInspection* stream_inspection_ = nullptr;
};

// An immutable compact payload whose buffer can outlive its physical block
// pin. Moving it transfers the lease without copying the encoded collection.
struct CompactReadValue {
  ReadResultBuffer lease_;
  std::uint32_t value_offset_ = 0;
  std::uint32_t value_bytes_ = 0;
  std::uint64_t logical_size_ = 0;
  std::uint64_t expire_at_ms_ = 0;

  CompactValueView view() const noexcept {
    return {.encoded_ = lease_.valid()
                            ? std::string_view(
                                  reinterpret_cast<const char*>(
                                      lease_.bytes().data() + value_offset_),
                                  value_bytes_)
                            : std::string_view{},
            .logical_size_ = logical_size_,
            .expire_at_ms_ = expire_at_ms_};
  }
  // Exclusive results add in-buffer framing; shared results retain a const
  // payload for segmented sending. Collections interpret view() instead.
  absl::StatusOr<DiskValue> IntoDiskValue() &&;
};

// A missing key is a successful empty view. The view borrows a caller-held
// lease; errors are consumed after command parsing to preserve error order.
using CompactReadResult = absl::StatusOr<std::optional<CompactValueView>>;

// Evaluate a read against one checked, immutable compact snapshot, without
// consulting worker-owned storage. Replies own any retained strings.
absl::StatusOr<HashResult> ReadCompactHash(const CompactReadResult& value,
                                           const HashOperation& operation,
                                           ValueType type);
absl::StatusOr<ListResult> ReadCompactList(const CompactReadResult& value,
                                           const ListOperation& operation);
absl::StatusOr<SortedSetResult> ReadCompactSortedSet(
    const CompactReadResult& value, const SortedSetOperation& operation);

struct StreamTrimRequest {
  std::optional<std::uint64_t> max_length_;
  std::array<std::uint64_t, 2> min_id_{};
  bool approximate_ = false;
  std::uint64_t limit_ = 0;
};

struct StreamTrimResult {
  std::uint64_t removed_ = 0;
  std::uint64_t length_ = 0;
  std::optional<std::array<std::uint64_t, 2>> first_id_ = std::nullopt;
};

struct CompactValueUpdate {
  bool changed_ = false;
  bool erase_ = false;
  // Reuses the callback's current encoded view for metadata-only rewrites.
  // Valid only for an existing non-erased value.
  bool reuse_encoded_ = false;
  std::string encoded_;
  std::uint64_t logical_size_ = 0;
  // nullopt preserves the current deadline (or persistence for a new key).
  std::optional<std::uint64_t> expire_at_ms_;
  // Non-Stream aggregate callers explicitly use {} for the Stream-only state.
  // GCC 13 emits redundant stores with default member initializers here.
  std::optional<StreamTrimRequest> stream_trim_;
  // Called once after planning, before publication, to canonicalize replication
  // and the reply from the exact boundary. It must not access storage;
  // allocation failure aborts planning before any publication.
  std::function<void(const StreamTrimResult&)> stream_trim_complete_;
  // DELCONSUMER receives its removed PEL cardinality after storage has scanned
  // and planned the selected consumer's removals, before publishing the root.
  std::function<void(std::uint64_t)> stream_pending_removed_;
  // Optional after-image for an existing compact Sorted Set write, exclusive
  // with encoded_/reuse_encoded_. The callback owner retains the encoder and
  // its borrowed sources until the awaited ExecuteCompact call returns. It
  // must stay below promotion size.
  const InlineRecordPayload* inline_payload_ = nullptr;
};

// Inclusive/exclusive 128-bit ID bounds for a read-only Stream callback. The
// callback sees matching entries in ascending order, even for reverse scans.
struct StreamRangeAccess {
  std::array<std::uint64_t, 2> first_{};
  std::array<std::uint64_t, 2> last_{UINT64_MAX, UINT64_MAX};
  std::uint64_t count_ = UINT64_MAX;
  bool first_exclusive_ = false;
  bool last_exclusive_ = false;
  bool reverse_ = false;
  // Pinned reply sources may select sorted, unique IDs known to exist under
  // the caller's intent. Empty means an ordinary contiguous ID range.
  std::vector<std::array<std::uint64_t, 2>> selected_ids_{};
};

// A writable callback sees only the named messages and may remove them. Storage
// maintains their logical node boundaries; consumer groups and PEL are omitted.
// The selection owns its IDs across storage waits; a single ID needs no
// separate descriptor allocation.
struct StreamDeleteAccess {
  absl::InlinedVector<std::array<std::uint64_t, 2>, 1> ids_{};
};

// A writable callback may only remove the named pending IDs in this group.
struct StreamAckAccess {
  std::string group_;
  absl::InlinedVector<std::array<std::uint64_t, 2>, 1> ids_{};
};

// PEL scans seek by ID and retain only matching rows. Pending-history reads
// additionally load the corresponding messages; deleted messages stay absent.
struct StreamPendingAccess {
  StreamRangeAccess range_;
  std::optional<std::string> consumer_ = std::nullopt;
  std::uint64_t min_idle_ms_ = 0;
  std::uint64_t now_ms_ = 0;
  bool load_entries_ = false;
};

// A writable callback may update only this group's header, named consumers and
// pending IDs. A new-message window additionally admits its delivered IDs;
// entry payloads remain immutable. Global length/first-ID accompany the view.
struct StreamGroupAccess {
  std::string group_;
  std::vector<std::string> consumers_{};
  absl::InlinedVector<std::array<std::uint64_t, 2>, 1> pending_ids_{};
  absl::InlinedVector<std::array<std::uint64_t, 2>, 1> entry_ids_{};
  std::optional<std::uint64_t> read_new_count_ = std::nullopt;
  std::optional<StreamPendingAccess> pending_scan_ = std::nullopt;
  // Delivery callbacks need IDs/counters, while replies read immutable fields
  // through a pinned range source after publication under the same key intent.
  bool entry_ids_only_ = false;
  bool create_ = false;
  bool destroy_ = false;
  std::optional<std::string> remove_consumer_ = std::nullopt;
};

struct StreamInspectAccess {
  enum class Kind { kStream, kFull, kGroups, kConsumers, kPending };
  Kind kind_ = Kind::kStream;
  std::string group_;
  std::uint64_t count_ = 10;  // Zero requests all output records.
};

// Select at most one access contract. Compact values still supply a complete
// view; grouped Streams supply only the selected logical records. Append sees
// metadata with empty entry/group arrays and must return exactly one new entry
// without trimming or changing groups. Metadata-only callbacks cannot write.
struct CompactAccessOptions {
  // Optional request observer; must outlive this awaited operation.
  OnlineLatencyTrace* diagnostics_ = nullptr;
  std::optional<std::uint32_t> stream_append_node_max_entries_ = std::nullopt;
  // Like ListOperation::replace_existing_: the callback sees a missing key.
  bool replace_existing_ = false;
  bool metadata_only_ = false;
  bool stream_trim_ = false;
  bool stream_header_ = false;
  std::optional<StreamInspectAccess> stream_inspect_ = std::nullopt;
  std::optional<StreamRangeAccess> stream_range_ = std::nullopt;
  std::optional<StreamDeleteAccess> stream_delete_ = std::nullopt;
  std::optional<StreamAckAccess> stream_ack_ = std::nullopt;
  std::optional<StreamGroupAccess> stream_group_ = std::nullopt;
};

using CompactValueCallback = std::function<absl::StatusOr<CompactValueUpdate>(
    std::optional<CompactValueView>)>;

// Runs a callback on a remote snapshot admitted to the bounded compact
// workspace. The callback must return no mutation and retain no input views.
absl::Status ApplyCompactRead(const CompactReadResult& value,
                              const CompactValueCallback& callback);

enum class ExpirationCondition : std::uint8_t {
  kNone,
  kIfNoExpiration,
  kIfHasExpiration,
  kIfGreater,
  kIfLess,
};

struct ExpirationInfo {
  bool exists_ = false;
  std::uint64_t expire_at_ms_ = 0;
  ValueType value_type_ = ValueType::kNone;
};

// Type-agnostic persisted representation used by keyspace operations such as
// RENAME. Collection payloads remain encoded and are never materialized into
// their command-layer element structures.
struct RawValue {
  std::string encoded_;
  std::uint64_t logical_size_ = 0;
  std::uint64_t expire_at_ms_ = 0;
  ValueType value_type_ = ValueType::kNone;
};

// One Redis-visible value from an online point-in-time snapshot. Strings and
// compact collections are materialized; grouped non-String collections supply
// metadata and an opaque worker/session-scoped token instead of copying their
// complete contents.
struct RdbSnapshotValue {
  std::uint8_t db_id_ = 0;
  std::string key_;
  RawValue value_;
  std::uint64_t collection_token_ = 0;
};

// Byte offsets are zero-based. Read ranges use Redis' inclusive, signed bounds;
// bit operations interpret start_ as a bit offset. Mutations preserve TTL.
struct StringSegmentOperation {
  // Optional request observer; must outlive this awaited operation.
  OnlineLatencyTrace* diagnostics_ = nullptr;
  enum class Kind { kReadRange, kWriteRange, kAppend, kGetBit, kSetBit };
  Kind kind_ = Kind::kReadRange;
  std::int64_t start_ = 0;
  std::int64_t stop_ = -1;
  std::string_view value_;
  // Zero uses the current clock.
  std::uint64_t now_ms_ = 0;
  bool bit_ = false;
};

struct StringSegmentResult {
  std::string value_;
  std::uint64_t length_ = 0;
  bool bit_ = false;
  bool changed_ = false;
};

struct RdbSnapshotCursor {
  std::size_t partition_index_ = 0;
  std::uint8_t db_id_ = 0;
  std::uint64_t index_cursor_ = 0;
  std::uint64_t dirty_cursor_ = 0;
  bool finalizing_ = false;
};

// Upper bound on concurrently materialized snapshot keys per worker.
inline constexpr unsigned kMaxRdbReadConcurrency = 32;

struct RdbSnapshotBatch {
  RdbSnapshotCursor cursor_;
  std::vector<RdbSnapshotValue> values_;
  bool done_ = false;
};

struct RestoreRawResult {
  bool busy_ = false;
  bool changed_ = false;
  bool deleted_ = false;
};

// Pulls one admitted, move-only logical page at a time. done_ marks complete
// EOF (including an empty final page); the callback and its captured input
// must remain alive until the awaited restore returns.
using CollectionPageReader =
    std::function<bycorf::Task<absl::StatusOr<CollectionPage>>()>;

// A transfer borrows no mutable index state. A nonempty reader owns a pinned,
// single-pass grouped source; metadata_ then carries only type/count/TTL.
// Otherwise metadata_.encoded_ is the complete ordinary compact value.
struct TransferValue {
  RawValue metadata_;
  CollectionPageReader reader_;
};

// Optional, transport-agnostic guard evaluated at the storage mutation
// linearization seam after all potentially suspending lock, allocation, and
// read work. The owning command supplies an immutable shared context so the
// check remains valid across worker hops and coroutine suspension. Active
// expiration uses it for its finite authority capability; other background
// maintenance and replica replay leave it empty. A pointer passed to any
// Task-returning StorageEngine API must remain alive until that Task completes;
// transaction initialization instead copies the value into each shard receipt.
// Keyspace validators run synchronously while the owning shard holds its key
// and store locks; catalog commits validate before their first root write.
// One shared context may be checked concurrently by several shards;
// they must be nonblocking, thread-safe, and must not re-enter StorageEngine.
// The non-default constructor requires both its context and validator to be
// non-null; use the default constructor to represent no precondition.
class MutationPrecondition {
 public:
  using Validator = absl::Status (*)(const void* context);

  MutationPrecondition() = default;
  MutationPrecondition(std::shared_ptr<const void> context, Validator validator)
      : context_(std::move(context)), validator_(validator) {
    assert(context_ != nullptr && validator_ != nullptr);
  }

  absl::Status Validate() const {
    if (context_ == nullptr && validator_ == nullptr) return absl::OkStatus();
    if (context_ == nullptr || validator_ == nullptr) {
      return absl::FailedPreconditionError(
          "mutation precondition is incompletely configured");
    }
    return validator_(context_.get());
  }
  explicit operator bool() const noexcept {
    return context_ != nullptr || validator_ != nullptr;
  }

 private:
  std::shared_ptr<const void> context_;
  Validator validator_ = nullptr;
};

// Per-owning-shard accumulator for one multi-key atomic write. The
// coordinator owns one per shard; each shard writes only its own entry, so
// no synchronization is needed.
struct GroupedCommitDecision;
struct GroupedCommitDependency;

struct TxShardWrites {
  // Foreground-only borrow; clear before transferring receipts to background
  // commit.
  OnlineLatencyTrace* diagnostics_ = nullptr;
  // Command-lifetime cache only. It avoids rereading a large immutable key
  // for every auxiliary segment; no original long key stays in the registry.
  struct IndirectKeyCache {
    std::string key_;
    IndirectKeyId id_{};
  };
  std::vector<IndirectKeyCache> indirect_keys_;
  std::uint64_t txid_ = 0;  // input: stamped into every record written
  // All shards share one lease. A Tx block may be cleaned only after the last
  // receipt is destroyed, so no participant can append another record. The
  // staged commit record holds it as well until its flush completes.
  std::shared_ptr<TransactionLease> transaction_lease_;
  // Transactions whose records this one replaced before their commit record was
  // durable. This commit record must not become durable before theirs.
  std::vector<TransactionPredecessor> predecessors_;
  // Client transactions carry the same final mutation check on every shard.
  // It is deliberately not consulted for the later durability-only commit
  // record: each keyspace publication already linearized under this check.
  MutationPrecondition mutation_precondition_;
  struct FullSyncEffect {
    std::uint16_t partition_id_ = 0;
    SnapshotRecord record_;
    // Sessions for which this participant was linearized before their
    // PARTITION_HANDOFF marker. The commit hook targets this frozen set even
    // if the session phase changes before the global transaction decision.
    std::vector<std::uint64_t> session_ids_;
  };

  struct ExpirationEffect {
    std::string key_;
    std::uint64_t expire_at_ms_ = 0;
    std::uint8_t db_id_ = 0;
    bool exists_ = false;
    // Ordered replay can inherit persistence from the first write to this key.
    // FULL capture cannot assume the same predecessor at its handoff boundary.
    bool persistent_predecessor_ = false;
    bool fullsync_capture_ = false;
  };

  struct Fence {  // highest staged offset per destination block
    std::uint64_t block_id_ = 0;
    std::uint64_t allocation_epoch_ = 0;
    std::uint32_t committed_bytes_ = 0;
    std::uint16_t block_owner_ = 0;
  };
  struct Retired {  // superseded previous versions, released at commit
    std::uint64_t block_id_ = 0;
    std::uint64_t allocation_epoch_ = 0;
    std::uint32_t total_disk_bytes_ = 0;
    std::uint16_t block_owner_ = 0;
    std::uint32_t record_offset_ = 0;
    bool tx_tagged_ = false;
    bool dependency_pinned_ = false;
    // A failed child batch can leave new auxiliaries with no published root.
    // They are discarded on outer abort as well as on outer commit; unlike
    // superseded predecessors, they must never be restored by undo.
    bool aborted_auxiliary_ = false;
    std::shared_ptr<const std::vector<ExtentRef>> dependent_extents_;
    // Value extents follow transaction durability and read pins. Original
    // long-key payloads have a separate UUID/KeyRecord lifetime.
    std::shared_ptr<const std::vector<ExtentRef>> immediate_extents_;
    // Keeps admitted grouped-retirement metadata charged until the final
    // commit-fence copy is released; ordinary retirements leave this empty.
    std::shared_ptr<const void> retained_owner_ = nullptr;
  };
  std::vector<Fence> fences_;
  std::vector<Retired> retirements_;
  // Set by the first record that is not a deletion.
  bool stores_values_ = false;
  // Final metadata is collected while the key lock is held and collapsed
  // before publication. Its charge outlives the actual vector/key buffers.
  RetainedMemoryCharge expiration_charge_;
  std::vector<ExpirationEffect> expiration_effects_;
  // Drops the effects of a command that was rolled back inside a longer
  // transaction, and those of the writes that restored its keys. The command
  // is not published, so publication must not take them for the first writes
  // to these keys. The charge stays until the transaction ends.
  void DropExpirationEffects(std::size_t kept) {
    if (expiration_effects_.size() > kept) expiration_effects_.resize(kept);
  }
  // Collected under participant key locks, but invisible to full-sync
  // sessions until the coordinator has made the global commit decision.
  std::vector<FullSyncEffect> fullsync_effects_;
  // Successful staged logical mutations. The owner writes this local receipt;
  // CommitTxWrites publishes the sum to its coordinator worker only after the
  // transaction commit record succeeds.
  std::uint64_t dataset_changes_ = 0;
  // Journal undo state for runtime rollback (standalone MSET / multi-key
  // DEL). EXEC leaves this off: its commands report errors individually and
  // never roll back (Redis semantics), while recovery still treats the
  // whole EXEC atomically through the commit record.
  bool collect_undo_ = false;
  // Lazily allocated only when this participant publishes grouped values.
  // Retained views can await the durable decision after command locks are
  // released; compact-only transactions allocate no dependency object.
  std::shared_ptr<GroupedCommitDecision> grouped_decision_;
  // Pending owner-local predecessors already belong to that owner's commit
  // queue. Retain their decisions instead of holding the key until disk I/O
  // completes. The common one-key case adds no allocation; additional unique
  // predecessors use admitted, shared links across command-batch receipts.
  std::shared_ptr<GroupedCommitDecision> grouped_predecessor_;
  std::shared_ptr<GroupedCommitDependency> grouped_dependencies_;
  // The newest command batch of this transaction in the owner's commit queue.
  // Each batch depends on the one before it, so this decision covers them all.
  std::shared_ptr<GroupedCommitDecision> grouped_batch_;
  // A pull-based collection restore shares one uncommitted command decision
  // across all its page writes. Only its owner may commit this borrowed batch
  // at complete EOF; ordinary grouped commands leave the pointer null.
  TxShardWrites* grouped_ingest_batch_ = nullptr;
};

class StorageEngine {
 public:
  explicit StorageEngine(StorageEngineOptions options);
  StorageEngine(const StorageEngine&) = delete;
  StorageEngine& operator=(const StorageEngine&) = delete;
  ~StorageEngine();

  // Runs on the main thread before Server::Start. Probes the existing storage
  // paths, validates or initializes their fixed metadata, and sizes
  // per-worker state. It does not create, extend, truncate, or preallocate a
  // configured file; the parallel data-block scan begins in InitializeWorker.
  absl::Status Prepare(unsigned worker_count);
  // Takes the data-file locks unless they are already held. Prepare does this
  // itself; a caller that reads the files earlier must call it first.
  absl::Status LockDataFiles();
  // Decodes the system manifest for physical restore, verifying its root
  // generation and returning the catalog extents in durable order.
  static absl::StatusOr<std::vector<ExtentRef>> SystemCatalogExtents(
      std::string_view bytes, std::uint64_t generation);
  // Offline relayout reuses the native system manifest codec to translate
  // catalog extent addresses while preserving replication and catalog state.
  static absl::StatusOr<std::string> RelocateSystemManifest(
      std::string_view bytes,
      const std::function<absl::Status(ExtentRef&)>& relocate);

  // Runs once on each worker before its listener is opened. Registers the
  // complete fixed-file table, opens every file with O_DIRECT into its fixed
  // slot, and performs parallel recovery.
  bycorf::Task<absl::Status> InitializeWorker(bycorf::Worker& worker);
  // Publish completion of all-worker recovery, catalog recovery and optional
  // startup import. An unfinished durable FULL stays incomplete regardless
  // of serving authority. Idempotent, callable from any worker.
  bycorf::Task<absl::Status> CompleteStorageStartup();
  // Runs on the worker's native thread after its IO and coroutine frames have
  // been torn down. Releases all state owned by that worker, including every
  // worker-local ScanHashMap, unless AbandonWorkerStateForProcessExit armed
  // the clean-process-exit path.
  void FinalizeWorker(bycorf::Worker& worker) noexcept;
  absl::Status FlushForShutdown();

  // Whether the next clean shutdown should build an index checkpoint. The
  // value is process-local and may change concurrently through CONFIG.
  bool ShutdownCheckpointEnabled() const noexcept;
  // Changes whether the next clean shutdown builds an index checkpoint. A
  // shutdown already past request draining has latched its decision.
  void ConfigureShutdownCheckpoint(bool enabled) noexcept;

  // Arms O(1) worker finalization only after a shutdown checkpoint has been
  // published successfully. The caller must terminate the process after its
  // workers stop: worker-owned indexes and buffers are intentionally released
  // to the OS instead of being destructed and cannot be reused in-process.
  // Returns false in AddressSanitizer builds or when no durable checkpoint is
  // available, in which case FinalizeWorker retains its normal full-cleanup
  // behavior and sanitizer exit-time leak checking remains effective.
  bool AbandonWorkerStateForProcessExit() noexcept;

  // Atomically replaces the node-global Function catalog dump. The body is
  // committed before a mirrored system-state root publishes the generation.
  // The precondition runs after all preparation, immediately before the first
  // root write. Once accepted, every root and the caller's runtime/history
  // publication must finish under its retained admission/drain protection;
  // later revocation cannot safely cancel that indivisible catalog commit.
  bycorf::Task<absl::StatusOr<CatalogDurabilityToken>> CommitFunctionCatalog(
      std::string_view dump, MutationPrecondition mutation_precondition = {});
  // Returns the catalog selected during startup recovery. Absence means a new
  // storage set that has not committed its first (empty) catalog yet.
  absl::StatusOr<std::optional<RecoveredFunctionCatalog>>
  RecoverFunctionCatalog() const;

  // Flushes all accepted storage work before a promotion base is committed.
  // The frontier and accumulator are validated but otherwise opaque to
  // storage; callers must already have quiesced replication and DB admission.
  bycorf::Task<absl::Status> MakeDurable(const DurabilityFrontier& frontier,
                                         std::string_view opaque_accumulator);
  // Atomically publishes a promotion base while retaining the current catalog
  // root. A population/catalog mismatch fails without changing durable state.
  bycorf::Task<absl::Status> CommitPromotionBase(PromotionBase base);
  // Recovery returns absence when this storage lineage has never committed a
  // promotion base or when full-sync invalidation cleared it.
  absl::StatusOr<std::optional<PromotionBase>> RecoverPromotionBase() const;
  // Records a completed cluster population's immutable scope. This never
  // certifies a cursor and invalidates any previous clean-shutdown proof.
  bycorf::Task<absl::Status> CommitPopulationIdentity(std::string identity);
  // Consumes the clean proof durably before returning it to a new boot. Call
  // once after storage/catalog recovery and before admitting any mutations.
  bycorf::Task<absl::StatusOr<std::optional<PopulationRecoveryRecord>>>
  ConsumePopulationRecovery();
  // Stages a quiesced replication frontier on worker zero. Final shutdown
  // publishes it only after all workers have drained their durable writes.
  // An empty value withdraws a previously staged proof.
  void StageCleanShutdownProof(std::string proof);

  // Returns the currently promotion-eligible population; absence is reported
  // as FailedPrecondition rather than a zero token.
  absl::StatusOr<PopulationToken> RecoverPopulationToken() const;

  // Full sync is a destructive replacement. Invalidation is durable before
  // the first partition reset; a restart remains fenced until the matching
  // population and Function catalog have both reached the final cut. Begin is
  // idempotent for the same nonzero session. Complete accepts only that active
  // session, atomically makes it readable, and never rolls back the
  // replacement on failure. Storage drains local physical maintenance before
  // admission and keeps it closed until FinalizeReplicaFullSync certifies the
  // entire protocol population, including all flow cuts and local identity.
  // Begin may wait for maintenance using key, index, or allocator locks;
  // callers must not hold any of those locks while awaiting admission.
  bycorf::Task<absl::Status> BeginReplicaFullSync(std::uint64_t session_id);
  bycorf::Task<absl::Status> CompleteReplicaFullSync(
      std::uint64_t session_id, PopulationToken population);
  // Worker zero only. Call after checking the exact current protocol attempt,
  // with no suspension between that check and this call. An old attempt must
  // be joined before its source-local session ID can be reused. This method
  // captures the storage admission synchronously, so deferring the returned
  // task cannot make it finalize a replacement admission with the same ID.
  // Success must precede publication of protocol readiness.
  bycorf::Task<absl::Status> FinalizeReplicaFullSync(std::uint64_t session_id);
  bool ReplicaRecoveryFenced() const noexcept;

  // Diagnostic catalog completion for the current native FULL root. Call on
  // worker zero; this does not imply population readiness or serving authority.
  bool ReplicaCatalogReady() const noexcept;
  // Irreversibly fences request serving in this process after a durable
  // mutation can no longer be reconciled with its replication history.
  // Recovery is the only authority that may choose the valid durable state.
  void FenceRequestServingUntilRestart() noexcept;
  // True after storage IO, fixed metadata, or durable-state/replication
  // divergence has made further mutation unsafe. The latch is process-wide
  // and irreversible; the server uses it to drive the cluster storage-loss
  // barrier while the immediate request fence is already closed.
  bool RuntimeFailureLatched() const noexcept;

  unsigned OwnerForKey(std::string_view key) const noexcept;
  unsigned worker_count() const noexcept;
  // Number of runtime databases, fixed before Prepare. Key operations
  // require an ID in [0, database_count()).
  std::uint8_t database_count() const noexcept;
  std::size_t LocalSize(std::uint8_t db_id) const noexcept;

  // The command layer closes and drains every DB gate before invoking Begin
  // on all workers. That short cut cannot split a transaction. Scanning then
  // proceeds online: the first post-cut mutation of a not-yet-covered key
  // pins its old physical record in a partition-local ScanHashMap.
  absl::Status BeginRdbSnapshot(std::uint64_t session_id,
                                std::uint64_t snapshot_time_ms);
  // Read up to count keys on the owning worker. Compact Strings can share a
  // byte-bounded batch with at most read_concurrency loads in flight. A single
  // oversized key or streaming collection is returned alone to ensure progress.
  bycorf::Task<absl::StatusOr<RdbSnapshotBatch>> ReadRdbSnapshotBatch(
      std::uint64_t session_id, RdbSnapshotCursor cursor, std::size_t count,
      std::size_t max_bytes, unsigned read_concurrency = 1);
  // Run on the snapshot's owning worker. Only one collection stream may be
  // outstanding per worker; finish it before requesting another batch. Cursor
  // starts at zero and must equal the preceding page's next_cursor_. A page
  // can be empty, but always advances. Graph pins retain the exact old view
  // through EOF until Finish, including while output backpressure suspends.
  bycorf::Task<absl::StatusOr<CollectionPage>> ReadRdbCollectionPage(
      std::uint64_t session_id, std::uint64_t token, std::uint64_t cursor);
  bycorf::Task<absl::Status> FinishRdbCollection(std::uint64_t session_id,
                                                 std::uint64_t token);
  // Cancels any unfinished stream, waits for admitted page reads, then
  // releases their physical pins. Repeated cancellation is harmless.
  bycorf::Task<absl::Status> EndRdbSnapshot(std::uint64_t session_id);
  // Runs on one worker and returns a random live key owned by that worker.
  // Nullopt means this worker currently has no live key in the database.
  bycorf::Task<absl::StatusOr<std::optional<std::string>>> RandomKeyLocal(
      std::uint8_t db_id);
  // Must run on the worker owning partition_id. The cursor is stateless and
  // may return duplicate keys while the partition index is changing.
  // now_ms fixes the expiration filter timestamp (0 = current time), so a
  // multi-pass scan can see a stable notion of liveness.
  // max_bytes bounds the accumulated key bytes of one batch (overshoot is
  // at most one bucket chain, since the scan emits whole chains), so a
  // caller assembling bounded chunks stays bounded even with huge key
  // names.
  ScanPartitionAwaitable ScanPartition(std::uint16_t partition_id,
                                       std::uint8_t db_id, std::uint64_t cursor,
                                       std::size_t count,
                                       std::uint64_t now_ms = 0,
                                       std::size_t max_bytes = SIZE_MAX);

  // Atomically invalidates one logical DB by advancing its durable epoch and
  // taking its indexes out of service. The command layer must prevent
  // concurrent operations in that DB while this coroutine runs, and may allow
  // them again as soon as it returns: the DB is observably empty from here on.
  // The precondition is checked after device admission, immediately before the
  // first epoch write. Later revocation cannot cancel a partially written epoch
  // set. IO failures still propagate and do not imply that nothing was cleared.
  // Cost is bounded by the partition count, not by the number of keys.
  bycorf::Task<absl::Status> FlushDbDetach(
      std::uint8_t db_id, MutationPrecondition mutation_precondition = {});
  // Advances all 16 DB epochs in one metadata-page update and detaches every
  // database under one per-worker store critical section. The caller holds
  // all command DB gates.
  bycorf::Task<absl::Status> FlushAllDetach(
      MutationPrecondition mutation_precondition = {});

  // Retires what FlushDbDetach took out of service, subtracting it from the
  // block accounting and freeing it. Safe to run with the DB open and serving.
  // `wait` distinguishes FLUSHDB SYNC from FLUSHDB ASYNC: a reclaimer runs
  // either way, and only the caller's completion differs.
  bycorf::Task<absl::Status> FlushDbReclaim(bool wait);
  std::uint64_t DbEpoch(std::uint8_t db_id) const noexcept;
  // Prepares the history-local identity and all flow payloads before detach.
  // A missing db_id denotes FLUSHALL. Callers hold publisher admission, the
  // cross-flow publication order and all target DB gates through publication.
  bycorf::Task<absl::StatusOr<PreparedFlushPublication>>
  PrepareFlushReplication(
      std::optional<std::uint8_t> db_id,
      const std::array<std::uint64_t, kLogicalDatabaseCount>& db_epochs);
  // Consumes the prepared all-flow barrier. Lost history follows ordinary
  // asynchronous writes: session cancellation/reset and FULL recovery, without
  // turning an already committed local flush into a client storage failure.
  bycorf::Task<absl::Status> PublishFlushReplication(
      PreparedFlushPublication publication);
  // Replica-side application after the receiver has collected this barrier
  // from every source flow.
  bycorf::Task<absl::Status> ApplyReplicatedFlushDb(std::uint8_t db_id,
                                                    std::uint64_t db_epoch);
  bycorf::Task<absl::Status> ApplyReplicatedFlushAll(
      const std::array<std::uint64_t, kLogicalDatabaseCount>& db_epochs);

  // Source-side full-sync lifetime. Begin fixes this worker's initial database
  // epoch vector before any partition scan. Any later DB epoch advance
  // invalidates the whole session; the first implementation restarts full
  // sync instead of trying to apply FLUSHDB inside a partially built root.
  absl::StatusOr<FullSyncSessionStart> BeginFullSyncSession(
      std::uint64_t session_id);
  bool FullSyncSessionValid(std::uint64_t session_id) const noexcept;
  void EndFullSyncSession(std::uint64_t session_id);
  // Ends the capture of writes on the current worker. The queue stays, but
  // nothing can join it any more. Call it while no write is admitted. A source
  // whose backlog continues the queue seals it with FenceReplicationLog.
  void SealFullSyncSession(std::uint64_t session_id);
  // Reads the after-images that the queue of a sealed session refers to, and
  // keeps them for MaterializeFullSyncPublishRecord. Commands carry their own
  // data. Once this returns, writes can be admitted again although the queue
  // has not been sent. `cancelled` is asked before each read, because all
  // clients wait for this call.
  bycorf::Task<absl::Status> ReadSealedFullSyncRecords(
      std::uint64_t session_id, std::function<bool()> cancelled = {});

  // Source-side full-sync primitives. A partition scans one DB at a time;
  // only that DB owns a temporary ScanHashMap<KeyPhase>. Writes to an unseen
  // key coalesce a metadata-only replacement, while covered/completed keys
  // enter the session/worker publish FIFO. db_count must be in
  // [1, database_count()]. Only DBs [0, db_count) need scans; the caller must
  // exclude writes to higher DBs for this session's lifetime.
  absl::StatusOr<PartitionReplicationStart> BeginPartitionReplication(
      std::uint64_t session_id, std::uint16_t partition_id,
      std::uint8_t db_count = kLogicalDatabaseCount);
  // On the owning worker, atomically finish an unstarted DB if it has neither
  // live keys nor outstanding UNSTARTED write admissions. Later writes enter
  // the publish FIFO. False leaves the DB unstarted and requires a scan.
  absl::StatusOr<bool> TrySkipEmptyPartitionDbReplication(
      std::uint64_t session_id, std::uint16_t partition_id, std::uint8_t db_id);
  absl::Status BeginPartitionDbReplication(std::uint64_t session_id,
                                           std::uint16_t partition_id,
                                           std::uint8_t db_id);
  // Releases one session's full-sync subscriber. Must execute on the owning
  // worker and is idempotent.
  void EndPartitionReplication(std::uint64_t session_id,
                               std::uint16_t partition_id);
  // Native FULL includes indexed values past their absolute deadline until
  // the owner removes them. Readers still enforce the original deadline.
  bycorf::Task<absl::StatusOr<PartitionSnapshotBatch>> SnapshotPartition(
      std::uint64_t session_id, std::uint16_t partition_id, std::uint8_t db_id,
      std::uint64_t cursor, std::size_t count, std::size_t read_concurrency = 1,
      std::size_t max_bytes = kReplicationTransferBytes);
  bycorf::Task<absl::StatusOr<PartitionFullSyncBatch>>
  ReadPartitionFullSyncOverrides(
      std::uint64_t session_id, std::uint16_t partition_id, std::size_t count,
      std::size_t max_bytes = kReplicationTransferBytes);
  // Reads the newest value of the record at the front of the queue, or returns
  // the one that was read when the session was sealed. A value that has to be
  // streamed is only pinned: call MeasureFullSyncValue before sending it.
  bycorf::Task<absl::StatusOr<SnapshotRecord>> MaterializeFullSyncPublishRecord(
      std::uint64_t session_id, std::uint16_t partition_id,
      const SnapshotRecord& requested);
  bycorf::Task<absl::StatusOr<std::string>> ReadFullSyncValueChunk(
      std::uint64_t session_id, std::uint16_t partition_id,
      std::uint64_t source_id, std::uint64_t offset, std::size_t max_bytes);
  // Returns the wire length of a pinned value. The first call for a collection
  // reads the whole value. Writes to its key may go on meanwhile.
  bycorf::Task<absl::StatusOr<std::uint64_t>> MeasureFullSyncValue(
      std::uint64_t session_id, std::uint16_t partition_id,
      std::uint64_t source_id);
  void ReleaseFullSyncValue(std::uint64_t session_id,
                            std::uint16_t partition_id,
                            std::uint64_t source_id);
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
  // Runtime-only source replication backlog for the current storage worker.
  // These calls must execute on that worker. The log is shared by every
  // downstream replica; each replica owns only a ReplicationLogCursor.
  // Installs one worker's primary/secondary history accounting before workers
  // start, or on that worker before enabling its log. Published blocks retain
  // their own charge through owner-local release.
  void SetReplicationHistory(
      unsigned worker_id, std::shared_ptr<lavik::ReplicationHistory> history);

  bycorf::Task<absl::Status> EnableReplicationLog(std::uint64_t log_epoch,
                                                  std::size_t capacity_bytes);
  // Updates this worker flow's reconnect-window target. Shrinkage drops
  // complete oldest events until the retained block count fits, except that
  // live consumer cursors and an unfinished append make it a target quota. An
  // admitted complete event may exceed this target and the soft memory budget;
  // growth allocates nothing until a later append needs another block.
  bycorf::Task<absl::Status> SetReplicationLogCapacity(
      std::size_t capacity_bytes);
  // Selects whether excess retention blocks new publisher admission and raw
  // appends until ACK progress or cancellation. Disabling revokes lagging
  // coverage and reclaims safe complete events; enabling it affects the next
  // capacity conflict.
  bycorf::Task<absl::Status> SetReplicationBacklogBackpressure(bool enabled);
  // Changes the worker-local in-memory publisher admission waterline. A
  // shrink never drops queued commands; new admissions wait for occupancy to
  // fall below the new limit. A growth wakes waiters immediately.
  bycorf::Task<absl::Status> SetReplicationPublishQueueCapacity(
      std::size_t capacity_bytes);
  // Appends a complete owner-worker event without prior publisher admission.
  // This raw path reserves capacity before the first fragment and may wait for
  // retained backlog space. Admitted dataset publication uses an internal path
  // that may exceed the soft memory budget without delaying command replies.
  bycorf::Task<absl::StatusOr<std::uint64_t>> AppendReplicationLog(
      ReplicationLogAppend event);
  // Inserts an ordered publisher fence and returns the first LSN assigned
  // after it. All commands enqueued before the fence have reached the log;
  // commands enqueued afterwards receive an LSN at or above the result.
  // Cancellation abandons the wait, not the ordered marker. Its tiny queued
  // charge is reclaimed by the publisher independently of the caller.
  // `sealed_session` is sealed together with the insertion. So a command that
  // passes no gate, like PUBLISH, is either in the queue of that session or
  // behind the fence.
  bycorf::Task<absl::StatusOr<std::uint64_t>> FenceReplicationLog(
      std::function<bool()> cancelled = {},
      std::optional<std::uint64_t> sealed_session = std::nullopt);
  bycorf::Task<absl::StatusOr<ReplicationLogBatch>> ReadReplicationLog(
      ReplicationLogCursor next, std::size_t max_bytes, std::size_t max_frames);
  // The Redis connection owner stores one already-merged command stream in
  // temporary data-device blocks while sending RDB. This stream is unrelated
  // to the worker-local replication LSNs and is discarded on restart.
  // Only one session may run across all workers. It borrows the engine's
  // startup-allocated 8 MiB workspace until Release, for capture then replay.
  bycorf::Task<absl::Status> StartRedisExportDiskBacklog(
      std::uint64_t session_id, std::size_t capacity_bytes);
  // Append one complete, Redis-compatible RESP command or atomic envelope.
  bycorf::Task<absl::Status> AppendRedisExportDiskBytes(
      std::uint64_t session_id, std::string_view bytes);
  // Stop appends and return the exclusive end cursor for draining the blocks.
  bycorf::Task<absl::StatusOr<std::uint64_t>> StopRedisExportDiskBacklog(
      std::uint64_t session_id);
  // Requires Stop; returned payloads own copies, so the workspace is reusable.
  bycorf::Task<absl::StatusOr<ReplicationLogBatch>> ReadRedisExportDiskBacklog(
      std::uint64_t session_id, ReplicationLogCursor next,
      std::size_t max_bytes, std::size_t max_frames);
  // Idempotent after Stop; also aborts an active capture on a failed export.
  // Returns exclusive workspace use without freeing its retained capacity.
  bycorf::Task<absl::Status> ReleaseRedisExportDiskBacklog(
      std::uint64_t session_id);
  // Pins history needed by one ONLINE/downstream session. The cursor is the
  // first LSN not yet acknowledged by that session. ACK advancement and
  // session release immediately reclaim complete safe events when memory or
  // retention exceeds its target. Both calls are worker-local and perform no
  // IO.
  absl::Status RetainReplicationLog(std::uint64_t session_id,
                                    std::uint64_t keep_from_lsn);
  void ReleaseReplicationLogRetention(std::uint64_t session_id);
  bycorf::Task<absl::Status> TrimReplicationLog(std::uint64_t keep_from_lsn);
  bycorf::Task<absl::Status> DisableReplicationLog();
  ReplicationLogInfo LocalReplicationLogInfo() const;
  // Worker-local: true only when this consumer pins the block whose retention
  // currently prevents the publisher from reclaiming capacity.
  bool ReplicationRetentionBlocksPublication(std::uint64_t session_id) const;
  bool ReplicationLogActive() const noexcept;
  // Worker-local high-water admission acquired before a source write enters
  // command/transaction gates. The log and each full-sync session already
  // hold fixed retained-memory budgets; this token reserves byte waterline and
  // ring-slot credit in their FIFOs. A request larger than the normal limit is
  // admitted only when it can be the sole staged item. Unreclaimed backlog
  // borrowing blocks new grants; already admitted writes keep publishing
  // asynchronously without delaying their replies for replica ACKs.
  bycorf::Task<absl::StatusOr<ReplicationPublisherAdmission>>
  AcquireReplicationPublisherAdmission(
      std::size_t logical_bytes,
      std::optional<ReplicationPublisherTarget> target = std::nullopt);
  // Registers a stable ordered intent and attempts a grant without waiting.
  // An empty result retains the intent but owns no capacity. Even a successful
  // result retains the intent: the coordinator must collect every participant
  // result, return every partial grant on failure, and only then wait/retry.
  absl::StatusOr<std::optional<ReplicationPublisherAdmission>>
  TryAcquireReplicationPublisherAdmission(
      ReplicationPublisherWaiter& waiter, std::size_t logical_bytes,
      std::optional<ReplicationPublisherTarget> target = std::nullopt);
  // Waits for this registered intent to reach the head with enough capacity.
  // The caller must hold no tentative publisher grants while awaiting this.
  bycorf::Task<absl::Status> WaitReplicationPublisherAdmission(
      ReplicationPublisherWaiter& waiter, std::size_t logical_bytes,
      std::optional<ReplicationPublisherTarget> target = std::nullopt);
  // Removes an intent after global success or cancellation. This does not
  // return any granted capacity; release its token separately when necessary.
  void FinishReplicationPublisherAdmission(ReplicationPublisherWaiter& waiter);
  void ReleaseReplicationPublisherAdmission(
      const ReplicationPublisherAdmission& admission,
      std::size_t logical_bytes);
  bool TryEnqueueReplicationCommand(ReplicationCommandAppend command);
  // Publishes one runtime-only command on the worker owning partition_id. It
  // is appended to that source flow's online backlog and every active
  // full-sync FIFO, but never becomes persistent keyspace state. The explicit
  // precondition is checked after publisher admission, immediately before the
  // synchronous publication cut; pass an empty precondition when no external
  // mutation authority applies.
  bycorf::Task<absl::Status> PublishEphemeralReplicationCommand(
      std::uint16_t partition_id, std::vector<std::string> args,
      MutationPrecondition mutation_precondition);
  // Preallocates the online-backlog command and its active-full-sync copy.
  // An absent fullsync_projection copies args, an empty projection omits the
  // event from full sync, and a non-empty projection replaces only the
  // full-sync payload. This lets a final snapshot object supersede part of a
  // live event without changing the canonical online history.
  absl::StatusOr<PreparedReplicationCommandPublication>
  PrepareAdmittedReplicationCommand(
      const ReplicationPublisherAdmission& admission, ReplicationEventKind kind,
      std::uint16_t partition_id, std::vector<std::string> args,
      std::optional<std::vector<std::string>> fullsync_projection =
          std::nullopt,
      std::shared_ptr<const void> retained_owner = {});
  absl::Status PublishPreparedReplicationCommand(
      const ReplicationPublisherAdmission& admission,
      PreparedReplicationCommandPublication publication);
  // Publishes outcome-dependent effects of an admitted command. Their
  // allocations may exceed the soft budget; retained_owner keeps canonical
  // accounting alive through both backlog and full-sync publication.
  // An unexpected publication failure invalidates history rather than leaving
  // a committed mutation outside an otherwise resumable history.
  absl::Status PublishLateAdmittedReplicationCommand(
      const ReplicationPublisherAdmission& admission, ReplicationEventKind kind,
      std::uint16_t partition_id, std::vector<std::string> args,
      std::optional<std::vector<std::string>> fullsync_projection =
          std::nullopt,
      std::shared_ptr<const void> retained_owner = {});
  bool TryEnqueueReplicationTransaction(
      std::shared_ptr<ReplicationTransaction> transaction);

  // Resets partitions owned by the current worker. Epoch metadata pages are
  // coalesced and persisted once for the whole batch before any new-epoch
  // replica records can be applied. Each returned local replication epoch
  // fences records from earlier copies of its partition; old indexes are
  // detached for asynchronous reclamation without writing tombstones.
  bycorf::Task<absl::StatusOr<std::vector<ReplicaPartitionEpoch>>>
  ResetReplicaPartitions(std::uint64_t session_id,
                         std::span<const ReplicaPartitionReset> resets);
  // Logically empties only the selected Redis hash slots. Each partition gets
  // a new durable replication epoch and its indexes are detached in O(slots)
  // time; records sharing physical blocks with other slots remain untouched.
  // The caller must exclude command execution while this runs.
  bycorf::Task<absl::Status> ResetPartitionsDetach(
      std::span<const std::uint16_t> partition_ids);
  bycorf::Task<absl::Status> HandoffReplicaPartition(
      std::uint64_t session_id, std::uint16_t partition_id,
      std::uint64_t replication_epoch);
  bycorf::Task<absl::Status> BeginReplicaTailCommand(
      std::uint64_t session_id, std::uint16_t partition_id,
      std::uint64_t partition_sequence);
  bycorf::Task<absl::Status> EndReplicaTailCommand(
      std::uint64_t session_id, std::uint16_t partition_id,
      std::uint64_t partition_sequence);
  // Tests a key against the currently installed FULL command context. Call on
  // its owner before applying any effect of that command. Snapshot records,
  // including tombstones and expired values, cover equal/older commands.
  bycorf::Task<absl::StatusOr<bool>> ReplicaCommandNeedsApply(
      std::uint64_t session_id, std::uint16_t partition_id,
      std::uint64_t partition_sequence, std::uint8_t db_id,
      std::string_view key);
  bycorf::Task<absl::Status> ApplyReplicaRecords(
      std::uint64_t session_id, std::uint16_t partition_id,
      std::uint64_t replication_epoch, std::span<const SnapshotRecord> records);
  // Publishes a completed in-place rebuild at the final cut after draining
  // worker-local detached-index reclamation. Abort drains staged writes before
  // detaching the partial population through the same reclaim path.
  bycorf::Task<absl::Status> PromoteReplicaRoot(std::uint64_t session_id);
  bycorf::Task<absl::Status> AbortReplicaRoot(std::uint64_t session_id);
  void SetReplicaLoading(bool loading) noexcept;

  class RemoteReadAwaitable;

  // Connection-worker optimization for a standalone single-key read. The caller
  // holds request/DB population admission through completion. nullopt requests
  // the ordinary owner path; a present result is final (including not-found).
  // Admission runs synchronously; immediately co_await the result on this
  // worker, keeping key and request admission alive through completion. The
  // fast path submits I/O without a child Task; buffer contention falls back.
  // type selects the expected compact encoding. metadata_only returns length
  // and expiry from the index with an empty payload and no buffer/block pin.
  // Never use this for reads inside EXEC/Lua or a multi-key transaction.
  // A selected online diagnostic may borrow caller-owned timing state through
  // completion.
  RemoteReadAwaitable TryRemoteRead(std::uint8_t db_id, std::string_view key,
                                    std::uint16_t slot,
                                    ValueType type = ValueType::kString,
                                    bool metadata_only = false,
                                    ReadLatencyTrace* trace = nullptr);

  // Same admission and lifetime contract as TryRemoteRead, also permitting a
  // key owned by this worker. Published index read guards exclude active
  // mutation intents before capturing/pinning an immutable disk record. Staged
  // values and unavailable guards/buffers still request the ordinary owner
  // path.
  RemoteReadAwaitable TryCompactRead(std::uint8_t db_id, std::string_view key,
                                     std::uint16_t slot, ValueType type,
                                     bool metadata_only = false,
                                     ReadLatencyTrace* trace = nullptr);

  // These operations must execute on OwnerForKey(key), normally through
  // SubmitTaskTo. Only digest/location metadata is retained after completion.
  // routed_partition_id reuses a route computed for this exact key before its
  // owner hop; when present it must equal RedisSlot(key).
  bycorf::Task<absl::StatusOr<DiskValue>> Get(
      std::uint8_t db_id, std::string_view key,
      ReadLatencyTrace* trace = nullptr,
      std::optional<std::uint16_t> routed_partition_id = std::nullopt);
  bycorf::Task<absl::StatusOr<std::uint64_t>> StringLength(
      std::uint8_t db_id, std::string_view key,
      OnlineLatencyTrace* diagnostics = nullptr);
  bycorf::Task<absl::StatusOr<SetResult>> Set(
      std::uint8_t db_id, std::string_view key, std::string_view value,
      SetOptions options = {}, ReplicationCommandAppend* replication = nullptr,
      SetLatencyTrace* trace = nullptr,
      // Source command dispatch may carry the already validated Redis slot.
      // When present it must equal RedisSlot(key) and belong to this worker.
      std::optional<std::uint16_t> routed_partition_id = std::nullopt,
      const MutationPrecondition* mutation_precondition = nullptr);
  bycorf::Task<absl::StatusOr<std::uint64_t>> ListPush(
      std::uint8_t db_id, std::string_view key,
      std::span<const std::string_view> values,
      ReplicationCommandAppend* replication = nullptr,
      const MutationPrecondition* mutation_precondition = nullptr);
  bycorf::Task<absl::StatusOr<ListResult>> ExecuteList(
      std::uint8_t db_id, std::string_view key, const ListOperation& operation,
      ReplicationCommandAppend* replication = nullptr,
      const MutationPrecondition* mutation_precondition = nullptr);
  /// Executes on OwnerForKey(key), retaining its own key protection through IO.
  /// The caller keeps key, operation, its referenced inputs and any optional
  /// replication/precondition state alive until the returned task completes.
  /// Callers already holding key protection use ExecuteSortedSetLocked instead.
  bycorf::Task<absl::StatusOr<SortedSetResult>> ExecuteSortedSet(
      std::uint8_t db_id, std::string_view key,
      const SortedSetOperation& operation,
      ReplicationCommandAppend* replication = nullptr,
      const MutationPrecondition* mutation_precondition = nullptr);
  /// Uses caller-held key S for reads or X for mutations on OwnerForKey(key).
  /// Retain that protection and the borrowed inputs through task completion.
  bycorf::Task<absl::StatusOr<SortedSetResult>> ExecuteSortedSetLocked(
      std::uint8_t db_id, std::string_view key, const Digest& digest,
      const SortedSetOperation& operation, TxShardWrites* tx = nullptr,
      ReplicationCommandAppend* replication = nullptr,
      const MutationPrecondition* mutation_precondition = nullptr);
  // Standalone grouped Hash point/scan operations use parent IS/IX and hold
  // all selected groups through IO. Structural writes retry under whole-key X;
  // compact and externally locked operations retain their existing paths.
  bycorf::Task<absl::StatusOr<HashResult>> ExecuteHash(
      std::uint8_t db_id, std::string_view key, const HashOperation& operation,
      ReplicationCommandAppend* replication = nullptr,
      const MutationPrecondition* mutation_precondition = nullptr);
  // Set point/scan operations share Hash group arbitration. Multi-key Set
  // commands use the pre-locked API and retain their existing atomicity scope.
  bycorf::Task<absl::StatusOr<HashResult>> ExecuteSet(
      std::uint8_t db_id, std::string_view key, const HashOperation& operation,
      ReplicationCommandAppend* replication = nullptr,
      const MutationPrecondition* mutation_precondition = nullptr);
  bycorf::Task<absl::Status> ExecuteCompact(
      std::uint8_t db_id, std::string_view key, ValueType value_type,
      bool read_only, const CompactValueCallback& callback,
      std::uint64_t now_ms = 0, ReplicationCommandAppend* replication = nullptr,
      const MutationPrecondition* mutation_precondition = nullptr,
      CompactAccessOptions access = {});
  bycorf::Task<ExpirationInfo> GetExpiration(std::uint8_t db_id,
                                             std::string_view key);
  bycorf::Task<absl::StatusOr<bool>> UpdateExpiration(
      std::uint8_t db_id, std::string_view key, std::uint64_t expire_at_ms,
      ExpirationCondition condition,
      ReplicationCommandAppend* replication = nullptr,
      const MutationPrecondition* mutation_precondition = nullptr,
      std::uint64_t now_ms = 0, OnlineLatencyTrace* diagnostics = nullptr);
  bycorf::Task<absl::StatusOr<bool>> Delete(
      std::uint8_t db_id, std::string_view key,
      ReplicationCommandAppend* replication = nullptr,
      const MutationPrecondition* mutation_precondition = nullptr,
      OnlineLatencyTrace* diagnostics = nullptr);
  enum class PinAction { kPin, kUnpin, kQuery };
  // Owner-only, process-local String residency. Returns whether the request
  // changed residency, or current residency for kQuery. Never replicated.
  bycorf::Task<absl::StatusOr<bool>> StringPin(std::uint8_t db_id,
                                               std::string_view key,
                                               PinAction action);
  bycorf::Task<bool> Exists(std::uint8_t db_id, std::string_view key);

  // Pre-locked variants for the transaction layer. The caller must already
  // hold this worker's key lock for `digest` in the required mode (shared for
  // reads, exclusive for writes), must run on OwnerForKey(key), and `digest`
  // must equal ComputeDigest(key). Write variants take the worker's
  // store_state_mutex internally and release it before returning.
  //
  // Multi-key atomic writes pass a TxShardWrites per owning shard: its txid
  // tags every record written through it, and the shard accumulates the
  // durability fences and superseded-record retirements the commit needs.
  // After every shard succeeded, the coordinator calls CommitTxWrites: it
  // waits until each fence's data is durable, then appends the kTxCommit
  // record that makes the transaction survive recovery, and only then lets
  // the superseded records leave their blocks' accounting. Without a commit,
  // recovery drops every tagged record — all-or-nothing.
  //
  // now_ms, here or as now_ms_ in an operation, is the time that decides
  // whether a key has expired. A caller whose lookups form one command,
  // transaction, or script passes the same value to each of them, so that no
  // key expires between two of its steps. Zero uses the current clock.
  bycorf::Task<absl::StatusOr<DiskValue>> GetLocked(
      std::uint8_t db_id, std::string_view key, const Digest& digest,
      ReadLatencyTrace* trace = nullptr, std::uint64_t now_ms = 0);

  // Caller holds the key intent (exclusive for writes). Grouped Strings read
  // and replace only intersecting fixed-size segments, publishing one root.
  bycorf::Task<absl::StatusOr<StringSegmentResult>> ExecuteStringSegmentLocked(
      std::uint8_t db_id, std::string_view key, const Digest& digest,
      const StringSegmentOperation& operation, TxShardWrites* tx = nullptr,
      ReplicationCommandAppend* replication = nullptr,
      const MutationPrecondition* mutation_precondition = nullptr);
  bycorf::Task<std::vector<BatchGetValue>> BatchGetLocked(
      std::uint8_t db_id, std::span<const BatchGetRequest> requests,
      std::uint64_t now_ms = 0, OnlineLatencyTrace* diagnostics = nullptr);
  bycorf::Task<absl::StatusOr<std::uint64_t>> StringLengthLocked(
      std::uint8_t db_id, std::string_view key, const Digest& digest,
      std::uint64_t now_ms = 0, OnlineLatencyTrace* diagnostics = nullptr);
  bycorf::Task<absl::StatusOr<SetResult>> SetLocked(
      std::uint8_t db_id, std::string_view key, const Digest& digest,
      std::string_view value, SetOptions options = {},
      TxShardWrites* tx = nullptr,
      ReplicationCommandAppend* replication = nullptr,
      SetLatencyTrace* trace = nullptr,
      const MutationPrecondition* mutation_precondition = nullptr);
  bycorf::Task<absl::StatusOr<std::uint64_t>> ListPushLocked(
      std::uint8_t db_id, std::string_view key, const Digest& digest,
      std::span<const std::string_view> values, TxShardWrites* tx = nullptr,
      ReplicationCommandAppend* replication = nullptr,
      const MutationPrecondition* mutation_precondition = nullptr);
  bycorf::Task<absl::StatusOr<ListResult>> ExecuteListLocked(
      std::uint8_t db_id, std::string_view key, const Digest& digest,
      const ListOperation& operation, TxShardWrites* tx = nullptr,
      ReplicationCommandAppend* replication = nullptr,
      const MutationPrecondition* mutation_precondition = nullptr);
  bycorf::Task<absl::StatusOr<HashResult>> ExecuteHashLocked(
      std::uint8_t db_id, std::string_view key, const Digest& digest,
      const HashOperation& operation, TxShardWrites* tx = nullptr,
      ReplicationCommandAppend* replication = nullptr,
      const MutationPrecondition* mutation_precondition = nullptr);
  bycorf::Task<absl::StatusOr<HashResult>> ExecuteSetLocked(
      std::uint8_t db_id, std::string_view key, const Digest& digest,
      const HashOperation& operation, TxShardWrites* tx = nullptr,
      ReplicationCommandAppend* replication = nullptr,
      const MutationPrecondition* mutation_precondition = nullptr);
  bycorf::Task<absl::Status> ExecuteCompactLocked(
      std::uint8_t db_id, std::string_view key, const Digest& digest,
      ValueType value_type, bool read_only,
      const CompactValueCallback& callback, TxShardWrites* tx = nullptr,
      std::uint64_t now_ms = 0, ReplicationCommandAppend* replication = nullptr,
      const MutationPrecondition* mutation_precondition = nullptr,
      CompactAccessOptions access = {});
  bycorf::Task<ExpirationInfo> GetExpirationLocked(std::uint8_t db_id,
                                                   std::string_view key,
                                                   const Digest& digest,
                                                   std::uint64_t now_ms = 0);
  // Checked metadata for externally observable TYPE/TTL/EXISTS replies.
  // Missing/expired is an OK exists_=false result; an indeterminate grouped
  // transaction is an error, never an invented absence or partial metadata.
  // The locked form requires the caller's shared/exclusive key intent.
  bycorf::Task<absl::StatusOr<ExpirationInfo>> ReadKeyMetadata(
      std::uint8_t db_id, std::string_view key,
      OnlineLatencyTrace* diagnostics = nullptr);
  bycorf::Task<absl::StatusOr<ExpirationInfo>> ReadKeyMetadataLocked(
      std::uint8_t db_id, std::string_view key, const Digest& digest,
      std::uint64_t now_ms = 0, OnlineLatencyTrace* diagnostics = nullptr);
  bycorf::Task<absl::StatusOr<RawValue>> ReadRawValueLocked(
      std::uint8_t db_id, std::string_view key, const Digest& digest,
      std::uint64_t now_ms = 0, OnlineLatencyTrace* diagnostics = nullptr);
  bycorf::Task<absl::StatusOr<RawValue>> ReadRawValue(std::uint8_t db_id,
                                                      std::string_view key);
  // Captures a graph under the caller's key intent. The returned reader pins
  // that version until released. A Stream range selects message records and
  // reports its selected cardinality; other types ignore the range argument.
  // A non-null diagnostics observer must outlive the reader and every awaited
  // read; asynchronous pin cleanup does not retain or record through it.
  bycorf::Task<absl::StatusOr<TransferValue>> ReadValueForTransferLocked(
      std::uint8_t db_id, std::string_view key, const Digest& digest,
      std::optional<StreamRangeAccess> stream_range = std::nullopt,
      std::uint64_t now_ms = 0, OnlineLatencyTrace* diagnostics = nullptr);
  bycorf::Task<absl::Status> WriteValueForTransferLocked(
      std::uint8_t db_id, std::string_view key, const Digest& digest,
      const TransferValue& value, TxShardWrites* tx = nullptr,
      ReplicationCommandAppend* replication = nullptr,
      const MutationPrecondition* mutation_precondition = nullptr,
      std::uint64_t now_ms = 0);
  bycorf::Task<absl::StatusOr<RestoreRawResult>> RestoreRawValue(
      std::uint8_t db_id, std::string_view key, const RawValue& value,
      bool replace, ReplicationCommandAppend* replication = nullptr,
      const MutationPrecondition* mutation_precondition = nullptr,
      std::uint64_t now_ms = 0);
  // Atomically replaces a collection from bounded pages, accepting arbitrary
  // Sorted Set input order while rejecting duplicate fields/members. No
  // aggregate compact value is built. A busy result does not consume reader.
  // Failure aborts the uncommitted graph; successful EOF/count validation is
  // required before any enclosing transaction can commit its auxiliaries.
  bycorf::Task<absl::StatusOr<RestoreRawResult>> RestoreCollectionValue(
      std::uint8_t db_id, std::string_view key, ValueType type,
      std::uint64_t expire_at_ms, bool replace,
      std::optional<std::uint64_t> expected_items, CollectionPageReader reader,
      ReplicationCommandAppend* replication = nullptr,
      const MutationPrecondition* mutation_precondition = nullptr,
      std::uint64_t now_ms = 0);
  // Borrows the caller's exclusive key lock and optional outer transaction.
  // Its independent command decision is committed only at complete EOF.
  bycorf::Task<absl::StatusOr<RestoreRawResult>> RestoreCollectionValueLocked(
      std::uint8_t db_id, std::string_view key, const Digest& digest,
      ValueType type, std::uint64_t expire_at_ms, bool replace,
      std::optional<std::uint64_t> expected_items, CollectionPageReader reader,
      TxShardWrites* tx = nullptr,
      ReplicationCommandAppend* replication = nullptr,
      const MutationPrecondition* mutation_precondition = nullptr,
      std::uint64_t now_ms = 0);
  bycorf::Task<absl::StatusOr<RestoreRawResult>> RestoreRawValueLocked(
      std::uint8_t db_id, std::string_view key, const Digest& digest,
      const RawValue& value, bool replace, TxShardWrites* tx = nullptr,
      ReplicationCommandAppend* replication = nullptr,
      const MutationPrecondition* mutation_precondition = nullptr,
      std::uint64_t now_ms = 0);
  bycorf::Task<absl::Status> WriteRawValueLocked(
      std::uint8_t db_id, std::string_view key, const Digest& digest,
      const RawValue& value, TxShardWrites* tx = nullptr,
      ReplicationCommandAppend* replication = nullptr,
      const MutationPrecondition* mutation_precondition = nullptr);
  bycorf::Task<absl::StatusOr<bool>> UpdateExpirationLocked(
      std::uint8_t db_id, std::string_view key, const Digest& digest,
      std::uint64_t expire_at_ms, ExpirationCondition condition,
      TxShardWrites* tx = nullptr,
      ReplicationCommandAppend* replication = nullptr,
      const MutationPrecondition* mutation_precondition = nullptr,
      std::uint64_t now_ms = 0, OnlineLatencyTrace* diagnostics = nullptr);
  bycorf::Task<absl::StatusOr<bool>> DeleteLocked(
      std::uint8_t db_id, std::string_view key, const Digest& digest,
      TxShardWrites* tx = nullptr,
      ReplicationCommandAppend* replication = nullptr,
      const MutationPrecondition* mutation_precondition = nullptr,
      std::uint64_t now_ms = 0, OnlineLatencyTrace* diagnostics = nullptr);
  bycorf::Task<bool> ExistsLocked(std::uint8_t db_id, std::string_view key,
                                  const Digest& digest,
                                  std::uint64_t now_ms = 0);

  // Appends the commit record for a transaction whose shard writes all
  // succeeded. Runs on any worker; fences and retirements come from the
  // per-shard TxShardWrites. May run in the background for asynchronous client
  // acknowledgement. A grouped decision that another mutation inherits is
  // not inheritable until its own durability fence completes.
  // Rejects non-null shard receipts whose ID differs from the supplied
  // nonzero txid; the commit record derives its ID from a matching receipt.
  bycorf::Task<absl::Status> CommitTxWrites(std::uint64_t txid,
                                            std::vector<TxShardWrites*> shards);
  // Rejects an already-known failed grouped transaction before its coordinator
  // publishes effects, queues a commit, or acknowledges success. All command
  // callbacks must have settled before this check. This does not wait for IO
  // and does not promise that an otherwise valid transaction is durable.
  static absl::Status ValidateTxCommit(std::span<const TxShardWrites> writes);
  // Transfers one successful transaction's receipts to the current worker's
  // commit coordinator. At most one coordinator coroutine runs per worker;
  // it merges durability fences and appends commit decisions in batches.
  // Foreground capacity failures before commit append retain their receipts
  // for retry ahead of later commits. Terminal failures latch durability
  // failure; shutdown stops retries without certifying abandoned writes.
  // Returns true when the caller may reply immediately. A false result means
  // the worker-local queue crossed its high watermark; the command should
  // await WaitForTxCommitCapacity() before replying. The idle fast path does
  // not create or await another coroutine.
  [[nodiscard]] bool EnqueueTxCommit(std::uint64_t txid,
                                     std::vector<TxShardWrites> writes);
  // diagnostics borrows only the foreground wait, never queued receipts.
  bycorf::Task<absl::Status> WaitForTxCommitCapacity(
      OnlineLatencyTrace* diagnostics = nullptr);
  // Settles a complete transaction's participant on its owning worker while
  // its key locks are still held. Success publishes FULL after-images before
  // discarding undo; rollback restores the journal without publishing them.
  // This is logical settlement, not a durability fence: async commit callers
  // must settle before transferring receipts to the commit coordinator.
  // Command-local undo inside EXEC/Lua must use the lower-level undo APIs;
  // the outer transaction is not ready to publish at those checkpoints.
  bycorf::Task<absl::Status> FinishTxLocal(TxShardWrites& shard,
                                           bool rollback = false);

  // Allocates a transaction id for tagging a multi-key write. Never zero.
  static std::uint64_t AllocateWriteTxid() noexcept;

  // Binds every shard receipt of one storage transaction to the current
  // transaction and gives every shard one shared lease.
  void InitializeTxWrites(
      std::uint64_t txid, std::span<TxShardWrites> writes,
      MutationPrecondition mutation_precondition = MutationPrecondition{},
      OnlineLatencyTrace* diagnostics = nullptr);

  // Stop background commit retries and release reply-side capacity waits.
  // Call when request admission closes, before waiting for accepted requests.
  // Thread-safe, irreversible, and does not start the final storage flush.
  void BeginShutdown() noexcept;

  // Samples commit activity across workers and each worker's lifetime queue
  // peak.
  TxCommitBatchTotals TxCommitBatchStats() const;

  // Undo every journaled write of the transaction on the calling shard:
  // overwritten keys get their previous location back (and their partitions
  // force a replica re-copy, since aborted values may already have shipped),
  // freshly created keys leave the index. This writes nothing, so it also works
  // on a full device, but the transaction must not commit afterwards. Must run
  // on the owning shard with the transaction's key locks still held.
  // With `compensation`, restore every undo entry by appending a later record
  // carrying the same transaction id. This is required for command-local
  // rollback inside EXEC: its outer commit must make the restored state, not
  // an earlier failed half-write, win again during recovery.
  bycorf::Task<absl::Status> RollbackTxLocal(
      std::uint64_t txid, TxShardWrites* compensation = nullptr);
  // Drop the journal without acting on it (the transaction succeeded).
  bycorf::Task<absl::Status> DiscardTxUndoLocal(std::uint64_t txid);

  // Called on the owner worker when a delete, an expiration or a value of
  // another type replaces a Stream, and with it its consumer groups. The key's
  // exclusive lock may still be held. The callback must not suspend or keep the
  // key view. Set it before the workers start.
  void SetStreamRemovedCallback(
      void (*callback)(std::uint8_t db_id, std::string_view key)) noexcept;

  // Freeze/unfreeze expiration writes for stable-count scans (KEYS). The
  // caller must already exclude client writes (closed database gate).
  bycorf::Task<absl::Status> QuiesceExpiration();
  void ResumeExpiration() noexcept;
  // Enables or disables admission of active-expiration mutations. This is a
  // non-blocking switch: disabling prevents later cycles from entering but
  // does not drain a cycle already in progress. Before replacing or detaching
  // a population, callers must either set replica loading first (so an
  // already-entered expiration append is rejected) or successfully quiesce
  // expiration and keep it paused across the transition. Re-enable only after
  // the stable local population is authoritative and its recovery fence is
  // clear. Disabling also cancels queued or suspended work carrying the old
  // capability. A false-to-true transition installs a fresh permanent
  // capability, while repeating true for the current valid permanent grant is
  // idempotent; replacing a finite grant with permanent still cancels the
  // finite capability. Retiring a bound shared lease also revokes its request
  // and source admission epoch, so local role loss cannot race ordinary Meta
  // renewal. This call never grants client mutation authority by itself.
  void SetExpirationAuthority(bool authority) noexcept;
  // Installs a fresh, revocable active-expiration capability whose absolute
  // deadline is measured from Linux CLOCK_BOOTTIME. Queued work carries that
  // exact capability to the storage mutation cut, so expiration, revocation,
  // or replacement cannot be bypassed by a delayed cycle. Calling this again
  // replaces the previous capability. This does not grant client mutation
  // authority or affect Tomb Raider.
  absl::Status SetExpirationAuthorityUntil(
      std::chrono::nanoseconds deadline_since_boot) noexcept;
  // Binds a shared finite lease once. Ordinary control-worker renewal updates
  // captured expiration capabilities without submitting work to data workers.
  absl::Status SetExpirationAuthorityUntil(
      std::shared_ptr<LeaseDeadline> lease) noexcept;
  std::uint32_t ExpirationPauseCount() const noexcept;

  // Process-wide runtime settings, readable and writable from any worker.
  // Values must be positive uint32 integers; invalid updates leave state
  // intact. Each cycle snapshots its budgets after waking. Interval changes
  // apply to the next sleep and do not interrupt one already in progress. These
  // settings do not change expiration authority or persist across engine
  // lifetimes.
  std::uint32_t ActiveExpirationConfigValue(
      ActiveExpirationConfigKey key) const noexcept;
  absl::Status ConfigureActiveExpiration(ActiveExpirationConfigKey key,
                                         std::uint64_t value);

  // Lifetime totals of the tomb raider (rounds run, tombstone entries
  // reaped, stale shielding bits cleared).
  TombRaiderTotals TombRaiderStats() const noexcept;
  // Reconfigures the worker-0 scheduler. An in-flight round always finishes;
  // the new schedule starts counting from that completion.
  bycorf::Task<absl::Status> ConfigureTombRaider(TombRaiderConfigUpdate update);
  // Runtime relocation pacing. Reducing concurrency does not cancel active
  // passes; it prevents replacements until the active count reaches the new
  // limit. Sleep changes take effect at the next checkpoint.
  DefragTotals DefragStats() const noexcept;
  bycorf::Task<absl::Status> ConfigureDefrag(DefragConfigUpdate update);
  TxCleanerTotals TxCleanerStats() const noexcept;
  // Free blocks of all devices that stay unused because of a read error.
  std::uint64_t QuarantinedBlocks() const noexcept;
  std::uint32_t TxCleanerCooldownMs() const noexcept;
  absl::Status ConfigureTxCleanerCooldown(std::uint64_t cooldown_ms);
  bycorf::Task<StorageDurabilityStats> DurabilityStats() const;
  // Collect existing diagnostics without running INFO. Mutable staging is
  // sampled on each data worker without locking. Large slot tables yield
  // between bounded batches; each batch reads without suspension. The
  // pending durability counts retain conservative before/after sampling.
  // Requires initialized workers that remain alive until collection finishes.
  bycorf::Task<StorageDiagnosticsSnapshot> CollectDiagnostics() const;
  bycorf::Task<StorageMetricsSnapshot> CollectMetrics() const;

  // Non-suspending index probe for WATCH: whether the key currently holds a
  // live (non-tombstone, unexpired) value. Must run on OwnerForKey(key).
  bycorf::Task<bool> KeyLive(std::uint8_t db_id, std::string_view key,
                             const Digest& digest, std::uint64_t now_ms = 0);

 private:
  friend class ExpirationAuthorityTestPeer;
  friend class TombRaiderTestPeer;
  friend class LoadValueAwaitableTestPeer;
  friend class RemoteGetTestPeer;
  friend class TxCleanerPipelineTestPeer;
  friend class WriteBufferTestPeer;
  friend class RedisExportBufferTestPeer;
  class Impl;
  std::unique_ptr<Impl> impl_;
};

// Embeds the connection-worker continuation without a child coroutine. An
// admitted flight owns its pin, DMA lease and device completion independently;
// destroying a waiter detaches it without cancelling that producer. Exclusive
// bypass keeps the inline completion and its existing drain-before-frame-
// destruction contract. Neither mode permits moving a published awaitable.
class StorageEngine::RemoteReadAwaitable {
 public:
  using Result = std::optional<absl::StatusOr<CompactReadValue>>;

  RemoteReadAwaitable(RemoteReadAwaitable&&) = delete;
  RemoteReadAwaitable& operator=(RemoteReadAwaitable&&) = delete;
  RemoteReadAwaitable(const RemoteReadAwaitable&) = delete;
  RemoteReadAwaitable& operator=(const RemoteReadAwaitable&) = delete;

  bool await_ready() const noexcept {
    return !io_.has_value() || io_->flight_completed();
  }
  bool await_suspend(std::coroutine_handle<> awaiting) {
    return io_->await_suspend(awaiting);
  }
  Result await_resume();

 private:
  friend class StorageEngine;
  friend class StorageEngine::Impl;
  friend class RemoteGetTestPeer;

  struct Pin {
    Impl* engine_ = nullptr;
    std::uint64_t block_id_ = 0;
    unsigned owner_ = 0;
    bool owns_ = false;
    void Reset();
    ~Pin();
  };

  RemoteReadAwaitable(Impl& engine, std::uint8_t db_id, std::string_view key,
                      std::uint16_t slot, ValueType type, bool metadata_only,
                      ReadLatencyTrace* trace, bool allow_local = false);
  bool Current(const Impl& engine) const noexcept;

  Result ready_;
  std::string_view key_;
  RecordLocation location_;
  std::uint64_t generation_ = 0;
  std::uint64_t db_epoch_ = 0;
  std::uint64_t replication_epoch_ = 0;
  // A compact record and its alignment padding fit inside one storage block.
  // Keep these bounded lengths narrow in every connection's request frame.
  std::uint32_t record_headroom_ = 0;
  std::uint32_t read_bytes_ = 0;
  std::uint16_t slot_ = 0;
  std::uint8_t db_id_ = 0;
  ValueType type_ = ValueType::kString;
  bool metadata_only_ = false;
  // Reverse destruction releases the completion and buffer before the pin,
  // including when an admitted awaitable is destroyed without being awaited.
  Pin pin_;
  ReadBufferLease lease_;
  // Timestamp the actual CQE before the connection is scheduled again. This
  // completion keeps CQE time separate from subsequent coroutine scheduling.
  class TracedReadIo : public ReadFlightWaiter {
   public:
    TracedReadIo(RemoteReadAwaitable& read, bycorf::Worker& worker,
                 bycorf::FixedFile file, std::uint64_t offset,
                 ReadFlightRegistry* registry);
    // Admission can join before a payload buffer is acquired. Publishing a
    // producer is deferred until await_suspend can submit without yielding.
    bool TryJoin();
    void SetBuffer();
    bool await_suspend(std::coroutine_handle<> awaiting);
    absl::StatusOr<std::size_t> await_resume();
    void Complete(bycorf::Worker& worker, int result, unsigned flags) override;

   private:
    friend class RemoteGetTestPeer;
    // Expose construction so hash-only callers do not materialize the
    // comparison fields; full equality still checks every identity fence.
    [[gnu::always_inline]] ReadFlightKey Key() const {
      const auto& location = read_.location_;
      return {.engine = reinterpret_cast<std::uintptr_t>(read_.pin_.engine_),
              .block = location.block_id(),
              .allocation_epoch = location.allocation_epoch(),
              .mutation_sequence = location.mutation_sequence_,
              .aligned_offset = offset_,
              .read_bytes = read_.read_bytes_,
              .db_epoch = read_.db_epoch_,
              .replication_epoch = read_.replication_epoch_,
              .population_generation = read_.generation_,
              .file = file_.index_,
              .record_offset = location.record_offset(),
              .record_bytes = location.total_disk_bytes(),
              .block_owner = static_cast<std::uint16_t>(location.block_owner()),
              .db = read_.db_id_};
    }
    void ReceiveRead(bycorf::Worker& worker, ReadResultBuffer&& buffer,
                     int result, unsigned flags) override;
    void FinishTrace();
    void Joined();
    RemoteReadAwaitable& read_;
    ReadFlightRegistry* registry_;
    std::size_t hash_ = 0;
    bycorf::Worker& worker_;
    bycorf::FixedFile file_;
    bool fixed_ = false;
    bycorf::FixedBuffer buffer_{};
    std::uint64_t offset_;
    ReadLatencyTrace* trace_;
  };
  ReadLatencyTrace* trace_;
  std::optional<TracedReadIo> io_;
};

}  // namespace lavik::storage
