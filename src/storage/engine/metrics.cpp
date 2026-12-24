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

#include <sys/statvfs.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>

#include "impl.h"

namespace lavik::storage {
namespace {
constexpr std::size_t kDiagnosticSlotsPerBatch = 256;
}  // namespace

std::uint64_t StorageEngine::Impl::LocalDirtyStagingBytes() const {
  std::uint64_t dirty = 0;
  // Run without suspension on the owner, avoiding store locks and additional
  // accounting on the append/flush paths. Released slots do not contribute.
  for (const StagingSlot& slot : CurrentStore().staging_slots_) {
    if (slot.write_buffer_id_ == 0) continue;
    if (slot.committed_bytes_ >= slot.durable_bytes_) {
      dirty += slot.committed_bytes_ - slot.durable_bytes_;
    }
  }
  return dirty;
}

Task<std::uint64_t> StorageEngine::Impl::CollectLocalDirtyStagingBytes() const {
  std::uint64_t dirty = 0;
  const std::size_t limit = CurrentStore().staging_slots_.size();
  // Capture a finite upper bound, not an iterator or slot reference. Owners
  // may append, release and reuse slots while we yield. Each slot is read
  // without suspension; this diagnostic is deliberately not a write barrier.
  for (std::size_t first = 0; first < limit;
       first += kDiagnosticSlotsPerBatch) {
    const auto end = std::min(limit, first + kDiagnosticSlotsPerBatch);
    for (std::size_t index = first; index < end; ++index) {
      const auto& slot = CurrentStore().staging_slots_[index];
      if (slot.write_buffer_id_ != 0 &&
          slot.committed_bytes_ >= slot.durable_bytes_) {
        dirty += slot.committed_bytes_ - slot.durable_bytes_;
      }
    }
    if (end < limit) co_await bycorf::Yield(*CurrentStore().worker_);
  }
  co_return dirty;
}

std::uint64_t StorageEngine::Impl::ActiveTxCommits() const noexcept {
  // Shutdown and promotion drain admission first. Once no new receipt can
  // enter, every owner count decreases monotonically and a zero sum is final.
  // Online diagnostics may observe different owners at different instants.
  std::uint64_t pending = 0;
  for (const auto& counters : tx_commit_counters_)
    pending += counters.active_.load(std::memory_order_acquire);
  return pending;
}

TxCommitBatchTotals StorageEngine::Impl::TxCommitBatchStats() const {
  TxCommitBatchTotals totals{
      .batches_ = tx_commit_batches_.load(std::memory_order_acquire),
      .transactions_ =
          tx_commit_batch_transactions_.load(std::memory_order_acquire),
      .input_fences_ = tx_commit_input_fences_.load(std::memory_order_acquire),
      .merged_fences_ =
          tx_commit_merged_fences_.load(std::memory_order_acquire),
      .worker_queue_peaks_ = {},
      .backpressure_waits_ =
          tx_commit_backpressure_waits_.load(std::memory_order_acquire),
      .retries_ = tx_commit_retries_.load(std::memory_order_acquire),
      .queue_high_watermark_ = kTxCommitQueueHighWatermark,
  };
  totals.worker_queue_peaks_.reserve(tx_commit_counters_.size());
  for (const auto& counters : tx_commit_counters_) {
    totals.queue_depth_ += counters.depth_.load(std::memory_order_relaxed);
    totals.worker_queue_peaks_.push_back(
        counters.peak_.load(std::memory_order_relaxed));
  }
  return totals;
}

void StorageEngine::Impl::UpdateDurabilityPending(
    StorageDurabilityStats& stats) const {
  stats.failed_ |= DurabilityFailed();
  // Sample before and after visiting workers. A registered commit may finish
  // and append on an already-visited worker; retaining the earlier nonzero
  // count keeps the observation conservative until the next dirty-byte scan.
  stats.flushes_pending_ = std::max(
      stats.flushes_pending_, active_flushes_.load(std::memory_order_acquire));
  stats.tx_commits_pending_ =
      std::max(stats.tx_commits_pending_, ActiveTxCommits());
}

Task<StorageDurabilityStats> StorageEngine::Impl::DurabilityStats() const {
  StorageDurabilityStats result;
  UpdateDurabilityPending(result);
  for (unsigned target = 0; target < worker_count_; ++target) {
    const auto [dirty, oldest_ms] = co_await bycorf::SubmitTo(target, [this] {
      return std::pair(LocalDirtyStagingBytes(),
                       OldestUnflushedMs(CurrentStore()));
    });
    result.dirty_staging_bytes_ += dirty;
    result.oldest_unflushed_ms_ =
        std::max(result.oldest_unflushed_ms_, oldest_ms);
  }
  UpdateDurabilityPending(result);
  co_return result;
}

Task<StorageDiagnosticsSnapshot> StorageEngine::Impl::CollectDiagnostics(
    std::vector<StorageReplicationLogMetrics>* replication_logs,
    std::vector<StorageReadFlightMetrics>* read_flights) const {
  struct WorkerDiagnostics {
    ReadFlightStats read_flights;
    std::uint64_t pending = 0;
    std::uint64_t waiters_pending = 0;
    std::uint64_t eligible_attempts = 0;
    std::uint64_t metadata_bypass = 0;
    std::uint64_t string_run_reads = 0;
    std::uint64_t string_run_fallbacks = 0;
    std::uint64_t shared_bytes = 0;
    std::uint64_t shared_peak_bytes = 0;
    std::uint64_t oldest_unflushed_ms = 0;
    std::optional<std::uint64_t> dirty_bytes;
  };

  StorageDiagnosticsSnapshot result;
  result.tx_cleaner_ = TxCleanerStats();
  result.tx_commit_batches_ = TxCommitBatchStats();
  if (replication_logs != nullptr) {
    replication_logs->clear();
    replication_logs->reserve(worker_count_);
  }
  if (read_flights != nullptr) {
    read_flights->clear();
    read_flights->reserve(worker_count_);
  }
  UpdateDurabilityPending(result.durability_);
  for (unsigned target = 0; target < worker_count_; ++target) {
    // The collector exclusively owns this output until SubmitTo completes.
    // Reserve before visiting workers and never mutate the vector while its
    // element is borrowed, so the callback can fill it without another copy.
    auto* replication = replication_logs == nullptr
                            ? nullptr
                            : &replication_logs->emplace_back();
    const auto observation = co_await bycorf::SubmitTo(target, [this, target,
                                                                replication] {
      // Snapshot mutable counters on their owner, then return by value.
      // Only the collecting worker updates the totals; passing &result
      // would move the same accumulator cache lines through every worker.
      WorkerDiagnostics local;
      const auto& store = CurrentStore();
      local.eligible_attempts = store.read_flight_eligible_attempts_;
      local.metadata_bypass = store.read_flight_metadata_failed_
                                  ? store.read_flight_eligible_attempts_
                                  : 0;
      local.string_run_reads = store.string_run_reads_;
      local.string_run_fallbacks = store.string_run_fallbacks_;
      if (store.read_flights_) {
        local.read_flights = store.read_flights_->stats();
        local.pending = store.read_flights_->size();
        local.waiters_pending = store.read_flights_->pending_waiters();
      }
      local.shared_bytes = store.buffers_.shared_read_bytes();
      local.shared_peak_bytes = store.buffers_.shared_read_peak_bytes();
      if (replication != nullptr) {
        const ReplicationLogInfo log = LocalReplicationLogInfo();
        *replication = StorageReplicationLogMetrics{
            .worker_id_ = target,
            .floor_lsn_ = log.floor_lsn_,
            .tail_lsn_ = log.tail_lsn_,
            .coverage_revocations_ = log.coverage_revocations_,
            .backpressure_waits_ = log.backpressure_waits_,
            .chunk_count_ = log.block_count_,
            .capacity_bytes_ = log.capacity_bytes_,
            .publish_queue_bytes_ = log.publish_queue_bytes_,
            .publish_queue_capacity_bytes_ = log.publish_queue_capacity_bytes_,
            .fullsync_publish_queue_bytes_ = log.fullsync_publish_queue_bytes_,
            .fullsync_publisher_admitted_bytes_ =
                log.fullsync_publisher_admitted_bytes_,
            .fullsync_publish_queue_capacity_bytes_ =
                log.fullsync_publish_queue_capacity_bytes_,
            .fullsync_session_count_ = log.fullsync_session_count_,
            .pinned_cursors_ = log.retained_cursor_count_,
            .fullsync_backpressure_waits_ = log.fullsync_backpressure_waits_,
            .active_ = log.state_ == ReplicationLogState::kActive,
            .backpressured_ = log.capacity_backpressured_,
        };
      }
      local.oldest_unflushed_ms = OldestUnflushedMs(store);
      // The common small-store path keeps its single callback. Only a
      // large historical slot table needs a separately scheduled coroutine.
      if (store.staging_slots_.size() <= kDiagnosticSlotsPerBatch)
        local.dirty_bytes = LocalDirtyStagingBytes();
      return local;
    });
    if (read_flights != nullptr) {
      read_flights->push_back(StorageReadFlightMetrics{
          .worker_id_ = target,
          .stats_ = observation.read_flights,
          .pending_ = observation.pending,
          .waiters_pending_ = observation.waiters_pending,
          .eligible_attempts_ = observation.eligible_attempts,
          .metadata_bypass_ = observation.metadata_bypass,
          .shared_bytes_ = observation.shared_bytes,
          .shared_peak_bytes_ = observation.shared_peak_bytes,
      });
    }
    const auto& local = observation.read_flights;
    auto& total = result.read_flights_;
    total.leaders += local.leaders;
    total.joins += local.joins;
    total.cancellations += local.cancellations;
    total.rejected += local.rejected;
    total.table_full += local.table_full;
    total.waiter_full += local.waiter_full;
    total.shared_budget += local.shared_budget;
    result.read_flights_pending_ += observation.pending;
    result.read_flight_waiters_pending_ += observation.waiters_pending;
    result.read_flight_eligible_attempts_ += observation.eligible_attempts;
    result.read_flight_metadata_bypass_ += observation.metadata_bypass;
    result.string_run_reads_ += observation.string_run_reads;
    result.string_run_fallbacks_ += observation.string_run_fallbacks;
    result.shared_read_bytes_ += observation.shared_bytes;
    result.shared_read_peak_bytes_ += observation.shared_peak_bytes;
    result.durability_.oldest_unflushed_ms_ =
        std::max(result.durability_.oldest_unflushed_ms_,
                 observation.oldest_unflushed_ms);
    if (observation.dirty_bytes.has_value()) {
      result.durability_.dirty_staging_bytes_ += *observation.dirty_bytes;
    } else {
      result.durability_.dirty_staging_bytes_ += co_await bycorf::SubmitTaskTo(
          target, [this] { return CollectLocalDirtyStagingBytes(); });
    }
  }
  UpdateDurabilityPending(result.durability_);
  result.expiration_pause_count_ = ExpirationPauseCount();
  co_return result;
}

Task<StorageMetricsSnapshot> StorageEngine::Impl::CollectMetrics() const {
  struct AllocatorMetrics {
    std::uint64_t available_blocks_ = 0;
    std::uint64_t quarantined_blocks_ = 0;
  };

  StorageMetricsSnapshot result;
  result.diagnostics_ = co_await CollectDiagnostics(&result.replication_logs_,
                                                    &result.read_flights_);
  result.devices_.reserve(devices_.size());
  for (std::size_t index = 0; index < devices_.size(); ++index) {
    const StorageDevice& device = devices_[index];
    const bycorf::WorkerId owner = device_allocators_[index]->owner_;
    const AllocatorMetrics allocator =
        co_await bycorf::SubmitTo(owner, [this, index] {
          const DeviceAllocator& state = *device_allocators_[index];
          const StorageDevice& device = devices_[index];
          const std::uint64_t pristine =
              state.next_pristine_ < device.capacity_blocks_
                  ? device.capacity_blocks_ - state.next_pristine_
                  : 0;
          return AllocatorMetrics{
              .available_blocks_ = pristine + state.ready_blocks_.size() +
                                   state.cold_free_.size(),
              .quarantined_blocks_ =
                  state.quarantined_blocks_.load(std::memory_order_relaxed),
          };
        });
    const std::uint64_t reserve = DefragReserveForDevice(index);
    const std::uint64_t foreground_blocks =
        allocator.available_blocks_ > reserve
            ? allocator.available_blocks_ - reserve
            : 0;
    StorageDeviceMetrics metrics{
        .path_ = device.path_,
        .device_id_ = device.id_,
        .capacity_bytes_ = device.data_block_count_ * kStorageBlockBytes,
        .available_bytes_ = foreground_blocks * kStorageBlockBytes,
        .quarantined_blocks_ = allocator.quarantined_blocks_,
        .filesystem_available_bytes_ = std::nullopt,
    };
    if (!device.is_block_device_) {
      struct statvfs filesystem{};
      if (::statvfs(device.path_.c_str(), &filesystem) == 0) {
        metrics.filesystem_available_bytes_ =
            static_cast<std::uint64_t>(filesystem.f_bavail) *
            static_cast<std::uint64_t>(filesystem.f_frsize);
      }
    }
    result.devices_.push_back(std::move(metrics));
  }
  co_return result;
}

}  // namespace lavik::storage
