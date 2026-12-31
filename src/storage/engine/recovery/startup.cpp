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

#if BYCORF_KERNEL_BYPASS
#include <spdk/env.h>
#include <spdk/env_dpdk.h>
#endif

#include "../impl.h"
#include "budget.h"

namespace lavik::storage {
#if BYCORF_KERNEL_BYPASS
namespace {

// Called once after every worker has allocated its fixed buffers and opened
// its SPDK queues. Read the already initialized EAL; diagnostics must not
// initialize it or turn a statistics failure into a storage startup failure.
// EAL heap usage includes Lavik's retained-accounted DMA buffers, so these
// numbers must not be added to retained memory. Heap capacity is not RSS or
// the host's hugepage reservation. NUMA snapshots are sampled sequentially.
void LogSpdkMemoryStats() {
  spdk_env_dpdk_mem_stats total{};
  std::size_t numa_nodes = 0;
  std::int32_t numa_id;
  SPDK_ENV_FOREACH_NUMA_ID(numa_id) {
    spdk_env_dpdk_mem_stats stats{};
    const int rc = spdk_env_dpdk_get_mem_stats(&stats, numa_id);
    if (rc != 0) {
      // Do not publish a partial sum as the process total.
      spdlog::warn(
          "SPDK/EAL memory phase=storage-open numa={} statistics failed: "
          "rc={}; aggregate unavailable",
          numa_id, rc);
      return;
    }
    spdlog::info(
        "SPDK/EAL memory phase=storage-open numa={} heap_total_bytes={} "
        "heap_allocated_bytes={} heap_free_bytes={} "
        "largest_free_block_bytes={}",
        numa_id, stats.heap_totalsz_bytes, stats.heap_allocsz_bytes,
        stats.heap_freesz_bytes, stats.greatest_free_size);
    ++numa_nodes;
    total.heap_totalsz_bytes += stats.heap_totalsz_bytes;
    total.heap_allocsz_bytes += stats.heap_allocsz_bytes;
    total.heap_freesz_bytes += stats.heap_freesz_bytes;
    // Separate free blocks cannot satisfy one larger contiguous allocation.
    total.greatest_free_size =
        std::max(total.greatest_free_size, stats.greatest_free_size);
  }
  if (numa_nodes == 0) {
    spdlog::warn("SPDK/EAL memory phase=storage-open has no NUMA statistics");
    return;
  }
  spdlog::info(
      "SPDK/EAL memory phase=storage-open numa=all numa_nodes={} "
      "heap_total_bytes={} heap_allocated_bytes={} heap_free_bytes={} "
      "largest_free_block_bytes={} (includes retained-accounted storage "
      "buffers; do not add to retained memory)",
      numa_nodes, total.heap_totalsz_bytes, total.heap_allocsz_bytes,
      total.heap_freesz_bytes, total.greatest_free_size);
}

}  // namespace
#endif

Task<absl::Status> StorageEngine::Impl::InitializeWorker(Worker& worker) {
  WorkerStore& store = *stores_[worker.id()];
  store.worker_ = &worker;
  store.engine_ = this;

  std::vector<FixedBuffer> device_buffers;
  for (const auto& allocator : device_allocators_) {
    if (allocator->owner_ == worker.id())
      device_buffers.push_back(allocator->metadata_write_buffer_);
  }
  if (store.zero_header_.initialized())
    device_buffers.push_back(store.zero_header_.io_buffer());
  absl::Status status =
      store.buffers_.Init(worker, options_.buffers_, device_buffers);
  if (status.ok()) {
    std::size_t index = 0;
    for (auto& allocator : device_allocators_) {
      if (allocator->owner_ == worker.id())
        allocator->metadata_write_buffer_ = device_buffers[index++];
    }
    if (store.zero_header_.initialized())
      store.zero_header_.SetRegisteredIndex(device_buffers[index].index_);
  }
  if (status.ok()) {
    status = worker.RegisterFixedFiles(
        static_cast<unsigned>(options_.data_files_.size()));
  }
  if (status.ok()) {
    if (bycorf::SpdkStorageEnabled()) {
      store.files_.resize(options_.data_files_.size());
      for (std::size_t i = 0; i < store.files_.size(); ++i) {
        store.files_[i] = FixedFile{.index_ = static_cast<std::uint32_t>(i)};
      }
      for (std::size_t device_index = 0; device_index < devices_.size();
           ++device_index) {
        const StorageDevice& device = devices_[device_index];
        if (!std::binary_search(device_owners_[device_index].begin(),
                                device_owners_[device_index].end(),
                                static_cast<std::uint16_t>(worker.id()))) {
          continue;
        }
        FixedFile file{.index_ = device.file_index_};
        status = co_await bycorf::OpenFixedFile(worker, device.path_,
                                                O_RDWR | O_DIRECT, 0, file);
        if (!status.ok()) {
          break;
        }
        store.files_[device.file_index_] = file;
      }
    } else {
      store.files_.reserve(options_.data_files_.size());
      for (std::size_t i = 0; i < options_.data_files_.size(); ++i) {
        FixedFile file{.index_ = static_cast<std::uint32_t>(i)};
        status = co_await bycorf::OpenFixedFile(worker, options_.data_files_[i],
                                                O_RDWR | O_DIRECT, 0, file);
        if (!status.ok()) {
          break;
        }
        store.files_.push_back(file);
      }
    }
  }
  if (!status.ok()) {
    Fail(status);
    co_return status;
  }

  status = co_await open_barrier_->Wait(worker);
  if (!status.ok()) {
    co_return status;
  }

#if BYCORF_KERNEL_BYPASS
  if (worker.id() == 0 && bycorf::SpdkStorageEnabled()) {
    LogSpdkMemoryStats();
  }
#endif

  std::vector<RecoveryBatch> batches(worker_count_);
  std::vector<std::uint64_t> zero_blocks;
  CheckpointLoadResult& checkpoint_load = checkpoint_load_results_[worker.id()];
  if (worker.id() == 0) {
    if (!checkpoint_root_coherent_ ||
        checkpoint_root_.generation_ > checkpoint_root_.consumed_generation_) {
      CheckpointRoot consumed = checkpoint_root_;
      consumed.consumed_generation_ = consumed.generation_;
      status = co_await PersistCheckpointRoot(consumed);
      if (!status.ok()) {
        Fail(status);
        co_return status;
      }
    }
  }

  status = co_await checkpoint_consumed_barrier_->Wait(worker);
  if (!status.ok()) co_return status;

  if (checkpoint_active_.load(std::memory_order_acquire)) {
    checkpoint_load.status_ =
        co_await DiscoverCheckpoint(store, &checkpoint_load);
  }
  status = co_await DrainCheckpointReads(store);
  if (!status.ok()) {
    Fail(status);
    co_return status;
  }

  status = co_await checkpoint_capacity_loaded_barrier_->Wait(worker);
  if (!status.ok()) co_return status;

  if (worker.id() == 0 && checkpoint_active_.load(std::memory_order_acquire)) {
    const absl::Status prepared = co_await PrepareCheckpointIndexes();
    if (!prepared.ok()) {
      spdlog::warn(
          "shutdown checkpoint generation={} cannot prepare indexes; "
          "falling back to record scan: {}",
          checkpoint_root_.generation_, prepared.message());
      checkpoint_load_fell_back_.store(true, std::memory_order_release);
      checkpoint_active_.store(false, std::memory_order_release);
    }
  }

  status = co_await checkpoint_capacity_ready_barrier_->Wait(worker);
  if (!status.ok()) co_return status;

  if (checkpoint_active_.load(std::memory_order_acquire)) {
    checkpoint_load.status_ = PreallocateCheckpointIndexes(store);
  }

  status = co_await checkpoint_indexes_preallocated_barrier_->Wait(worker);
  if (!status.ok()) co_return status;

  if (worker.id() == 0 && checkpoint_active_.load(std::memory_order_acquire)) {
    absl::Status preallocation_status = absl::OkStatus();
    for (const CheckpointLoadResult& loaded : checkpoint_load_results_) {
      if (!loaded.status_.ok()) {
        preallocation_status = loaded.status_;
        break;
      }
    }
    if (!preallocation_status.ok()) {
      // No body has been installed yet. All workers must observe the shared
      // fallback decision before any of them starts decoding checkpoint data.
      spdlog::warn(
          "shutdown checkpoint generation={} cannot preallocate indexes; "
          "falling back to record scan: {}",
          checkpoint_root_.generation_, preallocation_status.message());
      checkpoint_load_fell_back_.store(true, std::memory_order_release);
      checkpoint_active_.store(false, std::memory_order_release);
    }
  }

  status = co_await checkpoint_indexes_ready_barrier_->Wait(worker);
  if (!status.ok()) co_return status;

  if (checkpoint_active_.load(std::memory_order_acquire)) {
    checkpoint_load.status_ = co_await LoadCheckpoint(store, &checkpoint_load,
                                                      CheckpointPass::kInstall);
  }
  status = co_await DrainCheckpointReads(store);
  if (!status.ok()) {
    Fail(status);
    co_return status;
  }

  status = co_await checkpoint_loaded_barrier_->Wait(worker);
  if (!status.ok()) co_return status;

  if (checkpoint_active_.load(std::memory_order_acquire) &&
      checkpoint_load.status_.ok()) {
    checkpoint_load.status_ = ValidateCheckpointIndexSizes(store);
  }

  status = co_await checkpoint_index_validated_barrier_->Wait(worker);
  if (!status.ok()) co_return status;

  if (worker.id() == 0) {
    if (checkpoint_active_.load(std::memory_order_acquire)) {
      absl::Status load_status = absl::OkStatus();
      std::uint64_t loaded_blocks = 0;
      std::uint64_t loaded_entries = 0;
      std::uint64_t loaded_accounting_entries = 0;
      std::vector<bool> saw_shards(worker_count_, false);
      std::vector<bool> saw_accounting_shards(worker_count_, false);
      for (const CheckpointLoadResult& loaded : checkpoint_load_results_) {
        if (load_status.ok() && !loaded.status_.ok()) {
          load_status = loaded.status_;
        }
        if (std::numeric_limits<std::uint64_t>::max() - loaded_blocks <
                loaded.blocks_.size() ||
            std::numeric_limits<std::uint64_t>::max() - loaded_entries <
                loaded.entry_count_ ||
            std::numeric_limits<std::uint64_t>::max() -
                    loaded_accounting_entries <
                loaded.accounting_entry_count_) {
          if (load_status.ok()) {
            load_status =
                absl::InternalError("checkpoint decoded totals overflow");
          }
          continue;
        }
        loaded_blocks += loaded.blocks_.size();
        loaded_entries += loaded.entry_count_;
        loaded_accounting_entries += loaded.accounting_entry_count_;
        for (unsigned shard = 0; shard < worker_count_; ++shard) {
          saw_shards[shard] = saw_shards[shard] || loaded.saw_shards_[shard];
          saw_accounting_shards[shard] = saw_accounting_shards[shard] ||
                                         loaded.saw_accounting_shards_[shard];
        }
      }
      if (load_status.ok() && loaded_blocks != checkpoint_root_.block_count_) {
        load_status = absl::InternalError("checkpoint block count mismatch");
      }
      if (load_status.ok() && loaded_entries != checkpoint_root_.entry_count_) {
        load_status = absl::InternalError("checkpoint entry count mismatch");
      }
      if (load_status.ok() && std::find(saw_shards.begin(), saw_shards.end(),
                                        false) != saw_shards.end()) {
        load_status =
            absl::InternalError("checkpoint bitmap omits a worker shard");
      }
      if (load_status.ok() &&
          std::find(saw_accounting_shards.begin(), saw_accounting_shards.end(),
                    false) != saw_accounting_shards.end()) {
        load_status = absl::InternalError(
            "checkpoint bitmap omits a worker accounting shard");
      }
      if (!load_status.ok()) {
        spdlog::warn(
            "shutdown checkpoint generation={} is unusable; falling back "
            "to record scan: {}",
            checkpoint_root_.generation_, load_status.message());
        checkpoint_load_fell_back_.store(true, std::memory_order_release);
        checkpoint_active_.store(false, std::memory_order_release);
      } else {
        assert(recovery_allocated_blocks_ >= loaded_blocks);
        recovery_allocated_blocks_ -= loaded_blocks;
        spdlog::info(
            "loaded shutdown checkpoint generation={} entries={} "
            "accounting-entries={} blocks={} scan-workers={}",
            checkpoint_root_.generation_, loaded_entries,
            loaded_accounting_entries, loaded_blocks, worker_count_);
      }
    }

    // The discovery bitmap is one-use even if loading was disabled or failed.
    // The consumed root prevents reuse if clearing itself is interrupted.
    const absl::Status cleared = co_await PersistCheckpointBitmap({});
    if (!cleared.ok()) {
      // The device owner must know which A/B slot is current before
      // publishing even the first dirty bit, including recovery writes.
      if (options_.archive_) {
        Fail(cleared);
        co_return cleared;
      }
      spdlog::warn("failed to clear checkpoint bitmap: {}", cleared.message());
    }
  }

  status = co_await metadata_barrier_->Wait(worker);
  if (!status.ok()) {
    co_return status;
  }

  // Successful checkpoints already own complete directories. On fallback,
  // borrow validated inline metadata from the detached views one window at
  // a time, without duplicating all root headers during checkpoint loading.
  struct FallbackViews {
    RecordIndex* index;
    std::uint8_t db;
    GroupedObjectIndex views;
  };
  std::vector<FallbackViews> fallback_views;
  if (!checkpoint_active_.load(std::memory_order_acquire)) {
    checkpoint_load.blocks_.clear();
    checkpoint_load.reference_blocks_.clear();
    checkpoint_load.live_by_block_.clear();
    checkpoint_load.live_by_block_.rehash(0);
    for (auto& partition : store.partitions_)
      for (std::uint8_t db = 0; db < options_.database_count_; ++db)
        if (auto* grouped = partition.grouped_objects_.Get(db);
            grouped && !grouped->empty())
          fallback_views.push_back(
              {partition.indexes_.Get(db), db, grouped->Detach()});
  }

  if (checkpoint_load_fell_back_.load(std::memory_order_acquire)) {
    // A validated checkpoint prefix wins ties against relocated copies.
    // The marker stays private to recovery. Installing a newer location
    // replaces the prefix and clears the marker automatically.
    for (auto& partition : store.partitions_) {
      for (std::uint8_t db_id = 0; db_id < options_.database_count_; ++db_id) {
        if (!partition.indexes_.Get(db_id)) continue;
        // Checkpoint keys precede UUID discovery and carry no UUID of their
        // own. Rebuild indirect entries from authoritative records on fallback
        // instead of retaining all original bytes in case a later chunk fails.
        auto& index = partition.indexes_[db_id];
        RecoveryVector<RecordIndex::Entry*> indirect;
        index.ForEach([&](RecordIndex::Entry& entry) {
          if (!entry.key_complete()) {
            indirect.push_back(&entry);
            return;
          }
          assert(!entry.value_.checkpoint_winner());
          entry.value_.set_checkpoint_winner(true);
        });
        for (auto* entry : indirect) {
          if (entry->value_.kind() == RecordKind::kValue) {
            --partition.live_key_count_[db_id];
            --store.live_key_count_[db_id];
            if (ExpireAt(*entry) != 0) --partition.expiring_key_count_[db_id];
          }
          RemoveFullSyncCoverageEntry(partition, db_id,
                                      entry->logical_key_size());
          store.recovery_.grouped_roots_.erase(entry);
          store.external_manifests_.erase(entry);
          if (!index.Erase(entry)) {
            status = absl::InternalError("lost indirect checkpoint entry");
            Fail(status);
            co_return status;
          }
        }
      }
    }
  }

  RecoveryVector<RecoveryGroupBlock> group_blocks;
  // Publish UUIDs, extent owners and all durable commit decisions before
  // any worker routes data records. A decision may live on another device.
  status = co_await ScanAssignedBlocks(
      store, &batches, &zero_blocks, RecoveryPass::kPrerequisites, group_blocks,
      &scanner_decisions_[worker.id()]);
  if (status.ok()) status = co_await ApplyRecoveryBatches(store, &batches);
  if (!status.ok()) {
    Fail(status);
    co_return status;
  }
  status = co_await indirect_key_recovery_barrier_->Wait(worker);
  if (!status.ok()) co_return status;
  // No scanner can still be appending. UUID resolution needs no decisions,
  // and the identity barrier below keeps root readers out until publication.
  if (worker.id() == 0) {
    for (auto& decisions : scanner_decisions_)
      recovery_decisions_.Merge(std::move(decisions));
    std::vector<RecoveryDecisions>().swap(scanner_decisions_);
  }
  // Every physical key and extent can now be read through its final owner.
  // Resolve exact identities before remote scans can submit a winner merge.
  status = co_await ResolveRecoveryKeyIdentities(store);
  if (!status.ok()) {
    Fail(status);
    co_return status;
  }
  // All physical UUIDs, including those of obsolete records, are now
  // registered. The second pass attaches pins directly from each chunk.
  // As with body installation, drain abandoned prefetch even on failure.
  if (!checkpoint_load.reference_blocks_.empty()) {
    status = co_await LoadCheckpoint(store, &checkpoint_load,
                                     CheckpointPass::kAttachReferences);
    const auto drained = co_await DrainCheckpointReads(store);
    if (!drained.ok()) status = drained;
    if (!status.ok()) {
      Fail(status);
      co_return status;
    }
    std::vector<CheckpointLoadResult::ReferenceBlock>{}.swap(
        checkpoint_load.reference_blocks_);
  }
  status = co_await indirect_key_identity_barrier_->Wait(worker);
  if (!status.ok()) co_return status;

  // The scanner retiring a block can differ from its decoding shard. No
  // worker may release a slot before all rereads finish, or start the root
  // scan while another worker is still changing the allocation bitmap.
  if (checkpoint_active_.load(std::memory_order_acquire)) {
    status =
        co_await ReturnUnarchivedBlocks(std::move(checkpoint_load.blocks_));
    if (!status.ok()) {
      Fail(status);
      co_return status;
    }
  }
  status = co_await checkpoint_retired_barrier_->Wait(worker);
  if (!status.ok()) co_return status;

  status = co_await ScanAssignedBlocks(store, &batches, &zero_blocks,
                                       RecoveryPass::kRoots, group_blocks);
  if (!status.ok()) {
    Fail(status);
    co_return status;
  }
  status = co_await ApplyRecoveryBatches(store, &batches);
  if (!status.ok()) {
    Fail(status);
    co_return status;
  }

  status = co_await recovery_barrier_->Wait(worker);
  if (!status.ok()) {
    co_return status;
  }

  // Record block bounds are authoritative only after all root scanners
  // finish. Validate the installed pins without retaining a second copy.
  if (checkpoint_active_.load(std::memory_order_acquire)) {
    for (const auto& [block, refs] : store.indirect_key_references_) {
      const auto* state = FindBlockState(store, block.first);
      if (!state || !state->allocated_ ||
          state->allocation_epoch_ != block.second ||
          state->kind_ != BlockKind::kRecords ||
          std::any_of(refs.begin(), refs.end(), [state](const auto& ref) {
            return ref.first >= state->committed_bytes_;
          })) {
        status = absl::DataLossError(
            "checkpoint UUID dependency has no matching block");
        Fail(status);
        co_return status;
      }
    }
  }

  // LSN comparisons are only between physical copies of one logical key
  // version. All publications for a key run on its current key owner. Seed
  // every worker above all durable values, then stripe by worker id so normal
  // appends need only this worker-local integer. A topology change happens
  // across this recovery boundary, where the new base again exceeds every
  // value produced by the old topology.
  const std::uint64_t recovered_max_lsn =
      recovery_max_lsn_.load(std::memory_order_relaxed);
  if (recovered_max_lsn >
      std::numeric_limits<std::uint64_t>::max() - worker_count_) {
    status = absl::Status(absl::StatusCode::kResourceExhausted,
                          "physical LSN space is exhausted");
    Fail(status);
    co_return status;
  }
  store.next_lsn_ = recovered_max_lsn + 1 + worker.id();

  std::vector<RecoveryExpiredTombstone> detached_tombstones;
  std::uint64_t recovery_now_ms = UnixTimeMillis();
  LAVIK_FAULT_INJECT(
      // Deterministically emulate a wall-clock rollback in recovery tests. This
      // is a test input, not a correctness mechanism. Ordinary expiration
      // publishes a durable tombstone before retiring a graph. The full-device
      // exception can discard only unshielded values and may leave a graph
      // unrecoverable under rollback; it must never expose an older live value.
      if (const char* configured = std::getenv("LAVIK_RECOVERY_NOW_MS");
          configured != nullptr) {
        const char* end = configured + std::strlen(configured);
        std::uint64_t overridden = 0;
        const auto parsed = std::from_chars(configured, end, overridden);
        if (parsed.ec == std::errc{} && parsed.ptr == end) {
          recovery_now_ms = overridden;
        }
      });
  // Use one clock/authority cut for graph reconstruction and expiration.
  // Complete graphs remain charged until their durable deletion below. A
  // full-device expiration may already have retired an unshielded graph,
  // leaving only an expired root in a partly live records block.
  const bool expire_recovered =
      expiration_authority_.load(std::memory_order_acquire);
  // Count physical versions as an upper estimate for candidate nodes.
  // Never split a bucket, even if one large graph or a long version history
  // alone exceeds the target. Every worker derives identical ranges from
  // the frozen histogram, including workers with no local grouped blocks.
  const auto limit = GetMemoryStats().max_bytes_;
  const auto target_bytes =
      limit == 0 ? kRecoveryProcessBatchTargetBytes
                 : std::min<std::uint64_t>(kRecoveryProcessBatchTargetBytes,
                                           limit / 32);
  // Allow two hash slots per root plus a tree node for a child. This
  // sizing hint includes historical versions. Admission still checks
  // actual allocations, including variable-length extent manifests.
  constexpr auto estimate =
      2 * (sizeof(RecoveryGroupRoot) + sizeof(RecordIndex::Entry*)) +
      sizeof(RecoveryAuxiliaryRecord);
  const auto target = std::max<std::uint64_t>(1, target_bytes / estimate);
  std::uint64_t phase = 0;
  auto rendezvous = [&]() -> Task<absl::Status> {
    // A worker cannot enter the next phase until every peer has arrived.
    // The cumulative count avoids resetting a barrier under late waiters.
    const auto goal = ++phase * worker_count_;
    recovery_group_arrivals_.fetch_add(1, std::memory_order_acq_rel);
    while (recovery_group_arrivals_.load(std::memory_order_acquire) < goal) {
      if (recovery_group_failed_.load(std::memory_order_acquire))
        co_return absl::AbortedError("group recovery failed on another worker");
      auto waited =
          co_await bycorf::SleepFor(worker, std::chrono::milliseconds(1));
      if (!waited.ok()) co_return waited;
    }
    co_return absl::OkStatus();
  };
  RecoveryGroupWindow window;
  while (window.begin_ < RecoveryGroupWindow::kBuckets) {
    std::uint64_t count = 0;
    while (window.end_ < RecoveryGroupWindow::kBuckets) {
      const auto records =
          recovery_group_counts_[window.end_].load(std::memory_order_relaxed);
      if (count && records && count + records > target) break;
      count += records;
      ++window.end_;
    }
    if (count == 0 &&
        !checkpoint_load_fell_back_.load(std::memory_order_acquire))
      break;
    if (checkpoint_load_fell_back_.load(std::memory_order_acquire)) {
      for (auto& snapshot : fallback_views) {
        // Release the old directories before allocating replacements.
        // Erasing during iteration could move bucket chains. The detached
        // index keeps each borrowed key stable until its own erasure.
        RecoveryVector<std::string_view> consumed;
        snapshot.views.ForEach([&](std::string_view key, const auto& object) {
          const auto digest = ComputeDigest(key);
          if (!window.Contains(digest)) return;
          consumed.push_back(key);
          if (key.size() > kInlineKeyMaxBytes) return;
          auto* entry = snapshot.index->Find(digest, key);
          if (!entry || !entry->value_.checkpoint_winner() ||
              !entry->value_.grouped())
            return;
          RecoveredGroupedRoot root =
              object->is_ordered()
                  ? RecoveredGroupedRoot(object->ordered_directory().root())
                  : RecoveredGroupedRoot(object->directory().root());
          store.recovery_.grouped_roots_.emplace(
              entry, RecoveryGroupRoot{.root_ = std::move(root),
                                       .db_id_ = snapshot.db,
                                       .error_ = {},
                                       .groups_ = {}});
        });
        for (auto key : consumed) {
          status =
              snapshot.views.Erase(key, snapshot.views.CurrentForMutation(key));
          if (!status.ok()) {
            Fail(status);
            co_return status;
          }
        }
      }
      status = co_await rendezvous();
      if (!status.ok()) {
        Fail(status);
        co_return status;
      }
    }
    for (auto pass : {RecoveryPass::kGroupRoots, RecoveryPass::kGroups}) {
      if (!group_blocks.empty()) {
        status = co_await ScanAssignedBlocks(
            store, &batches, &zero_blocks, pass, group_blocks, nullptr, window);
        if (status.ok())
          status = co_await ApplyRecoveryBatches(store, &batches);
      }
      if (status.ok()) status = co_await rendezvous();
      if (!status.ok()) {
        Fail(status);
        co_return status;
      }
    }
    for (auto& [entry, root] : store.recovery_.grouped_roots_)
      entry->value_.set_checkpoint_winner(false);
    status = co_await RecoverGroupedObjects(
        store, expire_recovered ? std::optional(recovery_now_ms) : std::nullopt,
        detached_tombstones);
    if (status.ok() && window.end_ < RecoveryGroupWindow::kBuckets)
      status = co_await rendezvous();
    if (!status.ok()) {
      Fail(status);
      co_return status;
    }
    window.begin_ = window.end_;
  }
  // A grouped overwrite can supersede an ordinary record in the last
  // digest window. Only now are all remaining ordinary winners final.
  if (!store.recovery_.oversized_expiries_.empty()) [[unlikely]] {
    status = absl::FailedPreconditionError(
        "record expiration exceeds 48-bit millisecond limit");
    Fail(status);
    co_return status;
  }
  store.recovery_.oversized_expiries_.rehash(0);
  fallback_views.clear();
  RecoveryVector<RecoveryGroupBlock>().swap(group_blocks);
  status = co_await recovery_groups_barrier_->Wait(worker);
  if (!status.ok()) co_return status;
  if (worker.id() == 0) {
    recovery_decisions_ = RecoveryDecisions{};
    recovery_group_counts_.reset();
  }
  // Every scanner has drained its root batches. Release the borrowed
  // marker in all remaining inline entries before publishing the indexes.
  if (checkpoint_load_fell_back_.load(std::memory_order_acquire)) {
    for (auto& partition : store.partitions_) {
      for (std::uint8_t db = 0; db < options_.database_count_; ++db) {
        if (auto* index = partition.indexes_.Get(db)) {
          index->ForEach([](RecordIndex::Entry& entry) {
            entry.value_.set_checkpoint_winner(false);
          });
        }
      }
    }
  }
  store.recovery_.key_aliases_.clear();
  store.recovery_.key_aliases_.rehash(0);
  store.recovery_.external_keys_.clear();
  store.recovery_.external_keys_.rehash(0);
  store.recovery_.colliding_digests_.clear();
  store.recovery_.colliding_digests_.rehash(0);
  // Discarded graphs have already left the index. Pin their UUIDs while
  // the accounting barrier still protects their physical records.
  status = co_await PinRecoveryExpiryKeys(store, detached_tombstones);
  if (!status.ok()) {
    Fail(status);
    co_return status;
  }
  if (worker.id() == 0) {
    // Seed the transaction-id counter above everything on disk so a new
    // boot's transactions can never alias a previous boot's commit records.
    tx::TxRuntime::Get()->next_txid_.store(
        std::max<std::uint64_t>(
            recovery_max_txid_.load(std::memory_order_relaxed) + 1, 1),
        std::memory_order_relaxed);
  }

  // All winners are installed now. Size the accounting pass against the
  // remaining share, counting the references sent to all physical owners.
  const std::size_t batch_target_bytes = RecoveryRoutingTargetBytes(
      worker_count_, GetWorkerMemoryStats(worker.id()));
  std::vector<std::vector<RecoveryLiveReference>> live_by_owner(worker_count_);
  std::size_t buffered_bytes = 0;
  // The registry is immutable between the recovery and accounting barriers;
  // lookups do not advance rehash. A stable cursor visits each UUID exactly
  // once while allowing bounded batches to suspend for foreign block owners.
  ScanHashMap<IndirectKeyHandle>::StableScanCursor indirect_key_cursor;
  bool indirect_keys_done = false;
  while (!indirect_keys_done) {
    indirect_keys_done = store.indirect_keys_.ScanStableWhile(
        &indirect_key_cursor, [&](const auto& entry) {
          const auto& handle = entry.value_;
          const auto& location = handle->location_;
          live_by_owner[location.block_owner()].push_back(RecoveryLiveReference{
              .block_id_ = location.block_id(),
              .allocation_epoch_ = location.allocation_epoch(),
              .bytes_ = location.total_disk_bytes()});
          buffered_bytes += sizeof(RecoveryLiveReference);
          if (handle->extents_ != nullptr) {
            for (std::size_t i = 0; i < handle->extents_->size(); ++i) {
              const auto& extent = handle->extents_->at(i);
              const auto owner = BlockOwner(extent.block_id_);
              if (owner >= worker_count_) {
                status =
                    absl::DataLossError("indirect key extent has no owner");
                return false;
              }
              live_by_owner[owner].push_back(RecoveryLiveReference{
                  .block_id_ = extent.block_id_,
                  .allocation_epoch_ = extent.allocation_epoch_,
                  .bytes_ = extent.payload_bytes_,
                  .extent_ = true,
                  .extent_payload_bytes_ = extent.payload_bytes_,
                  .extent_index_ = static_cast<std::uint32_t>(i),
                  .extent_payload_checksum_ = extent.payload_checksum_});
              buffered_bytes += sizeof(RecoveryLiveReference);
            }
          }
          return buffered_bytes < batch_target_bytes;
        });
    if (!status.ok()) {
      Fail(status);
      co_return status;
    }
    if (buffered_bytes >= batch_target_bytes) {
      status =
          co_await ApplyRecoveryLiveReferenceBatches(store, &live_by_owner);
      if (!status.ok()) {
        Fail(status);
        co_return status;
      }
      buffered_bytes = 0;
    }
  }
  // System-state blobs are not represented by key-index checkpoint entries,
  // so charge them on both checkpoint and cold-scan recovery paths.
  if (worker.id() == 0) {
    auto account_system_extents = [&](ExtentManifest extents) -> absl::Status {
      if (extents == nullptr) return absl::OkStatus();
      for (std::size_t extent_index = 0; extent_index < extents->size();
           ++extent_index) {
        const ExtentRef& extent = extents->at(extent_index);
        const std::uint16_t owner = BlockOwner(extent.block_id_);
        if (owner >= worker_count_) {
          return absl::InternalError(
              "system-state manifest references an unscanned extent");
        }
        live_by_owner[owner].push_back(RecoveryLiveReference{
            .block_id_ = extent.block_id_,
            .allocation_epoch_ = extent.allocation_epoch_,
            .bytes_ = extent.payload_bytes_,
            .extent_ = true,
            .extent_payload_bytes_ = extent.payload_bytes_,
            .extent_index_ = static_cast<std::uint32_t>(extent_index),
            .extent_payload_checksum_ = extent.payload_checksum_,
        });
        buffered_bytes += sizeof(RecoveryLiveReference);
      }
      return absl::OkStatus();
    };
    status = account_system_extents(system_state_.manifest_extents_);
    if (status.ok()) {
      status = account_system_extents(system_state_.catalog_extents_);
    }
    if (!status.ok()) {
      Fail(status);
      co_return status;
    }
  }

  if (checkpoint_active_.load(std::memory_order_acquire)) {
    // The checkpoint persisted one absolute live-byte value per physical
    // block. Route that bounded table now that the header scan has established
    // block owners, avoiding both per-key aggregation and a second O(keys)
    // walk over the rebuilt index.
    for (auto& [block_id, reference] : checkpoint_load.live_by_block_) {
      const std::uint16_t owner = BlockOwner(block_id);
      // Persisted ownership describes the previous runtime. Backend or qpair
      // topology changes can reassign the physical block during the header
      // scan; allocation epoch and extent identity still validate the target
      // when ApplyRecoveryLiveReferenceBatches installs its accounting.
      if (owner >= worker_count_) {
        status = absl::InternalError(
            "checkpoint live reference has no scanned block owner");
        Fail(status);
        co_return status;
      }
      live_by_owner[owner].push_back(reference);
      buffered_bytes += sizeof(RecoveryLiveReference);
      if (buffered_bytes >= batch_target_bytes) {
        status =
            co_await ApplyRecoveryLiveReferenceBatches(store, &live_by_owner);
        if (!status.ok()) {
          Fail(status);
          co_return status;
        }
        buffered_bytes = 0;
      }
    }
    checkpoint_load.live_by_block_.clear();
    checkpoint_load.live_by_block_.rehash(0);
  } else {
    // Cold recovery can install multiple versions before choosing winners.
    // Walk the final index with an exact resumable cursor and send physical
    // accounting in bounded batches instead of retaining one reference per
    // live key until the complete pass finishes.
    for (auto& partition : store.partitions_) {
      for (std::uint8_t db_id = 0; db_id < options_.database_count_; ++db_id) {
        if (!partition.indexes_.Get(db_id)) continue;
        auto& index = partition.indexes_[db_id];
        RecordIndex::StableScanCursor cursor;
        bool exhausted = false;
        while (!exhausted) {
          exhausted = index.ScanStableWhile(
              &cursor, [&](const RecordIndex::Entry& entry) {
                const RecordLocation location = MaterializeIndexLocation(entry);
                if (location.block_owner() >= worker_count_) {
                  status = absl::InternalError(
                      "recovery live root has no scanned block owner");
                  return false;
                }
                live_by_owner[location.block_owner()].push_back(
                    RecoveryLiveReference{
                        .block_id_ = location.block_id(),
                        .allocation_epoch_ = location.allocation_epoch(),
                        .bytes_ = location.total_disk_bytes(),
                        .tagged_record_offset_ =
                            location.tx_tagged() ? location.record_offset() : 0,
                    });
                buffered_bytes += sizeof(RecoveryLiveReference);
                const ExtentManifest extents = ExtentsFor(store, &entry);
                if (location.external() && extents != nullptr) {
                  for (std::size_t extent_index = 0;
                       extent_index < extents->size(); ++extent_index) {
                    const ExtentRef& extent = extents->at(extent_index);
                    const std::uint16_t extent_owner =
                        BlockOwner(extent.block_id_);
                    if (extent_owner >= worker_count_) {
                      status = absl::InternalError(
                          "manifest references an unscanned extent");
                      return false;
                    }
                    live_by_owner[extent_owner].push_back(RecoveryLiveReference{
                        .block_id_ = extent.block_id_,
                        .allocation_epoch_ = extent.allocation_epoch_,
                        .bytes_ = extent.payload_bytes_,
                        .extent_ = true,
                        .extent_payload_bytes_ = extent.payload_bytes_,
                        .extent_index_ =
                            static_cast<std::uint32_t>(extent_index),
                        .extent_payload_checksum_ = extent.payload_checksum_,
                    });
                    buffered_bytes += sizeof(RecoveryLiveReference);
                  }
                }
                return buffered_bytes < batch_target_bytes;
              });
          if (!status.ok()) {
            Fail(status);
            co_return status;
          }
          if (buffered_bytes >= batch_target_bytes) {
            status = co_await ApplyRecoveryLiveReferenceBatches(store,
                                                                &live_by_owner);
            if (!status.ok()) {
              Fail(status);
              co_return status;
            }
            buffered_bytes = 0;
          }
        }
      }
    }
  }
  status = co_await ApplyRecoveryLiveReferenceBatches(store, &live_by_owner);
  if (!status.ok()) {
    Fail(status);
    co_return status;
  }

  status = co_await recovery_accounting_barrier_->Wait(worker);
  if (!status.ok()) {
    co_return status;
  }
  // Recovery reads have drained and maintenance cannot start until the
  // free-list barrier. Drop the sole pin from ApplyRecovery without waking
  // defrag early. The ordinary block sweep below checks eligibility once
  // all workers have published their allocators.
  for (const auto& [identity, records] : store.indirect_key_records_) {
    auto& state = BlockStateAt(identity.first);
    assert(!records.empty() && state.kind_ == BlockKind::kIndirectKeys &&
           state.allocation_epoch_ == identity.second);
    [[maybe_unused]] const auto old =
        state.pins_.fetch_sub(1, std::memory_order_release);
    assert(old == 1);
  }
  std::vector<std::vector<std::uint64_t>> free_by_device(devices_.size());
  // Checkpoint blocks that failed a read before the fallback to this scan.
  std::vector<std::uint64_t> unreadable_blocks;
  for (std::uint64_t block_id : zero_blocks) {
    const std::size_t device_index = DeviceIndexForBlock(block_id);
    const std::uint64_t pristine =
        recovery_device_cursors_[device_index].next_local_.load(
            std::memory_order_acquire);
    if (LocalBlockId(block_id) < pristine) {
      if (device_allocators_[device_index]
              ->read_failed_[LocalBlockId(block_id)]
              .load(std::memory_order_acquire))
        unreadable_blocks.push_back(block_id);
      else
        free_by_device[device_index].push_back(block_id);
    }
  }
  for (std::size_t device_index = 0; device_index < devices_.size();
       ++device_index) {
    const bycorf::WorkerId allocator_owner =
        device_allocators_[device_index]->owner_;
    auto apply_recovery_free = [this, device_index,
                                blocks = std::move(
                                    free_by_device[device_index])]() mutable {
      DeviceAllocator& allocator = *device_allocators_[device_index];
      allocator.next_pristine_ =
          std::max(allocator.next_pristine_,
                   recovery_device_cursors_[device_index].next_local_.load(
                       std::memory_order_acquire));
      allocator.next_allocation_epoch_ = std::max(
          allocator.next_allocation_epoch_,
          recovery_device_cursors_[device_index].next_allocation_epoch_.load(
              std::memory_order_acquire));
      allocator.ready_blocks_.insert(allocator.ready_blocks_.end(),
                                     std::make_move_iterator(blocks.begin()),
                                     std::make_move_iterator(blocks.end()));
      return absl::OkStatus();
    };
    // if/else, not ?:, to keep the co_await out of a conditional
    // expression (GCC coroutine frame-slot aliasing).
    if (allocator_owner == worker.id()) {
      status = apply_recovery_free();
    } else {
      status = co_await bycorf::SubmitTo(allocator_owner,
                                         std::move(apply_recovery_free));
    }
    if (!status.ok()) {
      Fail(status);
      co_return status;
    }
  }
  status = co_await free_list_barrier_->Wait(worker);
  if (!status.ok()) {
    co_return status;
  }
  // The allocators are ready. Clear the allocation bits of these blocks and
  // keep them out of the free pools, as for any block with a read error.
  if (!unreadable_blocks.empty()) {
    status = co_await ReturnUnarchivedBlocks(std::move(unreadable_blocks));
    if (!status.ok()) {
      Fail(status);
      co_return status;
    }
  }
  // Reclaim orphan extents before writing recovery tombstones. On a full
  // device these may be the only reusable blocks, so deferring this pass
  // until after DeleteLocked makes every restart fail at the same point.
  auto orphan_extents = std::make_shared<std::vector<ExtentRef>>();
  ForEachOwnedBlock(store, [&](std::uint64_t block_id, BlockState& state) {
    if (state.kind_ == BlockKind::kPayloadExtent && state.live_bytes_ == 0) {
      orphan_extents->push_back(ExtentRef{
          .block_id_ = block_id,
          .allocation_epoch_ = state.allocation_epoch_,
          .payload_bytes_ = static_cast<std::uint32_t>(state.committed_bytes_ -
                                                       kBlockHeaderBytes),
          .payload_checksum_ = 0,
      });
    } else {
      MaybeQueueDefrag(store, block_id);
    }
  });
  if (!orphan_extents->empty()) {
    status = co_await ReclaimExtents(
        &store, std::shared_ptr<const std::vector<ExtentRef>>(
                    std::move(orphan_extents)));
    if (!status.ok()) {
      Fail(status);
      co_return status;
    }
  }
  status = co_await orphan_extent_barrier_->Wait(worker);
  if (!status.ok()) {
    co_return status;
  }
  // All surviving roots are charged and free blocks are available. Repair
  // detached winners first, then use the index itself as the pending work
  // list for ordinary winners, including complete grouped objects.
  bool repaired_expirations = !detached_tombstones.empty();
  auto repaired = co_await RepairRecoveryExpirations(store, detached_tombstones,
                                                     recovery_now_ms);
  if (!repaired.ok()) {
    Fail(repaired.status());
    co_return repaired.status();
  }
  std::vector<RecoveryExpiredTombstone>().swap(detached_tombstones);
  if (expire_recovered) {
    // Bound copied inline keys to 256 KiB per worker, even when a single
    // hash slot expires together. Indirect keys only retain UUID handles.
    constexpr std::size_t kBatchSize = 128;
    std::vector<RecoveryExpiredTombstone> batch;
    for (auto& partition : store.partitions_) {
      for (std::uint8_t db_id = 0; db_id < options_.database_count_; ++db_id) {
        if (partition.expiring_key_count_[db_id] == 0) continue;
        if (!partition.indexes_.Get(db_id)) continue;
        auto& index = partition.indexes_[db_id];
        std::uint64_t cursor = 0;
        bool repeat;
        do {
          batch.clear();
          repeat = false;
          // Relocation can now run. Hold the logical owner's existing lock
          // until each physical location has yielded a stable UUID pin. The
          // remote pin lookup takes no store lock. Release before deletion.
          co_await store.store_state_mutex_.Lock();
          {
            UnlockGuard unlock(&store.store_state_mutex_, store.worker_);
            do {
              const auto next =
                  index.Scan(cursor, [&](RecordIndex::Entry& entry) {
                    if (entry.value_.kind() != RecordKind::kValue ||
                        !IsExpired(entry, recovery_now_ms))
                      return;
                    if (batch.size() == kBatchSize) {
                      repeat = true;
                      return;
                    }
                    batch.push_back(ExpiredWinner(entry, db_id, false));
                  });
              // Scan tolerates erasure and rehash between calls. A bucket
              // chain can exceed the cap, so revisit its cursor (even zero)
              // after repair. Processed winners are gone or tombstones.
              if (repeat) break;
              cursor = next;
            } while (cursor != 0 && batch.size() < kBatchSize);
            status = co_await PinRecoveryExpiryKeys(store, batch);
          }
          if (status.ok() && !batch.empty()) {
            repaired_expirations = true;
            repaired = co_await RepairRecoveryExpirations(store, batch,
                                                          recovery_now_ms);
            status = repaired.status();
          }
          if (!status.ok()) {
            Fail(status);
            co_return status;
          }
        } while (*repaired && (repeat || cursor != 0));
        if (!*repaired) break;
      }
      if (!*repaired) break;
    }
    // A full device must not keep the server from starting: only a running
    // server can expire or delete keys and so make room.
    if (!*repaired)
      spdlog::warn(
          "worker[{}] the device is full, leaving expired keys to active "
          "expiration",
          worker.id());
  }
  if (repaired_expirations) {
    // Both repair paths append nontransactional tombstones to this worker's
    // records stream. Any newly needed indirect key is durable before its
    // record can be appended. Sealed blocks leave the flush window only once
    // durable, so this snapshot covers all batches with at most depth + 1
    // fences, including a tail appended during an earlier partial flush.
    std::vector<RelocationDurabilityFence> fences;
    co_await store.store_state_mutex_.Lock();
    {
      UnlockGuard unlock(&store.store_state_mutex_, store.worker_);
      const auto& window = store.record_flush_window_;
      for (std::size_t i = 0; i < window.size(); ++i) {
        const auto& block = window[i];
        const auto* state = FindBlockState(store, block.block_id_);
        if (!state || state->allocation_epoch_ != block.allocation_epoch_)
          continue;
        const auto* slot = StagingFor(store, *state);
        if (!slot || slot->durable_bytes_ >= state->committed_bytes_) continue;
        fences.push_back({
            .block_id_ = block.block_id_,
            .allocation_epoch_ = block.allocation_epoch_,
            .block_owner_ = static_cast<std::uint16_t>(worker.id()),
            .committed_bytes_ = state->committed_bytes_,
        });
      }
    }
    // Periodic flush starts below. Wait for each captured prefix before
    // serving reads so a crash and clock rollback cannot undo a deletion.
    for (const auto& fence : fences) {
      status = co_await AwaitRelocationDurableLocal(store, fence);
      if (!status.ok()) {
        Fail(status);
        co_return status;
      }
    }
    LAVIK_MAYBE_CRASH_AT("recovery-expired-tombstones-complete");
  }
  if (WouldExceedMemoryLimit(0)) {
    status = absl::ResourceExhaustedError(
        "recovery exceeds maxmemory including temporary metadata");
    Fail(status);
    co_return status;
  }
  auto& shard = tx::CurrentTxShard();
  shard.BindReadAdmission({&store,
                           [](void* ctx, const tx::KeyRef& key) {
                             ChangeReadIntent(ctx, key, true);
                           },
                           [](void* ctx, const tx::KeyRef& key) {
                             ChangeReadIntent(ctx, key, false);
                           },
                           &ReadIntentReady});
  store.remote_reads_ready_.store(true, std::memory_order_release);
  for (std::uint8_t db = 0; db < options_.database_count_; ++db)
    PublishDatabaseReads(store, db);
  worker.SpawnRoot(PeriodicFlush(&store));
  worker.SpawnBackground(ActiveExpiration(&store));
  // The scheduler lives until shutdown, including OFF and incomplete FULL.
  // Startup admission is released only after the server's import barrier.
  if (worker.id() == 0) {
    worker.SpawnBackground(TombRaiderLoop(&store));
  }
  co_return absl::OkStatus();
}

}  // namespace lavik::storage
