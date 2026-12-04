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

#include "flush_policy.h"
#include "impl.h"
#include "lavik/object_store/database_archive.h"

namespace lavik::storage {

Task<absl::Status> StorageEngine::Impl::PeriodicFlush(WorkerStore* store) {
  const auto interval = std::chrono::milliseconds(options_.flush_max_ms_);
  while (!store->worker_->stop_requested()) {
    absl::Status status = co_await bycorf::SleepFor(*store->worker_, interval);
    if (!status.ok()) {
      CompleteShutdownFlush(status);
      store->durability_progress_.NotifyAll(*store->worker_);
      store->tx_cleaner_capacity_progress_.NotifyAll(*store->worker_);
      co_return status;
    }
    if (store->worker_->stop_requested()) {
      break;
    }
    store->retired_record_spare_.Trim(RetiredRecordSpare::Clock::now());
    // The process failure latch can also be set by a non-runtime caller.
    // Normal progress is notified by I/O completion, without a timer wait.
    if (store->write_failed_ || RuntimeFailureLatched()) {
      store->buffers_.FailWriteWaiters();
      store->durability_progress_.NotifyAll(*store->worker_);
    }
    // Shutdown may originate outside the runtime. Wake on the owner so
    // reply-side backpressure cannot prevent accepted requests from draining.
    if (shutdown_started_.load(std::memory_order_acquire) || DurabilityFailed())
      store->tx_commit_capacity_.NotifyAll(*store->worker_);
    // External shutdown/configuration callers cannot post owner notifications.
    // Actual cleaner completions and block returns wake capacity waiters at
    // once; this only delivers control-state changes from outside the runtime.
    if (store->write_failed_ || RuntimeFailureLatched() ||
        shutdown_flush_requested_.load(std::memory_order_acquire) ||
        tx_cleaner_cooldown_ms_.load(std::memory_order_acquire) == 0)
      store->tx_cleaner_capacity_progress_.NotifyAll(*store->worker_);

    if (shutdown_flush_requested_.load(std::memory_order_acquire)) {
      status = co_await FlushWorkerForShutdown(store);
      if (!status.ok())
        shutdown_flush_failed_.store(true, std::memory_order_release);
      // This all-worker boundary is independent of the optional index cache.
      // Once the proof commits, only semantics-preserving checkpoint work may
      // run; no accepted client, replication, expiry or transaction work
      // remains.
      absl::Status recovery_barrier =
          co_await shutdown_recovery_ready_barrier_->Wait(*store->worker_);
      if (recovery_barrier.ok() && store->worker_->id() == 0 && status.ok()) {
        status = co_await PublishCleanShutdownProof();
        if (!status.ok())
          shutdown_flush_failed_.store(true, std::memory_order_release);
      }
      if (recovery_barrier.ok()) {
        recovery_barrier = co_await shutdown_recovery_published_barrier_->Wait(
            *store->worker_);
      }
      if (!recovery_barrier.ok() && status.ok()) status = recovery_barrier;
      if (shutdown_checkpoint_for_flush_) {
        // Stop ordinary append activity before worker 0 promotes every
        // committed transaction-tagged winner. All workers must observe that
        // result before freezing their index shard; the remaining barriers
        // keep shard construction and bitmap/root publication ordered.
        absl::Status barrier =
            co_await shutdown_checkpoint_ready_barrier_->Wait(*store->worker_);
        if (barrier.ok()) {
          if (store->worker_->id() == 0) {
            checkpoint_tx_cleanup_status_ =
                co_await DrainTxCleanerForShutdown();
          }
          barrier = co_await shutdown_checkpoint_tx_cleaned_barrier_->Wait(
              *store->worker_);
        }
        if (barrier.ok()) {
          // The transaction cleaner can promote tagged winners by appending
          // ordinary records and can therefore reopen an append stream after
          // the first freeze. Seal and drain that tail on every owner before
          // any shard starts traversing its supposedly stable index.
          absl::Status refrozen = co_await FlushWorkerForShutdown(store);
          if (status.ok() && !refrozen.ok()) status = std::move(refrozen);
          barrier = co_await shutdown_checkpoint_refrozen_barrier_->Wait(
              *store->worker_);
        }
        if (barrier.ok()) {
          const std::uint64_t generation = checkpoint_root_.generation_ + 1;
          CheckpointShardResult& shard =
              checkpoint_shards_[store->worker_->id()];
          bool frozen = false;
          co_await store->store_state_mutex_.Lock();
          {
            UnlockGuard guard(&store->store_state_mutex_, store->worker_);
            frozen = !store->expiry_cycle_running_ && !store->flush_running_ &&
                     store->flush_queue_.empty() && !RuntimeFailureLatched();
          }
          if (!frozen) {
            shard.status_ = absl::FailedPreconditionError(
                "storage index was not frozen before shutdown checkpoint");
          } else if (!status.ok()) {
            shard.status_ = status;
          } else if (!checkpoint_tx_cleanup_status_.ok()) {
            shard.status_ = checkpoint_tx_cleanup_status_;
          } else if (generation == 0) {
            shard.status_ = absl::ResourceExhaustedError(
                "checkpoint generation is exhausted");
          } else {
            shard.status_ =
                co_await BuildShutdownCheckpointShard(*store, generation);
          }
          barrier = co_await shutdown_checkpoint_built_barrier_->Wait(
              *store->worker_);
          if (barrier.ok() && store->worker_->id() == 0) {
            checkpoint_publish_status_ =
                co_await PublishShutdownCheckpoint(generation);
          }
          if (barrier.ok()) {
            barrier = co_await shutdown_checkpoint_published_barrier_->Wait(
                *store->worker_);
          }
          if (barrier.ok() && !checkpoint_publish_status_.ok() &&
              store->worker_->id() == 0) {
            spdlog::warn("shutdown checkpoint was not published: {}",
                         checkpoint_publish_status_.message());
          } else if (barrier.ok() && store->worker_->id() == 0) {
            shutdown_checkpoint_published_.store(true,
                                                 std::memory_order_release);
            std::uint64_t entries = 0;
            std::uint64_t accounting_entries = 0;
            std::size_t blocks = 0;
            for (const CheckpointShardResult& completed : checkpoint_shards_) {
              entries += completed.entry_count_;
              accounting_entries += completed.accounting_entry_count_;
              blocks += completed.blocks_.size();
            }
            spdlog::info(
                "published shutdown checkpoint generation={} entries={} "
                "accounting-entries={} blocks={}",
                generation, entries, accounting_entries, blocks);
          }
        }
        if (!barrier.ok() && status.ok()) status = barrier;
      }
      CompleteShutdownFlush(status);
      store->durability_progress_.NotifyAll(*store->worker_);
      co_return status;
    }

    {
      co_await store->store_state_mutex_.Lock();
      UnlockGuard guard(&store->store_state_mutex_, store->worker_);
      FlushActiveBlock(*store);
      SealIdleTxBlocksLocal(*store);
    }
    RequestIndirectKeyCleaning(*store);
    // Sealed work drives maintenance independently of client admission. This
    // also catches lease releases from outside the runtime and work arriving
    // while the previous coalesced driver was returning.
    RequestTxCleaner(HasSealedTxBacklog());
  }
  store->durability_progress_.NotifyAll(*store->worker_);
  store->tx_cleaner_capacity_progress_.NotifyAll(*store->worker_);
  co_return absl::OkStatus();
}

bool StorageEngine::Impl::RecordFlushWindowHasRoom(WorkerStore& store) {
  auto& window = store.record_flush_window_;
  while (!window.empty()) {
    const auto& oldest = window.front();
    const auto* state = FindBlockState(store, oldest.block_id_);
    if (state && state->allocation_epoch_ == oldest.allocation_epoch_) {
      // An active block can become dirty again after a partial flush or
      // after returning its write buffer. Only sealed blocks may leave.
      if (store.active_block_ &&
          store.active_block_->block_id_ == oldest.block_id_)
        break;
      const auto* slot = StagingFor(store, *state);
      if (slot && slot->durable_bytes_ < state->committed_bytes_) break;
    }
    window.pop_front();
  }
  return window.size() <= options_.flush_depth_;
}

void StorageEngine::Impl::RequestFlush(WorkerStore& store,
                                       std::uint64_t block_id) {
  BlockState* state = FindBlockState(store, block_id);
  if (state == nullptr || !state->allocated_ || !state->in_memory_ ||
      state->staging_slot_ == 0) {
    return;
  }
  if (state->flush_queued_ || state->flush_in_progress_) {
    return;
  }
  state->flush_queued_ = true;
  store.flush_queue_.push_back(block_id);
  StartPendingFlush(store);
}

void StorageEngine::Impl::StartPendingFlush(WorkerStore& store) {
  if (store.flush_running_ >= options_.flush_depth_ ||
      store.flush_queue_.empty() || store.write_failed_ ||
      RuntimeFailureLatched())
    return;
  ++store.flush_running_;
  active_flushes_.fetch_add(1, std::memory_order_acq_rel);
  store.worker_->Spawn(FlushPendingBlocks(&store));
}

Task<absl::Status> StorageEngine::Impl::FlushPendingBlocks(WorkerStore* store) {
  struct FlushRunGuard {
    Impl* engine_ = nullptr;
    ~FlushRunGuard() {
      engine_->space_reclaim_generation_.fetch_add(1,
                                                   std::memory_order_release);
      engine_->active_flushes_.fetch_sub(1, std::memory_order_acq_rel);
    }
  } flush_run_guard{this};
  // Notify on executing return paths, not from a frame destructor: forced
  // runtime teardown can destroy waiter frames before the flusher frame.
  // At that point no coroutine may be scheduled again. Ordinary completion,
  // failure and cancellation all wake while the worker is still executing.
  bool* held_stream = nullptr;
  const auto release_stream = [&] {
    if (held_stream) *std::exchange(held_stream, nullptr) = false;
  };
  const auto finish = [&](absl::Status status) {
    release_stream();
    --store->flush_running_;
    store->durability_progress_.NotifyAll(*store->worker_);
    return status;
  };

  struct PendingFlush {
    std::uint64_t block_id_ = 0;
    std::uint32_t committed_bytes_ = 0;
    std::uint32_t durable_bytes_ = 0;
    std::uint64_t allocation_epoch_ = 0;
    std::uint16_t write_buffer_id_ = 0;
    std::uint8_t slot_ = 0;
    BlockKind kind_;
    bool open_archive_marker_;
    StagedRecordBatch staged_records_;
  };

  while (true) {
    std::optional<PendingFlush> pending;
    // On any failure below, the staging buffer deliberately stays with its
    // slot: the block's staging_slot and in_memory still reference it, so
    // handing it back to the pool would let another writer reacquire memory
    // that staged readers are still following (and the heap path would
    // accept the same pointer twice). write_failed fail-stops the writer, so
    // the buffer simply remains owned by the slot — staged reads keep
    // working — until shutdown.

    {
      co_await store->store_state_mutex_.Lock();
      UnlockGuard guard(&store->store_state_mutex_, store->worker_);

      release_stream();
      if (store->flush_queue_.empty() || store->write_failed_ ||
          RuntimeFailureLatched()) {
        co_return finish(absl::OkStatus());
      }

      // Only the newest ordinary block can still be waiting for i-P. A
      // runnable Tx or indirect-key snapshot behind it can use the spare
      // flusher. Keep each of those streams serial across block rollover.
      auto& queue = store->flush_queue_;
      auto next = queue.begin();
      BlockState* state = nullptr;
      for (; next != queue.end(); ++next) {
        state = FindBlockState(*store, *next);
        if (!state) break;
        if (state->kind_ == BlockKind::kRecords) {
          const auto& window = store->record_flush_window_;
          if (window.size() > options_.flush_depth_ &&
              window[window.size() - 1].block_id_ == *next &&
              !RecordFlushWindowHasRoom(*store))
            continue;
        } else {
          assert(state->kind_ == BlockKind::kTransaction ||
                 state->kind_ == BlockKind::kIndirectKeys);
          auto& running = state->kind_ == BlockKind::kTransaction
                              ? store->tx_flush_running_
                              : store->indirect_flush_running_;
          if (running) continue;
          running = true;
          held_stream = &running;
        }
        break;
      }
      if (next == queue.end()) co_return finish(absl::OkStatus());
      const std::uint64_t block_id = *next;
      if (next == queue.begin())
        queue.pop_front();
      else
        queue.erase(next);
      if (options_.flush_depth_ > 1) StartPendingFlush(*store);
      if (state == nullptr) {
        continue;
      }
      if (!state->allocated_ || !state->in_memory_ ||
          state->staging_slot_ == 0 || state->flush_in_progress_) {
        state->flush_queued_ = false;
        continue;
      }
      // Readers do not hold this flush up. It writes only the padding above
      // committed_bytes and a header slot, neither of which a record read
      // touches; it never frees the staging buffer, which the completion
      // path below defers behind release_pending flags; it never erases the
      // BlockState, which is what pins actually keep alive. Waiting for
      // pins here starved the flush instead: a block under steady read
      // traffic never shows a zero pin count, so its tail stayed dirty
      // indefinitely and shutdown could not drain the queue.
      StagingSlot& staging_state = store->staging_slots_[state->staging_slot_];
      const FixedBuffer buffer = StagingBufferFor(*store, *state);
      // Pad the tail out to a direct-I/O page and move the append cursor
      // past it. Every data page is then written exactly once, so a torn
      // write can never damage a record that is already durable.
      const std::uint32_t padded =
          static_cast<std::uint32_t>(AlignDirect(state->committed_bytes_));
      if (buffer.data_ == nullptr || buffer.size_ < padded ||
          staging_state.durable_bytes_ > state->committed_bytes_) {
        state->flush_queued_ = false;
        LatchRuntimeFailure(*store);
        co_return finish(
            absl::InternalError("invalid pending flush staging buffer"));
      }
      if (padded == staging_state.durable_bytes_) {
        // Nothing new since the last flush. Rewriting the header would only
        // burn a slot and two fdatasyncs.
        state->flush_queued_ = false;
        if (!IsActiveBlock(*store, block_id) ||
            staging_state.yield_requested_) {
          // Yielding can retire an already-durable active buffer while
          // readers still hold its staging memory. Match normal flush
          // completion: only the last pin can return that buffer.
          state->in_memory_ = false;
          // Sealing changes cleaner eligibility even without new disk I/O.
          // A prior cleaner pass may have consumed the append notification.
          if (state->kind_ == BlockKind::kTransaction) {
            tx_cleaner_dirty_.store(true, std::memory_order_release);
          }
          ReleaseFlushedStagingBuffer(*store, *state, block_id);
        }
        continue;
      }
      std::fill_n(buffer.data_ + state->committed_bytes_,
                  padded - state->committed_bytes_, std::byte{0});
      state->committed_bytes_ = padded;
      staging_state.committed_bytes_ = padded;
      if (store->active_block_.has_value() &&
          store->active_block_->block_id_ == block_id) {
        store->active_block_->committed_bytes_ = padded;
      } else if (store->active_indirect_key_block_ &&
                 store->active_indirect_key_block_->block_id_ == block_id) {
        store->active_indirect_key_block_->committed_bytes_ = padded;
      } else {
        if (store->active_tx_block_ &&
            store->active_tx_block_->block_id_ == block_id)
          store->active_tx_block_->committed_bytes_ = padded;
      }
      ++staging_state.header_sequence_;
      const std::uint8_t slot = HeaderSlot(staging_state.header_sequence_);

      const BlockHeader header{
          .magic_ = kBlockMagic,
          .allocation_epoch_ = state->allocation_epoch_,
          .header_bytes_ = kBlockHeaderBytes,
          .block_bytes_ = kStorageBlockBytes,
          .writer_id_ = state->writer_id_,
          .committed_bytes_ = padded,
          .record_count_ = staging_state.record_count_,
          .max_lsn_ = staging_state.max_lsn_,
          .header_sequence_ = staging_state.header_sequence_,
          .checksum_ = 0,
          .layout_worker_count_ = state->layout_worker_count_,
          .kind_ = state->kind_,
      };
      EncodeBlockHeader(header, std::span<std::byte, kBlockHeaderSlotBytes>(
                                    buffer.data_ + slot * kBlockHeaderSlotBytes,
                                    kBlockHeaderSlotBytes));

      pending.emplace(PendingFlush{
          .block_id_ = block_id,
          .committed_bytes_ = padded,
          .durable_bytes_ = staging_state.durable_bytes_,
          .allocation_epoch_ = state->allocation_epoch_,
          .write_buffer_id_ = staging_state.write_buffer_id_,
          .slot_ = slot,
          .kind_ = header.kind_,
          .open_archive_marker_ = options_.archive_ &&
                                  IsRecordFlushKind(header.kind_) &&
                                  !staging_state.archive_marked_,
          .staged_records_ = {},
      });
      if (auto found = store->staged_records_.find(block_id);
          found != store->staged_records_.end()) {
        // Detach identities and retirements together. Appends during this
        // I/O belong to a later snapshot, even when they reuse this block.
        pending->staged_records_ = std::move(found->second);
        store->staged_records_.erase(found);
      }
      state->flush_queued_ = false;
      state->flush_in_progress_ = true;
    }

    const auto [file_id, block_offset] = FileOffset(pending->block_id_);
    FixedBuffer staging =
        store->buffers_.write_buffer(pending->write_buffer_id_);
    LAVIK_FAULT_INJECT(
        // Deterministic regression hook for the dirty-tail ordering window: let
        // a command append beyond this immutable flush snapshot and roll to a
        // later block before the snapshot completes. Only the first flush in
        // the process pauses; ordinary release builds contain no hook.
        static std::atomic<bool> pause_claimed = false;
        const char* pause_text = std::getenv("LAVIK_FLUSH_SNAPSHOT_PAUSE_MS");
        const char* pause_file = std::getenv("LAVIK_FLUSH_SNAPSHOT_PAUSE_FILE");
        bool expected_pause = false;
        if ((pause_text != nullptr || pause_file != nullptr) &&
            pause_claimed.compare_exchange_strong(expected_pause, true)) {
          if (pause_file != nullptr) {
            const auto paused = co_await fault_injection::PauseWhileFileExists(
                "LAVIK_FLUSH_SNAPSHOT_PAUSE_FILE");
            if (!paused.ok()) co_return finish(paused);
          } else {
            char* end = nullptr;
            const unsigned long pause_ms = std::strtoul(pause_text, &end, 10);
            if (end != pause_text && *end == '\0' && pause_ms != 0) {
              absl::Status paused = co_await bycorf::SleepFor(
                  *store->worker_, std::chrono::milliseconds(pause_ms));
              if (!paused.ok()) co_return finish(paused);
            }
          }
        });
    // The first flush of a block starts at the unused header slot, which is
    // still zero in staging. That makes the slot durably zero before the
    // first header lands in the other one, so a torn first header cannot
    // leave a stale header from this block's previous life as the winner.
    const std::size_t write_begin =
        pending->durable_bytes_ == kBlockHeaderBytes
            ? kBlockHeaderSlotBytes * (1 - pending->slot_)
            : pending->durable_bytes_;
    const std::size_t write_bytes = pending->committed_bytes_;
    auto fail_flush = [&](absl::Status status) -> Task<absl::Status> {
      co_await store->store_state_mutex_.Lock();
      UnlockGuard guard(&store->store_state_mutex_, store->worker_);
      BlockState* state = FindBlockState(*store, pending->block_id_);
      if (state && state->allocation_epoch_ == pending->allocation_epoch_) {
        state->flush_in_progress_ = false;
        state->flush_queued_ = false;
      }
      LatchRuntimeFailure(*store);
      co_return finish(status);
    };

    if (staging.data_ == nullptr || staging.size_ < write_bytes) [[unlikely]]
      co_return co_await fail_flush(
          absl::InternalError("invalid pending flush staging buffer"));

    if (pending->open_archive_marker_) {
      auto marked = co_await options_.archive_->MarkBlock(pending->block_id_);
      if (!marked.ok()) co_return co_await fail_flush(marked);
    }
    for (std::size_t write_offset = write_begin; write_offset < write_bytes;) {
      const std::size_t chunk_bytes =
          std::min(kMaxFlushWriteBytes, write_bytes - write_offset);
      LAVIK_FAULT_INJECT(
          if (std::getenv("LAVIK_TRACE_FLUSH_SUBMISSIONS") != nullptr)
              spdlog::info("test flush data submission bytes={}",
                           chunk_bytes););
      auto written = co_await WriteStorageBuffer(
          *store->worker_, store->files_[file_id],
          std::span<const std::byte>(staging.data_ + write_offset, chunk_bytes),
          store->buffers_.buffer_registered(pending->write_buffer_id_), staging,
          block_offset + write_offset);
      if (!written.ok() || *written != chunk_bytes) {
        if (!written.ok()) co_return co_await fail_flush(written.status());
        co_return co_await fail_flush(
            absl::InternalError("short block flush write"));
      }
      write_offset += chunk_bytes;
    }
    // The header is the block's commit record, so it must land strictly
    // after the data it describes is durable. Otherwise a crash between the
    // two can leave a header advertising records that were never written.
    auto synced =
        co_await bycorf::Fdatasync(*store->worker_, store->files_[file_id]);
    if (!synced.ok()) {
      co_return co_await fail_flush(synced);
    }

    const std::uint64_t slot_offset =
        block_offset + pending->slot_ * kBlockHeaderSlotBytes;
    auto header_written = co_await WriteStorageBuffer(
        *store->worker_, store->files_[file_id],
        std::span<const std::byte>(
            staging.data_ + pending->slot_ * kBlockHeaderSlotBytes,
            kBlockHeaderSlotBytes),
        store->buffers_.buffer_registered(pending->write_buffer_id_), staging,
        slot_offset);
    if (!header_written.ok() || *header_written != kBlockHeaderSlotBytes) {
      absl::Status header_status =
          header_written.ok() ? absl::Status(absl::StatusCode::kInternal,
                                             "short block header write")
                              : header_written.status();
      co_return co_await fail_flush(std::move(header_status));
    }
    synced =
        co_await bycorf::Fdatasync(*store->worker_, store->files_[file_id]);
    if (!synced.ok()) {
      co_return co_await fail_flush(synced);
    }

    const auto& publisher = pending->kind_ == BlockKind::kIndirectKeys
                                ? options_.dependency_block_flush_
                            : pending->kind_ == BlockKind::kTransaction
                                ? options_.transaction_block_flush_
                                : options_.record_block_flush_;
    if (publisher && IsRecordFlushKind(pending->kind_)) {
      // New appends start beyond this padded boundary. The header and this
      // prefix stay pinned until the flusher releases its staging slot.
      RecordBlockFlush snapshot{
          pending->block_id_, pending->durable_bytes_,
          std::span<const std::byte, kBlockHeaderSlotBytes>(
              staging.data_ + pending->slot_ * kBlockHeaderSlotBytes,
              kBlockHeaderSlotBytes),
          std::span<const std::byte>(staging.data_ + pending->durable_bytes_,
                                     write_bytes - pending->durable_bytes_)};
      // A participant fence observes staging.durable_bytes_ below. Waiting
      // here also orders the coordinator's TxCommit after remote data ACKs.
      auto published = co_await publisher(snapshot);
      if (!published.ok()) co_return co_await fail_flush(std::move(published));
    }

    co_await store->store_state_mutex_.Lock();
    UnlockGuard write_guard(&store->store_state_mutex_, store->worker_);
    BlockState* state = FindBlockState(*store, pending->block_id_);
    if (!state || state->allocation_epoch_ != pending->allocation_epoch_ ||
        !state->flush_in_progress_) {
      continue;
    }

    // Every staged record in this snapshot is durable now (data pages and
    // header both fdatasync'd above), so the versions they superseded are no
    // longer anyone's durable copy and can leave their blocks' accounting.
    auto& staged = pending->staged_records_;
    // Retirement depends on this durable snapshot, not on whether its saved
    // index entries survive overwrites or a population detach. All receipts
    // here have crossed their publication boundary, so settle them separately
    // from the index validation below.
    for (const auto& extents : staged.retired_extents_) {
      SpawnExtentReclaim(*store, extents);
    }
    const auto& identities = staged.identities_;
    const auto prefetch_index = [&](std::size_t position, bool bucket) {
      if (position >= identities.size()) return;
      const auto& future = identities[position];
      if (future.entry_address_ == 0 ||
          future.index_generation_ != store->index_generations_[future.db_id_])
        return;
      const auto& index =
          PartitionFor(*store, future.partition_id_).indexes_[future.db_id_];
      if (bucket)
        index.PrefetchAddress(future.entry_hash_);
      else
        index.PrefetchAddressMetadata();
    };
    for (std::size_t position = 0; position < identities.size(); ++position) {
      // Batch receipts expose independent random lookups. Warm fixed map
      // metadata first, then its bucket while processing
      // earlier receipts. All hints stay on the owning worker and retain no
      // entry pointer; generation, live membership and physical-boundary
      // checks still follow.
      prefetch_index(position + 16, false);
      prefetch_index(position + 8, true);
      const RecordIdentity& identity = identities[position];
      if (identity.entry_address_ == 0) {
        continue;
      }
      // FLUSHDB detached the population this entry belongs to. The entry is
      // either already freed or waiting to be, and nothing reaches it either
      // way, so it must not be dereferenced.
      if (identity.index_generation_ !=
          store->index_generations_[identity.db_id_]) {
        continue;
      }
      // A TTL transition can replace and free the concrete Entry while this
      // physical record is staged. FindAddress compares integer addresses
      // with bucket slots; only a still-live member may be inspected below.
      // Address reuse is harmless because the physical boundary check then
      // applies to the replacement entry's own location.
      RecordIndex& index = PartitionFor(*store, identity.partition_id_)
                               .indexes_[identity.db_id_];
      auto index_write = index.CloseForValueUpdate(identity.entry_hash_);
      if (!index_write.ready()) [[unlikely]] {
        // Keep admission closed across the slow wait. Most flush updates
        // have no registered reader and need no waiting coroutine.
        index_write =
            co_await AwaitIndexValueWrite(index, identity.entry_hash_);
      }
      // Detach can run while the reader drain yields. Recheck the population
      // before resolving the saved integer address into this index.
      if (identity.index_generation_ !=
          store->index_generations_[identity.db_id_])
        continue;
      RecordIndex::Entry* current_entry = index.FindAddress(
          identity.entry_address_, identity.entry_hash_, identity.entry_tag_);
      if (current_entry == nullptr) {
        continue;
      }
      auto& current = current_entry->value_;
      // The entry may no longer hold the version this identity was staged
      // for. Matching on block and epoch alone was enough when a block
      // flushed once: an overwrite necessarily landed in a different block.
      // With block reuse an overwrite racing this flush lands in the same
      // block above the snapshot boundary, and marking it flushed would
      // send readers to disk pages that are still zero. Offsets within one
      // allocation only grow, so the boundary check identifies stale
      // versions exactly.
      if (current.block_id() == pending->block_id_ &&
          current.record_offset() + current.total_disk_bytes() <=
              pending->committed_bytes_) {
        current.set_in_memory(false);
      }
    }

    if (!staged.retired_records_.empty() ||
        !staged.publication_retirements_.empty()) {
      // Counted before the spawn so the shutdown drain can never observe
      // zero between this completion and the task's first slice.
      active_settlements_.fetch_add(1, std::memory_order_acq_rel);
      // Transfer the snapshot's compact array instead of allocating and
      // writing an expanded array that the settlement task would read once.
      store->worker_->Spawn(
          MarkRetiredRecordsDead(store, std::move(staged.retired_records_),
                                 std::move(staged.publication_retirements_)));
    }

    if (StagingSlot* slot = StagingFor(*store, *state); slot != nullptr) {
      slot->durable_bytes_ = pending->committed_bytes_;
      if (pending->open_archive_marker_) slot->archive_marked_ = true;
    }
    state->flush_in_progress_ = false;
    state->flush_queued_ = false;

    // Publish progress only after both the data and header are durable and
    // the staging boundary has advanced. A partial snapshot wakes waiters
    // to request its remaining tail; it never satisfies that tail's fence.
    store->durability_progress_.NotifyAll(*store->worker_);

    // RequestFlush coalesces requests while an earlier snapshot is in
    // flight. A seal or yield can freeze a tail appended above that snapshot.
    // Queue it before returning the buffer: otherwise reuse would destroy
    // acknowledged records that still exist only in memory.
    const bool yielding = StagingFor(*store, *state)->yield_requested_;
    if ((!IsActiveBlock(*store, pending->block_id_) || yielding) &&
        state->committed_bytes_ > pending->committed_bytes_) {
      // This tail contains records appended while the older snapshot was in
      // flight. Finish a sealed predecessor before queued work that may be
      // waiting for its position in the window or in the same append stream.
      state->flush_queued_ = true;
      store->flush_queue_.push_front(pending->block_id_);
      continue;
    }

    // Periodic flush keeps an appendable buffer. Pressure instead freezes
    // its tail and returns the buffer while preserving the active block.
    if (IsActiveBlock(*store, pending->block_id_) && !yielding) {
      // Appends during this snapshot could only coalesce their RequestFlush
      // calls. Recheck the remaining prefix now so a threshold-sized tail does
      // not wait for another append or the age timer. Active streams rejoin
      // the queue at its tail so unrelated work can make progress.
      if (state->committed_bytes_ - pending->committed_bytes_ >=
          options_.flush_size_bytes_) {
        RequestFlush(*store, pending->block_id_);
      }
      continue;
    }

    state->in_memory_ = false;
    if (state->kind_ == BlockKind::kTransaction) {
      tx_cleaner_dirty_.store(true, std::memory_order_release);
    }
    ReleaseFlushedStagingBuffer(*store, *state, pending->block_id_);
  }
}

void StorageEngine::Impl::QueueArchiveMarkerDelete(WorkerStore& store,
                                                   std::uint64_t block_id) {
  auto& closer = BlockStateAt(block_id).archive_marker_closer_;
  assert(closer.load(std::memory_order_relaxed) == kUnownedBlock);
  store.archive_marker_deletes_.push_back(block_id);
  closer.store(store.worker_->id(), std::memory_order_release);
  if (store.archive_marker_deletes_.size() == 1)
    store.worker_->Spawn(DeleteArchiveMarkers(store));
}

Task<absl::Status> StorageEngine::Impl::DeleteArchiveMarkers(
    WorkerStore& store) {
  while (!store.archive_marker_deletes_.empty()) {
    const auto id = store.archive_marker_deletes_.front();
    auto status = co_await options_.archive_->UnmarkBlock(id);
    if (!status.ok()) {
      // A timed-out DELETE may still reach the service. Keep this slot closed
      // until restart, when new WAL keys have a different run UUID.
      spdlog::error("archive marker DELETE failed for block {}: {}", id,
                    status.message());
      LatchRuntimeFailure(store);
      store.archive_marker_deleted_.NotifyAll(*store.worker_);
      co_return status;
    }
    BlockStateAt(id).archive_marker_closer_.store(kUnownedBlock,
                                                  std::memory_order_release);
    store.archive_marker_deletes_.pop_front();
    store.archive_marker_deleted_.NotifyAll(*store.worker_);
  }
  co_return absl::OkStatus();
}

void StorageEngine::Impl::ReleaseFlushedStagingBuffer(WorkerStore& store,
                                                      BlockState& state,
                                                      std::uint64_t block_id) {
  auto* slot = StagingFor(store, state);
  if (slot && slot->yield_requested_) {
    assert(store.returning_write_buffers_ > 0);
    --store.returning_write_buffers_;
    slot->yield_requested_ = false;
  }
  if (slot && slot->archive_marked_) {
    // All fragments are acknowledged. The DELETE only needs the block ID;
    // returning the borrowed memory still follows the reader pin protocol.
    QueueArchiveMarkerDelete(store, block_id);
    slot->archive_marked_ = false;
  }
  // Close before checking the count: a last remote unpin either precedes this
  // observation (release here) or sees the closed bit and notifies the owner.
  // Checking first can strand release_pending_ with zero pins and no wakeup.
  state.CloseRemotePins();
  const auto pins = state.pin_count();
  // Tests complete the last remote read after the count snapshot, before the
  // release/defer decision. Keep this boundary tied to the real observation.
  LAVIK_FAULT_INJECT(if (staging_release_count_test_hook_)
                         staging_release_count_test_hook_(););
  if (pins != 0) {
    state.release_pending_ = true;
    // This return now depends on a reader. Give an outstanding borrower
    // another donor if the remaining flushes no longer cover the FIFO.
    YieldOneWriteBuffer(store, store.buffers_.write_waiter_count());
    return;
  }
  ReleaseStagingBuffer(store, state, block_id);
  MaybeQueueDefrag(store, block_id);
}

bool StorageEngine::Impl::IsActiveBlock(const WorkerStore& store,
                                        std::uint64_t block_id) const noexcept {
  if (store.active_block_.has_value() &&
      store.active_block_->block_id_ == block_id) {
    return true;
  }
  if (store.active_indirect_key_block_ &&
      store.active_indirect_key_block_->block_id_ == block_id)
    return true;
  if (store.active_tx_block_ && store.active_tx_block_->block_id_ == block_id)
    return true;
  return false;
}

}  // namespace lavik::storage
