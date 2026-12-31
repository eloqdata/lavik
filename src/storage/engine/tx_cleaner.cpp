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

#include <algorithm>
#include <exception>
#include <limits>
#include <utility>
#include <vector>

#include "impl.h"

namespace lavik::storage {

namespace {

std::int64_t MonotonicMillis() noexcept {
  return std::chrono::duration_cast<std::chrono::milliseconds>(
             std::chrono::steady_clock::now().time_since_epoch())
      .count();
}

template <typename StepAt>
Task<absl::Status> ForEachCleanerOwner(unsigned count, bool parallel,
                                       StepAt step_at) {
  if (count == 0) co_return absl::OkStatus();
  if (!parallel || count == 1) {
    // Shutdown's checkpoint drain runs while workers are stopping. It must
    // use awaited tasks because Spawn may discard new detached work then.
    for (unsigned index = 0; index < count; ++index) {
      auto [owner, step] = step_at(index);
      absl::Status status;
      if (owner == bycorf::ThisWorker().id_) {
        status = co_await step();
      } else {
        status = co_await bycorf::SubmitTaskTo(owner, std::move(step));
      }
      if (!status.ok()) co_return status;
    }
    co_return absl::OkStatus();
  }
  // All completions return to the coordinator. Keep this state and the
  // borrowed block snapshots alive until every owner finishes, even on error.
  unsigned pending = count;
  bycorf::AsyncNotification finished;
  absl::Status error;
  std::exception_ptr exception;
  auto run_step = [&](unsigned owner, auto step) -> Task<absl::Status> {
    try {
      absl::Status status;
      if (owner == bycorf::ThisWorker().id_) {
        status = co_await step();
      } else {
        status = co_await bycorf::SubmitTaskTo(owner, std::move(step));
      }
      if (!status.ok() && error.ok()) error = std::move(status);
    } catch (...) {
      if (!exception) exception = std::current_exception();
    }
    assert(pending != 0);
    if (--pending == 0) finished.NotifyAll(*bycorf::ThisWorker().self_);
    co_return absl::OkStatus();
  };
  std::vector<Task<absl::Status>> tasks;
  tasks.reserve(count);
  // Construct every coroutine before the first launch. A frame-allocation
  // failure must not leave running owners borrowing destroyed local state.
  for (unsigned index = 0; index < count; ++index) {
    auto [owner, step] = step_at(index);
    tasks.push_back(run_step(owner, std::move(step)));
  }
  for (auto& task : tasks) bycorf::ThisWorker().self_->Spawn(std::move(task));
  // Notifications are not latched. Check the count on the coordinator, where
  // completions also run, so none can arrive between this check and Wait().
  while (pending != 0) co_await finished.Wait();
  if (exception) std::rethrow_exception(exception);
  co_return error;
}

}  // namespace

void StorageEngine::Impl::InitializeTxWrites(
    std::uint64_t txid, std::span<TxShardWrites> writes,
    MutationPrecondition precondition) {
  if (writes.empty()) return;
  auto lease = std::shared_ptr<TransactionLease>(
      new TransactionLease(txid), [this](TransactionLease* token) {
        delete token;
        tx_cleaner_dirty_.store(true, std::memory_order_release);
        RequestTxCleaner(true);
      });
  for (TxShardWrites& shard : writes) {
    shard.txid_ = txid;
    shard.transaction_lease_ = lease;
    shard.mutation_precondition_ = precondition;
  }
}

void StorageEngine::Impl::NoteTxRecordLocal(
    WorkerStore& store, std::uint64_t block_id, std::uint64_t allocation_epoch,
    std::uint64_t txid, std::uint32_t bytes, bool commit,
    const std::shared_ptr<TransactionLease>& lease, std::uint32_t record_end,
    std::uint64_t dependency_txid, std::uint32_t record_offset) {
  assert(txid != 0 && bytes != 0);
  WorkerStore::TxBlockRuntime& block = store.tx_blocks_[block_id];
  if (block.allocation_epoch_ != allocation_epoch) {
    block = WorkerStore::TxBlockRuntime{
        .allocation_epoch_ = allocation_epoch,
        .txids_ = {},
        .commit_ends_ = {},
    };
  }
  if (!commit) {
    block.live_tagged_bytes_ += bytes;
  } else {
    block.commit_ends_.insert_or_assign(txid, record_end);
  }
  block.NotePromotionProgress();
  block.txids_.Record(txid, lease, record_offset);
  if (dependency_txid != 0) block.txids_.Record(dependency_txid, lease);
  block.last_append_ms_ = MonotonicMillis();
  tx_cleaner_dirty_.store(true, std::memory_order_release);
}

std::pair<std::uint64_t, std::shared_ptr<TransactionLease>>
StorageEngine::Impl::PendingTxWriterLocal(const WorkerStore& store,
                                          const RecordLocation& location) {
  // A worker appends its own transaction records; other owners' blocks are
  // recovered ones, whose transactions have committed.
  const auto found = store.tx_blocks_.find(location.block_id());
  if (location.block_owner() != store.worker_->id() ||
      found == store.tx_blocks_.end() ||
      found->second.allocation_epoch_ != location.allocation_epoch())
    return {};
  return found->second.txids_.PendingWriter(location.record_offset());
}

void StorageEngine::Impl::DropTaggedRecordLocal(WorkerStore& store,
                                                std::uint64_t block_id,
                                                std::uint64_t allocation_epoch,
                                                std::uint32_t bytes) noexcept {
  const auto found = store.tx_blocks_.find(block_id);
  if (found == store.tx_blocks_.end() ||
      found->second.allocation_epoch_ != allocation_epoch) {
    return;  // A stale/duplicate retirement no longer owns this allocation.
  }
  assert(found->second.live_tagged_bytes_ >= bytes);
  found->second.live_tagged_bytes_ -= bytes;
  found->second.NotePromotionProgress();
  tx_cleaner_dirty_.store(true, std::memory_order_release);
}

bool StorageEngine::Impl::PinTxDependencyLocal(
    WorkerStore& store, const RecordLocation& location) noexcept {
  const auto found = store.tx_blocks_.find(location.block_id());
  if (found == store.tx_blocks_.end() ||
      found->second.allocation_epoch_ != location.allocation_epoch()) {
    return false;
  }
  ++found->second.dependency_pins_;
  found->second.NotePromotionProgress();
  tx_cleaner_dirty_.store(true, std::memory_order_release);
  return true;
}

void StorageEngine::Impl::UnpinTxDependencyLocal(
    WorkerStore& store, std::uint64_t block_id,
    std::uint64_t allocation_epoch) noexcept {
  const auto found = store.tx_blocks_.find(block_id);
  if (found == store.tx_blocks_.end() ||
      found->second.allocation_epoch_ != allocation_epoch) {
    return;
  }
  assert(found->second.dependency_pins_ != 0);
  --found->second.dependency_pins_;
  found->second.NotePromotionProgress();
  tx_cleaner_dirty_.store(true, std::memory_order_release);
}

absl::Status StorageEngine::Impl::ConfigureTxCleanerCooldown(
    std::uint64_t cooldown_ms) {
  if (cooldown_ms > std::numeric_limits<std::uint32_t>::max()) {
    return absl::InvalidArgumentError("cooldown is out of range");
  }
  tx_cleaner_cooldown_ms_.store(static_cast<std::uint32_t>(cooldown_ms),
                                std::memory_order_release);
  tx_cleaner_next_run_ms_.store(0, std::memory_order_release);
  tx_cleaner_dirty_.store(true, std::memory_order_release);
  RequestTxCleaner(false);
  if (cooldown_ms == 0) NotifyTxCleanerCapacityWaiters();
  return absl::OkStatus();
}

void StorageEngine::Impl::NoteTxBlockSealedLocal(WorkerStore& store,
                                                 std::uint64_t block_id) {
  const auto found = store.tx_blocks_.find(block_id);
  if (found == store.tx_blocks_.end() || found->second.counted_backlog_) return;
  const BlockState* state = FindBlockState(store, block_id);
  if (state == nullptr ||
      state->allocation_epoch_ != found->second.allocation_epoch_ ||
      state->committed_bytes_ < kBlockHeaderBytes)
    return;
  // Report occupied Tx-record bytes rather than full block capacity, so an
  // idle, sparsely filled block does not inflate the backlog metric. Physical
  // space is accounted for separately by the block allocator.
  found->second.backlog_bytes_ = state->committed_bytes_ - kBlockHeaderBytes;
  found->second.counted_backlog_ = true;
  store.tx_backlog_bytes_.fetch_add(found->second.backlog_bytes_,
                                    std::memory_order_release);
  tx_cleaner_dirty_.store(true, std::memory_order_release);
  tx_cleaner_wanted_.store(true, std::memory_order_release);
  RequestTxCleaner(true);
}

bool StorageEngine::Impl::HasSealedTxBacklog() const noexcept {
  // This is work discovery, not write admission: even one sealed record can
  // become reclaimable, and allocated capacity is enforced by the allocator.
  for (const auto& store : stores_)
    if (store->tx_backlog_bytes_.load(std::memory_order_acquire) != 0)
      return true;
  return false;
}

void StorageEngine::Impl::RequestTxCleaner(bool force) {
  // Lease completion and grouped writes share one runner. Avoid touching
  // every owner's backlog on those hot paths while it already owns the work.
  if (tx_cleaner_scheduled_.load(std::memory_order_acquire)) return;
  const auto& current = bycorf::ThisWorker();
  // Lease destruction and configuration can originate outside the runtime.
  // PeriodicFlush starts any outstanding work for those callers. Recovery
  // also rebuilds sealed-block metadata; do not clean it before this worker
  // has finished initialization and enabled online access.
  if (current.self_ == nullptr || current.cross_core_ == nullptr ||
      current.self_->stop_requested() || current.id_ >= stores_.size() ||
      !stores_[current.id_] ||
      !stores_[current.id_]->remote_reads_ready_.load(
          std::memory_order_acquire) ||
      shutdown_flush_requested_.load(std::memory_order_acquire) ||
      RuntimeFailureLatched() ||
      tx_cleaner_cooldown_ms_.load(std::memory_order_acquire) == 0)
    return;
  if (force) {
    if (!HasSealedTxBacklog()) return;
  } else if (tx_cleaner_running_.load(std::memory_order_acquire) ||
             !tx_cleaner_dirty_.load(std::memory_order_acquire) ||
             MonotonicMillis() <
                 tx_cleaner_next_run_ms_.load(std::memory_order_acquire)) {
    return;
  }
  bool expected = false;
  if (!tx_cleaner_scheduled_.compare_exchange_strong(
          expected, true, std::memory_order_acq_rel, std::memory_order_acquire))
    return;
  TxCleanerRequest request(this, [](Impl* engine) {
    engine->tx_cleaner_scheduled_.store(false, std::memory_order_release);
  });
  // The frame owns request before publication, including allocation failure
  // and Spawn's stop-time discard path. A queued task is visible to shutdown.
  auto task = RunRequestedTxCleaner(std::move(request), force);
  current.self_->SpawnBackground(std::move(task));
}

Task<absl::Status> StorageEngine::Impl::RunRequestedTxCleaner(
    TxCleanerRequest request, bool force) {
  (void)request;
  auto* worker = bycorf::ThisWorker().self_;
  constexpr std::uint64_t kRetryMs = 50;
  // A round costs CPU for each transaction in the blocks, so rounds that free
  // nothing become rarer. An unreadable block keeps its backlog for as long as
  // it stays damaged, and so do the blocks that hold its commit decisions. A
  // newly sealed block or a writer that needs space ends the pause.
  constexpr std::uint64_t kMaxIdleRetryMs = 1000;
  std::uint64_t failure_delay_ms = kRetryMs;
  std::uint64_t idle_delay_ms = kRetryMs;
  bool was_out_of_space = false;
  for (;;) {
    if (shutdown_flush_requested_.load(std::memory_order_acquire) ||
        worker->stop_requested() || RuntimeFailureLatched() ||
        tx_cleaner_cooldown_ms_.load(std::memory_order_acquire) == 0 ||
        (force && !HasSealedTxBacklog()))
      co_return absl::OkStatus();
    const auto retired_before =
        tx_cleaner_retired_blocks_.load(std::memory_order_relaxed);
    const auto status = co_await MaybeRunTxCleaner(force);
    // Other work, such as a commit or the end of a write, can change this at
    // any time. Such a round is an idle one, not a failure.
    const bool out_of_space = absl::IsResourceExhausted(status);
    const bool idle = status.ok() || out_of_space;
    if (!status.ok() && !(out_of_space && was_out_of_space) &&
        !(absl::IsCancelled(status) &&
          shutdown_flush_requested_.load(std::memory_order_acquire))) {
      // The next grouped write observes the published error code. Keep full
      // diagnostic detail here even when no client is currently writing.
      spdlog::warn("transaction cleaner round failed; retrying: {}",
                   status.message());
    }
    was_out_of_space = out_of_space;
    if (shutdown_flush_requested_.load(std::memory_order_acquire) ||
        worker->stop_requested() || RuntimeFailureLatched() ||
        tx_cleaner_cooldown_ms_.load(std::memory_order_acquire) == 0 ||
        !HasSealedTxBacklog())
      co_return status;
    if (idle) failure_delay_ms = kRetryMs;
    if (status.ok() && tx_cleaner_retired_blocks_.load(
                           std::memory_order_relaxed) != retired_before) {
      // Retirement can remove decision dependencies for another pass. Keep
      // draining without imposing an idle cooldown, but let ready work run.
      idle_delay_ms = kRetryMs;
      co_await bycorf::Yield(*worker);
    } else {
      // Leases and read pins need frequent progress checks, but a persistent
      // failed round must not repeatedly scan storage and log at that rate.
      // The delay is at most a uint32 cooldown; widen before doubling so even
      // the largest accepted configuration cannot wrap back to a short retry.
      if (!idle) {
        const auto cooldown =
            tx_cleaner_cooldown_ms_.load(std::memory_order_acquire);
        if (cooldown == 0) co_return status;
        failure_delay_ms = std::min<std::uint64_t>(
            std::max(failure_delay_ms * 2, kRetryMs), cooldown);
      }
      const std::uint64_t progress_delay_ms =
          tx_cleaner_unreadable_.load(std::memory_order_acquire)
              ? kMaxIdleRetryMs
              : idle_delay_ms;
      idle_delay_ms =
          idle ? std::min(2 * idle_delay_ms, kMaxIdleRetryMs) : kRetryMs;
      // A writer that finds the device full need not wait out a short pause.
      struct LongPause {
        std::atomic<bool>& flag_;
        LongPause(std::atomic<bool>& flag, bool value) : flag_(flag) {
          flag_.store(value, std::memory_order_release);
        }
        ~LongPause() { flag_.store(false, std::memory_order_release); }
      } long_pause{tx_cleaner_long_pause_,
                   idle && progress_delay_ms > kRetryMs};
      const auto wait_started = MonotonicMillis();
#if LAVIK_FAULTS_ENABLED
      std::optional<std::uint64_t> observed_delay;
#endif
      for (;;) {
        const auto cooldown =
            tx_cleaner_cooldown_ms_.load(std::memory_order_acquire);
        if (shutdown_flush_requested_.load(std::memory_order_acquire) ||
            worker->stop_requested() || RuntimeFailureLatched() ||
            cooldown == 0 || !HasSealedTxBacklog())
          co_return status;
        const auto delay_ms =
            idle ? std::min<std::uint64_t>(
                       progress_delay_ms,
                       std::max<std::uint64_t>(cooldown, kRetryMs))
                 : std::min<std::uint64_t>(failure_delay_ms, cooldown);
#if LAVIK_FAULTS_ENABLED
        if (observed_delay != delay_ms) {
          observed_delay = delay_ms;
          if (tx_cleaner_retry_delay_for_test_)
            tx_cleaner_retry_delay_for_test_(delay_ms);
        }
#endif
        const auto elapsed_ms =
            static_cast<std::uint64_t>(MonotonicMillis() - wait_started);
        if (elapsed_ms >= delay_ms) break;
        if (idle &&
            tx_cleaner_wanted_.exchange(false, std::memory_order_acq_rel)) {
          idle_delay_ms = kRetryMs;
          break;
        }
        // Keep configuration and shutdown responsive even when persistent
        // errors have reached a long cooldown. Lowered cooldowns also shorten
        // an already pending retry; these timer wakes do not run a new round.
        const auto waited = co_await bycorf::SleepFor(
            *worker, std::chrono::milliseconds(
                         std::min(kRetryMs, delay_ms - elapsed_ms)));
        if (!waited.ok()) co_return waited;
      }
    }
    force = true;
  }
}

void StorageEngine::Impl::NotifyTxCleanerCapacityWaiters() noexcept {
  // Publish every reason to recheck before inspecting registrations. The
  // seq_cst generation/count handshake covers registration racing a producer
  // that sees zero waiters and therefore sends no message.
  tx_cleaner_capacity_generation_.fetch_add(1, std::memory_order_seq_cst);
  const auto& current = bycorf::ThisWorker();
  if (current.self_ == nullptr || current.cross_core_ == nullptr) return;
  for (const auto& owned : stores_) {
    if (!owned) continue;
    auto& store = *owned;
    if (store.worker_ == nullptr ||
        store.tx_cleaner_capacity_waiters_.load(std::memory_order_seq_cst) == 0)
      continue;
    if (store.worker_ == current.self_) {
      store.tx_cleaner_capacity_progress_.NotifyAll(*store.worker_);
    } else {
      // Like block-pin handback, the notification borrows the stable store,
      // not a coroutine-local waiter. Callbacks run only in owner event loops;
      // all loops and detached frames stop before stores are finalized. No
      // detached task retains an Impl pointer beyond that lifecycle boundary.
      bycorf::PostNotification(
          current.cross_core_, store.worker_->id(),
          {&store, 0, [](void* context, std::uint64_t) noexcept {
             auto& target = *static_cast<WorkerStore*>(context);
             target.tx_cleaner_capacity_progress_.NotifyAll(*target.worker_);
           }});
    }
  }
}

Task<bool> StorageEngine::Impl::AwaitRunningTxCleanerForCapacity(
    WorkerStore& store, std::uint64_t completed_before,
    std::uint64_t space_before,
    std::chrono::steady_clock::time_point next_round_deadline) {
  store.tx_cleaner_capacity_waiters_.fetch_add(1, std::memory_order_seq_cst);
  struct Registration {
    std::atomic<unsigned>& count_;
    ~Registration() { count_.fetch_sub(1, std::memory_order_seq_cst); }
  } registration{store.tx_cleaner_capacity_waiters_};
  for (;;) {
    const auto generation =
        tx_cleaner_capacity_generation_.load(std::memory_order_seq_cst);
    if (shutdown_flush_requested_.load(std::memory_order_acquire) ||
        store.worker_->stop_requested() || store.write_failed_ ||
        RuntimeFailureLatched() ||
        tx_cleaner_cooldown_ms_.load(std::memory_order_acquire) == 0)
      co_return false;
    if (tx_cleaner_completed_rounds_.load(std::memory_order_acquire) !=
        completed_before)
      co_return true;
    if (!tx_cleaner_running_.load(std::memory_order_acquire)) {
      // Observing the guard's release store also makes its completion visible.
      // Recheck: the round may have ended between our two loads above.
      if (tx_cleaner_completed_rounds_.load(std::memory_order_acquire) !=
          completed_before)
        co_return true;
      // The driver pauses between rounds. Nothing announces the next one.
      if (!HasSealedTxBacklog()) co_return false;
      tx_cleaner_wanted_.store(true, std::memory_order_release);
      if (std::chrono::steady_clock::now() >= next_round_deadline)
        co_return false;
      const auto waited = co_await bycorf::SleepFor(
          *store.worker_, std::chrono::milliseconds(1));
      if (!waited.ok()) co_return false;
      continue;
    }
    if (space_reclaim_generation_.load(std::memory_order_acquire) !=
        space_before)
      co_return true;
    if (tx_cleaner_capacity_generation_.load(std::memory_order_seq_cst) !=
        generation)
      continue;
    // All notifications execute on this worker. With no await between the
    // recheck and registration in Wait(), remote delivery cannot get ahead of
    // the park. A retrying runner alone never keeps this waiter suspended.
    co_await store.tx_cleaner_capacity_progress_.Wait();
  }
}

void StorageEngine::Impl::SealIdleTxBlocksLocal(WorkerStore& store) {
  if (tx_cleaner_cooldown_ms_.load(std::memory_order_acquire) == 0) return;
  constexpr std::int64_t kIdleSealMs = 60'000;
  const std::int64_t now = MonotonicMillis();
  auto& active = store.active_tx_block_;
  if (!active) return;
  const auto found = store.tx_blocks_.find(active->block_id_);
  if (found == store.tx_blocks_.end() ||
      found->second.allocation_epoch_ != active->allocation_epoch_ ||
      found->second.last_append_ms_ == 0 ||
      now - found->second.last_append_ms_ < kIdleSealMs)
    return;
  SealAppendStream(store, active);
  // The timer closes only this physical stream. A live transaction keeps
  // its lease and may append a commit in the successor block.
  tx_cleaner_dirty_.store(true, std::memory_order_release);
  tx_cleaner_next_run_ms_.store(0, std::memory_order_release);
}

absl::Status StorageEngine::Impl::BeforeGroupedTransaction(WorkerStore& store) {
  if (shutdown_flush_requested_.load(std::memory_order_acquire) ||
      store.worker_->stop_requested())
    return absl::UnavailableError("storage is shutting down");
  if (store.write_failed_ || RuntimeFailureLatched())
    return absl::InternalError("storage writer has failed");
  if (tx_cleaner_cooldown_ms_.load(std::memory_order_acquire) == 0)
    return absl::OkStatus();
  // Holding a key intent must not make unrelated cleanup part of this write.
  // A free physical block and staging buffer suffice to append a successor;
  // only their actual allocation paths may apply capacity backpressure.
  RequestTxCleaner(true);
  const auto error = tx_cleaner_error_.load(std::memory_order_acquire);
  if (error != absl::StatusCode::kOk)
    return absl::Status(error,
                        "transaction cleaner failed before grouped write");
  return absl::OkStatus();
}

Task<absl::Status> StorageEngine::Impl::MaybeRunTxCleaner(bool force) {
  const std::uint32_t cooldown =
      tx_cleaner_cooldown_ms_.load(std::memory_order_acquire);
  if (cooldown == 0 ||
      (!force && !tx_cleaner_dirty_.load(std::memory_order_acquire))) {
    co_return absl::OkStatus();
  }
  const std::int64_t now = MonotonicMillis();
  if (!force && now < tx_cleaner_next_run_ms_.load(std::memory_order_acquire)) {
    co_return absl::OkStatus();
  }
  bool expected = false;
  if (!tx_cleaner_running_.compare_exchange_strong(expected, true,
                                                   std::memory_order_acq_rel,
                                                   std::memory_order_acquire)) {
    co_return absl::OkStatus();
  }
  struct RunningGuard {
    Impl* engine_;
    std::uint64_t retired_before_;
    ~RunningGuard() {
      engine_->tx_cleaner_progressed_.store(
          engine_->tx_cleaner_retired_blocks_.load(std::memory_order_relaxed) !=
              retired_before_,
          std::memory_order_release);
      engine_->tx_cleaner_completed_rounds_.fetch_add(
          1, std::memory_order_release);
      engine_->tx_cleaner_running_.store(false, std::memory_order_release);
      engine_->NotifyTxCleanerCapacityWaiters();
    }
  } guard{this, tx_cleaner_retired_blocks_.load(std::memory_order_relaxed)};

  tx_cleaner_dirty_.store(false, std::memory_order_release);
  tx_cleaner_unreadable_.store(false, std::memory_order_release);
  tx_cleaner_next_run_ms_.store(now + static_cast<std::int64_t>(cooldown),
                                std::memory_order_release);
  tx_cleaner_rounds_.fetch_add(1, std::memory_order_relaxed);
  absl::Status status = absl::OkStatus();
  LAVIK_FAULT_INJECT(
      static std::atomic<bool> cleaner_failure_claimed = false;
      bool expected_failure = false;
      if (std::getenv("LAVIK_FAIL_TX_CLEANER_ONCE") != nullptr &&
          cleaner_failure_claimed.compare_exchange_strong(
              expected_failure, true, std::memory_order_acq_rel)) {
        status = absl::FailedPreconditionError(
            "injected retryable transaction cleaner failure");
      });
  if (status.ok()) {
#if LAVIK_FAULTS_ENABLED
    if (tx_cleaner_round_for_test_)
      status = co_await tx_cleaner_round_for_test_();
    else
#endif
      status = co_await RunTxCleaner();
  }
  if (!status.ok()) {
    if (!(absl::IsCancelled(status) &&
          shutdown_flush_requested_.load(std::memory_order_acquire)))
      tx_cleaner_failures_.fetch_add(1, std::memory_order_relaxed);
    tx_cleaner_dirty_.store(true, std::memory_order_release);
  }
  const bool retryable = absl::IsFailedPrecondition(status) ||
                         absl::IsAborted(status) ||
                         absl::IsResourceExhausted(status);
  const auto cleaner_error =
      status.ok() || retryable ? absl::StatusCode::kOk : status.code();
  // Publish only after an actual round: a concurrent caller that lost the
  // running CAS must not erase another round's error. A later successful or
  // retryable round can clear this result without a permanent engine fence.
  tx_cleaner_error_.store(cleaner_error, std::memory_order_release);
  co_return status;
}

bool StorageEngine::Impl::ActiveTxBlockIdle(WorkerStore& store) {
  // The queue can hold commits of other workers, which count them.
  if (!store.active_tx_block_ || store.tx_commit_runner_ ||
      tx_commit_counters_[store.worker_->id()].active_.load(
          std::memory_order_acquire) != 0)
    return false;
  const auto found = store.tx_blocks_.find(store.active_tx_block_->block_id_);
  return found == store.tx_blocks_.end() ||
         !found->second.txids_.HasLiveWriter();
}

Task<bool> StorageEngine::Impl::SealSparseTxBlock() {
  constexpr std::uint64_t kNone = std::numeric_limits<std::uint64_t>::max();
  const auto live_bytes = [this](unsigned worker) {
    WorkerStore& store = *stores_[worker];
    if (!ActiveTxBlockIdle(store)) return kNone;
    const auto found = store.tx_blocks_.find(store.active_tx_block_->block_id_);
    return found == store.tx_blocks_.end() ? kNone
                                           : found->second.live_tagged_bytes_;
  };
  unsigned sparsest = 0;
  std::uint64_t fewest = kNone;
  for (unsigned worker = 0; worker < worker_count_; ++worker) {
    const std::uint64_t bytes = co_await bycorf::SubmitTo(
        worker, [&live_bytes, worker] { return live_bytes(worker); });
    if (bytes < fewest) {
      sparsest = worker;
      fewest = bytes;
    }
  }
  if (fewest > kSparseTxBlockBytes) co_return false;
  co_return co_await bycorf::SubmitTaskTo(
      sparsest, [this, sparsest, &live_bytes]() -> Task<bool> {
        WorkerStore& store = *stores_[sparsest];
        co_await store.store_state_mutex_.Lock();
        UnlockGuard unlock(&store.store_state_mutex_, store.worker_);
        if (live_bytes(sparsest) > kSparseTxBlockBytes) co_return false;
        SealAppendStream(store, store.active_tx_block_);
        co_return true;
      });
}

Task<absl::StatusOr<TxCleanerLocalState>>
StorageEngine::Impl::InspectTxBlocksLocal(WorkerStore& store, bool seal) {
  std::optional<RelocationDurabilityFence> fence;
  {
    co_await store.store_state_mutex_.Lock();
    UnlockGuard unlock(&store.store_state_mutex_, store.worker_);
    // A cleaner round must not discard usable space in the current append
    // block. Rollovers seal it normally; this path handles a nearly full tail
    // whose writers have settled but cannot allocate a successor yet. It is
    // nearly full if a segment of a grouped value may not fit before the room
    // for commit records. Queued commits still need that room.
    if (seal && store.active_tx_block_ &&
        store.active_tx_block_->committed_bytes_ >=
            kStorageBlockBytes - kTxCommitRoomBytes - 4 * kDirectIoAlignment &&
        ActiveTxBlockIdle(store)) {
      const ActiveBlock block = *store.active_tx_block_;
      SealAppendStream(store, store.active_tx_block_);
      fence = RelocationDurabilityFence{
          .block_id_ = block.block_id_,
          .allocation_epoch_ = block.allocation_epoch_,
          .block_owner_ = static_cast<std::uint16_t>(store.worker_->id()),
          .committed_bytes_ = block.committed_bytes_,
      };
    }
  }
  if (fence) {
    const absl::Status durable =
        co_await AwaitRelocationDurableLocal(store, *fence);
    if (!durable.ok()) co_return durable;
  }

  co_await store.store_state_mutex_.Lock();
  UnlockGuard unlock(&store.store_state_mutex_, store.worker_);
  TxCleanerLocalState result;
  result.reserve(store.tx_blocks_.size());
  for (auto& [block_id, tx_block] : store.tx_blocks_) {
    const BlockState* state = FindBlockState(store, block_id);
    const bool durable =
        state != nullptr && state->allocated_ &&
        state->allocation_epoch_ == tx_block.allocation_epoch_ &&
        state->kind_ == BlockKind::kTransaction &&
        !IsActiveBlock(store, block_id) && !state->in_memory_ &&
        !state->flush_queued_ && !state->flush_in_progress_ && !state->freeing_;
    TxCleanerBlock block{
        .block_id_ = block_id,
        .allocation_epoch_ = tx_block.allocation_epoch_,
        .live_tagged_bytes_ = tx_block.live_tagged_bytes_,
        .dependency_pins_ = tx_block.dependency_pins_,
        .txids_ = {},
        .commit_decisions_ = {},
        .sealed_and_durable_ = durable,
        .pending_relocation_ =
            store.pending_relocation_fences_.contains(block_id),
    };
    block.active_transaction_ = tx_block.txids_.HasLiveWriter();
    block.txids_.reserve(tx_block.txids_.entries().size());
    for (const auto& [txid, lease] : tx_block.txids_.entries()) {
      (void)lease;
      block.txids_.push_back(txid);
    }
    block.commit_decisions_.assign(tx_block.commit_ends_.begin(),
                                   tx_block.commit_ends_.end());
    result.push_back(std::move(block));
  }
  co_return result;
}

Task<absl::Status> StorageEngine::Impl::PromoteTxBlockLocal(
    WorkerStore& store, const TxCleanerBlock& block,
    std::shared_ptr<const absl::flat_hash_set<std::uint64_t>> committed,
    bool shutdown_drain) {
  if (!shutdown_drain &&
      shutdown_flush_requested_.load(std::memory_order_acquire))
    co_return absl::CancelledError(
        "online transaction cleaner yielding to shutdown");
  co_await store.store_state_mutex_.Lock();
  BlockState* source = FindBlockState(store, block.block_id_);
  const auto tx_block = store.tx_blocks_.find(block.block_id_);
  bool active_transaction = false;
  if (tx_block != store.tx_blocks_.end())
    active_transaction = tx_block->second.txids_.HasLiveWriter();
  if (source == nullptr || tx_block == store.tx_blocks_.end() ||
      source->allocation_epoch_ != block.allocation_epoch_ ||
      tx_block->second.allocation_epoch_ != block.allocation_epoch_ ||
      IsActiveBlock(store, block.block_id_) || active_transaction ||
      source->in_memory_ || source->flush_queued_ ||
      source->flush_in_progress_ || source->defragging_ || source->freeing_ ||
      source->pin_count() != 0) {
    store.store_state_mutex_.Unlock(*store.worker_);
    co_return absl::FailedPreconditionError(
        "transaction block changed before promotion");
  }
  // The shutdown drain ignores cooldowns: the block may be readable again, and
  // without it there is no index checkpoint.
  if (!shutdown_drain && tx_block->second.live_tagged_bytes_ != 0 &&
      tx_block->second.scan_failed_ms_ != 0 &&
      MonotonicMillis() - tx_block->second.scan_failed_ms_ <
          tx_cleaner_cooldown_ms_.load(std::memory_order_acquire)) {
    tx_cleaner_unreadable_.store(true, std::memory_order_release);
    store.store_state_mutex_.Unlock(*store.worker_);
    co_return absl::FailedPreconditionError(
        "transaction block is waiting for another read attempt");
  }
  source->CloseRemotePins();
  if (source->pin_count() != 0) {
    source->OpenRemotePins();
    store.store_state_mutex_.Unlock(*store.worker_);
    co_return absl::FailedPreconditionError(
        "transaction block has remote readers");
  }
  struct RemoteAdmission {
    BlockState& state_;
    ~RemoteAdmission() { state_.OpenRemotePins(); }
  } remote_admission{*source};
  const bool has_live_records = tx_block->second.live_tagged_bytes_ != 0;
  const auto promotion_generation = tx_block->second.promotion_generation_;
  const auto rewind_generation =
      tx_promotion_rewind_generation_.load(std::memory_order_acquire);
  // Eligibility has already established settled leases and a complete commit
  // decision snapshot. No later append/decision can make an omitted record
  // movable; only accounting/dependency progress or inverse publication can.
  const bool scan_needed =
      has_live_records &&
      (tx_block->second.scanned_promotion_generation_ != promotion_generation ||
       tx_block->second.scanned_rewind_generation_ != rewind_generation);
  source->defragging_ = true;
  const auto [file_id, offset] = FileOffset(block.block_id_);
  store.store_state_mutex_.Unlock(*store.worker_);

  absl::Status promoted = absl::OkStatus();
  if (scan_needed) {
#if LAVIK_FAULTS_ENABLED
    if (tx_promotion_scan_for_test_)
      promoted = co_await tx_promotion_scan_for_test_();
    else
#endif
      promoted = co_await SalvageBlockRecords(
          store, block.block_id_, *source, file_id, offset,
          store.buffers_.maintenance_read_buffer(
              MaintenanceReadKind::kTxCleaner),
          committed, !shutdown_drain);
  }
  // Exclude destination write failures even when the key owner is remote.
  // A source read or decode failure leaves other blocks eligible. This
  // includes Aborted when a separately stored key has a damaged header
  // that no longer matches its location.
  const bool scan_failed =
      !promoted.ok() && !absl::IsCancelled(promoted) &&
      !absl::IsFailedPrecondition(promoted) &&
      !absl::IsResourceExhausted(promoted) && !store.write_failed_ &&
      !RuntimeFailureLatched() &&
      !promoted.GetPayload(kRelocationWriteFailure).has_value();
  std::vector<RelocationDurabilityFence> fences;
  co_await store.store_state_mutex_.Lock();
  if (scan_needed) {
    if (const auto current = store.tx_blocks_.find(block.block_id_);
        current != store.tx_blocks_.end() &&
        current->second.allocation_epoch_ == block.allocation_epoch_)
      // A read that a busy device refused (EAGAIN) can succeed in the next
      // round.
      current->second.scan_failed_ms_ =
          scan_failed && !absl::IsUnavailable(promoted) ? MonotonicMillis() : 0;
  }
  if (const auto owed = store.pending_relocation_fences_.find(block.block_id_);
      owed != store.pending_relocation_fences_.end())
    fences = owed->second;
  if (BlockState* current = FindBlockState(store, block.block_id_);
      current != nullptr &&
      current->allocation_epoch_ == block.allocation_epoch_)
    current->defragging_ = false;
  store.store_state_mutex_.Unlock(*store.worker_);
  if (scan_failed) {
    // The block keeps its live tagged bytes, so its allocation and every
    // commit decision it depends on stay in place.
    tx_cleaner_unreadable_.store(true, std::memory_order_release);
    tx_cleaner_failures_.fetch_add(1, std::memory_order_relaxed);
    spdlog::warn(
        "worker[{}] transaction cleaner cannot process block {} (file {}, "
        "offset {}), leaving it in place: {}",
        store.worker_->id(), block.block_id_, file_id, offset,
        promoted.message());
    co_return absl::FailedPreconditionError(
        "transaction block could not be read");
  }
  if (!promoted.ok()) co_return promoted;
  for (const RelocationDurabilityFence& destination : fences) {
    const absl::Status durable = co_await AwaitRelocationDurable(destination);
    if (!durable.ok()) co_return durable;
  }
  // Keep failed fence obligations on the source block. A later pass must not
  // retire it just because relocation already removed its live tagged bytes.
  co_await store.store_state_mutex_.Lock();
  store.pending_relocation_fences_.erase(block.block_id_);
  if (scan_needed) {
    const auto current = store.tx_blocks_.find(block.block_id_);
    if (current != store.tx_blocks_.end() &&
        current->second.allocation_epoch_ == block.allocation_epoch_ &&
        current->second.promotion_generation_ == promotion_generation &&
        tx_promotion_rewind_generation_.load(std::memory_order_acquire) ==
            rewind_generation) {
      // A successful full scan has processed every currently movable record.
      // Remaining charged bytes can belong to superseded versions awaiting
      // their successors' durable retirement. Another block's progress must
      // not reread these bytes. Changes during either the scan or fence waits
      // invalidate this proof, including our own relocation accounting; never
      // stamp the newer generation as though it had already been scanned.
      current->second.scanned_promotion_generation_ = promotion_generation;
      current->second.scanned_rewind_generation_ = rewind_generation;
    }
  }
  store.store_state_mutex_.Unlock(*store.worker_);
  co_return absl::OkStatus();
}

Task<absl::Status> StorageEngine::Impl::RetireTxBlockLocal(
    WorkerStore& store, const TxCleanerBlock& block) {
  assert(block.sealed_and_durable_ && !block.active_transaction_);
  std::uint32_t retired_backlog_bytes = 0;
  {
    co_await store.store_state_mutex_.Lock();
    UnlockGuard unlock(&store.store_state_mutex_, store.worker_);
    const auto found = store.tx_blocks_.find(block.block_id_);
    BlockState* state = FindBlockState(store, block.block_id_);
    if (found == store.tx_blocks_.end() || state == nullptr ||
        found->second.allocation_epoch_ != block.allocation_epoch_ ||
        state->allocation_epoch_ != block.allocation_epoch_)
      co_return absl::FailedPreconditionError(
          "transaction block changed before retirement");

    // eligible() selected a sealed, durable block whose leases had ended.
    // It cannot reopen or gain writers, and an expired lease cannot revive.
    // Only this cleaner promotes/retires Tx blocks; all promotions have joined.
    assert(state->kind_ == BlockKind::kTransaction);
    assert(found->second.counted_backlog_);
    assert(!state->defragging_ && !state->freeing_);

    // Reads and undo dependencies can still acquire references after
    // inspection.
    if (state->pin_count() != 0 || found->second.live_tagged_bytes_ != 0 ||
        found->second.dependency_pins_ != 0)
      co_return absl::FailedPreconditionError(
          "transaction block is still referenced");
    // A failed promotion may have moved winners without making them durable.
    if (store.pending_relocation_fences_.contains(block.block_id_))
      co_return absl::FailedPreconditionError(
          "transaction block has pending relocation durability");

    retired_backlog_bytes = found->second.backlog_bytes_;
    // No suspension between the final checks and retiring the runtime block.
    // Recovery can read the block until its allocation bit is durably clear,
    // so a Tomb Raider sweep has to wait for that.
    ++store.pending_record_block_retirements_;
    DestroyBlockState(store, block.block_id_);
  }
  struct RetirementGuard {
    std::size_t* pending_;
    ~RetirementGuard() {
      if (pending_ != nullptr) --(*pending_);
    }
    void Release() {
      if (pending_ != nullptr) {
        --(*pending_);
        pending_ = nullptr;
      }
    }
  } retirement_guard{&store.pending_record_block_retirements_};
  std::vector<ReservedBlock> blocks{{block.block_id_, block.allocation_epoch_}};
  const absl::Status returned = co_await ReturnColdBlocks(std::move(blocks));
  retirement_guard.Release();
  co_await store.store_state_mutex_.Lock();
  UnlockGuard unlock(&store.store_state_mutex_, store.worker_);
  // DestroyBlockState already removed the runtime Tx entry. An allocator
  // failure fail-stops reuse of this block, so its backlog charge must still
  // be removed even though dependent references remain until cold retirement.
  store.tx_backlog_bytes_.fetch_sub(retired_backlog_bytes,
                                    std::memory_order_release);
  if (returned.ok()) {
    // UUID and extent dependencies stay live until the source allocation bit
    // is durably clear, even after the tagged winners have moved.
    store.indirect_key_references_.erase(
        {block.block_id_, block.allocation_epoch_});
    auto deferred =
        store.deferred_dependent_extent_reclaims_.find(block.block_id_);
    if (deferred != store.deferred_dependent_extent_reclaims_.end()) {
      std::vector<ExtentManifest> manifests = std::move(deferred->second);
      store.deferred_dependent_extent_reclaims_.erase(deferred);
      for (const ExtentManifest& manifest : manifests)
        SpawnExtentReclaim(store, manifest);
    }
    tx_cleaner_retired_blocks_.fetch_add(1, std::memory_order_relaxed);
    space_reclaim_generation_.fetch_add(1, std::memory_order_release);
    NotifyTxCleanerCapacityWaiters();
  }
  co_return returned;
}

Task<absl::StatusOr<std::size_t>> StorageEngine::Impl::CopyTxCommitsLocal(
    WorkerStore& store, std::span<const std::uint64_t> txids,
    bool may_allocate) {
  constexpr std::size_t kYieldInterval = 64;
  constexpr std::uint64_t kLimit = kStorageBlockBytes - kTxCommitQueueRoomBytes;
  const std::uint64_t record_bytes =
      RecordHeaderBytes(0, /*key_indirect=*/false, /*has_txid=*/true);
  // Awaiting the last record in a block covers the ones before it.
  std::vector<RelocationDurabilityFence> fences;
  std::size_t written = 0;
  bool out_of_room = false;
  while (written < txids.size() && !out_of_room) {
    co_await store.store_state_mutex_.Lock();
    UnlockGuard unlock(&store.store_state_mutex_, store.worker_);
    std::size_t count = std::min(txids.size() - written, kYieldInterval);
    if (!may_allocate) {
      const auto& active = store.active_tx_block_;
      if (!active || active->committed_bytes_ + record_bytes > kLimit) break;
      count = std::min<std::size_t>(
          count, (kLimit - active->committed_bytes_) / record_bytes);
    }
    for (; count != 0; --count, ++written) {
      if (!may_allocate) {
        const auto& active = store.active_tx_block_;
        if (!active || active->committed_bytes_ + record_bytes > kLimit) {
          out_of_room = true;
          break;
        }
      }
      // The transaction has settled. Its lease only identifies the record.
      TxShardWrites receipt;
      receipt.txid_ = txids[written];
      receipt.transaction_lease_ =
          std::make_shared<TransactionLease>(txids[written]);
      RecordLocation location;
      const RecordWriteRequest record_write{
          .digest_ = ComputeDigest({}),
          .written_location_ = &location,
          .tx_ = &receipt,
          .kind_ = RecordKind::kTxCommit,
          .for_defrag_ = true,
          .unlock_writer_while_waiting_ = false,
          .no_allocate_ = !may_allocate,
      };
      const absl::Status status =
          co_await WriteRecordLocked(store, record_write);
      if (!status.ok()) {
        if (!may_allocate && absl::IsResourceExhausted(status)) {
          out_of_room = true;
          break;
        }
        co_return status;
      }
      if (fences.empty() || fences.back().block_id_ != location.block_id())
        fences.push_back(RelocationDurabilityFence{
            .block_id_ = location.block_id(),
            .allocation_epoch_ = location.allocation_epoch(),
            .block_owner_ = location.block_owner(),
            .committed_bytes_ = 0,
        });
      fences.back().committed_bytes_ = static_cast<std::uint32_t>(
          location.record_offset() + location.total_disk_bytes());
    }
    unlock.Unlock();
    co_await bycorf::Yield(*store.worker_);
  }
  for (const RelocationDurabilityFence& fence : fences) {
    const absl::Status durable =
        co_await AwaitRelocationDurableLocal(store, fence);
    if (!durable.ok()) co_return durable;
  }
  co_return written;
}

Task<absl::Status> StorageEngine::Impl::MoveTxCommits(
    unsigned owner, const TxCleanerBlock& block,
    std::span<const std::uint64_t> txids) {
  // Recovery accepts a commit record from any worker's block. Use the room in
  // the open blocks before taking a new one.
  for (unsigned attempt = 0; attempt <= worker_count_ && !txids.empty();
       ++attempt) {
    const unsigned target = (owner + attempt) % worker_count_;
    const bool may_allocate = attempt == worker_count_;
    const absl::StatusOr<std::size_t> copied = co_await bycorf::SubmitTaskTo(
        target, [this, target, txids, may_allocate]() {
          return CopyTxCommitsLocal(*stores_[target], txids, may_allocate);
        });
    if (!copied.ok()) co_return copied.status();
    if (*copied == 0) continue;
    // These copies are durable, and only the cleaner frees their block.
    const std::span<const std::uint64_t> moved = txids.first(*copied);
    co_await bycorf::SubmitTaskTo(
        owner, [this, owner, &block, moved]() -> Task<absl::Status> {
          WorkerStore& store = *stores_[owner];
          co_await store.store_state_mutex_.Lock();
          UnlockGuard unlock(&store.store_state_mutex_, store.worker_);
          const auto found = store.tx_blocks_.find(block.block_id_);
          if (found != store.tx_blocks_.end() &&
              found->second.allocation_epoch_ == block.allocation_epoch_)
            for (const std::uint64_t txid : moved)
              found->second.commit_ends_.erase(txid);
          co_return absl::OkStatus();
        });
    txids = txids.subspan(*copied);
  }
  co_return absl::OkStatus();
}

Task<absl::Status> StorageEngine::Impl::RunTxCleaner(bool shutdown_drain) {
  if (!shutdown_drain &&
      shutdown_flush_requested_.load(std::memory_order_acquire))
    co_return absl::CancelledError(
        "online transaction cleaner yielding to shutdown");
  const unsigned coordinator = bycorf::ThisWorker().id_;
  auto inspect_owner = [this, coordinator](unsigned owner, bool seal)
      -> Task<absl::StatusOr<TxCleanerLocalState>> {
    if (owner == coordinator)
      co_return co_await InspectTxBlocksLocal(*stores_[owner], seal);
    co_return co_await bycorf::SubmitTaskTo(owner, [this, owner, seal]() {
      return InspectTxBlocksLocal(*stores_[owner], seal);
    });
  };

  // First observe settled leases. A later snapshot then sees every block and
  // decision for those transactions: no participant can append after its last
  // receipt is destroyed. This ordering avoids a cross-worker scan racing a
  // commit append or the last source-block append.
  absl::flat_hash_set<std::uint64_t> settled_txids;
  for (unsigned owner = 0; owner < worker_count_; ++owner) {
    auto local = co_await inspect_owner(owner, true);
    if (!local.ok()) co_return local.status();
    for (const TxCleanerBlock& block : *local)
      if (!block.active_transaction_)
        settled_txids.insert(block.txids_.begin(), block.txids_.end());
  }

  std::vector<TxCleanerLocalState> owner_states;
  owner_states.reserve(worker_count_);
  auto committed = std::make_shared<absl::flat_hash_set<std::uint64_t>>();
  absl::flat_hash_map<std::uint64_t, std::vector<RelocationDurabilityFence>>
      commit_fences;
  for (unsigned owner = 0; owner < worker_count_; ++owner) {
    auto local = co_await inspect_owner(owner, false);
    if (!local.ok()) co_return local.status();
    for (const TxCleanerBlock& block : *local)
      for (const auto& [txid, record_end] : block.commit_decisions_) {
        committed->insert(txid);
        if (record_end != 0)
          commit_fences[txid].push_back(RelocationDurabilityFence{
              .block_id_ = block.block_id_,
              .allocation_epoch_ = block.allocation_epoch_,
              .block_owner_ = static_cast<std::uint16_t>(owner),
              .committed_bytes_ = record_end,
          });
      }
    // Old blocks share few transactions with new ones. If the space runs out,
    // the blocks that are empty by then can be freed without the others.
    std::sort(local->begin(), local->end(),
              [](const TxCleanerBlock& a, const TxCleanerBlock& b) {
                return a.allocation_epoch_ < b.allocation_epoch_;
              });
    owner_states.push_back(std::move(*local));
  }
  auto eligible = [&settled_txids](const TxCleanerBlock& block) {
    if (!block.sealed_and_durable_ || block.active_transaction_) return false;
    return std::all_of(block.txids_.begin(), block.txids_.end(),
                       [&settled_txids](std::uint64_t txid) {
                         return settled_txids.contains(txid);
                       });
  };

  // Promote owners concurrently, but keep decision and source blocks until
  // every owner has finished its destination durability waits.
  // Each owner writes only its own element.
  std::vector<absl::Status> out_of_space(worker_count_);
  const absl::Status promoted = co_await ForEachCleanerOwner(
      worker_count_, !shutdown_drain, [&](unsigned owner) {
        return std::pair{
            owner,
            [this, owner, committed, shutdown_drain, &owner_states,
             &commit_fences, &eligible, &out_of_space]() -> Task<absl::Status> {
              for (const TxCleanerBlock& block : owner_states[owner]) {
                if (!eligible(block)) continue;
                for (std::uint64_t txid : block.txids_) {
                  if (!committed->contains(txid)) continue;
                  if (const auto found = commit_fences.find(txid);
                      found != commit_fences.end()) {
                    for (const RelocationDurabilityFence& decision :
                         found->second) {
                      const absl::Status durable =
                          co_await AwaitRelocationDurable(decision);
                      if (!durable.ok()) co_return durable;
                    }
                  }
                  // Recovered commit records were already validated on disk.
                }
                const absl::Status result = co_await PromoteTxBlockLocal(
                    *stores_[owner], block, committed, shutdown_drain);
                if (absl::IsFailedPrecondition(result)) {
                  tx_cleaner_dirty_.store(true, std::memory_order_release);
                  continue;
                }
                if (absl::IsResourceExhausted(result)) {
                  // This backlog has more live data than the reserve can hold.
                  // Only retiring the blocks promoted so far refills it, so
                  // do not give up the round before that.
                  tx_cleaner_dirty_.store(true, std::memory_order_release);
                  out_of_space[owner] = result;
                  co_return absl::OkStatus();
                }
                if (!result.ok()) co_return result;
              }
              co_return absl::OkStatus();
            }};
      });
  if (!promoted.ok()) co_return promoted;

  // Recheck after promotion and destination durability. A decision may be
  // discarded once every Tx block naming that transaction has no live tagged
  // winner, pin protecting a possible undo predecessor, or unpaid relocation
  // fence. The old source blocks may still be allocated: recovery discards
  // their tagged copies without a decision
  // and reads the durable ordinary replacements. This also breaks cycles
  // when two blocks each carry the other's commit record.
  absl::flat_hash_set<std::uint64_t> decisions_needed;
  absl::flat_hash_set<std::uint64_t> emptied;
  for (unsigned owner = 0; owner < worker_count_; ++owner) {
    auto current = co_await inspect_owner(owner, false);
    if (!current.ok()) co_return current.status();
    for (const TxCleanerBlock& block : *current)
      if (block.live_tagged_bytes_ != 0 || block.dependency_pins_ != 0 ||
          block.pending_relocation_)
        decisions_needed.insert(block.txids_.begin(), block.txids_.end());
      else
        emptied.insert(block.block_id_);
  }
  bool retired_any = false;
  const auto retire = [&](unsigned owner,
                          const TxCleanerBlock& block) -> Task<absl::Status> {
    absl::Status retired;
    if (owner == coordinator) {
      retired = co_await RetireTxBlockLocal(*stores_[owner], block);
    } else {
      retired = co_await bycorf::SubmitTaskTo(owner, [this, owner, block]() {
        return RetireTxBlockLocal(*stores_[owner], block);
      });
    }
    if (retired.ok()) retired_any = true;
    if (retired.ok() || absl::IsFailedPrecondition(retired)) {
      tx_cleaner_dirty_.store(true, std::memory_order_release);
      co_return absl::OkStatus();
    }
    co_return retired;
  };
  for (unsigned owner = 0; owner < worker_count_; ++owner) {
    for (const TxCleanerBlock& block : owner_states[owner]) {
      if (!eligible(block)) continue;
      bool has_decision_dependencies = false;
      for (const auto& [txid, record_end] : block.commit_decisions_) {
        (void)record_end;
        has_decision_dependencies |= decisions_needed.contains(txid);
      }
      if (has_decision_dependencies) continue;
      const absl::Status retired = co_await retire(owner, block);
      if (!retired.ok()) co_return retired;
    }
  }
  const auto exhausted =
      std::find_if(out_of_space.begin(), out_of_space.end(),
                   [](const absl::Status& status) { return !status.ok(); });
  // Blocks with live records, which may still be open, need commit records in
  // the empty ones. Without space for new writes, none of them may ever change.
  // The commit records are small, so move them. The shutdown drain has to leave
  // no transaction block at all.
  if (!retired_any && !shutdown_drain) {
    for (unsigned owner = 0; owner < worker_count_; ++owner) {
      for (const TxCleanerBlock& block : owner_states[owner]) {
        if (!eligible(block) || !emptied.contains(block.block_id_)) continue;
        const std::size_t device_index = DeviceIndexForBlock(block.block_id_);
        const bool space_is_short = co_await bycorf::SubmitTo(
            device_allocators_[device_index]->owner_, [this, device_index] {
              return FreeBlocks(device_index) <=
                     ReservedBlocks(device_index,
                                    AllocationPurpose::kForeground);
            });
        if (!space_is_short) continue;
        std::vector<std::uint64_t> needed;
        for (const auto& [txid, record_end] : block.commit_decisions_) {
          (void)record_end;
          if (decisions_needed.contains(txid)) needed.push_back(txid);
        }
        if (needed.empty()) continue;
        const absl::Status moved = co_await MoveTxCommits(owner, block, needed);
        if (absl::IsResourceExhausted(moved)) continue;
        if (!moved.ok()) co_return moved;
        const absl::Status retired = co_await retire(owner, block);
        if (!retired.ok()) co_return retired;
      }
    }
  }
  if (!retired_any && exhausted != out_of_space.end()) co_return *exhausted;
  co_return absl::OkStatus();
}

Task<absl::Status> StorageEngine::Impl::DrainTxCleanerForShutdown() {
  if (ActiveTxCommits() != 0) {
    co_return absl::FailedPreconditionError(
        "transaction commits are still active at shutdown");
  }

  // Every worker has completed its normal shutdown flush and reached the
  // checkpoint-ready barrier, so no online cleaner can still be running.
  // Keep the ownership check nonetheless: checkpoint publication is optional,
  // and an invariant violation must degrade to cold recovery instead of racing
  // two cleaner coordinators.
  bool expected = false;
  if (!tx_cleaner_running_.compare_exchange_strong(expected, true,
                                                   std::memory_order_acq_rel,
                                                   std::memory_order_acquire)) {
    co_return absl::FailedPreconditionError(
        "transaction cleaner is still running at shutdown");
  }
  struct RunningGuard {
    std::atomic<bool>* running_;
    ~RunningGuard() { running_->store(false, std::memory_order_release); }
  } guard{&tx_cleaner_running_};

  // Promotion and retirement can make another pass necessary (for example,
  // after relocation releases the last dependency pin). Bound only the number
  // of fixed-point passes, not their I/O duration: returning an error leaves
  // the durable transaction records intact for normal cold recovery.
  constexpr unsigned kMaxShutdownCleanerRounds = 8;
  tx_cleaner_unreadable_.store(false, std::memory_order_release);
  for (unsigned round = 0; round < kMaxShutdownCleanerRounds; ++round) {
    tx_cleaner_dirty_.store(false, std::memory_order_release);
    tx_cleaner_rounds_.fetch_add(1, std::memory_order_relaxed);
    absl::Status status = co_await RunTxCleaner(true);
    // One attempt for each block is enough: more rounds cannot help.
    if (status.ok() && tx_cleaner_unreadable_.load(std::memory_order_acquire))
      status = absl::FailedPreconditionError(
          "a transaction block cannot be read at shutdown");
    if (!status.ok()) {
      tx_cleaner_failures_.fetch_add(1, std::memory_order_relaxed);
      tx_cleaner_dirty_.store(true, std::memory_order_release);
      co_return status;
    }
    if (!tx_cleaner_dirty_.load(std::memory_order_acquire)) {
      for (unsigned owner = 0; owner < worker_count_; ++owner) {
        absl::StatusOr<TxCleanerLocalState> state;
        if (owner == bycorf::ThisWorker().id_) {
          state = co_await InspectTxBlocksLocal(*stores_[owner], false);
        } else {
          state = co_await bycorf::SubmitTaskTo(owner, [this, owner]() {
            return InspectTxBlocksLocal(*stores_[owner], false);
          });
        }
        if (!state.ok()) co_return state.status();
        if (!state->empty())
          co_return absl::FailedPreconditionError(
              "transaction blocks remain at shutdown checkpoint");
      }
      co_return absl::OkStatus();
    }
  }

  co_return absl::FailedPreconditionError(
      "transaction blocks did not quiesce during shutdown");
}

}  // namespace lavik::storage
