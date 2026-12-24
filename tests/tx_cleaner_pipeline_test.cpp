/*
 * Copyright (C) 2026 EloqData Inc.
 * SPDX-License-Identifier: Apache-2.0
 */

#include <sys/eventfd.h>
#include <unistd.h>

#include <array>
#include <chrono>
#include <cstdint>
#include <deque>
#include <functional>
#include <limits>
#include <memory>
#include <span>
#include <thread>
#include <utility>
#include <vector>

#include "../src/storage/engine/impl.h"
#include "absl/cleanup/cleanup.h"
#include "gtest/gtest.h"
#include "lavik/latency_diagnostics.h"
#include "lavik/metrics.h"

namespace lavik::storage {

#if LAVIK_FAULTS_ENABLED

// These tests substitute either a physical cleaner round or its promotion
// scan. Real workers exercise scheduling and the promotion state machine,
// including dependency invalidation and destination durability waits. Physical
// retirement and persistence also have multikey and low-capacity E2E coverage.
class TxCleanerPipelineTestPeer : public testing::Test {
 protected:
  static constexpr unsigned kWorkers = 2;
  static constexpr std::uint64_t kPayloadBytes =
      kStorageBlockBytes - kBlockHeaderBytes;

  void SetUp() override {
    saved_context_ = std::move(bycorf::MutableThisWorker());
    auto& engine = *storage_.impl_;
    engine.worker_count_ = kWorkers;
    engine.tx_commit_counters_ = decltype(engine.tx_commit_counters_)(kWorkers);
    for (unsigned owner = 0; owner < kWorkers; ++owner) {
      wake_fds_[owner] = eventfd(0, EFD_CLOEXEC | EFD_NONBLOCK);
      ASSERT_GE(wake_fds_[owner], 0);
      cross_core_.mailbox(owner).wake_fd_ = wake_fds_[owner];
      workers_[owner].BindCrossCore(owner, &cross_core_);
      On(owner);
      const auto initialized = workers_[owner].Init({.recv_buffer_count_ = 0});
      ASSERT_TRUE(initialized.ok()) << initialized;
      initialized_[owner] = true;
      auto store = std::make_unique<StorageEngine::Impl::WorkerStore>();
      store->engine_ = &engine;
      store->worker_ = &workers_[owner];
      store->remote_reads_ready_.store(true);
      engine.stores_.push_back(std::move(store));
    }
    On(0);
    engine.tx_cleaner_round_for_test_ = [this]() -> Task<absl::Status> {
      ++rounds_;
      round_owner_ = bycorf::ThisWorker().id_;
      if (pause_round_) co_await round_continue_.Wait();
      co_return round_ ? round_() : absl::OkStatus();
    };
    engine.tx_cleaner_retry_delay_for_test_ = [this](std::uint64_t delay_ms) {
      retry_delays_.push_back(delay_ms);
    };
  }

  void TearDown() override {
    if (storage_.impl_ && storage_.impl_->stores_.size() == kWorkers) {
      On(0);
      storage_.ConfigureTxCleanerCooldown(0).IgnoreError();
      receipts_.clear();
      // A failed assertion must not leave the real runner borrowing a test's
      // stack lambda, nor destroy an allocator still registered for a wake.
      round_ = {};
      ResumeRound();
      // Leave the round hook alive until a queued or timer-suspended driver
      // exits, including after an assertion fails midway through the test.
      EXPECT_TRUE(
          PumpUntil([&] { return DriverIdle() && CapacityTasksDone(); }));
      for (auto& task : capacity_tasks_) task.reset();
      queued_capacity_.reset();
      capacity_probe_.reset();
      storage_.impl_->tx_cleaner_round_for_test_ = {};
      storage_.impl_->tx_cleaner_retry_delay_for_test_ = {};
      for (unsigned round = 0; round < 2; ++round) Pump();
    }
    for (unsigned owner = 0; owner < kWorkers; ++owner) {
      if (!initialized_[owner]) continue;
      On(owner);
      workers_[owner].Shutdown();
    }
    storage_.impl_.reset();
    for (const int fd : wake_fds_)
      if (fd >= 0) close(fd);
    bycorf::MutableThisWorker() = std::move(saved_context_);
  }

  void On(unsigned owner) {
    bycorf::SetThisWorker(owner, &cross_core_, &workers_[owner]);
  }

  StorageEngine::Impl::WorkerStore& Store(unsigned owner) {
    return *storage_.impl_->stores_[owner];
  }

  void AddLiveBacklog(std::uint64_t bytes = 3 * kPayloadBytes) {
    On(1);
    auto& receipt = receipts_.emplace_back();
    storage_.InitializeTxWrites(receipts_.size(), std::span(&receipt, 1));
    auto& block = Store(1).tx_blocks_[1];
    block.allocation_epoch_ = 1;
    block.counted_backlog_ = true;
    block.backlog_bytes_ = bytes;
    block.txids_.Record(receipt.txid_, receipt.transaction_lease_);
    Store(1).tx_backlog_bytes_.store(bytes);
  }

  absl::Status PrepareWrite(unsigned owner = 0) {
    On(owner);
    return storage_.impl_->BeforeGroupedTransaction(Store(owner));
  }

  void RequestCleaning(unsigned owner = 0) {
    On(owner);
    storage_.impl_->RequestTxCleaner(true);
  }

  void CompleteBacklog() { Store(1).tx_backlog_bytes_.store(0); }

  void RecordRoundRetirement() {
    storage_.impl_->tx_cleaner_retired_blocks_.fetch_add(1);
  }

  void BeginShutdown() {
    storage_.impl_->shutdown_flush_requested_.store(true);
    // The fixture has no PeriodicFlush; deliver its shutdown recheck here.
    storage_.impl_->NotifyTxCleanerCapacityWaiters();
  }

  bool DriverIdle() const {
    return !storage_.impl_->tx_cleaner_scheduled_.load() &&
           !storage_.impl_->tx_cleaner_running_.load();
  }

  void PrepareFullDevice() {
    auto& engine = *storage_.impl_;
    engine.devices_.push_back(
        StorageDevice{.capacity_blocks_ = 16, .data_block_count_ = 15});
    engine.ConfigureDefragReserves(kWorkers);
    auto allocator = std::make_unique<DeviceAllocator>();
    allocator->owner_ = 0;
    allocator->next_pristine_ = 16;
    // All remaining blocks belong to the existing maintenance reserve. No
    // bitmap I/O is needed: there are no pristine or cold blocks to activate.
    for (std::uint64_t id = 1; id <= 8; ++id)
      allocator->ready_blocks_.push_back(id);
    engine.device_allocators_.push_back(std::move(allocator));
    // The fixture has no block map to compact, and these tests are about the
    // space that the cleaner frees.
    engine.defrag_config_.paused_.store(true);
    for (unsigned owner = 0; owner < kWorkers; ++owner) {
      Store(owner).home_devices_.push_back(0);
      Store(owner).home_device_allocations_.push_back(0);
    }
  }

  void ResumeRound(bool pause_successor = false) {
    On(round_owner_);
    pause_round_ = pause_successor;
    round_continue_.NotifyAll(workers_[round_owner_]);
  }

  template <typename T>
  void StartTask(Task<T>& task, unsigned owner) {
    On(owner);
    std::move(task)
        .operator co_await()
        .await_suspend(std::noop_coroutine())
        .resume();
  }

  // Deletions may use most of the reserve. Leave only what they may not use.
  void DrainReserve() {
    storage_.impl_->device_allocators_[0]->ready_blocks_.resize(2);
  }

  Task<absl::StatusOr<ReservedBlock>> Allocate(
      unsigned owner, bool unlock_writer,
      AllocationPurpose purpose = AllocationPurpose::kForeground) {
    auto& store = Store(owner);
    // Match a real rollover: retain the stream gate, but allow maintenance
    // to take store state while AcquireWriteBlock waits for capacity.
    const bool may_wait = co_await storage_.impl_->LockAllocationGate(
        store, store.active_block_allocation_mutex_, purpose);
    UnlockGuard gate(&store.active_block_allocation_mutex_, store.worker_);
    co_await store.store_state_mutex_.Lock();
    UnlockGuard unlock(&store.store_state_mutex_, store.worker_);
    auto result = co_await storage_.impl_->AcquireWriteBlock(
        store, purpose, unlock_writer, may_wait);
    // Probe without enqueuing a second lock waiter. If restoration regresses,
    // take the missing lock so the guard can still clean up safely.
    auto probe = store.store_state_mutex_.Lock();
    capacity_lock_restored_[owner] = !probe.await_ready();
    co_return result;
  }

  void StartCapacity(
      unsigned owner, bool unlock_writer = true,
      AllocationPurpose purpose = AllocationPurpose::kForeground) {
    capacity_tasks_[owner].emplace(Allocate(owner, unlock_writer, purpose));
    StartTask(*capacity_tasks_[owner], owner);
  }

  // A second writer of the worker. It waits for the gate of the first one.
  void StartQueuedCapacity(unsigned owner, AllocationPurpose purpose =
                                               AllocationPurpose::kForeground) {
    queued_capacity_.emplace(Allocate(owner, true, purpose));
    StartTask(*queued_capacity_, owner);
  }

  bool QueuedCapacityDone() const {
    return queued_capacity_ && queued_capacity_->done();
  }

  absl::StatusOr<ReservedBlock> QueuedCapacityResult() {
    return std::move(*queued_capacity_).TakeResult();
  }

  bool CapacityDone(unsigned owner) const {
    return capacity_tasks_[owner] && capacity_tasks_[owner]->done();
  }

  bool CapacityTasksDone() const {
    for (const auto& task : capacity_tasks_)
      if (task && !task->done()) return false;
    if (queued_capacity_ && !queued_capacity_->done()) return false;
    return !capacity_probe_ || capacity_probe_->done();
  }

  absl::StatusOr<ReservedBlock> CapacityResult(unsigned owner) {
    return std::move(*capacity_tasks_[owner]).TakeResult();
  }

  bool StoreLockAvailable(unsigned owner) {
    On(owner);
    auto lock = Store(owner).store_state_mutex_.Lock();
    if (!lock.await_ready()) return false;
    Store(owner).store_state_mutex_.Unlock(workers_[owner]);
    return true;
  }

  unsigned CapacityWaiters(unsigned owner) {
    return Store(owner).tx_cleaner_capacity_waiters_.load();
  }

  bool CleanerRoundRunning() const {
    return storage_.impl_->tx_cleaner_running_.load();
  }

  std::uint64_t CompletedCleanerRounds() const {
    return storage_.impl_->tx_cleaner_completed_rounds_.load();
  }

  std::uint64_t ReclaimGeneration() const {
    return storage_.impl_->space_reclaim_generation_.load();
  }

  // Stands for a refill of the free blocks whose writes have not finished.
  void StartRefill() {
    On(0);
    auto lock = storage_.impl_->device_allocators_[0]->mutex_.Lock();
    ASSERT_TRUE(lock.await_ready());
  }

  void FinishRefill() {
    On(0);
    storage_.impl_->device_allocators_[0]->mutex_.Unlock(workers_[0]);
  }

  void StartCapacityProbe(unsigned owner, std::uint64_t completed,
                          std::uint64_t space) {
    capacity_probe_.emplace(storage_.impl_->AwaitRunningTxCleanerForCapacity(
        Store(owner), completed, space));
    StartTask(*capacity_probe_, owner);
  }

  // A block came back, but another writer has taken it.
  void ReportReclaimedSpace() {
    On(0);
    storage_.impl_->space_reclaim_generation_.fetch_add(1);
    storage_.impl_->NotifyTxCleanerCapacityWaiters();
  }

  void ReleaseCapacityBlock() {
    On(0);
    // Supply one durably reclaimed block on its allocator owner. The real
    // allocator, admission limits and capacity-wait protocol remain intact.
    storage_.impl_->device_allocators_[0]->ready_blocks_.push_back(9);
    storage_.impl_->space_reclaim_generation_.fetch_add(1);
    storage_.impl_->NotifyTxCleanerCapacityWaiters();
  }

  void MarkUnreadableBlock() {
    storage_.impl_->tx_cleaner_unreadable_.store(true);
  }

  void WantCleanerRound() { storage_.impl_->tx_cleaner_wanted_.store(true); }

  void ChangeTxBlocks() { storage_.impl_->tx_cleaner_dirty_.store(true); }

  void CountRetiredBlock() {
    storage_.impl_->tx_cleaner_retired_blocks_.fetch_add(1);
  }

  void PreparePromotion() {
    On(0);
    auto& engine = *storage_.impl_;
    engine.devices_.push_back(StorageDevice{.capacity_blocks_ = 3});
    engine.block_state_lookup_.push_back({promotion_blocks_.data(), 1, 3});
    ResetPromotionSource(7);
    engine.tx_promotion_scan_for_test_ = [this] { return ScanPromotion(); };
  }

  // Queues one block with 1024 bytes of records, by default mostly garbage.
  void QueueDefrag(std::uint32_t live_bytes = 64,
                   std::uint64_t max_live_permille = 500) {
    PreparePromotion();
    InitWorkerMetrics(kWorkers);
    auto& engine = *storage_.impl_;
    engine.device_allocators_.push_back(std::make_unique<DeviceAllocator>());
    engine.defrag_ready_by_device_ = std::make_unique<
        decltype(engine.defrag_ready_by_device_)::element_type[]>(1);
    engine.defrag_scan_for_test_ = [this] { return ScanPromotion(); };
    Store(0).tx_blocks_.clear();
    promotion_blocks_[0].kind_ = BlockKind::kRecords;
    promotion_blocks_[0].live_bytes_ = live_bytes;
    engine.MaybeQueueDefrag(Store(0), 1, max_live_permille);
  }

  bool WritersIgnoreDefrag() {
    return storage_.impl_->device_allocators_[0]->DefragStarved();
  }

  bool DefragIdle() {
    const auto& store = Store(0);
    return store.defrag_queue_.empty() && !store.defrag_running_ &&
           !store.defrag_waiting_ && storage_.impl_->active_defrags_ == 0;
  }

  void ResetPromotionSource(std::uint64_t epoch, std::uint64_t block_id = 1) {
    On(0);
    auto& source = promotion_blocks_[block_id - 1];
    source.Reset(0, epoch);
    source.allocated_ = true;
    source.kind_ = BlockKind::kTransaction;
    source.committed_bytes_ = kBlockHeaderBytes + 1024;
    source.live_bytes_ = 1024;
    Store(0).tx_blocks_.erase(block_id);
    auto& runtime = Store(0).tx_blocks_[block_id];
    runtime.allocation_epoch_ = epoch;
    runtime.live_tagged_bytes_ = 1024;
    runtime.counted_backlog_ = true;
    runtime.backlog_bytes_ = 1024;
  }

  Task<absl::Status> ScanPromotion() {
    ++promotion_scans_;
    if (pause_promotion_scan_) co_await promotion_continue_.Wait();
    co_return promotion_scan_result_;
  }

  absl::Status RemotePublicationError(absl::Status status) {
    On(1);
    Store(1).write_failed_ = true;
    auto failure =
        StorageEngine::Impl::RelocationWriteError(Store(1), std::move(status));
    On(0);
    return failure;
  }

  void ResumePromotionScan() {
    On(0);
    pause_promotion_scan_ = false;
    promotion_continue_.NotifyAll(workers_[0]);
  }

  // Two sealed blocks whose records can only move into maintenance space. The
  // first promoted block fits; the space is gone for every later one.
  void PreparePromotionWithSpaceForOne() {
    PreparePromotion();
    auto& engine = *storage_.impl_;
    auto allocator = std::make_unique<DeviceAllocator>();
    allocator->owner_ = 0;
    // The bits are already clear, so retirement needs no metadata write.
    allocator->scan_bitmap_.resize(1);
    allocator->read_failed_ = std::vector<std::atomic<bool>>(3);
    allocator->next_pristine_ = 3;
    engine.device_allocators_.push_back(std::move(allocator));
    promotion_blocks_[1].Reset(0, 7);
    promotion_blocks_[1].allocated_ = true;
    promotion_blocks_[1].kind_ = BlockKind::kTransaction;
    promotion_blocks_[1].committed_bytes_ = kBlockHeaderBytes + 1024;
    promotion_blocks_[1].live_bytes_ = 1024;
    auto second = Store(0).tx_blocks_[1];
    Store(0).tx_blocks_[2] = std::move(second);
    Store(0).tx_backlog_bytes_.store(2048);
    engine.tx_promotion_scan_for_test_ = [this]() -> Task<absl::Status> {
      if (++promotion_scans_ != 1)
        co_return absl::ResourceExhaustedError("promotion fixture is full");
      const std::uint64_t id = promotion_blocks_[0].defragging_ ? 1 : 2;
      storage_.impl_->DropTaggedRecordLocal(Store(0), id, 7, 1024);
      co_return absl::OkStatus();
    };
  }

  // The scan of the first block fails; the records of the second one move.
  void FailScanOfFirstBlock(absl::Status error) {
    storage_.impl_->tx_promotion_scan_for_test_ =
        [this, error = std::move(error)]() -> Task<absl::Status> {
      ++promotion_scans_;
      if (promotion_blocks_[0].defragging_) co_return error;
      storage_.impl_->DropTaggedRecordLocal(Store(0), 2, 7, 1024);
      co_return absl::OkStatus();
    };
  }

  std::size_t ReclaimedBlocks() const {
    return storage_.impl_->device_allocators_[0]->cold_free_.size();
  }

  void NoteReadError(std::uint64_t block_id, const absl::Status& status) {
    storage_.impl_->NoteReadError(block_id, status);
  }

  absl::Status ReturnBlock(std::uint64_t block_id) {
    auto task = storage_.impl_->ReturnUnarchivedBlocks({block_id});
    StartTask(task, 0);
    if (!PumpUntil([&] { return task.done(); }))
      return absl::DeadlineExceededError("block was not returned");
    return std::move(task).TakeResult();
  }

  absl::Status RefillFreeBlocks() {
    auto task = storage_.impl_->RefillReadyBlocksLocal(
        0, *storage_.impl_->device_allocators_[0]);
    StartTask(task, 0);
    if (!PumpUntil([&] { return task.done(); }))
      return absl::DeadlineExceededError("free blocks were not refilled");
    return std::move(task).TakeResult();
  }

  bool AnotherRoundRequested() const {
    return storage_.impl_->tx_cleaner_dirty_.load();
  }

  absl::Status CleanerRound() {
    auto task = storage_.impl_->RunTxCleaner();
    StartTask(task, 0);
    if (!PumpUntil([&] { return task.done(); }))
      return absl::DeadlineExceededError("cleaner round did not finish");
    return std::move(task).TakeResult();
  }

  // Whether a round seals an open block that is full up to the room for commit
  // records.
  bool RoundSealsNearlyFullBlock() {
    auto& store = Store(0);
    store.active_tx_block_ = ActiveBlock{
        .block_id_ = 1,
        .allocation_epoch_ = 7,
        .committed_bytes_ =
            kStorageBlockBytes - StorageEngine::Impl::kTxCommitRoomBytes,
        .kind_ = BlockKind::kTransaction,
    };
    auto task = storage_.impl_->InspectTxBlocksLocal(store, true);
    StartTask(task, 0);
    EXPECT_TRUE(PumpUntil([&] { return task.done(); }));
    const bool sealed = !store.active_tx_block_;
    store.active_tx_block_.reset();
    return sealed;
  }

  Task<absl::Status> Promotion(std::uint64_t epoch = 7,
                               bool shutdown_drain = false) {
    // Keep the inspected snapshot alive across the real promotion's waits.
    const TxCleanerBlock inspected{
        .block_id_ = 1,
        .allocation_epoch_ = epoch,
        .live_tagged_bytes_ = 1024,
        .sealed_and_durable_ = true,
    };
    co_return co_await storage_.impl_->PromoteTxBlockLocal(
        Store(0), inspected,
        std::make_shared<const absl::flat_hash_set<std::uint64_t>>(),
        shutdown_drain);
  }

  absl::Status PromoteAtShutdown() {
    auto task = Promotion(7, true);
    StartPromotion(task);
    return FinishPromotion(task);
  }

  absl::Status DrainAtShutdown() {
    auto drain = storage_.impl_->DrainTxCleanerForShutdown();
    StartTask(drain, 0);
    if (!PumpUntil([&] { return drain.done(); }))
      return absl::DeadlineExceededError("shutdown drain did not finish");
    return std::move(drain).TakeResult();
  }

  void StartPromotion(Task<absl::Status>& task) {
    On(0);
    std::move(task)
        .operator co_await()
        .await_suspend(std::noop_coroutine())
        .resume();
  }

  absl::Status FinishPromotion(Task<absl::Status>& task) {
    if (!PumpUntil([&] { return task.done(); }))
      return absl::DeadlineExceededError("promotion fixture did not finish");
    return std::move(task).TakeResult();
  }

  absl::Status Promote(std::uint64_t epoch = 7) {
    auto task = Promotion(epoch);
    StartPromotion(task);
    return FinishPromotion(task);
  }

  // Runs the production round; only the scan of each source is substituted.
  absl::Status CleanWithRealRound() {
    storage_.impl_->tx_cleaner_round_for_test_ = {};
    auto round = storage_.impl_->MaybeRunTxCleaner(true);
    StartTask(round, 0);
    if (!PumpUntil([&] { return round.done(); }))
      return absl::DeadlineExceededError("cleaner round did not finish");
    return std::move(round).TakeResult();
  }

  void StartRealRunner() {
    storage_.impl_->tx_cleaner_round_for_test_ = {};
    Store(0).tx_backlog_bytes_.store(1024);
    RequestCleaning();
  }

  std::size_t TxBlocks() { return Store(0).tx_blocks_.size(); }

  bool PinPromotionDependency() {
    On(0);
    const RecordLocation source(
        1, 1, promotion_blocks_[0].allocation_epoch_, 0, 128,
        RecordLocation::PackedMetadata::Encode(
            kBlockHeaderBytes, 128, 0, false, false, false, false, true,
            RecordKind::kValue, ValueType::kString));
    return storage_.impl_->PinTxDependencyLocal(Store(0), source);
  }

  void UnpinPromotionDependency() {
    On(0);
    storage_.impl_->UnpinTxDependencyLocal(
        Store(0), 1, promotion_blocks_[0].allocation_epoch_);
  }

  void RetirePromotionRecord() {
    On(0);
    storage_.impl_->DropTaggedRecordLocal(
        Store(0), 1, promotion_blocks_[0].allocation_epoch_, 128);
  }

  void RewindPromotionIndex() {
    // Rollback can restore a source record from another key owner.
    On(1);
    storage_.impl_->InvalidateTxPromotionAfterRewind();
  }

  void OwePromotionFence() {
    On(0);
    auto& destination = promotion_blocks_[1];
    destination.Reset(0, 11);
    destination.allocated_ = true;
    destination.in_memory_ = true;
    // Model an already-running flush so the real fence waits for its notify
    // without dispatching fixture buffers to a nonexistent device.
    destination.flush_in_progress_ = true;
    destination.staging_slot_ = 1;
    Store(0).staging_slots_.resize(2);
    Store(0).staging_slots_[1].durable_bytes_ = kBlockHeaderBytes;
    Store(0).pending_relocation_fences_[1] = {
        {.block_id_ = 2,
         .allocation_epoch_ = 11,
         .block_owner_ = 0,
         .committed_bytes_ = kBlockHeaderBytes + 4096}};
  }

  bool HasPromotionFence() {
    On(0);
    return Store(0).pending_relocation_fences_.contains(1);
  }

  void CompletePromotionFence() {
    On(0);
    Store(0).staging_slots_[1].durable_bytes_ = kBlockHeaderBytes + 4096;
    promotion_blocks_[1].flush_in_progress_ = false;
    Store(0).durability_progress_.NotifyAll(workers_[0]);
  }

  void FailPromotionFence(bool failed) {
    On(0);
    Store(0).write_failed_ = failed;
    Store(0).durability_progress_.NotifyAll(workers_[0]);
  }

  void Pump() {
    for (unsigned owner = 0; owner < kWorkers; ++owner) {
      On(owner);
      workers_[owner].RunOnce(false);
    }
  }

  StorageDiagnosticsSnapshot Diagnostics() {
    auto task = storage_.CollectDiagnostics();
    StartTask(task, 0);
    if (!PumpUntil([&] { return task.done(); })) {
      ADD_FAILURE() << "diagnostic snapshot did not finish";
      return {};
    }
    return std::move(task).TakeResult();
  }

  Task<std::uint64_t> LocalDiagnosticScan() {
    return storage_.impl_->CollectLocalDirtyStagingBytes();
  }

  void SealDiagnosticBlock() {
    On(0);
    storage_.impl_->NoteTxBlockSealedLocal(Store(0), 1);
  }

  void SetPendingCounts(unsigned flushes, std::uint64_t commits) {
    storage_.impl_->active_flushes_.store(flushes);
    storage_.impl_->tx_commit_counters_[0].active_.store(commits / 2);
    storage_.impl_->tx_commit_counters_[1].active_.store(commits - commits / 2);
  }

  bool EnqueueDiagnosticCommit(std::uint64_t txid,
                               std::vector<TxShardWrites> writes = {},
                               unsigned worker = 0) {
    On(worker);
    return storage_.impl_->EnqueueTxCommit(txid, std::move(writes));
  }

  template <typename Predicate>
  bool PumpUntil(Predicate ready) {
    // A deadlock watchdog, not a latency or throughput assertion. The normal
    // cooldown is 60 s; autonomous retries must complete without that timer.
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (!ready() && std::chrono::steady_clock::now() < deadline) Pump();
    return ready();
  }

  bycorf::CurrentWorker saved_context_;
  bycorf::CrossCore cross_core_{kWorkers};
  std::array<bycorf::Worker, kWorkers> workers_;
  std::array<int, kWorkers> wake_fds_{-1, -1};
  std::array<bool, kWorkers> initialized_{};
  std::array<BlockState, 2> promotion_blocks_;
  StorageEngine storage_{StorageEngineOptions{}};
  std::deque<TxShardWrites> receipts_;
  std::function<absl::Status()> round_;
  std::vector<std::uint64_t> retry_delays_;
  unsigned rounds_ = 0;
  unsigned round_owner_ = 0;
  bool pause_round_ = false;
  AsyncNotification round_continue_;
  std::array<std::optional<Task<absl::StatusOr<ReservedBlock>>>, kWorkers>
      capacity_tasks_;
  std::optional<Task<absl::StatusOr<ReservedBlock>>> queued_capacity_;
  std::optional<Task<bool>> capacity_probe_;
  std::array<bool, kWorkers> capacity_lock_restored_{};
  unsigned promotion_scans_ = 0;
  bool pause_promotion_scan_ = false;
  absl::Status promotion_scan_result_;
  AsyncNotification promotion_continue_;
};

TEST_F(TxCleanerPipelineTestPeer, DiagnosticsExcludeActiveBlocksAndSumOwners) {
  ASSERT_TRUE(storage_.ConfigureTxCleanerCooldown(0).ok());
  PreparePromotion();
  auto& runtime = Store(0).tx_blocks_.at(1);
  runtime.counted_backlog_ = false;
  runtime.backlog_bytes_ = 0;
  // A live active Tx block has records and metadata but is not backlog yet.
  EXPECT_EQ(Diagnostics().tx_cleaner_.tx_backlog_bytes_total_, 0);
  On(0);
  SealDiagnosticBlock();
  SealDiagnosticBlock();  // Sealing is idempotent.
  On(1);
  Store(1).tx_backlog_bytes_.store(2048);
  auto snapshot = Diagnostics();
  EXPECT_EQ(snapshot.tx_cleaner_.tx_backlog_bytes_total_, 3072);
  EXPECT_EQ(snapshot.tx_cleaner_.tx_backlog_bytes_max_, 2048);
  On(1);
  Store(1).tx_backlog_bytes_.store(0);
  snapshot = Diagnostics();
  EXPECT_EQ(snapshot.tx_cleaner_.tx_backlog_bytes_total_, 1024);
  EXPECT_EQ(snapshot.tx_cleaner_.tx_backlog_bytes_max_, 1024);
}

TEST_F(TxCleanerPipelineTestPeer, DiagnosticsKeepConservativePendingSamples) {
  for (unsigned owner = 0; owner < kWorkers; ++owner) {
    On(owner);
    auto& slots = Store(owner).staging_slots_;
    slots.resize(3);
    slots[1].write_buffer_id_ = 1;
    slots[1].committed_bytes_ = kBlockHeaderBytes + 100 * (owner + 1);
    // A released buffer's stale descriptor must not contribute dirty bytes.
    slots[2].committed_bytes_ = kBlockHeaderBytes + 9000;
  }
  SetPendingCounts(2, 7);
  auto task = storage_.CollectDiagnostics();
  StartTask(task, 0);
  ASSERT_FALSE(task.done());  // Paused at the remote worker snapshot.
  SetPendingCounts(0, 0);
  ASSERT_TRUE(PumpUntil([&] { return task.done(); }));
  auto snapshot = std::move(task).TakeResult();
  EXPECT_EQ(snapshot.durability_.dirty_staging_bytes_, 300);
  EXPECT_EQ(snapshot.durability_.flushes_pending_, 2);
  EXPECT_EQ(snapshot.durability_.tx_commits_pending_, 7);
  EXPECT_TRUE(snapshot.durability_.pending());

  task = storage_.CollectDiagnostics();
  StartTask(task, 0);
  SetPendingCounts(0, 3);
  ASSERT_TRUE(PumpUntil([&] { return task.done(); }));
  EXPECT_EQ(std::move(task).TakeResult().durability_.tx_commits_pending_, 3);
  SetPendingCounts(0, 0);
  for (unsigned owner = 0; owner < kWorkers; ++owner) {
    On(owner);
    auto& slot = Store(owner).staging_slots_[1];
    slot.durable_bytes_ = slot.committed_bytes_;
  }
  EXPECT_FALSE(Diagnostics().durability_.pending());
}

TEST_F(TxCleanerPipelineTestPeer, DiagnosticsReportNestedExpirationPauses) {
  for (unsigned depth = 1; depth <= 2; ++depth) {
    auto pause = storage_.QuiesceExpiration();
    StartTask(pause, 0);
    ASSERT_TRUE(PumpUntil([&] { return pause.done(); }));
    ASSERT_TRUE(std::move(pause).TakeResult().ok());
    EXPECT_EQ(Diagnostics().expiration_pause_count_, depth);
  }
  storage_.ResumeExpiration();
  EXPECT_EQ(Diagnostics().expiration_pause_count_, 1);
  storage_.ResumeExpiration();
  EXPECT_EQ(Diagnostics().expiration_pause_count_, 0);
}

TEST_F(TxCleanerPipelineTestPeer,
       ConcurrentMetricsKeepOwnerSnapshotsAndPending) {
  for (unsigned owner = 0; owner < kWorkers; ++owner) {
    On(owner);
    auto& store = Store(owner);
    // Model a large historical staging high-water mark after buffers drain.
    store.staging_slots_.resize(4096);
    for (auto& slot : store.staging_slots_) {
      slot.committed_bytes_ = kBlockHeaderBytes + 9000;
    }
    auto& dirty = store.staging_slots_[1];
    dirty.write_buffer_id_ = 1;
    dirty.committed_bytes_ = kBlockHeaderBytes + 100 * (owner + 1);
    store.replication_log_.next_lsn_ = 20 + owner;
    store.replication_log_.coverage_revocations_ = 3 + owner;
  }
  SetPendingCounts(2, 7);
  auto metrics = storage_.CollectMetrics();
  StartTask(metrics, 0);
  auto diagnostics = storage_.CollectDiagnostics();
  StartTask(diagnostics, 0);
  ASSERT_FALSE(metrics.done());
  ASSERT_FALSE(diagnostics.done());
  // Both collectors must retain their initial pending sample even if the
  // final commit/flush finishes while their remote snapshots are queued.
  SetPendingCounts(0, 0);
  ASSERT_TRUE(PumpUntil([&] { return metrics.done() && diagnostics.done(); }));
  const auto full = std::move(metrics).TakeResult();
  const auto info = std::move(diagnostics).TakeResult();
  EXPECT_EQ(full.diagnostics_.durability_.dirty_staging_bytes_, 300);
  EXPECT_EQ(full.diagnostics_.durability_.dirty_staging_bytes_,
            info.durability_.dirty_staging_bytes_);
  EXPECT_EQ(full.diagnostics_.durability_.flushes_pending_, 2);
  EXPECT_EQ(full.diagnostics_.durability_.tx_commits_pending_, 7);
  ASSERT_EQ(full.replication_logs_.size(), kWorkers);
  ASSERT_EQ(full.read_flights_.size(), kWorkers);
  for (unsigned owner = 0; owner < kWorkers; ++owner) {
    EXPECT_EQ(full.read_flights_[owner].worker_id_, owner);
    EXPECT_EQ(full.read_flights_[owner].stats_.leaders, 0);
    EXPECT_EQ(full.read_flights_[owner].pending_, 0);
    EXPECT_EQ(full.read_flights_[owner].waiters_pending_, 0);
    EXPECT_EQ(full.read_flights_[owner].eligible_attempts_, 0);
    EXPECT_EQ(full.read_flights_[owner].metadata_bypass_, 0);
    EXPECT_EQ(full.read_flights_[owner].shared_bytes_, 0);
    EXPECT_EQ(full.read_flights_[owner].shared_peak_bytes_, 0);
  }
  for (unsigned owner = 0; owner < kWorkers; ++owner) {
    EXPECT_EQ(full.replication_logs_[owner].worker_id_, owner);
    EXPECT_EQ(full.replication_logs_[owner].tail_lsn_, 19 + owner);
    EXPECT_EQ(full.replication_logs_[owner].coverage_revocations_, 3 + owner);
  }

  metrics = storage_.CollectMetrics();
  StartTask(metrics, 0);
  SetPendingCounts(1, 3);
  ASSERT_TRUE(PumpUntil([&] { return metrics.done(); }));
  const auto subsequent = std::move(metrics).TakeResult();
  EXPECT_EQ(subsequent.diagnostics_.durability_.flushes_pending_, 1);
  EXPECT_EQ(subsequent.diagnostics_.durability_.tx_commits_pending_, 3);
  SetPendingCounts(0, 0);
}

TEST_F(TxCleanerPipelineTestPeer,
       ConcurrentReadFlightSnapshotsDoNotShareTotals) {
  ASSERT_TRUE(InitMemoryLimit(1024 * kMiB, kWorkers).ok());
  struct Waiter : ReadFlightWaiter {
    void ReceiveRead(bycorf::Worker&, ReadResultBuffer&&, int,
                     unsigned) override {}
  };
  std::array<std::array<Waiter, 3>, kWorkers> waiters;
  std::array<bycorf::IoCompletion*, kWorkers> completions{};
  std::array<std::uint64_t, kWorkers> shared_bytes{}, peak_bytes{};
  // Complete on the correct owner even when an assertion aborts the test.
  // Callbacks discard results, so no shared handle survives this cleanup.
  absl::Cleanup finish_reads = [&] {
    for (unsigned owner = 0; owner < kWorkers; ++owner) {
      On(owner);
      if (completions[owner])
        completions[owner]->Complete(workers_[owner], 4096, 0);
    }
  };
  constexpr std::array fields{
      &ReadFlightStats::leaders,       &ReadFlightStats::joins,
      &ReadFlightStats::cancellations, &ReadFlightStats::rejected,
      &ReadFlightStats::table_full,    &ReadFlightStats::waiter_full,
      &ReadFlightStats::shared_budget};
  for (unsigned owner = 0; owner < kWorkers; ++owner) {
    On(owner);
    auto& store = Store(owner);
    RegisteredBufferPoolOptions options;
    options.storage_write_buffer_count_ = 2;
    options.registered_bytes_ = 32 * kMiB;
    ASSERT_TRUE(store.buffers_.Init(workers_[owner], options).ok());
    store.read_flights_ = ReadFlightRegistry::TryCreate(
        workers_[owner], store.buffers_, nullptr,
        [](void*, std::uint64_t, unsigned, int, bool) noexcept {}, 1);
    ASSERT_NE(store.read_flights_, nullptr);
    auto lease = store.buffers_.TryAcquireReadBuffer(4096);
    ASSERT_TRUE(lease.ok());
    bool pin = true;
    completions[owner] =
        store.read_flights_->Start({}, 42, *lease, pin, waiters[owner][0]).tag;
    ASSERT_NE(completions[owner], nullptr);
    for (unsigned i = 1; i < owner + 2; ++i)
      ASSERT_TRUE(store.read_flights_->TryJoin({}, 42, waiters[owner][i]));
    shared_bytes[owner] = store.buffers_.shared_read_bytes();
    {
      auto temporary = store.buffers_.TryReserveSharedRead(4096 * (owner + 1));
      ASSERT_TRUE(temporary.valid());
    }
    peak_bytes[owner] = store.buffers_.shared_read_peak_bytes();
    ASSERT_GT(peak_bytes[owner], shared_bytes[owner]);
    store.read_flight_eligible_attempts_ = 100 * (owner + 1);
    // Seed distinct historical counts without submitting physical IO.
    // Overlapping collectors on different workers must each receive exactly one
    // copy.
    auto& stats = const_cast<ReadFlightStats&>(store.read_flights_->stats());
    for (std::size_t i = 0; i < fields.size(); ++i)
      stats.*fields[i] = (owner + 1) * (i + 1);
  }
  auto metrics = storage_.CollectMetrics();
  StartTask(metrics, 0);
  auto diagnostics = storage_.CollectDiagnostics();
  StartTask(diagnostics, 1);
  ASSERT_FALSE(metrics.done());
  ASSERT_FALSE(diagnostics.done());
  ASSERT_TRUE(PumpUntil([&] { return metrics.done() && diagnostics.done(); }));
  const auto full = std::move(metrics).TakeResult();
  const auto info = std::move(diagnostics).TakeResult();
  for (unsigned owner = 0; owner < kWorkers; ++owner) {
    EXPECT_EQ(full.read_flights_[owner].pending_, 1);
    EXPECT_EQ(full.read_flights_[owner].waiters_pending_, owner + 2);
    EXPECT_EQ(full.read_flights_[owner].eligible_attempts_, 100 * (owner + 1));
    EXPECT_EQ(full.read_flights_[owner].metadata_bypass_, 0);
    EXPECT_EQ(full.read_flights_[owner].shared_bytes_, shared_bytes[owner]);
    EXPECT_EQ(full.read_flights_[owner].shared_peak_bytes_, peak_bytes[owner]);
  }
  for (const auto* snapshot : {&full.diagnostics_, &info}) {
    EXPECT_EQ(snapshot->read_flights_pending_, 2);
    EXPECT_EQ(snapshot->read_flight_waiters_pending_, 5);
    EXPECT_EQ(snapshot->read_flight_eligible_attempts_, 300);
    EXPECT_EQ(snapshot->read_flight_metadata_bypass_, 0);
    EXPECT_EQ(snapshot->shared_read_bytes_, shared_bytes[0] + shared_bytes[1]);
    EXPECT_EQ(snapshot->shared_read_peak_bytes_, peak_bytes[0] + peak_bytes[1]);
  }
  for (std::size_t i = 0; i < fields.size(); ++i) {
    EXPECT_EQ(full.diagnostics_.read_flights_.*fields[i], 3 * (i + 1));
    EXPECT_EQ(info.read_flights_.*fields[i], 3 * (i + 1));
  }
  // A new collection starts from zero, and an owner without a registry
  // contributes zero rather than retaining a previous snapshot's counters.
  for (unsigned owner = 0; owner < kWorkers; ++owner) {
    On(owner);
    std::exchange(completions[owner], nullptr)
        ->Complete(workers_[owner], 4096, 0);
  }
  On(1);
  Store(1).read_flights_.reset();
  // Model an owner whose one-time metadata admission failed. Its attempts
  // remain visible even though no registry exists to hold any counters.
  Store(1).read_flight_metadata_failed_ = true;
  const auto subsequent = Diagnostics();
  EXPECT_EQ(subsequent.read_flights_pending_, 0);
  EXPECT_EQ(subsequent.read_flight_waiters_pending_, 0);
  EXPECT_EQ(subsequent.read_flight_eligible_attempts_, 300);
  EXPECT_EQ(subsequent.read_flight_metadata_bypass_, 200);
  EXPECT_EQ(subsequent.shared_read_bytes_, 0);
  EXPECT_EQ(subsequent.shared_read_peak_bytes_, peak_bytes[0] + peak_bytes[1]);
  for (std::size_t i = 0; i < fields.size(); ++i)
    EXPECT_EQ(subsequent.read_flights_.*fields[i], i + 1);
}

TEST_F(TxCleanerPipelineTestPeer,
       DiagnosticScanYieldsAcrossSlotReuseAndGrowth) {
  On(0);
  auto& slots = Store(0).staging_slots_;
  slots.resize(1024);
  slots[1].write_buffer_id_ = 1;
  slots[1].committed_bytes_ = kBlockHeaderBytes + 100;
  slots[300].write_buffer_id_ = 2;
  slots[300].committed_bytes_ = kBlockHeaderBytes + 900;
  auto scan = LocalDiagnosticScan();
  StartTask(scan, 0);
  // The first batch has run, but the owner can service other work before the
  // rest. Releasing/reusing an unvisited slot must not leave a dangling view.
  ASSERT_FALSE(scan.done());
  slots[1] = {};
  slots[300] = {};
  slots[301].write_buffer_id_ = 3;
  slots[301].committed_bytes_ = kBlockHeaderBytes + 200;
  slots.resize(8192);
  slots.back().write_buffer_id_ = 4;
  slots.back().committed_bytes_ = kBlockHeaderBytes + 1000;
  ASSERT_TRUE(PumpUntil([&] { return scan.done(); }));
  // New slots beyond the starting bound belong to a later observation.
  EXPECT_EQ(std::move(scan).TakeResult(), 300);
  EXPECT_EQ(Diagnostics().durability_.dirty_staging_bytes_, 1200);
}

TEST_F(TxCleanerPipelineTestPeer, DiagnosticsRetainQueuePeakAfterBackpressure) {
  InitLatencyDiagnostics(kWorkers);
  absl::Cleanup stop_diagnostics = [] {
    ConfigureLatencyDiagnostics("latency-diagnostics-enabled", "no")
        .IgnoreError();
    ConfigureLatencyDiagnostics("latency-diagnostics-log-enabled", "yes")
        .IgnoreError();
    ConfigureLatencyDiagnostics("latency-diagnostics-sample-every", "64")
        .IgnoreError();
    ConfigureLatencyDiagnostics("latency-diagnostics-slow-threshold-us",
                                "10000")
        .IgnoreError();
    StopLatencyDiagnostics();
  };
  ASSERT_TRUE(
      ConfigureLatencyDiagnostics("latency-diagnostics-log-enabled", "no")
          .ok());
  ASSERT_TRUE(
      ConfigureLatencyDiagnostics("latency-diagnostics-sample-every", "1")
          .ok());
  ASSERT_TRUE(
      ConfigureLatencyDiagnostics("latency-diagnostics-slow-threshold-us", "0")
          .ok());
  ASSERT_TRUE(
      ConfigureLatencyDiagnostics("latency-diagnostics-enabled", "yes").ok());
  const auto watermark = storage_.TxCommitBatchStats().queue_high_watermark_;
  ASSERT_GT(watermark, 0);
  // Do not pump the queued runner until enqueues have reached the watermark.
  // Empty receipts exercise accounting and drain without physical I/O.
  for (std::uint64_t txid = 1; txid <= watermark + 1; ++txid) {
    EXPECT_EQ(EnqueueDiagnosticCommit(txid), txid < watermark);
  }
  ASSERT_TRUE(EnqueueDiagnosticCommit(watermark + 2, {}, 1));
  On(0);
  const auto queued = storage_.TxCommitBatchStats();
  EXPECT_EQ(queued.queue_depth_, watermark + 2);
  EXPECT_EQ(queued.worker_queue_peaks_,
            (std::vector<std::uint64_t>{watermark + 1, 1}));
  EXPECT_EQ(queued.backpressure_waits_, 2);
  const std::array<std::string, 1> args{"EXEC"};
  auto trace = SelectOnlineTrace(args);
  ASSERT_TRUE(trace);
  auto capacity = storage_.WaitForTxCommitCapacity(trace.get());
  StartTask(capacity, 0);
  EXPECT_FALSE(capacity.done());
  ASSERT_TRUE(PumpUntil([&] {
    return capacity.done() && storage_.TxCommitBatchStats().queue_depth_ == 0;
  }));
  EXPECT_TRUE(std::move(capacity).TakeResult().ok());
  On(0);
  trace.Complete(true);
  auto history = GetLatencyTraces(1);
  StartTask(history, 0);
  ASSERT_TRUE(PumpUntil([&] { return history.done(); }));
  const auto samples = std::move(history).TakeResult();
  ASSERT_EQ(samples.size(), 1);
  EXPECT_NE(samples.front().find("\"name\":\"commit_queue_wait\""),
            std::string::npos);
  const auto drained = Diagnostics();
  EXPECT_EQ(drained.tx_commit_batches_.transactions_, watermark + 2);
  EXPECT_GT(drained.tx_commit_batches_.batches_, 0);
  EXPECT_EQ(drained.tx_commit_batches_.queue_depth_, 0);
  EXPECT_EQ(drained.tx_commit_batches_.worker_queue_peaks_,
            queued.worker_queue_peaks_);
  EXPECT_EQ(drained.tx_commit_batches_.backpressure_waits_, 2);
  EXPECT_EQ(drained.durability_.tx_commits_pending_, 0);
}

TEST_F(TxCleanerPipelineTestPeer, DiagnosticsCountBatchFencesBeforeFailure) {
  for (std::uint64_t txid = 1; txid <= 3; ++txid) {
    std::vector<TxShardWrites> writes(1);
    // Repeated frontiers merge within the batch. An invalid owner then fails
    // durability before I/O, proving these are processing, not success counts.
    for (unsigned fence = 0; fence < 2; ++fence) {
      writes[0].fences_.push_back(
          {.block_id_ = 1,
           .allocation_epoch_ = 1,
           .committed_bytes_ = static_cast<std::uint32_t>(100 + txid),
           .block_owner_ = kWorkers});
    }
    ASSERT_TRUE(EnqueueDiagnosticCommit(txid, std::move(writes)));
  }
  ASSERT_TRUE(PumpUntil(
      [&] { return storage_.TxCommitBatchStats().queue_depth_ == 0; }));
  const auto snapshot = Diagnostics();
  EXPECT_EQ(snapshot.tx_commit_batches_.batches_, 1);
  EXPECT_EQ(snapshot.tx_commit_batches_.transactions_, 3);
  EXPECT_EQ(snapshot.tx_commit_batches_.input_fences_, 6);
  EXPECT_EQ(snapshot.tx_commit_batches_.merged_fences_, 1);
  EXPECT_EQ(snapshot.durability_.tx_commits_pending_, 0);
  EXPECT_TRUE(snapshot.durability_.failed_);
  // No pending work must not certify a failed transaction's population.
  // The lazy task borrows this frontier until it finishes.
  const DurabilityFrontier frontier{.history_context_ = "test",
                                    .flow_cursors_ = {1}};
  auto durable = storage_.MakeDurable(frontier, {});
  StartTask(durable, 0);
  ASSERT_TRUE(PumpUntil([&] { return durable.done(); }));
  EXPECT_FALSE(std::move(durable).TakeResult().ok());
  EXPECT_FALSE(storage_.FlushForShutdown().ok());
}

TEST_F(TxCleanerPipelineTestPeer, ShutdownFailureCannotCertifyZeroPending) {
  storage_.BeginShutdown();
  for (std::uint64_t txid = 1; txid <= 2; ++txid) {
    std::vector<TxShardWrites> writes(1);
    writes[0].txid_ = txid;
    writes[0].fences_.push_back({.block_owner_ = kWorkers});
    ASSERT_TRUE(EnqueueDiagnosticCommit(txid, std::move(writes)));
  }
  ASSERT_TRUE(PumpUntil(
      [&] { return storage_.TxCommitBatchStats().queue_depth_ == 0; }));
  const auto snapshot = Diagnostics();
  EXPECT_FALSE(snapshot.durability_.pending());
  EXPECT_TRUE(snapshot.durability_.failed_);
  EXPECT_FALSE(storage_.RuntimeFailureLatched());
  // The lazy task borrows this frontier until it finishes.
  const DurabilityFrontier frontier{.history_context_ = "test",
                                    .flow_cursors_ = {1}};
  auto durable = storage_.MakeDurable(frontier, {});
  StartTask(durable, 0);
  ASSERT_TRUE(PumpUntil([&] { return durable.done(); }));
  EXPECT_FALSE(std::move(durable).TakeResult().ok());
  EXPECT_FALSE(storage_.FlushForShutdown().ok());
}

TEST_F(TxCleanerPipelineTestPeer, DiagnosticsObserveCleanerRunningAndFailure) {
  AddLiveBacklog();
  pause_round_ = true;
  round_ = [] { return absl::FailedPreconditionError("test cleaner failure"); };
  RequestCleaning();
  ASSERT_TRUE(PumpUntil([&] { return rounds_ == 1; }));
  const auto running = Diagnostics();
  EXPECT_TRUE(running.tx_cleaner_.running_);
  EXPECT_EQ(running.tx_cleaner_.rounds_, 1);
  EXPECT_EQ(running.tx_cleaner_.failures_, 0);
  // Disable retries before releasing the failed round, making the final
  // sample stable without changing how an already-running round finishes.
  ASSERT_TRUE(storage_.ConfigureTxCleanerCooldown(0).ok());
  ResumeRound();
  ASSERT_TRUE(PumpUntil([&] { return DriverIdle(); }));
  const auto failed = Diagnostics();
  EXPECT_FALSE(failed.tx_cleaner_.running_);
  EXPECT_EQ(failed.tx_cleaner_.rounds_, 1);
  EXPECT_EQ(failed.tx_cleaner_.failures_, 1);
  EXPECT_EQ(failed.tx_cleaner_.retired_blocks_, 0);
}

TEST_F(TxCleanerPipelineTestPeer,
       UnreadyExporterDoesNotReadStorageDiagnostics) {
  std::string output;
  auto task = RenderPrometheusMetrics(storage_, false, &output);
  StartTask(task, 0);
  ASSERT_TRUE(task.done());
  ASSERT_TRUE(std::move(task).TakeResult().ok());
  EXPECT_NE(output.find("lavik_server_ready 0\n"), std::string::npos);
  EXPECT_EQ(output.find("lavik_storage_"), std::string::npos);
}

TEST_F(TxCleanerPipelineTestPeer, GroupedWriteDoesNotWaitForLiveBacklog) {
  AddLiveBacklog();
  round_ = [this] {
    CompleteBacklog();
    return absl::OkStatus();
  };

  EXPECT_TRUE(PrepareWrite(0).ok());
  EXPECT_TRUE(PrepareWrite(1).ok());
  EXPECT_EQ(rounds_, 0);
  EXPECT_FALSE(DriverIdle());
  EXPECT_NE(receipts_[0].transaction_lease_, nullptr);

  ASSERT_TRUE(PumpUntil([&] { return DriverIdle(); }));
  EXPECT_EQ(rounds_, 1);  // Both owners requested the same background driver.
  EXPECT_NE(receipts_[0].transaction_lease_, nullptr);
}

TEST_F(TxCleanerPipelineTestPeer, LastLeaseStartsSmallBacklogWithoutNewWrite) {
  AddLiveBacklog(1);
  round_ = [this] {
    CompleteBacklog();
    return absl::OkStatus();
  };
  EXPECT_TRUE(DriverIdle());

  On(1);
  receipts_[0].transaction_lease_.reset();

  ASSERT_TRUE(PumpUntil([&] { return rounds_ != 0 && DriverIdle(); }));
  EXPECT_EQ(rounds_, 1);
}

TEST_F(TxCleanerPipelineTestPeer, ProgressContinuesWithoutAnotherWrite) {
  AddLiveBacklog();
  round_ = [this] {
    // Supply the result of a successful physical round. The test verifies
    // scheduling the successor, not the physical retirement algorithm.
    RecordRoundRetirement();
    if (rounds_ == 2) CompleteBacklog();
    return absl::OkStatus();
  };

  RequestCleaning();

  ASSERT_TRUE(PumpUntil([&] { return DriverIdle(); }));
  EXPECT_EQ(rounds_, 2);
  EXPECT_EQ(storage_.TxCleanerCooldownMs(), 60'000);
}

TEST_F(TxCleanerPipelineTestPeer, NoProgressRetriesWithoutForegroundWaiter) {
  AddLiveBacklog();
  round_ = [this] {
    if (rounds_ == 2) CompleteBacklog();
    return absl::OkStatus();
  };

  RequestCleaning();

  ASSERT_TRUE(PumpUntil([&] { return DriverIdle(); }));
  EXPECT_EQ(rounds_, 2);
  EXPECT_EQ(storage_.TxCleanerCooldownMs(), 60'000);
}

TEST_F(TxCleanerPipelineTestPeer,
       RetryableFailureRetriesWithoutExternalProgress) {
  AddLiveBacklog();
  round_ = [this] {
    if (rounds_ == 1)
      return absl::ResourceExhaustedError("retryable cleaner fixture");
    CompleteBacklog();
    return absl::OkStatus();
  };
  RequestCleaning();
  ASSERT_TRUE(PumpUntil([&] { return rounds_ >= 1; }));
  EXPECT_TRUE(PrepareWrite(1).ok());

  ASSERT_TRUE(PumpUntil([&] { return DriverIdle(); }));

  EXPECT_EQ(rounds_, 2);
  EXPECT_EQ(storage_.TxCleanerCooldownMs(), 60'000);
}

TEST_F(TxCleanerPipelineTestPeer,
       SeriousFailureReachesWriteAndSuccessfulRetryClearsIt) {
  AddLiveBacklog();
  bool recover = false;
  round_ = [this, &recover] {
    if (!recover) return absl::DataLossError("cleaner corruption fixture");
    CompleteBacklog();
    return absl::OkStatus();
  };
  RequestCleaning();
  ASSERT_TRUE(PumpUntil([&] { return rounds_ >= 1; }));

  EXPECT_TRUE(absl::IsDataLoss(PrepareWrite(1)));
  EXPECT_FALSE(storage_.RuntimeFailureLatched());
  recover = true;
  ASSERT_TRUE(PumpUntil([&] { return DriverIdle(); }));
  EXPECT_GE(rounds_, 2);
  EXPECT_TRUE(PrepareWrite(1).ok());
}

TEST_F(TxCleanerPipelineTestPeer,
       RepeatedFailuresBackOffAndSuccessRestoresFastProgressChecks) {
  AddLiveBacklog();
  round_ = [this] {
    if (rounds_ <= 3)
      return absl::DataLossError("persistent cleaner corruption fixture");
    if (rounds_ == 5)
      return absl::ResourceExhaustedError("transient cleaner fixture");
    if (rounds_ == 6) CompleteBacklog();
    return absl::OkStatus();
  };
  ASSERT_TRUE(storage_.ConfigureTxCleanerCooldown(250).ok());
  RequestCleaning();

  ASSERT_TRUE(PumpUntil([&] { return rounds_ == 3; }));
  EXPECT_TRUE(absl::IsDataLoss(PrepareWrite(1)));
  EXPECT_FALSE(storage_.RuntimeFailureLatched());
  ASSERT_TRUE(PumpUntil([&] { return rounds_ == 4; }));
  EXPECT_TRUE(PrepareWrite(1).ok());
  ASSERT_TRUE(PumpUntil([&] { return DriverIdle(); }));

  // The real runner executed every timer and round. Observe its scheduling
  // decisions, not elapsed wall time, so loaded CI workers cannot turn this
  // into a flaky latency assertion. Success without retirement resets the
  // failure streak and returns leases/read pins to their normal fast retry.
  EXPECT_EQ(retry_delays_,
            (std::vector<std::uint64_t>{100, 200, 250, 50, 100}));
  EXPECT_EQ(rounds_, 6);
  EXPECT_TRUE(PrepareWrite(1).ok());
}

TEST_F(TxCleanerPipelineTestPeer,
       FailureBackoffTracksChangedCooldownWithoutRestartingDriver) {
  AddLiveBacklog();
  round_ = [this] {
    if (rounds_ < 4)
      return absl::DataLossError("persistent cleaner corruption fixture");
    CompleteBacklog();
    return absl::OkStatus();
  };
  ASSERT_TRUE(storage_.ConfigureTxCleanerCooldown(150).ok());
  RequestCleaning();
  ASSERT_TRUE(PumpUntil([&] { return rounds_ == 2; }));
  EXPECT_EQ(retry_delays_, (std::vector<std::uint64_t>{100, 150}));

  // Raising the cap keeps the existing runner and its failure history. Even
  // the largest legal cooldown is accepted without overflowing timer math.
  ASSERT_TRUE(
      storage_
          .ConfigureTxCleanerCooldown(std::numeric_limits<std::uint32_t>::max())
          .ok());
  ASSERT_TRUE(PumpUntil([&] { return rounds_ == 3; }));
  EXPECT_TRUE(absl::IsDataLoss(PrepareWrite(1)));
  EXPECT_EQ(retry_delays_, (std::vector<std::uint64_t>{100, 150, 300}));

  // A lower setting applies to the already pending error wait. It does not
  // require another append, a new driver, or expiration of the old cap.
  ASSERT_TRUE(storage_.ConfigureTxCleanerCooldown(20).ok());
  ASSERT_TRUE(PumpUntil([&] { return DriverIdle(); }));
  EXPECT_EQ(retry_delays_, (std::vector<std::uint64_t>{100, 150, 300, 20}));
  EXPECT_EQ(rounds_, 4);
  EXPECT_TRUE(PrepareWrite(1).ok());
}

TEST_F(TxCleanerPipelineTestPeer, DisablingMaintenanceDrainsRetryDriver) {
  AddLiveBacklog();
  RequestCleaning();
  ASSERT_TRUE(PumpUntil([&] { return rounds_ >= 1; }));
  const auto completed_rounds = rounds_;

  On(1);
  ASSERT_TRUE(storage_.ConfigureTxCleanerCooldown(0).ok());

  ASSERT_TRUE(PumpUntil([&] { return DriverIdle(); }));
  EXPECT_EQ(rounds_, completed_rounds);
  EXPECT_TRUE(PrepareWrite(1).ok());
  EXPECT_TRUE(DriverIdle());
  EXPECT_NE(receipts_[0].transaction_lease_, nullptr);
}

TEST_F(TxCleanerPipelineTestPeer, DisablingMaintenanceDrainsFailureBackoff) {
  AddLiveBacklog();
  round_ = [] { return absl::DataLossError("persistent cleaner fixture"); };
  RequestCleaning();
  ASSERT_TRUE(PumpUntil([&] { return rounds_ == 3; }));
  ASSERT_EQ(retry_delays_, (std::vector<std::uint64_t>{100, 200, 400}));
  EXPECT_TRUE(absl::IsDataLoss(PrepareWrite(1)));

  ASSERT_TRUE(storage_.ConfigureTxCleanerCooldown(0).ok());

  ASSERT_TRUE(PumpUntil([&] { return DriverIdle(); }));
  EXPECT_EQ(rounds_, 3);
  EXPECT_TRUE(PrepareWrite(1).ok());
}

TEST_F(TxCleanerPipelineTestPeer, DisabledCleanerDoesNotFenceWritesOnOldError) {
  AddLiveBacklog();
  round_ = [] { return absl::DataLossError("cleaner corruption fixture"); };
  RequestCleaning();
  ASSERT_TRUE(PumpUntil([&] { return rounds_ >= 1; }));
  EXPECT_TRUE(absl::IsDataLoss(PrepareWrite(1)));

  ASSERT_TRUE(storage_.ConfigureTxCleanerCooldown(0).ok());

  ASSERT_TRUE(PumpUntil([&] { return DriverIdle(); }));
  EXPECT_TRUE(PrepareWrite(1).ok());
  storage_.FenceRequestServingUntilRestart();
  EXPECT_FALSE(PrepareWrite(1).ok());
}

TEST_F(TxCleanerPipelineTestPeer, ShutdownDrainsRetryAndRejectsNewWrite) {
  AddLiveBacklog();
  RequestCleaning();
  ASSERT_TRUE(PumpUntil([&] { return rounds_ >= 1; }));
  const auto completed_rounds = rounds_;

  BeginShutdown();

  EXPECT_TRUE(absl::IsUnavailable(PrepareWrite(1)));
  ASSERT_TRUE(PumpUntil([&] { return DriverIdle(); }));
  EXPECT_EQ(rounds_, completed_rounds);
}

TEST_F(TxCleanerPipelineTestPeer, ShutdownDrainsFailureBackoff) {
  AddLiveBacklog();
  round_ = [] { return absl::DataLossError("persistent cleaner fixture"); };
  RequestCleaning();
  ASSERT_TRUE(PumpUntil([&] { return rounds_ == 3; }));
  ASSERT_EQ(retry_delays_, (std::vector<std::uint64_t>{100, 200, 400}));

  BeginShutdown();

  EXPECT_TRUE(absl::IsUnavailable(PrepareWrite(1)));
  ASSERT_TRUE(PumpUntil([&] { return DriverIdle(); }));
  EXPECT_EQ(rounds_, 3);
}

TEST_F(TxCleanerPipelineTestPeer,
       WorkerStopDiscardsQueuedCleanerAndRejectsWrite) {
  AddLiveBacklog();
  RequestCleaning();
  ASSERT_FALSE(DriverIdle());

  workers_[0].RequestStop();

  EXPECT_TRUE(absl::IsUnavailable(PrepareWrite(0)));
  ASSERT_TRUE(PumpUntil([&] { return DriverIdle(); }));
  EXPECT_EQ(rounds_, 0);
}

TEST_F(TxCleanerPipelineTestPeer, StorageFailureStopsRetryAndRejectsWrite) {
  AddLiveBacklog();
  RequestCleaning();
  ASSERT_TRUE(PumpUntil([&] { return rounds_ >= 1; }));
  const auto completed_rounds = rounds_;

  On(1);
  storage_.FenceRequestServingUntilRestart();

  EXPECT_FALSE(PrepareWrite(1).ok());
  ASSERT_TRUE(PumpUntil([&] { return DriverIdle(); }));
  EXPECT_EQ(rounds_, completed_rounds);
}

TEST_F(TxCleanerPipelineTestPeer, FullDoesNotWaitForMerelyScheduledCleaner) {
  PrepareFullDevice();
  AddLiveBacklog();
  RequestCleaning();
  ASSERT_FALSE(DriverIdle());
  ASSERT_EQ(rounds_, 0);

  StartCapacity(0);

  // The owner-local allocator can prove FULL synchronously. A scheduled
  // runner that has not started an actual round must not delay that result.
  ASSERT_TRUE(CapacityDone(0));
  EXPECT_TRUE(absl::IsResourceExhausted(CapacityResult(0).status()));
  EXPECT_TRUE(capacity_lock_restored_[0]);
  EXPECT_EQ(rounds_, 0);
  EXPECT_EQ(CapacityWaiters(0), 0);
}

TEST_F(TxCleanerPipelineTestPeer,
       WriterThatRetainsStoreStateDoesNotWaitForCleanerCapacity) {
  PrepareFullDevice();
  AddLiveBacklog();
  pause_round_ = true;
  RequestCleaning(0);
  ASSERT_TRUE(PumpUntil([&] { return rounds_ == 1; }));

  StartCapacity(0, false);

  // Replica reset and similar atomic writers retain store state. Joining a
  // cleaner that needs that same lock would prevent the round from ending.
  ASSERT_TRUE(CapacityDone(0));
  EXPECT_TRUE(absl::IsResourceExhausted(CapacityResult(0).status()));
  EXPECT_TRUE(capacity_lock_restored_[0]);
  EXPECT_EQ(CapacityWaiters(0), 0);
  EXPECT_TRUE(CleanerRoundRunning());
}

TEST_F(TxCleanerPipelineTestPeer,
       FirstReclaimedBlockWakesAllocatorBeforeCleanerRoundCompletes) {
  PrepareFullDevice();
  AddLiveBacklog();
  pause_round_ = true;
  RequestCleaning(0);
  ASSERT_TRUE(PumpUntil([&] { return rounds_ == 1; }));
  StartCapacity(1);
  ASSERT_TRUE(PumpUntil([&] { return CapacityWaiters(1) == 1; }));
  EXPECT_TRUE(StoreLockAvailable(1));

  ReleaseCapacityBlock();

  ASSERT_TRUE(PumpUntil([&] { return CapacityDone(1); }));
  const auto allocated = CapacityResult(1);
  ASSERT_TRUE(allocated.ok()) << allocated.status();
  EXPECT_EQ(allocated->block_id_, 9);
  EXPECT_TRUE(capacity_lock_restored_[1]);
  EXPECT_EQ(CapacityWaiters(1), 0);
  EXPECT_TRUE(CleanerRoundRunning());
  EXPECT_EQ(CompletedCleanerRounds(), 0);
}

TEST_F(TxCleanerPipelineTestPeer,
       CompetingAllocatorsKeepWaitingOnlyWithinTheObservedRound) {
  PrepareFullDevice();
  AddLiveBacklog();
  pause_round_ = true;
  RequestCleaning(0);
  ASSERT_TRUE(PumpUntil([&] { return rounds_ == 1; }));
  StartCapacity(0);
  StartCapacity(1);
  ASSERT_TRUE(PumpUntil(
      [&] { return CapacityWaiters(0) == 1 && CapacityWaiters(1) == 1; }));

  ReleaseCapacityBlock();

  ASSERT_TRUE(PumpUntil([&] {
    return CapacityDone(0) != CapacityDone(1) &&
           CapacityWaiters(0) + CapacityWaiters(1) == 1;
  }));
  const unsigned winner = CapacityDone(0) ? 0 : 1;
  const unsigned loser = 1 - winner;
  ASSERT_TRUE(CapacityResult(winner).ok());
  EXPECT_TRUE(StoreLockAvailable(loser));
  // The other worker lost this reclaimed block. Completing the round without
  // more space must return FULL, even if its live lease keeps the background
  // driver scheduled and a successor round starts before it resumes.
  ResumeRound(true);
  ASSERT_TRUE(PumpUntil([&] { return CapacityDone(loser); }));
  EXPECT_TRUE(absl::IsResourceExhausted(CapacityResult(loser).status()));
  EXPECT_TRUE(capacity_lock_restored_[0]);
  EXPECT_TRUE(capacity_lock_restored_[1]);
  EXPECT_EQ(CapacityWaiters(0) + CapacityWaiters(1), 0);
  EXPECT_NE(receipts_[0].transaction_lease_, nullptr);
}

TEST_F(TxCleanerPipelineTestPeer,
       LosingAllocatorFollowsRoundsWhileTheyRetireBlocks) {
  PrepareFullDevice();
  AddLiveBacklog();
  pause_round_ = true;
  RequestCleaning(0);
  ASSERT_TRUE(PumpUntil([&] { return rounds_ == 1; }));
  StartCapacity(1);
  ASSERT_TRUE(PumpUntil([&] { return CapacityWaiters(1) == 1; }));

  // The round frees a block, but another writer takes it first.
  CountRetiredBlock();
  ResumeRound(true);
  ASSERT_TRUE(
      PumpUntil([&] { return rounds_ == 2 && CapacityWaiters(1) == 1; }));
  EXPECT_FALSE(CapacityDone(1));

  ReleaseCapacityBlock();

  ASSERT_TRUE(PumpUntil([&] { return CapacityDone(1); }));
  EXPECT_TRUE(CapacityResult(1).ok());

  // The next writer sees rounds without progress and must not wait longer.
  StartCapacity(1);
  ResumeRound(true);
  ASSERT_TRUE(PumpUntil([&] { return CapacityDone(1); }));
  EXPECT_TRUE(absl::IsResourceExhausted(CapacityResult(1).status()));
  EXPECT_EQ(CapacityWaiters(1), 0);
}

TEST_F(TxCleanerPipelineTestPeer, WriterGivesUpAndTheQueueDoesNotWaitAgain) {
  PrepareFullDevice();
  AddLiveBacklog();
  pause_round_ = true;
  RequestCleaning(0);
  ASSERT_TRUE(PumpUntil([&] { return rounds_ == 1; }));
  StartCapacity(1);
  ASSERT_TRUE(PumpUntil([&] { return CapacityWaiters(1) == 1; }));
  StartQueuedCapacity(1);

  // The round does not end, and others take every block that it frees.
  ASSERT_TRUE(PumpUntil([&] {
    if (CapacityWaiters(1) == 1) ReportReclaimedSpace();
    return CapacityDone(1);
  }));
  EXPECT_TRUE(absl::IsResourceExhausted(CapacityResult(1).status()));

  // Nothing would end a second wait.
  ASSERT_TRUE(PumpUntil([&] { return QueuedCapacityDone(); }));
  EXPECT_TRUE(absl::IsResourceExhausted(QueuedCapacityResult().status()));
  EXPECT_TRUE(CleanerRoundRunning());

  // A writer that comes later waits.
  StartCapacity(1);
  ASSERT_TRUE(PumpUntil([&] { return CapacityWaiters(1) == 1; }));
  ReleaseCapacityBlock();
  ASSERT_TRUE(PumpUntil([&] { return CapacityDone(1); }));
  EXPECT_TRUE(CapacityResult(1).ok());
  EXPECT_TRUE(capacity_lock_restored_[1]);
}

TEST_F(TxCleanerPipelineTestPeer, QueuedDeletionStillWaitsAfterARefusal) {
  PrepareFullDevice();
  DrainReserve();
  AddLiveBacklog();
  pause_round_ = true;
  RequestCleaning(0);
  ASSERT_TRUE(PumpUntil([&] { return rounds_ == 1; }));
  StartCapacity(1, true, AllocationPurpose::kDelete);
  ASSERT_TRUE(PumpUntil([&] { return CapacityWaiters(1) == 1; }));
  StartQueuedCapacity(1, AllocationPurpose::kDelete);

  ASSERT_TRUE(PumpUntil([&] {
    if (CapacityWaiters(1) == 1) ReportReclaimedSpace();
    return CapacityDone(1);
  }));
  EXPECT_TRUE(absl::IsResourceExhausted(CapacityResult(1).status()));

  ASSERT_TRUE(PumpUntil([&] { return CapacityWaiters(1) == 1; }));
  EXPECT_FALSE(QueuedCapacityDone());
  ReleaseCapacityBlock();
  ASSERT_TRUE(PumpUntil([&] { return QueuedCapacityDone(); }));
  EXPECT_TRUE(QueuedCapacityResult().ok());
}

TEST_F(TxCleanerPipelineTestPeer,
       WriterEndsThePauseThatAnUnreadableBlockCauses) {
  PrepareFullDevice();
  AddLiveBacklog();
  round_ = [this] {
    MarkUnreadableBlock();
    // The second round finds a block that was sealed in the meantime.
    if (rounds_ == 2) ReleaseCapacityBlock();
    return absl::OkStatus();
  };
  RequestCleaning(0);
  ASSERT_TRUE(
      PumpUntil([&] { return rounds_ == 1 && !CleanerRoundRunning(); }));

  const auto started = std::chrono::steady_clock::now();
  StartCapacity(1);
  ASSERT_TRUE(PumpUntil([&] { return CapacityDone(1); }));

  EXPECT_TRUE(CapacityResult(1).ok());
  EXPECT_EQ(rounds_, 2);
  // Without the wake-up the next round starts after one second.
  EXPECT_LT(std::chrono::steady_clock::now() - started,
            std::chrono::milliseconds(700));
}

TEST_F(TxCleanerPipelineTestPeer, WriterEndsALongPauseOnlyAfterAChange) {
  PrepareFullDevice();
  AddLiveBacklog();
  round_ = [this] {
    if (rounds_ == 3) ReleaseCapacityBlock();
    return absl::OkStatus();
  };
  RequestCleaning(0);
  ASSERT_TRUE(
      PumpUntil([&] { return rounds_ == 2 && !CleanerRoundRunning(); }));

  // Another round would find what the last one found.
  StartCapacity(0);
  ASSERT_TRUE(CapacityDone(0));
  EXPECT_TRUE(absl::IsResourceExhausted(CapacityResult(0).status()));

  ChangeTxBlocks();
  StartCapacity(1);
  ASSERT_TRUE(PumpUntil([&] { return CapacityDone(1); }));

  EXPECT_TRUE(CapacityResult(1).ok());
  EXPECT_EQ(rounds_, 3);
}

TEST_F(TxCleanerPipelineTestPeer,
       NoProgressRoundReturnsFullWithoutWaitingForOwnLease) {
  PrepareFullDevice();
  AddLiveBacklog();
  pause_round_ = true;
  RequestCleaning(0);
  ASSERT_TRUE(PumpUntil([&] { return rounds_ == 1; }));
  StartCapacity(1);
  ASSERT_TRUE(PumpUntil([&] { return CapacityWaiters(1) == 1; }));

  ResumeRound(true);

  ASSERT_TRUE(PumpUntil([&] { return CapacityDone(1); }));
  EXPECT_TRUE(absl::IsResourceExhausted(CapacityResult(1).status()));
  EXPECT_TRUE(capacity_lock_restored_[1]);
  EXPECT_NE(receipts_[0].transaction_lease_, nullptr);
  EXPECT_EQ(CapacityWaiters(1), 0);
}

TEST_F(TxCleanerPipelineTestPeer,
       FailedCapacityRoundReturnsFullAndPreservesCleanerError) {
  PrepareFullDevice();
  AddLiveBacklog();
  pause_round_ = true;
  round_ = [] { return absl::DataLossError("capacity cleaner failure"); };
  RequestCleaning(0);
  ASSERT_TRUE(PumpUntil([&] { return rounds_ == 1; }));
  StartCapacity(1);
  ASSERT_TRUE(PumpUntil([&] { return CapacityWaiters(1) == 1; }));

  ResumeRound(true);

  ASSERT_TRUE(PumpUntil([&] { return CapacityDone(1); }));
  EXPECT_TRUE(absl::IsResourceExhausted(CapacityResult(1).status()));
  EXPECT_TRUE(absl::IsDataLoss(PrepareWrite(1)));
  EXPECT_TRUE(capacity_lock_restored_[1]);
  EXPECT_EQ(CapacityWaiters(1), 0);
}

TEST_F(TxCleanerPipelineTestPeer,
       CapacityRecheckDoesNotJoinSuccessorAfterMissedRoundCompletion) {
  AddLiveBacklog();
  pause_round_ = true;
  round_ = [this] {
    CompleteBacklog();
    return absl::OkStatus();
  };
  RequestCleaning(0);
  ASSERT_TRUE(PumpUntil([&] { return rounds_ == 1; }));
  const auto completed = CompletedCleanerRounds();
  const auto space = ReclaimGeneration();
  ResumeRound();
  ASSERT_TRUE(PumpUntil([&] { return DriverIdle(); }));
  AddLiveBacklog();
  pause_round_ = true;
  RequestCleaning(0);
  ASSERT_TRUE(PumpUntil([&] { return rounds_ == 2; }));

  // Model completion and restart between the failed allocation and waiter
  // registration. running=true now belongs to a different round.
  StartCapacityProbe(1, completed, space);

  ASSERT_TRUE(capacity_probe_->done());
  EXPECT_TRUE(std::move(*capacity_probe_).TakeResult());
  EXPECT_EQ(CapacityWaiters(1), 0);
  EXPECT_TRUE(CleanerRoundRunning());
}

TEST_F(TxCleanerPipelineTestPeer, DisablingCleanerWakesCapacityWaiter) {
  PrepareFullDevice();
  AddLiveBacklog();
  pause_round_ = true;
  RequestCleaning(0);
  ASSERT_TRUE(PumpUntil([&] { return rounds_ == 1; }));
  StartCapacity(1);
  ASSERT_TRUE(PumpUntil([&] { return CapacityWaiters(1) == 1; }));

  On(0);
  ASSERT_TRUE(storage_.ConfigureTxCleanerCooldown(0).ok());

  ASSERT_TRUE(PumpUntil([&] { return CapacityDone(1); }));
  EXPECT_TRUE(absl::IsResourceExhausted(CapacityResult(1).status()));
  EXPECT_TRUE(capacity_lock_restored_[1]);
  EXPECT_TRUE(CleanerRoundRunning());
  EXPECT_EQ(CapacityWaiters(1), 0);
}

TEST_F(TxCleanerPipelineTestPeer, ShutdownWakesCapacityWaiter) {
  PrepareFullDevice();
  AddLiveBacklog();
  pause_round_ = true;
  RequestCleaning(0);
  ASSERT_TRUE(PumpUntil([&] { return rounds_ == 1; }));
  StartCapacity(1);
  ASSERT_TRUE(PumpUntil([&] { return CapacityWaiters(1) == 1; }));

  On(0);
  BeginShutdown();

  ASSERT_TRUE(PumpUntil([&] { return CapacityDone(1); }));
  EXPECT_TRUE(absl::IsUnavailable(CapacityResult(1).status()));
  EXPECT_TRUE(capacity_lock_restored_[1]);
  EXPECT_EQ(CapacityWaiters(1), 0);
}

TEST_F(TxCleanerPipelineTestPeer, StorageFailureWakesCapacityWaiter) {
  PrepareFullDevice();
  AddLiveBacklog();
  pause_round_ = true;
  RequestCleaning(0);
  ASSERT_TRUE(PumpUntil([&] { return rounds_ == 1; }));
  StartCapacity(1);
  ASSERT_TRUE(PumpUntil([&] { return CapacityWaiters(1) == 1; }));

  On(0);
  storage_.FenceRequestServingUntilRestart();

  ASSERT_TRUE(PumpUntil([&] { return CapacityDone(1); }));
  EXPECT_TRUE(absl::IsFailedPrecondition(CapacityResult(1).status()));
  EXPECT_TRUE(capacity_lock_restored_[1]);
  EXPECT_EQ(CapacityWaiters(1), 0);
}

TEST_F(TxCleanerPipelineTestPeer, UnchangedPromotionDoesNotRereadSource) {
  PreparePromotion();

  EXPECT_EQ(Promote(), absl::OkStatus());
  EXPECT_EQ(Promote(), absl::OkStatus());
  EXPECT_EQ(Promote(), absl::OkStatus());

  EXPECT_EQ(promotion_scans_, 1);
}

TEST_F(TxCleanerPipelineTestPeer,
       DependencyPinnedBlockStillScansMovableRecordsOnce) {
  PreparePromotion();
  ASSERT_TRUE(PinPromotionDependency());

  // A pin can protect only some records in a block. It must not prevent the
  // first scan from finding unrelated current records that can be relocated.
  EXPECT_EQ(Promote(), absl::OkStatus());
  EXPECT_EQ(Promote(), absl::OkStatus());
  EXPECT_EQ(promotion_scans_, 1);

  UnpinPromotionDependency();
  EXPECT_EQ(Promote(), absl::OkStatus());
  EXPECT_EQ(promotion_scans_, 2);
}

TEST_F(TxCleanerPipelineTestPeer,
       RecordRetirementAndDependencyChangesInvalidatePromotion) {
  PreparePromotion();
  EXPECT_EQ(Promote(), absl::OkStatus());

  ASSERT_TRUE(PinPromotionDependency());
  EXPECT_EQ(Promote(), absl::OkStatus());
  EXPECT_EQ(promotion_scans_, 2);
  UnpinPromotionDependency();
  EXPECT_EQ(Promote(), absl::OkStatus());
  EXPECT_EQ(promotion_scans_, 3);
  RetirePromotionRecord();
  EXPECT_EQ(Promote(), absl::OkStatus());
  EXPECT_EQ(promotion_scans_, 4);

  // Equal before/after pin counts are insufficient: a dependency may have
  // changed which records are movable between two cleaner rounds.
  ASSERT_TRUE(PinPromotionDependency());
  UnpinPromotionDependency();
  EXPECT_EQ(Promote(), absl::OkStatus());
  EXPECT_EQ(Promote(), absl::OkStatus());
  EXPECT_EQ(promotion_scans_, 5);
}

TEST_F(TxCleanerPipelineTestPeer, DependencyChangeDuringScanRequiresRescan) {
  PreparePromotion();
  pause_promotion_scan_ = true;
  auto task = Promotion();
  StartPromotion(task);
  EXPECT_FALSE(task.done());
  EXPECT_EQ(promotion_scans_, 1);

  EXPECT_TRUE(PinPromotionDependency());
  UnpinPromotionDependency();
  ResumePromotionScan();
  EXPECT_EQ(FinishPromotion(task), absl::OkStatus());

  EXPECT_EQ(Promote(), absl::OkStatus());
  EXPECT_EQ(Promote(), absl::OkStatus());
  EXPECT_EQ(promotion_scans_, 2);
}

TEST_F(TxCleanerPipelineTestPeer, RollbackDuringScanRequiresRescan) {
  PreparePromotion();
  pause_promotion_scan_ = true;
  auto task = Promotion();
  StartPromotion(task);
  EXPECT_FALSE(task.done());

  RewindPromotionIndex();
  ResumePromotionScan();
  EXPECT_EQ(FinishPromotion(task), absl::OkStatus());

  EXPECT_EQ(Promote(), absl::OkStatus());
  EXPECT_EQ(Promote(), absl::OkStatus());
  EXPECT_EQ(promotion_scans_, 2);
}

TEST_F(TxCleanerPipelineTestPeer, ExhaustedOrCancelledScanIsRetried) {
  PreparePromotion();
  promotion_scan_result_ = absl::ResourceExhaustedError("fixture is full");
  EXPECT_TRUE(absl::IsResourceExhausted(Promote()));
  promotion_scan_result_ = absl::CancelledError("promotion fixture shutdown");
  EXPECT_TRUE(absl::IsCancelled(Promote()));
  promotion_scan_result_ = absl::OkStatus();

  EXPECT_EQ(Promote(), absl::OkStatus());
  EXPECT_EQ(Promote(), absl::OkStatus());
  EXPECT_EQ(promotion_scans_, 3);
}

TEST_F(TxCleanerPipelineTestPeer, QueuedCommitOfAnotherWorkerKeepsItsRoom) {
  PreparePromotion();
  auto& predecessor = receipts_.emplace_back();
  On(1);
  storage_.InitializeTxWrites(1, std::span(&predecessor, 1));
  std::vector<TxShardWrites> writes(1);
  writes[0].predecessors_.push_back(
      {.txid_ = 1, .lease_ = predecessor.transaction_lease_});
  writes[0].transaction_lease_ = std::make_shared<TransactionLease>(2);
  writes[0].transaction_lease_->JoinChain(*predecessor.transaction_lease_, 0);
  // It waits for the predecessor in the queue of worker 0, but is counted on
  // worker 1.
  ASSERT_TRUE(EnqueueDiagnosticCommit(2, std::move(writes), 1));
  ASSERT_TRUE(PumpUntil(
      [&] { return storage_.TxCommitBatchStats().queue_depth_ == 1; }));
  EXPECT_FALSE(RoundSealsNearlyFullBlock());

  receipts_.clear();
  ASSERT_TRUE(PumpUntil(
      [&] { return Diagnostics().durability_.tx_commits_pending_ == 0; }));
  Pump();
  EXPECT_TRUE(RoundSealsNearlyFullBlock());
}

TEST_F(TxCleanerPipelineTestPeer, FullDeviceStillRetiresPromotedBlocks) {
  ASSERT_TRUE(storage_.ConfigureTxCleanerCooldown(0).ok());
  PreparePromotionWithSpaceForOne();

  // Retiring the emptied block is what makes room for the other one.
  EXPECT_EQ(CleanerRound(), absl::OkStatus());
  EXPECT_EQ(promotion_scans_, 2);
  EXPECT_EQ(Store(0).tx_blocks_.size(), 1);
  EXPECT_EQ(ReclaimedBlocks(), 1);
  EXPECT_TRUE(AnotherRoundRequested());

  // A round without any progress reports the reason.
  EXPECT_TRUE(absl::IsResourceExhausted(CleanerRound()));
  EXPECT_EQ(Store(0).tx_blocks_.size(), 1);
}

TEST_F(TxCleanerPipelineTestPeer, BlockWithReadErrorIsNotReused) {
  PreparePromotionWithSpaceForOne();
  // These say nothing about the medium.
  NoteReadError(1, absl::CancelledError("fixture"));
  NoteReadError(1, absl::ResourceExhaustedError("fixture"));
  NoteReadError(1, absl::InternalError("fixture"));
  ASSERT_EQ(ReturnBlock(1), absl::OkStatus());
  EXPECT_EQ(ReclaimedBlocks(), 1);
  EXPECT_EQ(storage_.QuarantinedBlocks(), 0);

  // An error that is reported when the block is already free still counts.
  NoteReadError(1, absl::UnknownError("fixture read failure"));
  ASSERT_EQ(RefillFreeBlocks(), absl::OkStatus());
  EXPECT_EQ(ReclaimedBlocks(), 0);
  EXPECT_EQ(storage_.QuarantinedBlocks(), 1);
}

TEST_F(TxCleanerPipelineTestPeer, QuarantineIsBounded) {
  PreparePromotionWithSpaceForOne();
  NoteReadError(1, absl::UnknownError("fixture read failure"));
  NoteReadError(2, absl::UnknownError("fixture read failure"));
  ASSERT_EQ(ReturnBlock(1), absl::OkStatus());
  EXPECT_EQ(ReclaimedBlocks(), 0);
  EXPECT_EQ(storage_.QuarantinedBlocks(), 1);

  // A device this small gives up one block, not all of them.
  ASSERT_EQ(ReturnBlock(2), absl::OkStatus());
  EXPECT_EQ(ReclaimedBlocks(), 1);
  EXPECT_EQ(storage_.QuarantinedBlocks(), 1);
}

TEST_F(TxCleanerPipelineTestPeer, RemotePublicationFailureDoesNotDelaySource) {
  PreparePromotion();
  // Root validation and publication can fail after the destination owner
  // has latched a write failure. Neither failure invalidates the source.
  promotion_scan_result_ = RemotePublicationError(
      absl::DataLossError("grouped root validation failed"));
  EXPECT_TRUE(absl::IsDataLoss(Promote()));
  promotion_scan_result_ = RemotePublicationError(
      absl::InvalidArgumentError("grouped root publication failed"));
  EXPECT_TRUE(absl::IsInvalidArgument(Promote()));
  promotion_scan_result_ = absl::OkStatus();
  EXPECT_EQ(Promote(), absl::OkStatus());
  EXPECT_EQ(promotion_scans_, 3);
}

TEST_F(TxCleanerPipelineTestPeer, UnreadableBlockWaitsForCooldown) {
  PreparePromotion();
  promotion_scan_result_ = absl::UnknownError("fixture read failure");
  EXPECT_TRUE(absl::IsFailedPrecondition(Promote()));
  EXPECT_TRUE(absl::IsFailedPrecondition(Promote()));
  EXPECT_EQ(promotion_scans_, 1);

  // The next attempt after the cooldown can succeed and ends the wait.
  promotion_scan_result_ = absl::OkStatus();
  ASSERT_TRUE(storage_.ConfigureTxCleanerCooldown(1).ok());
  std::this_thread::sleep_for(std::chrono::milliseconds(5));
  EXPECT_EQ(Promote(), absl::OkStatus());
  EXPECT_EQ(Promote(), absl::OkStatus());
  EXPECT_EQ(promotion_scans_, 2);
}

TEST_F(TxCleanerPipelineTestPeer, ReadyBlockDoesNotWaitForARefill) {
  PrepareFullDevice();
  StartRefill();
  ReleaseCapacityBlock();
  StartCapacity(0);
  EXPECT_TRUE(PumpUntil([&] { return CapacityDone(0); }));
  // The next writer finds only the reserve and needs the result of the refill.
  StartCapacity(1);
  for (unsigned round = 0; round < 20; ++round) Pump();
  EXPECT_FALSE(CapacityDone(1));
  ReleaseCapacityBlock();
  FinishRefill();
  ASSERT_TRUE(PumpUntil([&] { return CapacityTasksDone(); }));
  EXPECT_TRUE(CapacityResult(0).ok());
  EXPECT_TRUE(CapacityResult(1).ok());
}

TEST_F(TxCleanerPipelineTestPeer, RefusedReadDoesNotStartTheCooldown) {
  PreparePromotion();
  // A busy device refused the read. The block itself is fine.
  promotion_scan_result_ = absl::UnavailableError("fixture device is busy");
  EXPECT_TRUE(absl::IsFailedPrecondition(Promote()));
  promotion_scan_result_ = absl::OkStatus();
  EXPECT_EQ(Promote(), absl::OkStatus());
  EXPECT_EQ(promotion_scans_, 2);
}

TEST_F(TxCleanerPipelineTestPeer, DefragRetriesARefusedRead) {
  promotion_scan_result_ = absl::UnavailableError("fixture device is busy");
  QueueDefrag();
  EXPECT_TRUE(PumpUntil([&] { return promotion_scans_ >= 3; }));
  // Writers do not wait for a device that keeps refusing.
  EXPECT_TRUE(PumpUntil([&] { return WritersIgnoreDefrag(); }));
  promotion_scan_result_ = absl::OkStatus();
  EXPECT_TRUE(PumpUntil([&] { return DefragIdle(); }));
  EXPECT_FALSE(WritersIgnoreDefrag());
}

TEST_F(TxCleanerPipelineTestPeer, DefragRetriesARefusedReadOfAFullerBlock) {
  // Tomb Raider queues such blocks when memory is short. The usual limit is
  // half of the bytes.
  promotion_scan_result_ = absl::UnavailableError("fixture device is busy");
  QueueDefrag(/*live_bytes=*/700, /*max_live_permille=*/875);
  EXPECT_TRUE(PumpUntil([&] { return promotion_scans_ >= 2; }));
  promotion_scan_result_ = absl::OkStatus();
  EXPECT_TRUE(PumpUntil([&] { return DefragIdle(); }));
}

TEST_F(TxCleanerPipelineTestPeer, WritersWaitForDefragAfterARefusedRead) {
  promotion_scan_result_ = absl::UnavailableError("fixture device is busy");
  pause_promotion_scan_ = true;
  QueueDefrag();
  ASSERT_TRUE(PumpUntil([&] { return promotion_scans_ == 1; }));
  // The device refuses the first read and accepts the second, which is slow.
  ResumePromotionScan();
  pause_promotion_scan_ = true;
  ASSERT_TRUE(PumpUntil([&] { return promotion_scans_ == 2; }));
  promotion_scan_result_ = absl::OkStatus();
  const auto slow =
      std::chrono::steady_clock::now() + std::chrono::milliseconds(150);
  EXPECT_TRUE(
      PumpUntil([&] { return std::chrono::steady_clock::now() >= slow; }));
  EXPECT_FALSE(WritersIgnoreDefrag());
  ResumePromotionScan();
  EXPECT_TRUE(PumpUntil([&] { return DefragIdle(); }));
}

TEST_F(TxCleanerPipelineTestPeer, DefragDoesNotRetryOtherReadErrors) {
  promotion_scan_result_ = absl::UnknownError("fixture read failure");
  QueueDefrag();
  EXPECT_TRUE(PumpUntil([&] { return DefragIdle(); }));
  EXPECT_EQ(promotion_scans_, 1);
}

TEST_F(TxCleanerPipelineTestPeer, ShutdownReadsUnreadableBlockOnceMore) {
  PreparePromotion();
  promotion_scan_result_ = absl::UnknownError("fixture read failure");
  EXPECT_TRUE(absl::IsFailedPrecondition(Promote()));
  // The cooldown does not hold up the drain, and one more failure ends it.
  EXPECT_TRUE(absl::IsFailedPrecondition(DrainAtShutdown()));
  EXPECT_EQ(promotion_scans_, 2);

  // The block is readable again before the cooldown ends.
  promotion_scan_result_ = absl::OkStatus();
  EXPECT_EQ(PromoteAtShutdown(), absl::OkStatus());
  EXPECT_EQ(promotion_scans_, 3);
}

TEST_F(TxCleanerPipelineTestPeer, UnreadableBlockDoesNotStopOthersOrWrites) {
  PreparePromotion();
  ResetPromotionSource(7, 2);
  promotion_scan_result_ = absl::UnknownError("fixture read failure");

  EXPECT_EQ(CleanWithRealRound(), absl::OkStatus());
  EXPECT_EQ(promotion_scans_, 2);
  EXPECT_EQ(TxBlocks(), 2);
  EXPECT_EQ(PrepareWrite(), absl::OkStatus());
}

TEST_F(TxCleanerPipelineTestPeer, BlockNamingDamagedKeyDoesNotStopRetirement) {
  ASSERT_TRUE(storage_.ConfigureTxCleanerCooldown(0).ok());
  PreparePromotionWithSpaceForOne();
  // Loading a separately stored key with a damaged header reports this.
  FailScanOfFirstBlock(
      absl::AbortedError("record does not match in-memory location"));

  EXPECT_EQ(CleanerRound(), absl::OkStatus());
  EXPECT_EQ(promotion_scans_, 2);
  EXPECT_EQ(ReclaimedBlocks(), 1);
  EXPECT_EQ(TxBlocks(), 1);
}

TEST_F(TxCleanerPipelineTestPeer, UnreadableBacklogIsPolledSlowly) {
  PreparePromotion();
  promotion_scan_result_ = absl::UnknownError("fixture read failure");
  StartRealRunner();

  ASSERT_TRUE(PumpUntil([&] { return !retry_delays_.empty(); }));
  EXPECT_EQ(retry_delays_.front(), 1000);
  EXPECT_EQ(promotion_scans_, 1);
}

TEST_F(TxCleanerPipelineTestPeer, RoundsThatFreeNothingBecomeRarer) {
  AddLiveBacklog();
  round_ = [this] {
    if (rounds_ == 4) WantCleanerRound();
    if (rounds_ == 6) CompleteBacklog();
    return absl::OkStatus();
  };
  RequestCleaning();

  ASSERT_TRUE(PumpUntil([&] { return DriverIdle(); }));
  // The request made during the fourth round ends the pause behind it.
  EXPECT_EQ(retry_delays_, (std::vector<std::uint64_t>{50, 100, 200, 400, 50}));
}

TEST_F(TxCleanerPipelineTestPeer, RollbackInvalidatesCompletedPromotion) {
  PreparePromotion();
  EXPECT_EQ(Promote(), absl::OkStatus());

  RewindPromotionIndex();

  EXPECT_EQ(Promote(), absl::OkStatus());
  EXPECT_EQ(Promote(), absl::OkStatus());
  EXPECT_EQ(promotion_scans_, 2);
}

TEST_F(TxCleanerPipelineTestPeer, FailedAbortStopsTheServer) {
  PreparePromotion();
  TxShardWrites writes;
  writes.txid_ = 1;
  // The block was allocated again after this record was written into it.
  writes.retirements_.push_back({.block_id_ = 1,
                                 .allocation_epoch_ = 6,
                                 .total_disk_bytes_ = 128,
                                 .aborted_auxiliary_ = true});

  auto abort = storage_.FinishTxLocal(writes, /*rollback=*/true);
  StartTask(abort, 0);
  ASSERT_TRUE(PumpUntil([&] { return abort.done(); }));

  EXPECT_TRUE(absl::IsInternal(std::move(abort).TakeResult()));
  EXPECT_TRUE(storage_.RuntimeFailureLatched());
}

TEST_F(TxCleanerPipelineTestPeer, ReusedAllocationRequiresFreshPromotion) {
  PreparePromotion();
  EXPECT_EQ(Promote(), absl::OkStatus());

  ResetPromotionSource(8);

  EXPECT_TRUE(absl::IsFailedPrecondition(Promote(7)));
  EXPECT_EQ(promotion_scans_, 1);
  EXPECT_EQ(Promote(8), absl::OkStatus());
  EXPECT_EQ(Promote(8), absl::OkStatus());
  EXPECT_EQ(promotion_scans_, 2);
}

TEST_F(TxCleanerPipelineTestPeer,
       CompletedScanStillWaitsForPendingRelocationDurability) {
  PreparePromotion();
  EXPECT_EQ(Promote(), absl::OkStatus());
  OwePromotionFence();

  auto task = Promotion();
  StartPromotion(task);
  EXPECT_FALSE(task.done());
  EXPECT_EQ(promotion_scans_, 1);
  EXPECT_TRUE(HasPromotionFence());

  CompletePromotionFence();
  EXPECT_EQ(FinishPromotion(task), absl::OkStatus());
  EXPECT_FALSE(HasPromotionFence());
  EXPECT_EQ(promotion_scans_, 1);
}

TEST_F(TxCleanerPipelineTestPeer,
       FailedRelocationFenceKeepsDebtAndPreventsScanProof) {
  PreparePromotion();
  OwePromotionFence();
  auto failed = Promotion();
  StartPromotion(failed);
  EXPECT_FALSE(failed.done());
  EXPECT_EQ(promotion_scans_, 1);

  FailPromotionFence(true);
  EXPECT_TRUE(absl::IsInternal(FinishPromotion(failed)));
  EXPECT_TRUE(HasPromotionFence());
  FailPromotionFence(false);

  auto retry = Promotion();
  StartPromotion(retry);
  EXPECT_FALSE(retry.done());
  EXPECT_EQ(promotion_scans_, 2);
  CompletePromotionFence();
  EXPECT_EQ(FinishPromotion(retry), absl::OkStatus());
  EXPECT_FALSE(HasPromotionFence());
  EXPECT_EQ(Promote(), absl::OkStatus());
  EXPECT_EQ(promotion_scans_, 2);
}

#else

TEST(TxCleanerPipelineTestPeer, RequiresFaultHooks) {
  GTEST_SKIP() << "Cleaner scheduling tests require Debug or test fault hooks";
}

#endif

}  // namespace lavik::storage
