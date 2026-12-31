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

#include "impl.h"
#include "lavik/metrics.h"

namespace lavik::storage {

namespace {

bool CheckPayloadOnKeyOwner(const RecordHeader& record) noexcept {
  // These keys are contained in the header; routing and deciding
  // whether the record is still current need no payload bytes. Extent/key
  // manifests and transaction/group records retain the eager validation path.
  return record.kind_ == RecordKind::kValue &&
         record.value_type_ == ValueType::kString && !record.key_indirect_ &&
         !record.external_ && !record.grouped_ && !record.auxiliary_group_ &&
         record.txid_ == 0;
}

}  // namespace

void StorageEngine::Impl::SpawnExtentReclaim(
    WorkerStore& store, std::shared_ptr<const std::vector<ExtentRef>> extents) {
  active_extent_reclaims_.fetch_add(1, std::memory_order_acq_rel);
  store.worker_->Spawn(ReclaimExtentsCounted(&store, std::move(extents)));
}

Task<absl::Status> StorageEngine::Impl::ReclaimExtentsCounted(
    WorkerStore* store, std::shared_ptr<const std::vector<ExtentRef>> extents) {
  struct ReclaimGuard {
    Impl* engine_ = nullptr;
    ~ReclaimGuard() {
      engine_->active_extent_reclaims_.fetch_sub(1, std::memory_order_acq_rel);
    }
  } guard{this};
  absl::Status status = co_await ReclaimExtents(store, std::move(extents));
  if (!status.ok()) {
    // Most callers detach this task and have nobody to receive its result; the
    // failure must therefore fail-stop storage rather than masquerade as
    // reusable capacity.
    LatchRuntimeFailure(*store);
    spdlog::error("worker[{}] extent reclaim failed: {}", store->worker_->id(),
                  status.message());
  }
  co_return status;
}

Task<absl::StatusOr<bool>> StorageEngine::Impl::ReclaimExtentLocal(
    WorkerStore& store, ExtentRef ref) {
  while (true) {
    co_await store.store_state_mutex_.Lock();
    BlockState* state = FindBlockState(store, ref.block_id_);
    if (state == nullptr || !state->allocated_ ||
        state->allocation_epoch_ != ref.allocation_epoch_) {
      store.store_state_mutex_.Unlock(*store.worker_);
      co_return false;
    }
    if (state->kind_ != BlockKind::kPayloadExtent) {
      store.store_state_mutex_.Unlock(*store.worker_);
      co_return absl::Status(absl::StatusCode::kInternal,
                             "extent reclaim found a record block");
    }
    state->live_bytes_ = 0;
    if (state->pin_count() != 0 || state->freeing_) {
      store.store_state_mutex_.Unlock(*store.worker_);
      absl::Status waited = co_await bycorf::SleepFor(
          *store.worker_, std::chrono::milliseconds(1));
      if (!waited.ok()) {
        co_return waited;
      }
      continue;
    }
    state->freeing_ = true;
    store.store_state_mutex_.Unlock(*store.worker_);

    co_await store.store_state_mutex_.Lock();
    BlockState* current = FindBlockState(store, ref.block_id_);
    bool freed = false;
    if (current != nullptr &&
        current->allocation_epoch_ == ref.allocation_epoch_) {
      DestroyBlockState(store, ref.block_id_);
      freed = true;
    }
    store.store_state_mutex_.Unlock(*store.worker_);
    co_return freed;
  }
}

Task<absl::Status> StorageEngine::Impl::ReclaimExtents(
    WorkerStore* store, std::shared_ptr<const std::vector<ExtentRef>> extents) {
  if (extents == nullptr) {
    co_return absl::OkStatus();
  }
  std::vector<ReservedBlock> released;
  released.reserve(extents->size());
  for (const ExtentRef& ref : *extents) {
    // Retiring an extent means touching its BlockState, which only its owner
    // may do. Looking it up locally instead used to find nothing and skip in
    // silence, leaking every extent block that had drifted to another owner;
    // nothing else reclaims them, since extent blocks are not defrag
    // candidates.
    const std::uint16_t owner = BlockOwner(ref.block_id_);
    if (owner >= worker_count_) {
      continue;
    }
    // if/else, not ?:, to keep the two co_awaits in separate full
    // expressions (GCC coroutine frame-slot aliasing).
    absl::StatusOr<bool> freed = false;
    if (owner == store->worker_->id()) {
      freed = co_await ReclaimExtentLocal(*store, ref);
    } else {
      freed = co_await bycorf::SubmitTaskTo(
          owner, [this, owner, ref]() -> Task<absl::StatusOr<bool>> {
            co_return co_await ReclaimExtentLocal(*stores_[owner], ref);
          });
    }
    if (!freed.ok()) {
      co_return freed.status();
    }
    if (*freed) {
      released.push_back({ref.block_id_, ref.allocation_epoch_});
    }
  }
  absl::Status returned = co_await ReturnColdBlocks(std::move(released));
  if (!returned.ok()) {
    co_return returned;
  }
  space_reclaim_generation_.fetch_add(1, std::memory_order_release);
  co_return absl::OkStatus();
}

void StorageEngine::Impl::UnpinBlock(WorkerStore& store, BlockState& state,
                                     std::uint64_t block_id) {
  const auto old = state.pins_.fetch_sub(1, std::memory_order_acq_rel);
  assert((old & BlockState::kPinMask) != 0);
  if ((old & BlockState::kPinMask) != 1) return;
  if (old & BlockState::kRemoteClosed)
    store.block_pin_progress_.NotifyAll(*store.worker_);
  if (state.release_pending_) ReleaseStagingBuffer(store, state, block_id);
  MaybeQueueDefrag(store, block_id);
}

void StorageEngine::Impl::UnpinRemoteBlock(BlockState& state, unsigned owner,
                                           std::uint64_t block_id) {
  const auto old = state.pins_.fetch_sub(1, std::memory_order_acq_rel);
  assert((old & BlockState::kPinMask) != 0);
  if (old != (BlockState::kRemoteClosed | 1)) return;
  // This is only a maintenance hint, not an allocation-specific release.
  // Re-evaluate the current allocation on its owner, so a delayed message is
  // harmless even after reuse. The stable store context needs no heap receipt
  // that could leak when teardown drains I/O after the event loops stop.
  bycorf::PostNotification(
      bycorf::ThisWorker().cross_core_, owner,
      {stores_[owner].get(), block_id,
       [](void* ctx, std::uint64_t id) noexcept {
         auto& store = *static_cast<WorkerStore*>(ctx);
         auto& engine = *store.engine_;
         store.block_pin_progress_.NotifyAll(*store.worker_);
         auto* state = engine.FindBlockState(store, id);
         if (!state || state->pin_count() != 0) return;
         if (state->release_pending_) ReleaseStagingBuffer(store, *state, id);
         engine.MaybeQueueDefrag(store, id);
       }});
}

void StorageEngine::Impl::MaybeQueueDefrag(WorkerStore& store,
                                           std::uint64_t block_id,
                                           std::uint64_t max_live_permille) {
  BlockState* state = FindBlockState(store, block_id);
  if (state == nullptr || !state->allocated_ || state->defrag_queued_ ||
      state->defragging_ || state->freeing_ || state->release_pending_)
    return;
  if (state->in_memory_ ||
      (state->kind_ != BlockKind::kRecords &&
       state->kind_ != BlockKind::kIndirectKeys) ||
      state->flush_queued_ || state->flush_in_progress_ ||
      IsActiveBlock(store, block_id) ||
      state->committed_bytes_ <= kBlockHeaderBytes) {
    // A deferred staging-buffer release may have closed admission even for
    // a block that is not a compaction candidate. Do not strand it closed.
    state->OpenRemotePins();
    return;
  }
  const std::uint64_t used = state->committed_bytes_ - kBlockHeaderBytes;
  // Preserve the integer-rounded threshold: floor(1000 * live / used) <= limit
  // is exactly 1000 * live < (limit + 1) * used for positive used. Both
  // products fit in uint64_t, so candidate checks need no division or rounding
  // change.
  std::uint64_t limit = std::max<std::uint64_t>(
      max_live_permille, defrag_live_limit_.load(std::memory_order_relaxed));
  // Every moved long key waits for its own flush, so its new record starts on
  // a new page. Such a record is larger than half a page. A move out of a
  // fuller block could therefore need as much space as it frees, and the new
  // block would qualify again without end.
  if (state->kind_ == BlockKind::kIndirectKeys)
    limit = std::min(limit, kDefragMaxLivePermille);
  if (static_cast<std::uint64_t>(state->live_bytes_) * 1000 >=
      used * (limit + 1)) {
    state->OpenRemotePins();
    return;
  }
  // Mark pending maintenance before testing the count. The last remote
  // unpin then posts the retry that used to be lost for overwritten blocks.
  state->CloseRemotePins();
  if (state->pin_count() != 0) return;
  state->defrag_queued_ = true;
  QueueDefragBlock(store, block_id);
  RequestDefrag(store);
}

void StorageEngine::Impl::NoteRevivedBlocksLocal(
    WorkerStore& store, const absl::flat_hash_set<std::uint64_t>& blocks) {
  ++store.block_revivals_;
  for (const std::uint64_t block_id : blocks) MaybeQueueDefrag(store, block_id);
}

Task<absl::Status> StorageEngine::Impl::QueueDefragUpTo(
    std::uint64_t max_live_permille) {
  for (unsigned worker = 0; worker < worker_count_; ++worker) {
    (void)co_await bycorf::SubmitTo(worker, [this, worker, max_live_permille] {
      WorkerStore& store = *stores_[worker];
      ForEachOwnedBlock(store, [&](std::uint64_t block_id, BlockState&) {
        MaybeQueueDefrag(store, block_id, max_live_permille);
      });
      return absl::OkStatus();
    });
  }
  co_return absl::OkStatus();
}

Task<absl::StatusOr<bool>> StorageEngine::Impl::RaiseDefragLiveLimit(
    std::uint32_t limit, std::uint32_t* raised_to) {
  const auto next = std::upper_bound(kDefragLiveLimits.begin(),
                                     kDefragLiveLimits.end(), limit);
  // The last limit is visible before its candidates have all been queued.
  // At the ceiling only observe the flag, so exhausted writers cannot keep
  // each other retrying by claiming a raise that none of them can perform.
  const bool at_limit = next == kDefragLiveLimits.end();
  if (at_limit
          ? defrag_limit_raising_.load(std::memory_order_acquire)
          : defrag_limit_raising_.exchange(true, std::memory_order_acq_rel)) {
    absl::Status waited = co_await bycorf::SleepFor(
        *bycorf::ThisWorker().self_, std::chrono::milliseconds(1));
    if (!waited.ok()) co_return waited;
    if (raised_to != nullptr) {
      *raised_to = std::max(*raised_to,
                            defrag_live_limit_.load(std::memory_order_acquire));
    }
    co_return true;
  }
  if (at_limit) co_return false;
  std::uint32_t current = defrag_live_limit_.load(std::memory_order_acquire);
  bool advanced = false;
  while (current < *next) {
    if (defrag_live_limit_.compare_exchange_weak(current, *next,
                                                 std::memory_order_acq_rel,
                                                 std::memory_order_acquire)) {
      advanced = true;
      break;
    }
  }
  if (advanced) {
    spdlog::info("defrag: space is short, compacting blocks up to {}% live",
                 *next / 10.0);
    (void)co_await QueueDefragUpTo(*next);
  }
  defrag_limit_raising_.store(false, std::memory_order_release);
  if (raised_to != nullptr) {
    *raised_to = std::max(*raised_to, advanced ? *next : current);
  }
  co_return true;
}

Task<absl::Status> StorageEngine::Impl::ConfigureDefrag(
    DefragConfigUpdate update) {
  co_return co_await bycorf::SubmitTo(0, [this, update] {
    switch (update.action_) {
      case DefragConfigAction::kPause:
        defrag_config_.paused_.store(true, std::memory_order_release);
        return absl::OkStatus();
      case DefragConfigAction::kResume:
        if (defrag_config_.paused_.exchange(false, std::memory_order_acq_rel)) {
          for (std::size_t device_index = 0; device_index < devices_.size();
               ++device_index) {
            stores_[0]->worker_->SpawnBackground(
                WakeQueuedDefrags(device_index));
          }
        }
        return absl::OkStatus();
      case DefragConfigAction::kMaxActivePerDevice: {
        if (update.value_ == 0 ||
            update.value_ > kDefragReserveBlocksPerDevice) {
          return absl::Status(
              absl::StatusCode::kInvalidArgument,
              "defrag concurrency must be between 1 and the per-device "
              "reserve");
        }
        const unsigned requested = static_cast<unsigned>(update.value_);
        const unsigned previous =
            defrag_config_.max_active_per_device_.exchange(
                requested, std::memory_order_acq_rel);
        if (requested > previous) {
          for (std::size_t device_index = 0; device_index < devices_.size();
               ++device_index) {
            stores_[0]->worker_->SpawnBackground(
                WakeQueuedDefrags(device_index));
          }
        }
        return absl::OkStatus();
      }
      case DefragConfigAction::kBlockSleep:
        if (update.value_ > std::numeric_limits<std::uint32_t>::max()) {
          return absl::Status(absl::StatusCode::kInvalidArgument,
                              "invalid defrag block sleep");
        }
        defrag_config_.block_sleep_ms_.store(
            static_cast<std::uint32_t>(update.value_),
            std::memory_order_release);
        return absl::OkStatus();
      case DefragConfigAction::kRecordSleep:
        if (update.value_ > std::numeric_limits<std::uint32_t>::max()) {
          return absl::Status(absl::StatusCode::kInvalidArgument,
                              "invalid defrag record sleep");
        }
        defrag_config_.record_sleep_us_.store(
            static_cast<std::uint32_t>(update.value_),
            std::memory_order_release);
        return absl::OkStatus();
    }
    return absl::Status(absl::StatusCode::kInvalidArgument,
                        "invalid defrag configuration action");
  });
}

bool StorageEngine::Impl::TryAcquireDefragPermit(std::size_t device_index) {
  if (defrag_config_.paused_.load(std::memory_order_acquire)) {
    return false;
  }
  std::atomic<unsigned>& device_active =
      device_allocators_[device_index]->active_defrags_;
  unsigned active = device_active.load(std::memory_order_acquire);
  while (active < defrag_config_.max_active_per_device_.load(
                      std::memory_order_acquire)) {
    if (device_active.compare_exchange_weak(active, active + 1,
                                            std::memory_order_acq_rel,
                                            std::memory_order_acquire)) {
      active_defrags_.fetch_add(1, std::memory_order_acq_rel);
      return true;
    }
  }
  return false;
}

void StorageEngine::Impl::ReleaseDefragPermit(std::size_t device_index) {
  device_allocators_[device_index]->active_defrags_.fetch_sub(
      1, std::memory_order_acq_rel);
  active_defrags_.fetch_sub(1, std::memory_order_acq_rel);
}

Task<absl::Status> StorageEngine::Impl::StartQueuedDefrag(
    unsigned worker_id, std::size_t device_index) {
  WorkerStore& store = *stores_[worker_id];
  if (!store.defrag_waiting_ || store.defrag_waiting_device_ != device_index) {
    ReleaseDefragPermit(device_index);
    co_return absl::OkStatus();
  }
  store.defrag_waiting_ = false;
  SetDefragPending(false);
  if (shutdown_flush_requested_.load(std::memory_order_acquire) ||
      store.defrag_running_ || store.defrag_queue_.empty() ||
      DeviceIndexForBlock(store.defrag_queue_.front()) != device_index) {
    ReleaseDefragPermit(device_index);
    RequestDefrag(store);
    co_return absl::OkStatus();
  }
  store.defrag_running_ = true;
  SetDefragActive(true);
  store.active_defrag_device_ = device_index;
  store.worker_->SpawnBackground(DefragOne(&store));
  co_return absl::OkStatus();
}

Task<absl::Status> StorageEngine::Impl::WakeQueuedDefrags(
    std::size_t device_index) {
  while (TryAcquireDefragPermit(device_index)) {
    std::uint16_t worker_id = 0;
    if (!defrag_ready_by_device_[device_index].try_dequeue(worker_id)) {
      ReleaseDefragPermit(device_index);
      co_return absl::OkStatus();
    }
    device_allocators_[device_index]->pending_defrags_.fetch_sub(
        1, std::memory_order_acq_rel);
    absl::Status started;
    if (worker_id == bycorf::ThisWorker().id_) {
      started = co_await StartQueuedDefrag(worker_id, device_index);
    } else {
      started = co_await bycorf::SubmitTaskTo(
          worker_id, [this, worker_id, device_index]() -> Task<absl::Status> {
            co_return co_await StartQueuedDefrag(worker_id, device_index);
          });
    }
    if (!started.ok()) {
      ReleaseDefragPermit(device_index);
      co_return started;
    }
  }
  co_return absl::OkStatus();
}

void StorageEngine::Impl::QueueDefragBlock(WorkerStore& store,
                                           std::uint64_t block_id) {
  store.defrag_queue_.push_back(block_id);
  if (store.defrag_queue_counted_)
    device_allocators_[DeviceIndexForBlock(block_id)]
        ->queued_defrag_blocks_.fetch_add(1, std::memory_order_release);
}

std::uint64_t StorageEngine::Impl::PopDefragBlock(WorkerStore& store) {
  const auto block_id = store.defrag_queue_.front();
  store.defrag_queue_.pop_front();
  if (store.defrag_queue_counted_)
    device_allocators_[DeviceIndexForBlock(block_id)]
        ->queued_defrag_blocks_.fetch_sub(1, std::memory_order_release);
  return block_id;
}

bool StorageEngine::Impl::PublishDefragRequest(WorkerStore& store,
                                               std::size_t device_index,
                                               std::uint16_t worker_id) {
  auto& pending = device_allocators_[device_index]->pending_defrags_;
  // A consumer can take the request immediately. Reserve its count once
  // across both attempts, and roll it back if neither reaches the queue.
  pending.fetch_add(1, std::memory_order_acq_rel);
  const auto enqueue = [&] {
#if LAVIK_FAULTS_ENABLED
    if (store.defrag_enqueue_failures_for_test_ != 0) {
      --store.defrag_enqueue_failures_for_test_;
      return false;
    }
#endif
    return defrag_ready_by_device_[device_index].enqueue(worker_id);
  };
  const bool published = enqueue() || enqueue();
  // Every candidate in this FIFO depends on the same worker request.
  // On failure retain the blocks locally but withdraw their contribution
  // until a later request succeeds. Normal pass handoffs need no scan.
  if (devices_.size() > 1 && published != store.defrag_queue_counted_) {
    for (const auto block : store.defrag_queue_) {
      auto& count =
          device_allocators_[DeviceIndexForBlock(block)]->queued_defrag_blocks_;
      if (published)
        count.fetch_add(1, std::memory_order_release);
      else
        count.fetch_sub(1, std::memory_order_release);
    }
    store.defrag_queue_counted_ = published;
  }
  if (!published) pending.fetch_sub(1, std::memory_order_acq_rel);
  return published;
}

void StorageEngine::Impl::RequestDefrag(WorkerStore& store) {
  if (store.defrag_running_ || store.defrag_waiting_) return;
  if (store.defrag_queue_.empty()) {
    store.defrag_queue_counted_ = false;
    return;
  }
  if (shutdown_flush_requested_.load(std::memory_order_acquire)) return;
  const std::size_t device_index =
      DeviceIndexForBlock(store.defrag_queue_.front());
  store.defrag_waiting_ = true;
  SetDefragPending(true);
  store.defrag_waiting_device_ = device_index;
  if (!PublishDefragRequest(store, device_index, store.worker_->id())) {
    store.defrag_waiting_ = false;
    SetDefragPending(false);
    spdlog::error("worker[{}] failed to enqueue defrag request for device {}",
                  store.worker_->id(), devices_[device_index].id_);
    return;
  }
  store.worker_->SpawnBackground(WakeQueuedDefrags(device_index));
}

unsigned StorageEngine::Impl::PendingDefrags() const noexcept {
  unsigned pending = 0;
  for (const auto& device : device_allocators_)
    pending += device->pending_defrags_.load(std::memory_order_acquire);
  return pending;
}

bool StorageEngine::Impl::DefragCanReclaim(
    std::span<const std::size_t> devices) const noexcept {
  constexpr auto kPatience = std::chrono::milliseconds(100);
  const bool paused = defrag_config_.paused_.load(std::memory_order_acquire);
  for (const auto index : devices) {
    const auto& device = *device_allocators_[index];
    // The permit is acquired before either count drops. Check active last
    // so the handoff cannot hide a runnable pass.
    const bool pending =
        !paused && device.pending_defrags_.load(std::memory_order_acquire) != 0;
    const bool candidate =
        !paused && devices_.size() > 1 &&
        device.queued_defrag_blocks_.load(std::memory_order_acquire) != 0;
    const bool active =
        device.active_defrags_.load(std::memory_order_acquire) != 0;
    if (!pending && !candidate && !active) continue;
    // A pass that keeps retrying without output space must not prevent FULL.
    const std::chrono::steady_clock::duration since{
        device.defrag_starved_since_.load(std::memory_order_acquire)};
    if (since.count() != 0 &&
        std::chrono::steady_clock::now().time_since_epoch() - since >=
            kPatience)
      continue;
    return true;
  }
  return false;
}

void StorageEngine::Impl::FinishDefragPass(WorkerStore& store, bool starved) {
  const std::size_t completed_device = store.active_defrag_device_;
  store.defrag_running_ = false;
  SetDefragActive(false);
  // Queue this worker's next candidate before releasing the active permit,
  // so foreground allocation never observes a false no-reclaim gap.
  RequestDefrag(store);
  if (!starved)
    space_reclaim_generation_.fetch_add(1, std::memory_order_release);
  ReleaseDefragPermit(completed_device);
  store.worker_->SpawnBackground(WakeQueuedDefrags(completed_device));
}

Task<absl::Status> StorageEngine::Impl::DefragForSpace(WorkerStore& store,
                                                       TombRaiderRound& round) {
  auto full = co_await FindFullDevices();
  if (full.workers_.empty() || !TombRaiderRoundValid(round, &store) ||
      defrag_config_.paused_.load(std::memory_order_acquire))
    co_return absl::OkStatus();

  // Try cheaper sources first without raising the ordinary admission limit.
  // A single snapshot prevents repeatedly copying our own output. Only a
  // record block can release the older versions that keep tombstones alive.
  constexpr std::array<unsigned, 4> limits{900, 950, 975, 995};
  std::array<std::vector<ReservedBlock>, limits.size()> candidates;
  const auto eligible = [&](const BlockState& state, std::uint64_t id) {
    return state.kind_ == BlockKind::kRecords && !state.in_memory_ &&
           !state.freeing_ && !state.release_pending_ &&
           !state.defrag_queued_ && !state.defragging_ &&
           !state.flush_queued_ && !state.flush_in_progress_ &&
           state.committed_bytes_ > kBlockHeaderBytes &&
           !IsActiveBlock(store, id);
  };
  const auto qualifies = [](const BlockState& state, std::uint64_t limit) {
    return std::uint64_t{state.live_bytes_} * 1000 <=
           (state.committed_bytes_ - kBlockHeaderBytes) * limit;
  };
  ForEachOwnedBlock(store, [&](std::uint64_t id, BlockState& state) {
    if (!full.devices_[DeviceIndexForBlock(id)] || !eligible(state, id)) return;
    for (std::size_t i = 0; i < limits.size(); ++i) {
      if (qualifies(state, limits[i])) {
        candidates[i].push_back({id, state.allocation_epoch_});
        break;
      }
    }
  });

  for (std::size_t i = 0; i < limits.size(); ++i) {
    for (const auto& source : candidates[i]) {
      if (!TombRaiderRoundValid(round, &store) ||
          defrag_config_.paused_.load(std::memory_order_acquire))
        co_return absl::OkStatus();
      const auto id = source.block_id_;
      const auto device = DeviceIndexForBlock(id);
      if (!full.devices_[device]) continue;
      auto* state = FindBlockState(store, id);
      if (!state || state->allocation_epoch_ != source.allocation_epoch_ ||
          !eligible(*state, id) || !qualifies(*state, limits[i]) ||
          state->pin_count() != 0)
        continue;
      // The worker has one defrag buffer. Give normal queued work priority
      // and never enqueue a backlog of dense blocks behind it.
      if (store.defrag_running_ || store.defrag_waiting_ ||
          !store.defrag_queue_.empty() || !TryAcquireDefragPermit(device))
        co_return absl::OkStatus();
      store.defrag_running_ = true;
      store.active_defrag_device_ = device;
      SetDefragActive(true);
      auto status = co_await DefragOne(&store, &round, id);
      if (!status.ok()) co_return status;
      // Free blocks are owned by the allocator. Its comfortable flag changes
      // on allocation, so it can lag the retirement we just completed.
      full = co_await FindFullDevices();
      if (full.workers_.empty()) co_return absl::OkStatus();
    }
  }
  co_return absl::OkStatus();
}

Task<absl::Status> StorageEngine::Impl::DefragOne(WorkerStore* store,
                                                  TombRaiderRound* round,
                                                  std::uint64_t candidate) {
  if (round == nullptr) {
    if (store->defrag_queue_.empty()) {
      FinishDefragPass(*store);
      co_return absl::OkStatus();
    }
    candidate = PopDefragBlock(*store);
  }
  BlockState* candidate_state = FindBlockState(*store, candidate);
  if (candidate_state == nullptr) {
    FinishDefragPass(*store);
    co_return absl::OkStatus();
  }
  candidate_state->defrag_queued_ = false;

  absl::Status status = co_await CleanBlockLocked(*store, candidate, round);
  if (round && absl::IsCancelled(status)) {
    FinishDefragPass(*store);
    co_return status;
  }
  if (status.ok()) {
    RecordDefragMetric(DefragMetricResult::kSuccess);
  } else if (status.code() == absl::StatusCode::kResourceExhausted) {
    RecordDefragMetric(DefragMetricResult::kResourceExhausted);
  } else {
    RecordDefragMetric(DefragMetricResult::kFailure);
  }
  if (!status.ok()) {
    spdlog::error("worker[{}] defrag block {} failed: {}", store->worker_->id(),
                  candidate, status.message());
  }
  const bool starved = status.code() == absl::StatusCode::kResourceExhausted;
  std::uint32_t block_sleep_ms =
      defrag_config_.block_sleep_ms_.load(std::memory_order_acquire);
  if (starved) {
    std::chrono::steady_clock::rep not_starved = 0;
    device_allocators_[store->active_defrag_device_]
        ->defrag_starved_since_.compare_exchange_strong(
            not_starved,
            std::chrono::steady_clock::now().time_since_epoch().count(),
            std::memory_order_acq_rel);
    MaybeQueueDefrag(*store, candidate);
    // Each attempt reads the whole block again.
    constexpr std::uint32_t kStarvedSleepMs = 10;
    block_sleep_ms = std::max(block_sleep_ms, kStarvedSleepMs);
  }
  if (round != nullptr) {
    // Both pacing settings apply to this pass. Allow population changes
    // to cancel even a long configured delay.
    block_sleep_ms = std::max(
        block_sleep_ms,
        tomb_raider_config_.block_sleep_ms_.load(std::memory_order_relaxed));
    while (block_sleep_ms && TombRaiderRoundValid(*round, store)) {
      const auto delay = std::min(block_sleep_ms, 100u);
      if (!(co_await bycorf::SleepFor(*store->worker_,
                                      std::chrono::milliseconds(delay)))
               .ok())
        break;
      block_sleep_ms -= delay;
    }
  } else if (block_sleep_ms != 0 &&
             !shutdown_flush_requested_.load(std::memory_order_acquire)) {
    // Hold the device permit during an asynchronous cooldown. This paces the
    // device rather than merely delaying this worker while another worker
    // immediately takes its place. SleepFor suspends only this background
    // coroutine; it never blocks the worker thread.
    (void)co_await bycorf::SleepFor(*store->worker_,
                                    std::chrono::milliseconds(block_sleep_ms));
  }
  FinishDefragPass(*store, starved);
  co_return status;
}

Task<absl::Status> StorageEngine::Impl::DefragRecordCheckpoint(
    WorkerStore& store) {
  const std::uint32_t sleep_us =
      defrag_config_.record_sleep_us_.load(std::memory_order_acquire);
  if (sleep_us != 0) {
    co_return co_await bycorf::SleepFor(*store.worker_,
                                        std::chrono::microseconds(sleep_us));
  }
  co_await bycorf::Yield(*store.worker_);
  co_return absl::OkStatus();
}

absl::Status StorageEngine::Impl::RelocationWriteError(
    const WorkerStore& destination, absl::Status failure) {
  if (destination.write_failed_)
    failure.SetPayload(kRelocationWriteFailure, absl::Cord());
  return failure;
}

Task<absl::StatusOr<std::optional<RelocationDurabilityFence>>>
StorageEngine::Impl::RelocateIfCurrent(unsigned key_owner, std::string_view key,
                                       std::string_view value,
                                       const RecordHeader& record,
                                       const RecordLocation& source_location,
                                       bool clear_txid) {
  // Only the transaction cleaner, after verifying durable commit decisions,
  // may remove a source tag. Ordinary GC has no live receipt to preserve it.
  if (!clear_txid && record.txid_ != 0) {
    co_return absl::InvalidArgumentError(
        "tagged records require a live transaction receipt");
  }
  WorkerStore& key_store = *stores_[key_owner];
  co_await key_store.store_state_mutex_.Lock();
  UnlockGuard write_unlock(&key_store.store_state_mutex_, key_store.worker_);

  // Cold recovery rejects current records in disabled DBs. Obsolete records
  // can still occupy old blocks and must not index a nonexistent runtime DB.
  if (record.db_id_ >= options_.database_count_) co_return std::nullopt;
  auto& partition = record.key_indirect_
                        ? PartitionFor(key_store, record.key_id_[0] & 0x3fff)
                        : PartitionForKey(key_store, key);
  if (!partition.indexes_.Get(record.db_id_)) co_return std::nullopt;
  auto& index = partition.indexes_[record.db_id_];
  Digest digest;
  if (record.key_indirect_) {
    // UUID identity and its original-key digest survive physical relocation.
    // Rehashing a multi-megabyte key for every small group dominates GC and
    // the shutdown that joins it, especially in unoptimized builds.
    auto handle = co_await FindIndirectKey(record.key_id_);
    if (!handle.ok()) co_return handle.status();
    digest = (*handle)->digest_;
  } else {
    digest = ComputeDigest(key);
  }
  if (record.auxiliary_group_) {
    const GroupedRecordId id{.prefix_ = record.group_prefix_,
                             .bits_ = record.group_prefix_bits_};
    auto lookup_object = [&]() -> Task<absl::StatusOr<GroupedObject::Handle>> {
      if (EffectiveRecordDbEpoch(partition, record.db_id_) !=
              record.db_epoch_ ||
          partition.replication_epoch_ != record.replication_epoch_) {
        co_return GroupedObject::Handle{};
      }
      auto* root = index.Find(digest, key);
      if (root != nullptr && !root->key_complete()) {
        auto verified =
            co_await FindVerifiedEntry(key_store, index, digest, key);
        if (!verified.ok()) co_return verified.status();
        root = *verified;
      }
      if (root == nullptr || !root->value_.grouped()) {
        co_return GroupedObject::Handle{};
      }
      auto found = partition.grouped_objects_[record.db_id_].Lookup(
          digest, key,
          GroupedObjectVersion{
              .root_ = MaterializeIndexLocation(*root),
              .db_epoch_ = record.db_epoch_,
              .replication_epoch_ = partition.replication_epoch_,
              .index_generation_ =
                  partition.grouped_generations_[record.db_id_],
          });
      if (!found.ok()) co_return found.status();
      if ((*found)->incarnation() != record.group_incarnation_) {
        co_return GroupedObject::Handle{};
      }
      co_return *found;
    };
    auto object = co_await lookup_object();
    if (!object.ok()) co_return object.status();
    if (*object == nullptr) {
      co_return std::optional<RelocationDurabilityFence>{};
    }
    const RecordIndexValue* group = (*object)->FindRecord(id);
    if (group == nullptr ||
        !MaterializeIndexLocation(*group).SamePhysicalRecord(source_location)) {
      co_return std::optional<RelocationDurabilityFence>{};
    }
    const ExtentManifest extents = (*object)->ExtentsFor(id);
    const RelocationSource source{
        .db_epoch_ = record.db_epoch_,
        .replication_epoch_ = partition.replication_epoch_,
        .index_generation_ = key_store.index_generations_[record.db_id_],
        .block_id_ = source_location.block_id(),
        .allocation_epoch_ = source_location.allocation_epoch(),
        .record_offset_ = source_location.record_offset(),
    };
    const GroupRecordWrite descriptor{
        .auxiliary_ = true,
        .incarnation_ = record.group_incarnation_,
        .id_ = id,
        .retired_ = record.group_retired_,
        .batch_txid_ = clear_txid ? 0 : record.group_batch_txid_,
        .prepare_root_ = {},
        .changed_groups_ = {},
    };
    RecordLocation relocated;
    // Like root relocation below, auxiliary relocation must bypass the
    // foreground allocation gate. Salvage may hold the last registered write
    // buffer while a foreground allocator owns that gate and waits for a
    // buffer: joining its queue would prevent either side from completing.
    // Use the defrag disk reserve without joining that gate. Write-slot
    // pressure releases the store lock and joins the shared FIFO; the source
    // is re-resolved below before publishing the relocated group.
    const RecordWriteRequest record_write{
        .key_ = key,
        .value_ = value,
        .digest_ = digest,
        .mutation_sequence_ = record.mutation_sequence_,
        .logical_size_ = record.logical_size_,
        .written_location_ = &relocated,
        .relocation_ = &source,
        .known_partition_ = &partition,
        .group_ = &descriptor,
        .db_id_ = record.db_id_,
        .kind_ = record.kind_,
        .value_type_ = record.value_type_,
        .for_defrag_ = true,
        .unlock_writer_while_waiting_ = false,
        .external_ = record.external_,
        .key_indirect_ = record.key_indirect_,
        .promotion_ = clear_txid,
    };
    absl::Status written =
        co_await WriteRecordLocked(key_store, record_write, extents);
    if (!written.ok())
      co_return RelocationWriteError(key_store, std::move(written));
    // Physical allocation can suspend owner serialization. Re-resolve the
    // incarnation and exact group address afterward; a client update, another
    // relocation or FLUSHDB must not be overwritten by this staged copy.
    object = co_await lookup_object();
    if (!object.ok() || *object == nullptr ||
        (group = (*object)->FindRecord(id)) == nullptr ||
        !MaterializeIndexLocation(*group).SamePhysicalRecord(source_location)) {
      absl::Status dead = co_await MarkRecordDead(RetiredRecordOf(relocated));
      if (!dead.ok()) co_return dead;
      if (!object.ok()) co_return object.status();
      co_return std::optional<RelocationDurabilityFence>{};
    }
    auto replacement = GroupedObject::RelocateGroup(
        *object, id, source_location, relocated, extents);
    if (!replacement.ok()) {
      // A failed metadata admission owns only the new physical record, not
      // another reference to the shared value extents. Leave the old graph
      // current and release that unreachable record without reclaiming data.
      absl::Status dead = co_await MarkRecordDead(RetiredRecordOf(relocated));
      if (!dead.ok()) co_return dead;
      co_return replacement.status();
    }
    absl::Status published = partition.grouped_objects_[record.db_id_].Publish(
        digest, key, *object, std::move(*replacement));
    if (!published.ok()) {
      absl::Status dead = co_await MarkRecordDead(RetiredRecordOf(relocated));
      if (!dead.ok()) co_return dead;
      co_return published;
    }
    LAVIK_MAYBE_CRASH_AT("hash-group-defrag-copy-staged");
    // The salvage caller retains the source block and owes this destination
    // fence before clearing its bitmap bit, just as for a top-level record.
    // Unchanged extent ownership transfers to the new group record.
    absl::Status dead =
        co_await MarkRecordDead(RetiredRecordOf(source_location));
    if (!dead.ok()) co_return dead;
    co_return std::optional<RelocationDurabilityFence>(
        RelocationDurabilityFence{
            .block_id_ = relocated.block_id(),
            .allocation_epoch_ = relocated.allocation_epoch(),
            .block_owner_ = relocated.block_owner(),
            .committed_bytes_ = static_cast<std::uint32_t>(
                relocated.record_offset() + relocated.total_disk_bytes()),
        });
  }
  // The source's physical identity resolves external-key digest collisions
  // without IO. Selection does not suspend under store state, so stop at the
  // first matching record instead of allocating/materializing all candidates.
  RecordIndex::Entry* current = index.FindCandidateIf(
      digest, key, [&](const RecordIndex::Entry& candidate) {
        // Most scanned versions were overwritten into another block or slot.
        // Reject those using the entry itself before materialization follows
        // the current block's metadata and performs its acquire owner load.
        // A matching address still needs the allocation epoch check below:
        // block IDs and offsets may be reused after reclamation.
        if (candidate.value_.block_id() != source_location.block_id() ||
            candidate.value_.record_offset() != source_location.record_offset())
          return false;
        return MaterializeIndexLocation(candidate).SamePhysicalRecord(
            source_location);
      });
  if (current == nullptr) {
    co_return std::optional<RelocationDurabilityFence>{};
  }
  // A source from a flushed database epoch is already condemned: FLUSHDB has
  // published the new epoch and this worker's detach just has not run yet.
  // There is no value in copying it; relocation would retain the source epoch
  // for crash safety and detached-index reclaim will settle its accounting.
  if (EffectiveRecordDbEpoch(partition, record.db_id_) != record.db_epoch_) {
    co_return std::optional<RelocationDurabilityFence>{};
  }
  const bool verify_payload = !record.no_crc_ && CheckPayloadOnKeyOwner(record);
  if (verify_payload &&
      !ValidateRecordPayload(record, std::as_bytes(std::span(value)))) {
    co_return absl::InternalError("payload checksum mismatch during defrag");
  }
  const RelocationSource source{
      .db_epoch_ = record.db_epoch_,
      .replication_epoch_ = partition.replication_epoch_,
      .index_generation_ = key_store.index_generations_[record.db_id_],
      .block_id_ = source_location.block_id(),
      .allocation_epoch_ = source_location.allocation_epoch(),
      .record_offset_ = source_location.record_offset(),
      .verified_payload_checksum_ =
          verify_payload ? std::optional(record.payload_checksum_)
                         : std::nullopt,
  };
  GroupedObject::PreparedHandle grouped_builder;
  std::optional<GroupedObjectIndex::Publication> grouped_publication;
  GroupRecordWrite grouped_descriptor;
  if (record.grouped_) {
    auto object = partition.grouped_objects_[record.db_id_].Lookup(
        key,
        GroupedObjectVersion{
            .root_ = MaterializeIndexLocation(*current),
            .db_epoch_ = record.db_epoch_,
            .replication_epoch_ = partition.replication_epoch_,
            .index_generation_ = partition.grouped_generations_[record.db_id_],
        });
    if (!object.ok()) co_return object.status();
    auto prepared = GroupedObject::PrepareRootRelocation(*object);
    if (!prepared.ok()) co_return prepared.status();
    grouped_builder = std::move(*prepared);
    auto publication =
        partition.grouped_objects_[record.db_id_].PreparePublish(key, *object);
    if (!publication.ok()) co_return publication.status();
    grouped_publication.emplace(std::move(*publication));
    grouped_descriptor.prepared_root_ = &grouped_builder;
    grouped_descriptor.publication_ = &*grouped_publication;
  }
  RecordLocation relocated;
  // Foreground allocation can wait for this defrag pass to reclaim a block
  // while holding the foreground-allocation gate. Relocation must therefore
  // bypass that gate and allocate from the defrag reserve. It can still drop
  // the store lock to wait fairly for a write slot: WriteRecordLocked checks
  // the source's epoch and physical identity again before publication.
  const RecordWriteRequest record_write{
      .key_ = key,
      .value_ = value,
      .digest_ = digest,
      .expire_at_ms_ = record.expire_at_ms_,
      .mutation_sequence_ = record.mutation_sequence_,
      .logical_size_ = record.logical_size_,
      .written_location_ = &relocated,
      .relocation_ = &source,
      .known_partition_ = &partition,
      .group_ = record.grouped_ ? &grouped_descriptor : nullptr,
      .db_id_ = record.db_id_,
      .kind_ = record.kind_,
      .value_type_ = record.value_type_,
      .for_defrag_ = true,
      .unlock_writer_while_waiting_ = false,
      .external_ = record.external_,
      .key_indirect_ = record.key_indirect_,
      .promotion_ = clear_txid,
  };
  absl::Status written = co_await WriteRecordLocked(
      key_store, record_write, ExtentsFor(key_store, current));
  if (written.code() == absl::StatusCode::kAborted) {
    // A client write replaced this key, or FLUSHDB/replica reset replaced the
    // index, while relocation waited for a block. Nothing was written; the
    // source stays uncleaned this pass rather than resurrecting stale state.
    co_return std::optional<RelocationDurabilityFence>{};
  }
  if (!written.ok()) {
    co_return RelocationWriteError(key_store, std::move(written));
  }
  // The index now names the copied record, but its relocation fence has
  // not been awaited. A crash here must still find a complete durable source.
  if (record.grouped_) {
    LAVIK_MAYBE_CRASH_AT("grouped-root-defrag-copy-staged");
  }
  if (record.value_type_ == ValueType::kHash) {
    LAVIK_MAYBE_CRASH_AT("hash-defrag-copy-staged");
  }
  co_return std::optional<RelocationDurabilityFence>(RelocationDurabilityFence{
      .block_id_ = relocated.block_id(),
      .allocation_epoch_ = relocated.allocation_epoch(),
      .block_owner_ = relocated.block_owner(),
      .committed_bytes_ = static_cast<std::uint32_t>(
          relocated.record_offset() + relocated.total_disk_bytes()),
  });
}

Task<absl::Status> StorageEngine::Impl::AwaitRelocationDurableLocal(
    WorkerStore& store, const RelocationDurabilityFence& fence) {
  while (true) {
    co_await store.store_state_mutex_.Lock();
    bool durable = false;
    bool failed = false;
    {
      UnlockGuard unlock(&store.store_state_mutex_, store.worker_);
      BlockState* state = FindBlockState(store, fence.block_id_);
      if (state == nullptr || !state->allocated_ ||
          state->allocation_epoch_ != fence.allocation_epoch_) {
        // The only paths that destroy or reuse a committed block first make
        // every record they retire durable elsewhere (or durably invalidate
        // the whole DB/partition). That guarantee is transitive across a
        // chain of defrag relocations.
        durable = true;
      } else if (StagingSlot* staging = StagingFor(store, *state);
                 staging == nullptr) {
        // A records block loses its staging buffer only after its committed
        // header is durable.
        durable = !state->in_memory_ && !state->flush_in_progress_;
      } else if (staging->durable_bytes_ >= fence.committed_bytes_) {
        durable = true;
      } else {
        RequestFlush(store, fence.block_id_);
      }
      failed = store.write_failed_ || RuntimeFailureLatched();
    }
    if (failed) {
      co_return absl::Status(
          absl::StatusCode::kInternal,
          "storage write failed while flushing defrag relocation");
    }
    if (durable) {
      co_return absl::OkStatus();
    }
    if (store.worker_->stop_requested())
      co_return absl::CancelledError("worker stopped before durability fence");
    // Unlock only enqueues another coroutine; it does not run it inline.
    // No suspension separates the predicate above from registering this
    // owner-local wait, so a flush cannot notify in between and get lost.
    // A wake may describe another block or an older snapshot of this block:
    // always recheck the full fence and failure state before returning.
    co_await LatencyWaitAwaiter(store.durability_progress_.Wait(),
                                LatencyResource::kDurability);
  }
}

Task<absl::Status> StorageEngine::Impl::AwaitRelocationDurable(
    const RelocationDurabilityFence& fence) {
  if (fence.block_owner_ >= worker_count_) {
    co_return absl::Status(absl::StatusCode::kInternal,
                           "defrag relocation has an invalid block owner");
  }
  WorkerStore& owner = *stores_[fence.block_owner_];
  if (fence.block_owner_ == bycorf::ThisWorker().id_) {
    co_return co_await AwaitRelocationDurableLocal(owner, fence);
  }
  co_return co_await bycorf::SubmitTaskTo(
      fence.block_owner_, [this, fence]() -> Task<absl::Status> {
        co_return co_await AwaitRelocationDurableLocal(
            *stores_[fence.block_owner_], fence);
      });
}

namespace {

// Deduplicated by destination (block, epoch, owner), keeping the highest
// staged boundary — awaiting that covers every lower one.
void MergeRelocationFences(std::vector<RelocationDurabilityFence>* into,
                           const std::vector<RelocationDurabilityFence>& from) {
  for (const RelocationDurabilityFence& fence : from) {
    bool merged = false;
    for (RelocationDurabilityFence& existing : *into) {
      if (existing.block_id_ == fence.block_id_ &&
          existing.allocation_epoch_ == fence.allocation_epoch_ &&
          existing.block_owner_ == fence.block_owner_) {
        existing.committed_bytes_ =
            std::max(existing.committed_bytes_, fence.committed_bytes_);
        merged = true;
        break;
      }
    }
    if (!merged) {
      into->push_back(fence);
    }
  }
}

}  // namespace

Task<absl::Status> StorageEngine::Impl::CleanBlockLocked(
    WorkerStore& store, std::uint64_t block_id, TombRaiderRound* round) {
  BlockState* source_ptr = FindBlockState(store, block_id);
  if (source_ptr == nullptr) {
    co_return absl::OkStatus();
  }
  BlockState& source = *source_ptr;
  source.CloseRemotePins();
  struct Reopen {
    Impl* engine_;
    WorkerStore& store_;
    std::uint64_t id_;
    std::uint64_t epoch_;
    ~Reopen() {
      auto* state = engine_->FindBlockState(store_, id_);
      if (state && state->allocation_epoch_ == epoch_ && !state->freeing_ &&
          !state->defragging_ && !state->defrag_queued_ &&
          state->pin_count() == 0)
        state->OpenRemotePins();
    }
  } reopen{this, store, block_id, source.allocation_epoch_};
  if (!source.allocated_ || source.defragging_ || source.in_memory_ ||
      source.pin_count() != 0 || source.flush_queued_ ||
      source.flush_in_progress_ || IsActiveBlock(store, block_id)) {
    co_return absl::OkStatus();
  }
  source.defragging_ = true;
  const std::uint64_t revivals = store.block_revivals_;
  const auto [source_file_id, source_block_offset] = FileOffset(block_id);

  // live_bytes counts exactly the index entries naming this block, so zero
  // means nothing here is reachable and the salvage pass is a provable no-op:
  // every record it decoded would find its key either absent from the index
  // or pointing at a different physical record, so RelocateIfCurrent would
  // rewrite nothing and the live_bytes re-check below would still see zero.
  // Skipping reaches the same free path under the same precondition, without
  // reading 8 MiB and CRC-checking every record in it. FLUSHDB empties whole
  // blocks at once, which is where this dominates.
  if (source.live_bytes_ != 0) {
    absl::Status salvaged;
    if (source.kind_ == BlockKind::kIndirectKeys)
      salvaged = co_await SalvageIndirectKeys(store, block_id);
    else
      salvaged = co_await SalvageBlockRecords(
          store, block_id, source, source_file_id, source_block_offset,
          store.buffers_.maintenance_read_buffer(MaintenanceReadKind::kDefrag),
          nullptr,
          /*stop_on_shutdown=*/false, round);
    if (!salvaged.ok()) {
      source.defragging_ = false;
      co_return salvaged;
    }
  }

  // Do not clear the source block's allocation bitmap bit until every
  // relocation ever made out of it — this pass's and any failed earlier
  // pass's — is covered by a durable destination header. If the process dies
  // while waiting, recovery still scans the source; if it dies afterwards,
  // recovery skips it or selects the higher-sequence relocation.
  if (auto owed = store.pending_relocation_fences_.find(block_id);
      owed != store.pending_relocation_fences_.end()) {
    std::vector<RelocationDurabilityFence> fences = std::move(owed->second);
    store.pending_relocation_fences_.erase(owed);
    for (std::size_t i = 0; i < fences.size(); ++i) {
      absl::Status durable = co_await AwaitRelocationDurable(fences[i]);
      if (!durable.ok()) {
        // Re-stash the unconfirmed remainder for the next pass.
        std::vector<RelocationDurabilityFence> remainder(
            fences.begin() + static_cast<std::ptrdiff_t>(i), fences.end());
        MergeRelocationFences(&store.pending_relocation_fences_[block_id],
                              remainder);
        source.defragging_ = false;
        co_return durable;
      }
    }
  }

  {
    co_await store.store_state_mutex_.Lock();
    UnlockGuard write_unlock(&store.store_state_mutex_, store.worker_);
    if (source.live_bytes_ != 0) {
      source.defragging_ = false;
      // Replaced records stay live until their successors are durable, which
      // queues the block again. A rollback during this pass could not queue it.
      if (store.block_revivals_ != revivals) MaybeQueueDefrag(store, block_id);
      co_return absl::OkStatus();
    }
    source.freeing_ = true;
  }
  co_return co_await ReleaseEmptyBlock(store, block_id, source);
}

Task<absl::Status> StorageEngine::Impl::SalvageBlockRecords(
    WorkerStore& store, std::uint64_t block_id, BlockState& source,
    std::uint32_t source_file_id, std::uint64_t source_block_offset,
    FixedBuffer block_data,
    std::shared_ptr<const absl::flat_hash_set<std::uint64_t>> committed_txids,
    bool stop_on_shutdown, TombRaiderRound* round) {
  const std::size_t device_index = DeviceIndexForBlock(block_id);
  absl::Status admitted = co_await AdmitRelocation(
      store, device_index,
      committed_txids != nullptr ? AllocationPurpose::kPromotion
                                 : AllocationPurpose::kDefrag);
  if (!admitted.ok()) co_return admitted;
  struct RelocationGuard {
    std::atomic<unsigned>& active_;
    ~RelocationGuard() { active_.fetch_sub(1, std::memory_order_release); }
  } relocation{device_allocators_[device_index]->active_relocations_};
  // Bound maintenance I/O in flight on the foreground device queue. An 8 MiB
  // request can fan out into many NVMe commands before a later client read is
  // submitted. Await each aligned chunk so foreground reads can interleave,
  // while retaining the same immutable full-block image for record validation
  // and relocation. Registration belongs to the original workspace; each
  // subrange retains its registered index and stays within that workspace.
  // Startup validates the shared flush setting against direct-I/O alignment.
  const std::size_t read_chunk_bytes = options_.flush_size_bytes_;
  const bool registered = store.buffers_.workspace_registered(block_data);
  for (std::size_t offset = 0; offset < kStorageBlockBytes;
       offset += read_chunk_bytes) {
    FixedBuffer chunk{
        .data_ = block_data.data_ + offset,
        .size_ = std::min(read_chunk_bytes, kStorageBlockBytes - offset),
        .index_ = block_data.index_,
    };
    auto read = co_await ReadStorageBuffer(
        *store.worker_, store.files_[source_file_id], chunk, registered,
        source_block_offset + offset);
    if (!read.ok() || *read != chunk.size_) {
      if (!read.ok()) NoteReadError(block_id, read.status());
      source.defragging_ = false;
      co_return read.ok() ? absl::Status(absl::StatusCode::kInternal,
                                         "short block read during defrag")
                          : read.status();
    }
  }

  // Every fence this pass produces is deposited into the store's per-block
  // debt on every exit path (the destructor runs on error returns too): a
  // pass that fails midway has already moved records, and forgetting their
  // fences let a later pass durably free the source before those copies
  // were flushed — records that were durable before defrag died with it.
  std::vector<RelocationDurabilityFence> durability_fences;
  struct FenceDebt {
    WorkerStore* store_;
    std::uint64_t block_id_;
    std::vector<RelocationDurabilityFence>* fences_;
    ~FenceDebt() {
      if (!fences_->empty()) {
        MergeRelocationFences(&(*store_).pending_relocation_fences_[block_id_],
                              *fences_);
      }
    }
  } fence_debt{&store, block_id, &durability_fences};
  std::uint32_t record_offset = kBlockHeaderBytes;
  while (record_offset < source.committed_bytes_) {
    if (stop_on_shutdown &&
        shutdown_flush_requested_.load(std::memory_order_acquire)) {
      // Online Tx promotion runs inside PeriodicFlush. Finish the current
      // relocation, then give that coroutine back to the shutdown drain rather
      // than walking a whole block of long keys. FenceDebt retains any copies
      // already made, and the source allocation remains live until they are
      // durable. Explicit checkpoint promotion must still finish the block.
      co_return absl::CancelledError(
          "online transaction cleaner yielding to shutdown");
    }
    // Shutdown and a full sync wait for the round, and with a record sleep one
    // block can take minutes. Copies already made stay in FenceDebt as above.
    if (round != nullptr && !TombRaiderRoundValid(*round, &store))
      co_return absl::CancelledError("tomb raider round is no longer valid");
    // live_bytes is updated on this worker between salvage resumptions. Zero
    // proves that no index entry names any record in the source block.
    if (source.live_bytes_ == 0) {
      break;
    }
    const std::optional<std::uint32_t> next = NextRecordOffset(
        block_data.data_, record_offset, source.committed_bytes_);
    if (!next.has_value()) {
      source.defragging_ = false;
      co_return absl::Status(absl::StatusCode::kInternal,
                             "corrupt committed record during defrag");
    }
    if (*next != record_offset) {
      record_offset = *next;
      continue;
    }
    RecordHeader record{};
    std::string_view disk_key;
    std::span<const std::byte> record_bytes(
        block_data.data_ + record_offset,
        source.committed_bytes_ - record_offset);
    if (!DecodeRecordHeader(record_bytes, &record, &disk_key) ||
        record.allocation_epoch_ != source.allocation_epoch_ ||
        record_offset + record.total_disk_bytes_ > source.committed_bytes_) {
      source.defragging_ = false;
      co_return absl::Status(absl::StatusCode::kInternal,
                             "corrupt committed record during defrag");
    }
    // A record from a flushed database epoch is unreachable. Its header is
    // sufficient to advance safely; do not checksum a large payload or read
    // a shared extent chain that can no longer affect recovery.
    // Native replica candidates use per-partition mapped epochs, so their
    // eligibility is checked on the key owner after resolving the parent key.
    if (!replica_loading_.load(std::memory_order_acquire) &&
        record.kind_ != RecordKind::kTxCommit &&
        DbEpoch(record.db_id_) != record.db_epoch_) {
      record_offset += record.total_disk_bytes_;
      if (defrag_config_.record_sleep_us_.load(std::memory_order_acquire) ==
          0) {
        co_await bycorf::Yield(*store.worker_);
      } else {
        absl::Status paced = co_await DefragRecordCheckpoint(store);
        if (!paced.ok()) {
          source.defragging_ = false;
          co_return paced;
        }
      }
      continue;
    }
    const std::byte* payload_data =
        block_data.data_ + record_offset + record.header_bytes_;
    const auto payload =
        std::span<const std::byte>(payload_data, record.payload_bytes_);
    // An obsolete inline string cannot become a recovery winner through this
    // pass. Let its key owner prove that it is still current before spending
    // CPU on the payload; the immutable scan buffer stays alive across that
    // await. Every copied payload with a CRC is checked before writing.
    if (!CheckPayloadOnKeyOwner(record) &&
        !ValidateRecordPayload(record, payload)) {
      source.defragging_ = false;
      co_return absl::Status(absl::StatusCode::kInternal,
                             "payload checksum mismatch during defrag");
    }
    if (record.kind_ == RecordKind::kTxCommit) {
      if (committed_txids == nullptr) {
        source.defragging_ = false;
        co_return absl::InternalError(
            "ordinary records block contains a TxCommit");
      }
      // Commit decisions are not key-index locations, so they have no packed
      // runtime type state to construct. Keep them in place until every
      // tagged winner needing this decision has a durable untagged copy.
      record_offset += record.total_disk_bytes_;
      continue;
    }
    std::string loaded_key;
    if (record.key_indirect_) [[unlikely]] {
      auto handle = co_await FindIndirectKey(record.key_id_);
      if (!handle.ok()) co_return handle.status();
      auto original = co_await LoadIndirectKey(**handle);
      if (!original.ok()) co_return original.status();
      loaded_key = std::move(*original);
      if (loaded_key.size() != record.key_bytes_)
        co_return absl::DataLossError("indirect key length mismatch");
      disk_key = loaded_key;
    }

    RecordLocation source_location(
        block_id, record.mutation_sequence_, record.allocation_epoch_,
        record.expire_at_ms_, static_cast<std::uint32_t>(record.logical_size_),
        RecordLocation::PackedMetadata::Encode(
            record_offset, record.total_disk_bytes_, store.worker_->id(),
            record.external_, record.key_indirect_, false, false,
            record.txid_ != 0 && record.kind_ != RecordKind::kTxCommit,
            record.kind_, record.value_type_, record.expire_at_ms_ != 0,
            record.grouped_));
    if (record.external_) {
      const std::uint64_t extent_bytes = record.logical_size_;
      auto decoded =
          DecodeManifest(payload, extent_bytes,
                         record.kind_ != RecordKind::kValue ||
                             (record.value_type_ == ValueType::kString &&
                              !record.grouped_ && !record.auxiliary_group_));
      if (!decoded.ok()) {
        source.defragging_ = false;
        co_return decoded.status();
      }
    }

    if (committed_txids != nullptr &&
        (!committed_txids->contains(record.txid_) ||
         (record.group_batch_txid_ != 0 &&
          !committed_txids->contains(record.group_batch_txid_)))) {
      // No complete durable decision: never turn this record into an
      // unconditional txid-zero recovery winner. Rollback/accounting will make
      // it dead; if it is still charged, the Tx block remains unreclaimable.
      record_offset += record.total_disk_bytes_;
      continue;
    }
    // The UUID embeds the validated Redis slot; do not rescan the original
    // long key to route each auxiliary record to the same owner.
    const unsigned key_owner =
        record.key_indirect_ ? (record.key_id_[0] & 0x3fff) % worker_count_
                             : OwnerForKey(disk_key);
    // Relocation is awaited before advancing this scan. Both the immutable
    // block buffer and loaded_key remain owned by this frame until the local
    // or remote writer finishes, so borrowing avoids allocating/copying every
    // payload, including records the index will reject as already obsolete.
    const std::string_view key = disk_key;
    const std::string_view value(reinterpret_cast<const char*>(payload_data),
                                 record.payload_bytes_);
    absl::StatusOr<std::optional<RelocationDurabilityFence>> relocated(
        std::optional<RelocationDurabilityFence>{});
    if (key_owner == store.worker_->id()) {
      relocated = co_await RelocateIfCurrent(key_owner, key, value, record,
                                             source_location,
                                             committed_txids != nullptr);
    } else {
      relocated = co_await bycorf::SubmitTaskTo(
          key_owner,
          [this, key_owner, key, value, record, source_location,
           promote = committed_txids != nullptr]() mutable
              -> Task<
                  absl::StatusOr<std::optional<RelocationDurabilityFence>>> {
            co_return co_await RelocateIfCurrent(key_owner, key, value, record,
                                                 source_location, promote);
          });
    }
    if (!relocated.ok()) {
      source.defragging_ = false;
      co_return relocated.status();
    }
    if (relocated->has_value()) {
      if (!committed_txids)
        device_allocators_[device_index]->NoteDefragProgress();
      const RelocationDurabilityFence& fence = **relocated;
      auto existing = std::find_if(
          durability_fences.begin(), durability_fences.end(),
          [&](const RelocationDurabilityFence& candidate) {
            return candidate.block_owner_ == fence.block_owner_ &&
                   candidate.block_id_ == fence.block_id_ &&
                   candidate.allocation_epoch_ == fence.allocation_epoch_;
          });
      if (existing == durability_fences.end()) {
        durability_fences.push_back(fence);
      } else {
        existing->committed_bytes_ =
            std::max(existing->committed_bytes_, fence.committed_bytes_);
      }
    }
    record_offset += record.total_disk_bytes_;
    // With record_sleep_us=0 this is the cooperative background-budget
    // checkpoint. A positive value forces an asynchronous pause after every
    // record, smoothing one block's CPU, cross-core, and device-I/O burst.
    // The ordinary budget checkpoint is an awaiter and needs no nested task
    // frame. Allocate the sleep coroutine only for explicitly paced defrag.
    if (defrag_config_.record_sleep_us_.load(std::memory_order_acquire) == 0) {
      co_await bycorf::Yield(*store.worker_);
    } else {
      absl::Status paced = co_await DefragRecordCheckpoint(store);
      if (!paced.ok()) {
        source.defragging_ = false;
        co_return paced;
      }
    }
  }
  co_return absl::OkStatus();
}

Task<absl::Status> StorageEngine::Impl::ReleaseEmptyBlock(
    WorkerStore& store, std::uint64_t block_id, BlockState& source) {
  source.CloseRemotePins();
  while (source.pin_count() != 0) co_await store.block_pin_progress_.Wait();

  // The durable allocation bitmap is authoritative during recovery. Retire
  // the runtime state before publishing the block to cold_free so another
  // worker cannot allocate it while its old owner still names it. A bitmap
  // write failure fail-stops the allocator, so this block cannot be reused
  // in the ambiguous state.
  const auto allocation_epoch = source.allocation_epoch_;
  const bool written = source.committed_bytes_ > kBlockHeaderBytes;
  absl::Status returned;
  {
    const bool record_block = source.kind_ == BlockKind::kRecords;
    if (record_block) ++store.pending_record_block_retirements_;
    struct RetirementGuard {
      WorkerStore& store_;
      bool record_block_;
      ~RetirementGuard() {
        if (record_block_) --store_.pending_record_block_retirements_;
      }
    } retirement{store, record_block};
    DestroyBlockState(store, block_id);
    std::vector<ReservedBlock> blocks{
        {block_id, written ? allocation_epoch : 0}};
    returned = co_await ReturnColdBlocks(std::move(blocks));
  }
  if (returned.ok()) {
    // The source's cleared allocation bit is now durable while its stale
    // records are still on disk — the exact window the relocation durability
    // fence exists to protect. Crash-safety tests arm this point.
    LAVIK_MAYBE_CRASH_AT("defrag-source-retired");
    // Dropping these handles is safe only after the allocation bit is durable.
    auto released = co_await ReleaseIndirectKeyReferences(store, block_id,
                                                          allocation_epoch);
    if (!released.ok()) {
      LatchRuntimeFailure(store);
      co_return released;
    }
    auto deferred = store.deferred_dependent_extent_reclaims_.find(block_id);
    if (deferred != store.deferred_dependent_extent_reclaims_.end()) {
      std::vector<ExtentManifest> manifests = std::move(deferred->second);
      store.deferred_dependent_extent_reclaims_.erase(deferred);
      for (const ExtentManifest& manifest : manifests) {
        SpawnExtentReclaim(store, manifest);
      }
    }
  }
  co_return returned;
}

}  // namespace lavik::storage
