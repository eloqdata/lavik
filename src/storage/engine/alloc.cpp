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

#include "absl/cleanup/cleanup.h"
#include "impl.h"
#include "lavik/error_detail.h"
#include "lavik/fault_pause.h"
#include "lavik/object_store/database_archive.h"

namespace lavik::storage {

#if LAVIK_FAULTS_ENABLED
namespace {
// Armed after fixture startup so unrelated recovery epoch writes remain real.
bool EpochIoFails(std::string_view kind, std::size_t device_index) {
  const char* file = std::getenv("LAVIK_EPOCH_IO_FAIL_FILE");
  return file != nullptr && ::access(file, F_OK) == 0 &&
         fault_injection::MatchesNth("LAVIK_EPOCH_IO_FAIL_KIND", kind,
                                     "LAVIK_EPOCH_IO_FAIL_DEVICE",
                                     device_index + 1);
}
}  // namespace
#endif

ZeroHeaderBuffer::~ZeroHeaderBuffer() {
  if (data_ != nullptr) {
    bycorf::FreeStorageBuffer(const_cast<std::byte*>(data_),
                              kDirectIoAlignment);
  }
}

absl::Status ZeroHeaderBuffer::Init(bycorf::WorkerId owner) {
  if (initialized()) return absl::OkStatus();
  bool fail = false;
  LAVIK_FAULT_INJECT(if (const char* worker = std::getenv(
                             "LAVIK_FAIL_ZERO_HEADER_BUFFER_ALLOCATION")) {
    fail = std::string_view(worker) == std::to_string(owner);
  });
  auto* data = fail ? nullptr
                    : static_cast<std::byte*>(bycorf::AllocateStorageBuffer(
                          kBlockHeaderBytes, kDirectIoAlignment));
  if (data == nullptr) {
    return absl::ResourceExhaustedError(
        "worker " + std::to_string(owner) +
        " zero header buffer allocation failed: requested " +
        std::to_string(kBlockHeaderBytes) + " bytes (" +
        (bycorf::SpdkStorageEnabled() ? "SPDK DMA" : "aligned") + ")");
  }
  std::fill_n(data, kBlockHeaderBytes, std::byte{0});
  data_ = data;
  charge_.Account(owner + 1, kBlockHeaderBytes);
  return absl::OkStatus();
}

DeviceAllocator::~DeviceAllocator() {
  if (metadata_write_buffer_.data_ != nullptr) {
    bycorf::FreeStorageBuffer(metadata_write_buffer_.data_, kDirectIoAlignment);
  }
}

absl::Status DeviceAllocator::InitMetadataWriteBuffer(std::uint64_t device_id) {
  if (metadata_write_buffer_.data_ != nullptr) return absl::OkStatus();
  bool fail = false;
  LAVIK_FAULT_INJECT(if (const char* device = std::getenv(
                             "LAVIK_FAIL_DEVICE_METADATA_BUFFER_ALLOCATION")) {
    fail = std::string_view(device) == std::to_string(device_id);
  });
  auto* data = fail ? nullptr
                    : static_cast<std::byte*>(bycorf::AllocateStorageBuffer(
                          kBlockHeaderBytes, kDirectIoAlignment));
  if (data == nullptr) {
    return absl::ResourceExhaustedError(
        "device " + std::to_string(device_id) +
        " metadata write buffer allocation failed: requested " +
        std::to_string(kBlockHeaderBytes) + " bytes (" +
        (bycorf::SpdkStorageEnabled() ? "SPDK DMA" : "aligned") + ")");
  }
  metadata_write_buffer_ = {.data_ = data, .size_ = kBlockHeaderBytes};
  metadata_write_buffer_charge_.Account(owner_ + 1, kBlockHeaderBytes);
  return absl::OkStatus();
}

std::size_t StorageEngine::Impl::DeviceIndexForBlock(
    std::uint64_t block_id) const noexcept {
  const std::size_t device_index = DeviceIdForBlock(block_id);
  assert(device_index < devices_.size());
  assert(devices_[device_index].id_ == device_index);
  return device_index;
}

bool StorageEngine::Impl::BitmapBit(const DeviceAllocator& allocator,
                                    std::uint32_t local_block) noexcept {
  const std::size_t byte_index = local_block / 8;
  const unsigned bit_index = local_block % 8;
  return (std::to_integer<unsigned>(allocator.scan_bitmap_[byte_index]) &
          (1U << bit_index)) != 0;
}

void StorageEngine::Impl::SetBitmapBit(DeviceAllocator& allocator,
                                       std::uint32_t local_block) noexcept {
  const std::size_t byte_index = local_block / 8;
  const unsigned bit_index = local_block % 8;
  allocator.scan_bitmap_[byte_index] |= static_cast<std::byte>(1U << bit_index);
}

void StorageEngine::Impl::ClearBitmapBit(DeviceAllocator& allocator,
                                         std::uint32_t local_block) noexcept {
  const std::size_t byte_index = local_block / 8;
  const unsigned bit_index = local_block % 8;
  allocator.scan_bitmap_[byte_index] &=
      static_cast<std::byte>(~(1U << bit_index));
}

Task<absl::Status> StorageEngine::Impl::PersistBitmapPages(
    std::size_t device_index, DeviceAllocator& allocator,
    std::vector<std::size_t> page_indexes, bool archive) {
  assert(bycorf::ThisWorker().id_ == allocator.owner_);
  if (page_indexes.empty()) {
    co_return absl::OkStatus();
  }
  std::sort(page_indexes.begin(), page_indexes.end());
  page_indexes.erase(std::unique(page_indexes.begin(), page_indexes.end()),
                     page_indexes.end());
  WorkerStore& store = *stores_[allocator.owner_];
  FixedBuffer buffer = allocator.metadata_write_buffer_;
  buffer.size_ = kDirectIoAlignment;
  const StorageDevice& device = devices_[device_index];
  auto& bitmap =
      archive ? allocator.checkpoint_bitmap_ : allocator.scan_bitmap_;
  auto& states =
      archive ? allocator.checkpoint_bitmap_pages_ : allocator.bitmap_pages_;
  const auto kind = archive ? MetadataPageKind::kArchiveDirtyBitmap
                            : MetadataPageKind::kScanBitmap;
  const auto base =
      archive ? CheckpointBitmapMetadataOffset(device.capacity_blocks_)
              : kScanBitmapMetadataOffset;
  std::vector<MetadataPageState> committed;
  committed.reserve(page_indexes.size());
  for (const std::size_t page_index : page_indexes) {
    if (page_index >= states.size()) {
      co_return absl::Status(absl::StatusCode::kInternal,
                             "bitmap page index is out of range");
    }
    const std::size_t byte_offset = page_index * kMetadataPagePayloadBytes;
    const std::size_t payload_bytes =
        std::min(kMetadataPagePayloadBytes, bitmap.size() - byte_offset);
    const MetadataPageState current = states[page_index];
    if (current.generation_ == UINT64_MAX)
      co_return absl::ResourceExhaustedError("bitmap generation exhausted");
    const std::uint8_t next_slot = current.active_slot_ == 0 ? 1 : 0;
    const std::uint64_t next_generation = current.generation_ + 1;
    std::span<std::byte, kDirectIoAlignment> output(buffer.data_,
                                                    kDirectIoAlignment);
    EncodeMetadataPage(
        kind, static_cast<std::uint32_t>(page_index), next_generation,
        std::span<const std::byte>(bitmap.data() + byte_offset, payload_bytes),
        output);
    auto written = co_await WriteStorageBuffer(
        *store.worker_, store.files_[device.file_index_], output,
        store.buffers_.workspace_registered(buffer), buffer,
        MetadataPageSlotOffset(base, page_index, next_slot));
    if (!written.ok() || *written != kDirectIoAlignment) {
      co_return written.ok() ? absl::Status(absl::StatusCode::kInternal,
                                            "short bitmap metadata write")
                             : written.status();
    }
    committed.push_back(MetadataPageState{
        .generation_ = next_generation,
        .active_slot_ = next_slot,
    });
  }
  absl::Status synced = co_await SyncStorageFile(
      *store.worker_, store.files_[device.file_index_]);
  if (!synced.ok()) {
    co_return synced;
  }
  for (std::size_t i = 0; i < page_indexes.size(); ++i) {
    states[page_indexes[i]] = committed[i];
  }
  co_return absl::OkStatus();
}

Task<absl::Status> StorageEngine::Impl::SetArchiveDirty(std::uint64_t id,
                                                        bool dirty) {
  auto owner = device_allocators_[DeviceIndexForBlock(id)]->owner_;
  if (owner == bycorf::ThisWorker().id_)
    co_return co_await SetArchiveDirtyLocal(id, dirty);
  co_return co_await bycorf::SubmitTaskTo(
      owner, [this, id, dirty]() { return SetArchiveDirtyLocal(id, dirty); });
}

Task<absl::Status> StorageEngine::Impl::SetArchiveDirtyLocal(std::uint64_t id,
                                                             bool dirty) {
  const auto device = DeviceIndexForBlock(id);
  auto& allocator = *device_allocators_[device];
  co_await allocator.mutex_.Lock();
  UnlockGuard unlock(&allocator.mutex_, stores_[allocator.owner_]->worker_);
  if (allocator.failed_) co_return *allocator.failed_;
  const auto local = LocalBlockId(id);
  auto& byte = allocator.checkpoint_bitmap_[local / 8];
  const auto mask = std::byte(1u << (local % 8));
  if (((byte & mask) != std::byte{}) == dirty) co_return absl::OkStatus();
  if (dirty)
    byte |= mask;
  else
    byte &= ~mask;
  // Keep the A/B writer serialized through sync. Another block sharing
  // this page must never overwrite the last durable copy while this one
  // is still in flight on a different worker.
  std::vector<std::size_t> pages{(local / 8) / kMetadataPagePayloadBytes};
  auto status =
      co_await PersistBitmapPages(device, allocator, std::move(pages), true);
  if (!status.ok()) {
    allocator.failed_ = status;
    LatchRuntimeFailure();
  }
  co_return status;
}

Task<absl::Status> StorageEngine::Impl::InvalidateActivatedBlockHeadersLocal(
    std::size_t device_index, std::span<const std::uint64_t> block_ids) {
  if (block_ids.empty()) {
    co_return absl::OkStatus();
  }
  DeviceAllocator& allocator = *device_allocators_[device_index];
  assert(bycorf::ThisWorker().id_ == allocator.owner_);
  WorkerStore& store = *stores_[allocator.owner_];
  const StorageDevice& device = devices_[device_index];
  // Immutable across awaits, including concurrent clears for other devices on
  // this owner. The allocator mutex still protects allocation publication.
  const FixedBuffer buffer = store.zero_header_.io_buffer();
  absl::Status status = absl::OkStatus();
  for (const std::uint64_t block_id : block_ids) {
    assert(DeviceIndexForBlock(block_id) == device_index);
    auto written = co_await WriteStorageBuffer(
        *store.worker_, store.files_[device.file_index_],
        store.zero_header_.bytes(), store.buffers_.workspace_registered(buffer),
        buffer, LocalBlockOffset(block_id));
    if (!written.ok() || *written != kBlockHeaderBytes) {
      status = written.ok()
                   ? absl::Status(absl::StatusCode::kInternal,
                                  "short activated-block header invalidation")
                   : written.status();
      break;
    }
  }
  if (status.ok()) {
    status = co_await SyncStorageFile(*store.worker_,
                                      store.files_[device.file_index_]);
  }
  co_return status;
}

Task<absl::Status> StorageEngine::Impl::RefillReadyBlocksLocal(
    std::size_t device_index, DeviceAllocator& allocator) {
  assert(bycorf::ThisWorker().id_ == allocator.owner_);
  constexpr std::size_t kActivationBatchBlocks = 256;
  const StorageDevice& device = devices_[device_index];
  std::vector<std::uint64_t> activated;
  activated.reserve(kActivationBatchBlocks);
  // Reuse reclaimed blocks before touching new offsets. Besides bounding the
  // physical footprint of sparse file-backed devices under overwrite-heavy
  // workloads, this makes blocks released by replication backlog trimming
  // immediately useful to both foreground writes and the next backlog batch.
  while (activated.size() < kActivationBatchBlocks &&
         !allocator.cold_free_.empty()) {
    const std::uint64_t block_id = allocator.cold_free_.back();
    allocator.cold_free_.pop_back();
    // A reader that joined another one's I/O can report its error late.
    if (!QuarantineLocal(device_index, allocator, block_id))
      activated.push_back(block_id);
  }
  while (activated.size() < kActivationBatchBlocks &&
         allocator.next_pristine_ < device.capacity_blocks_) {
    const std::uint32_t local =
        static_cast<std::uint32_t>(allocator.next_pristine_++);
    activated.push_back(MakeBlockId(device.id_, local));
  }
  if (activated.empty()) {
    co_return absl::OkStatus();
  }
  allocator.activating_blocks_ += activated.size();
  struct ActivatingGuard {
    std::size_t* count_;
    std::size_t amount_;
    ~ActivatingGuard() {
      if (count_ != nullptr) *count_ -= amount_;
    }
    void Release() {
      if (count_ != nullptr) {
        *count_ -= amount_;
        count_ = nullptr;
      }
    }
  } activating_guard{&allocator.activating_blocks_, activated.size()};

  // The bitmap does not retain a durable high-water mark: after restart, even
  // offsets beyond next_pristine_ may contain retired records from an earlier
  // allocation. Invalidate every activated header before persisting its bit,
  // including unused ready-pool entries. Otherwise recovery (or a shutdown
  // checkpoint's next startup) can resurrect records absent from runtime state.
  absl::Status invalidated =
      co_await InvalidateActivatedBlockHeadersLocal(device_index, activated);
  if (!invalidated.ok()) {
    allocator.failed_ = invalidated;
    LatchRuntimeFailure();
    co_return invalidated;
  }

  std::vector<std::size_t> dirty_pages;
  dirty_pages.reserve(activated.size());
  for (const std::uint64_t block_id : activated) {
    const std::uint32_t local = LocalBlockId(block_id);
    if (!BitmapBit(allocator, local)) {
      SetBitmapBit(allocator, local);
      dirty_pages.push_back((local / 8) / kMetadataPagePayloadBytes);
    }
  }
  absl::Status persisted = co_await PersistBitmapPages(device_index, allocator,
                                                       std::move(dirty_pages));
  if (!persisted.ok()) {
    // A failed metadata write has an ambiguous durable state. Do not skip
    // over this activation range or hand out later blocks until restart has
    // selected the newest valid A/B page.
    allocator.failed_ = persisted;
    LatchRuntimeFailure();
    co_return persisted;
  }
  allocator.ready_blocks_.insert(allocator.ready_blocks_.end(),
                                 activated.begin(), activated.end());
  activating_guard.Release();
  co_return absl::OkStatus();
}

std::size_t StorageEngine::Impl::ReservedBlocks(
    std::size_t device_index, AllocationPurpose purpose) const noexcept {
  // Each relocation in progress may still need its block, and one is for the
  // next.
  const std::size_t relocations =
      1 + device_allocators_[device_index]->active_relocations_.load(
              std::memory_order_acquire);
  std::size_t reserve =
      std::max(DefragReserveForDevice(device_index), relocations);
  switch (purpose) {
    case AllocationPurpose::kDefrag:
    case AllocationPurpose::kRollback:
      return 0;
    case AllocationPurpose::kPromotion:
      // Alone, it empties its source with one block.
      reserve = relocations > 2 ? 1 : 0;
      break;
    case AllocationPurpose::kCommit:
      reserve = relocations;
      break;
    case AllocationPurpose::kDelete:
      reserve = relocations + 1;
      break;
    case AllocationPurpose::kRedisExportBacklog:
      // Redis export history is disposable. Keep two more free blocks per
      // device for ordinary writes; a full export aborts instead of consuming
      // the last foreground headroom or parking a foreground allocator behind
      // its own log.
      reserve += 2;
      break;
    default:
      break;
  }
  return reserve;
}

std::size_t StorageEngine::Impl::FreeBlocks(
    std::size_t device_index) const noexcept {
  const DeviceAllocator& allocator = *device_allocators_[device_index];
  return allocator.ready_blocks_.size() + allocator.activating_blocks_ +
         allocator.cold_free_.size() +
         (devices_[device_index].capacity_blocks_ - allocator.next_pristine_);
}

Task<absl::Status> StorageEngine::Impl::AdmitRelocation(
    WorkerStore& store, std::size_t device_index, AllocationPurpose purpose) {
  DeviceAllocator& allocator = *device_allocators_[device_index];
  for (;;) {
    const bool admitted = co_await bycorf::SubmitTo(
        allocator.owner_, [this, &allocator, device_index, purpose] {
          const unsigned active =
              allocator.active_relocations_.load(std::memory_order_acquire);
          const unsigned reserved =
              purpose == AllocationPurpose::kPromotion ? 1 : 0;
          if (active != 0 && FreeBlocks(device_index) <= active + reserved)
            return false;
          allocator.active_relocations_.fetch_add(1, std::memory_order_relaxed);
          return true;
        });
    if (admitted) co_return absl::OkStatus();
    absl::Status waited =
        co_await bycorf::SleepFor(*store.worker_, std::chrono::milliseconds(1));
    if (!waited.ok()) co_return waited;
  }
}

Task<bool> StorageEngine::Impl::ReserveIsWhole(std::uint64_t block_id,
                                               AllocationPurpose purpose) {
  const std::size_t device_index = DeviceIndexForBlock(block_id);
  co_return co_await bycorf::SubmitTo(
      device_allocators_[device_index]->owner_, [this, device_index, purpose] {
        return FreeBlocks(device_index) >=
               ReservedBlocks(device_index, purpose);
      });
}

Task<absl::StatusOr<ReservedBlock>>
StorageEngine::Impl::AllocateFromDeviceLocal(std::size_t device_index,
                                             AllocationPurpose purpose) {
  DeviceAllocator& allocator = *device_allocators_[device_index];
  assert(bycorf::ThisWorker().id_ == allocator.owner_);
  // Activation changes which blocks are ready, not the total free space.
  // Recheck both after each suspension as relocation demand can change.
  const auto can_allocate = [&] {
    return !allocator.ready_blocks_.empty() &&
           FreeBlocks(device_index) > ReservedBlocks(device_index, purpose);
  };
  const auto needs_epoch_reserve = [&] {
    return options_.archive_ &&
           allocator.next_allocation_epoch_ > allocator.reserved_epoch_end_;
  };
  // A ready block needs no lock: taking it does not suspend, and the pool only
  // holds blocks whose metadata is durable. The background refill keeps the
  // lock during its writes, which can take seconds on a busy device.
  std::optional<UnlockGuard> unlock;
  if (!allocator.failed_.has_value() &&
      (!can_allocate() || needs_epoch_reserve())) {
    co_await allocator.mutex_.Lock();
    unlock.emplace(&allocator.mutex_, stores_[allocator.owner_]->worker_);
    if (!allocator.failed_.has_value() && allocator.ready_blocks_.empty()) {
      absl::Status refill =
          co_await RefillReadyBlocksLocal(device_index, allocator);
      if (!refill.ok()) {
        co_return refill;
      }
    }
  }
  if (allocator.failed_.has_value()) {
    co_return *allocator.failed_;
  }
  const std::size_t protected_blocks = DefragReserveForDevice(device_index);
  if (!can_allocate()) [[unlikely]] {
    allocator.comfortable_.store(false, std::memory_order_release);
    co_return absl::Status(absl::StatusCode::kResourceExhausted,
                           "device has no allocatable blocks");
  }
  if (needs_epoch_reserve()) {
    assert(unlock.has_value());
    auto range = co_await options_.archive_->ReserveEpochs(
        device_index, allocator.next_allocation_epoch_);
    if (!range.ok()) {
      allocator.failed_ = range.status();
      LatchRuntimeFailure();
      co_return range.status();
    }
    allocator.next_allocation_epoch_ = range->first;
    allocator.reserved_epoch_end_ = range->second;
    if (!can_allocate()) [[unlikely]] {
      allocator.comfortable_.store(false, std::memory_order_release);
      co_return absl::Status(absl::StatusCode::kResourceExhausted,
                             "device has no allocatable blocks");
    }
  }
  if (allocator.next_allocation_epoch_ > RecordLocation::kAllocationEpochMask) {
    // The durable epoch remains 64-bit, but publishing a block that the
    // runtime index cannot identify exactly would make reuse checks unsafe.
    co_return absl::Status(absl::StatusCode::kResourceExhausted,
                           "device allocation epoch exhausted");
  }
  const std::uint64_t block_id = allocator.ready_blocks_.back();
  allocator.ready_blocks_.pop_back();
  if (purpose != AllocationPurpose::kShutdownMetadata) {
    // Shutdown waits only for the explicit metadata barriers. Starting an
    // allocator refill here would create new background work after the normal
    // drain has already declared the worker quiescent.
    MaybeRefillDeviceInBackground(device_index, allocator);
  }
  const std::size_t left = FreeBlocks(device_index);
  const std::size_t comfortable =
      protected_blocks +
      std::max<std::size_t>(protected_blocks,
                            devices_[device_index].data_block_count_ / 32);
  const bool is_comfortable = left > comfortable;
  allocator.comfortable_.store(is_comfortable, std::memory_order_release);
  if (is_comfortable &&
      defrag_live_limit_.load(std::memory_order_relaxed) !=
          kDefragLiveLimits.front() &&
      std::all_of(device_allocators_.begin(), device_allocators_.end(),
                  [](const auto& each) {
                    return each->comfortable_.load(std::memory_order_acquire);
                  })) {
    defrag_live_limit_.store(kDefragLiveLimits.front(),
                             std::memory_order_relaxed);
  }
  // The block has already been removed. A shared stream can accept ordinary
  // writes only if their full reserve, including active relocations, remains.
  co_return ReservedBlock{
      .block_id_ = block_id,
      .allocation_epoch_ = allocator.next_allocation_epoch_++,
      .tier_ =
          left >= ReservedBlocks(device_index, AllocationPurpose::kForeground)
              ? ReserveTier::kForeground
          : left >= ReservedBlocks(device_index, AllocationPurpose::kDelete)
              ? ReserveTier::kDelete
              : ReserveTier::kDefrag,
  };
}

// Tops the ready pool up from the background once it runs low, so the batch
// bitmap persist in RefillReadyBlocksLocal stays off allocation paths. The
// refill cadence is unchanged — the pool still drains by one batch between
// refills — only the trigger point moves ahead of empty.
void StorageEngine::Impl::MaybeRefillDeviceInBackground(
    std::size_t device_index, DeviceAllocator& allocator) {
  constexpr std::size_t kLowWaterBlocks = 32;
  if (allocator.refill_pending_ || allocator.failed_.has_value()) {
    return;
  }
  if (allocator.next_pristine_ >= devices_[device_index].capacity_blocks_ &&
      allocator.cold_free_.empty()) {
    return;  // Nothing to activate; allocation reports exhaustion itself.
  }
  if (allocator.ready_blocks_.size() >= kLowWaterBlocks) {
    return;
  }
  allocator.refill_pending_ = true;
  stores_[allocator.owner_]->worker_->SpawnBackground(
      RefillDeviceInBackground(device_index));
}

Task<absl::Status> StorageEngine::Impl::RefillDeviceInBackground(
    std::size_t device_index) {
  DeviceAllocator& allocator = *device_allocators_[device_index];
  co_await allocator.mutex_.Lock();
  UnlockGuard unlock(&allocator.mutex_, stores_[allocator.owner_]->worker_);
  absl::Status refilled = absl::OkStatus();
  if (!allocator.failed_.has_value()) {
    refilled = co_await RefillReadyBlocksLocal(device_index, allocator);
  }
  allocator.refill_pending_ = false;
  if (!refilled.ok()) {
    spdlog::error("background block refill failed on device {}: {}",
                  device_index, refilled.message());
  }
  co_return refilled;
}

Task<absl::StatusOr<ReservedBlock>> StorageEngine::Impl::AllocateFromDevice(
    std::size_t device_index, AllocationPurpose purpose) {
  const bycorf::WorkerId owner = device_allocators_[device_index]->owner_;
  if (bycorf::ThisWorker().id_ == owner) {
    co_return co_await AllocateFromDeviceLocal(device_index, purpose);
  }
  co_return co_await bycorf::SubmitTaskTo(
      owner,
      [this, device_index, purpose]() -> Task<absl::StatusOr<ReservedBlock>> {
        co_return co_await AllocateFromDeviceLocal(device_index, purpose);
      });
}

Task<absl::Status> StorageEngine::Impl::WaitForArchiveClear(
    std::uint64_t block_id) {
  auto& closer = BlockStateAt(block_id).archive_clear_owner_;
  const auto owner = closer.load(std::memory_order_acquire);
  if (owner == kUnownedBlock) co_return absl::OkStatus();
  auto wait = [this, block_id, owner]() -> Task<absl::Status> {
    auto& store = *stores_[owner];
    while (BlockStateAt(block_id).archive_clear_owner_.load(
               std::memory_order_acquire) == owner) {
      if (RuntimeFailureLatched())
        co_return absl::FailedPreconditionError("archive cleanup failed");
      co_await store.archive_bit_cleared_.Wait();
    }
    co_return absl::OkStatus();
  };
  if (owner == bycorf::ThisWorker().id_) co_return co_await wait();
  co_return co_await bycorf::SubmitTaskTo(owner, std::move(wait));
}

Task<absl::Status> StorageEngine::Impl::CollectArchiveBlock(
    WorkerStore& store, ReservedBlock block) {
  auto status = co_await options_.archive_->CollectFragments(
      block.block_id_, block.allocation_epoch_);
  --store.archive_collections_;
  if (!status.ok())
    spdlog::warn("archive fragment GC failed for block {} epoch {}: {}",
                 block.block_id_, block.allocation_epoch_, status.message());
  co_return absl::OkStatus();
}

Task<absl::Status> StorageEngine::Impl::ReturnUnarchivedBlocks(
    std::vector<std::uint64_t> ids) {
  std::vector<ReservedBlock> blocks;
  blocks.reserve(ids.size());
  for (auto id : ids) blocks.push_back({id, 0});
  co_return co_await ReturnColdBlocks(std::move(blocks));
}

bool StorageEngine::Impl::QuarantineLocal(std::size_t device_index,
                                          DeviceAllocator& allocator,
                                          std::uint64_t block_id) {
  if (!allocator.read_failed_[LocalBlockId(block_id)].load(
          std::memory_order_acquire))
    return false;
  // New values in such a block would be accepted and then be unreadable. Its
  // allocation bit is already clear, so a restart neither reads nor remembers
  // it. The bound keeps a failing device from losing its space unnoticed.
  const std::uint64_t limit = std::max<std::uint64_t>(
      1, devices_[device_index].data_block_count_ / 100);
  const std::uint64_t count =
      allocator.quarantined_blocks_.load(std::memory_order_relaxed);
  if (count >= limit) {
    if (!std::exchange(allocator.quarantine_full_, true))
      spdlog::error(
          "device {} has {} blocks with read errors in quarantine, which is "
          "the limit; further ones are used again",
          device_index, count);
    return false;
  }
  allocator.quarantined_blocks_.store(count + 1, std::memory_order_relaxed);
  spdlog::warn(
      "device {} block {} had a read error and stays unused until a restart "
      "({} of at most {})",
      device_index, block_id, count + 1, limit);
  return true;
}

Task<absl::Status> StorageEngine::Impl::ReturnColdBlocksLocal(
    std::size_t device_index, std::vector<ReservedBlock> blocks) {
  DeviceAllocator& allocator = *device_allocators_[device_index];
  assert(bycorf::ThisWorker().id_ == allocator.owner_);
  if (allocator.failed_) co_return *allocator.failed_;
  if (options_.archive_)
    active_archive_retirements_.fetch_add(1, std::memory_order_acq_rel);
  absl::Cleanup finished = [&] {
    if (options_.archive_) {
      space_reclaim_generation_.fetch_add(1, std::memory_order_release);
      active_archive_retirements_.fetch_sub(1, std::memory_order_acq_rel);
    }
  };
  // The caller has exclusively retired these slots from the live set. They
  // are unavailable to refill until we publish them to cold_free_ below.
  // Epoch zero denotes a local-only allocation (checkpoint/export or
  // never written). Preserve every archived header until the tombstone
  // and the subsequent dirty-bit clear are both durable.
  if (options_.archive_) {
    for (const auto& block : blocks) {
      if (!block.allocation_epoch_) continue;
      auto status = co_await WaitForArchiveClear(block.block_id_);
      if (status.ok())
        status = co_await SetArchiveDirtyLocal(block.block_id_, true);
      if (!status.ok()) {
        allocator.failed_ = status;
        LatchRuntimeFailure();
        co_return status;
      }
    }
  }
  co_await allocator.mutex_.Lock();
  UnlockGuard unlock(&allocator.mutex_, stores_[allocator.owner_]->worker_);
  if (allocator.failed_) co_return *allocator.failed_;
  std::vector<std::size_t> dirty_pages;
  dirty_pages.reserve(blocks.size());
  for (const auto& block : blocks) {
    const auto block_id = block.block_id_;
    assert(DeviceIndexForBlock(block_id) == device_index);
    const std::uint32_t local = LocalBlockId(block_id);
    if (BitmapBit(allocator, local)) {
      ClearBitmapBit(allocator, local);
      dirty_pages.push_back((local / 8) / kMetadataPagePayloadBytes);
    }
  }
  absl::Status persisted = co_await PersistBitmapPages(device_index, allocator,
                                                       std::move(dirty_pages));
  if (!persisted.ok()) {
    allocator.failed_ = persisted;
    LatchRuntimeFailure();
    co_return persisted;
  }
  if (options_.archive_) {
    unlock.Unlock();
    auto& store = *stores_[allocator.owner_];
    for (const auto& block : blocks) {
      if (!block.allocation_epoch_) continue;
      auto removed = co_await options_.archive_->RetireRemoteBlock(
          block.block_id_, block.allocation_epoch_);
      if (removed.ok())
        removed = co_await SetArchiveDirtyLocal(block.block_id_, false);
      if (!removed.ok()) {
        allocator.failed_ = removed;
        LatchRuntimeFailure();
        co_return removed;
      }
      // GC can fall behind the allocator, but cannot create an unbounded
      // queue of tasks when the object service slows down.
      ++store.archive_collections_;
      if (store.archive_collections_ <= 4)
        store.worker_->Spawn(CollectArchiveBlock(store, block));
      else
        (co_await CollectArchiveBlock(store, block)).IgnoreError();
    }
    co_await allocator.mutex_.Lock();
    unlock.Adopt();
    if (allocator.failed_) co_return *allocator.failed_;
  }
  const auto free_before = allocator.cold_free_.size();
  for (const auto& block : blocks) {
    if (!QuarantineLocal(device_index, allocator, block.block_id_))
      allocator.cold_free_.push_back(block.block_id_);
  }
  if (allocator.cold_free_.size() != free_before)
    allocator.NoteDefragProgress();
  co_return absl::OkStatus();
}

Task<absl::Status> StorageEngine::Impl::ReturnColdBlocks(
    std::vector<ReservedBlock> blocks) {
  std::vector<std::vector<ReservedBlock>> by_device(devices_.size());
  for (const auto& block : blocks) {
    const auto block_id = block.block_id_;
    by_device[DeviceIndexForBlock(block_id)].push_back(block);
  }
  for (std::size_t device_index = 0; device_index < by_device.size();
       ++device_index) {
    if (by_device[device_index].empty()) {
      continue;
    }
    const bycorf::WorkerId owner = device_allocators_[device_index]->owner_;
    // Deliberately if/else, not a conditional expression: two co_awaits in
    // one full expression miscompile under GCC coroutines (branch awaiter
    // temporaries alias frame slots; destroying the suspended frame then
    // runs destructors on garbage).
    absl::Status returned;
    if (owner == bycorf::ThisWorker().id_) {
      returned = co_await ReturnColdBlocksLocal(
          device_index, std::move(by_device[device_index]));
    } else {
      returned = co_await bycorf::SubmitTaskTo(
          owner,
          [this, device_index,
           blocks = std::move(
               by_device[device_index])]() mutable -> Task<absl::Status> {
            co_return co_await ReturnColdBlocksLocal(device_index,
                                                     std::move(blocks));
          });
    }
    if (!returned.ok()) {
      co_return returned;
    }
  }
  co_return absl::OkStatus();
}

Task<absl::Status> StorageEngine::Impl::PersistEpochValueOnDeviceLocal(
    std::size_t device_index, std::size_t value_index, std::uint64_t epoch,
    EpochMutation& mutation) {
  DeviceAllocator& allocator = *device_allocators_[device_index];
  assert(bycorf::ThisWorker().id_ == allocator.owner_);
  if (epoch_metadata_failed_.load(std::memory_order_acquire)) {
    co_return absl::Status(
        absl::StatusCode::kFailedPrecondition,
        "epoch metadata writer is stopped after an IO failure");
  }
  if (value_index >= allocator.epoch_values_.size()) {
    co_return absl::Status(absl::StatusCode::kOutOfRange,
                           "epoch metadata index is out of range");
  }
  co_await allocator.mutex_.Lock();
  UnlockGuard allocator_unlock(&allocator.mutex_,
                               stores_[allocator.owner_]->worker_);
  if (epoch_metadata_failed_.load(std::memory_order_acquire)) {
    co_return absl::Status(
        absl::StatusCode::kFailedPrecondition,
        "epoch metadata writer is stopped after an IO failure");
  }
  if (epoch < allocator.epoch_values_[value_index]) {
    co_return absl::OkStatus();
  }
  const std::uint64_t desired =
      std::max(epoch, allocator.epoch_values_[value_index]);
  if (allocator.durable_epoch_values_[value_index] >= desired) {
    co_return absl::OkStatus();
  }
  const std::size_t byte_offset = value_index * sizeof(std::uint64_t);
  const std::size_t page_index = byte_offset / kMetadataPagePayloadBytes;
  const std::size_t page_byte_offset = page_index * kMetadataPagePayloadBytes;
  const std::size_t payload_bytes = std::min(
      kMetadataPagePayloadBytes, kEpochMetadataBytes - page_byte_offset);
  WorkerStore& store = *stores_[allocator.owner_];
  FixedBuffer buffer = allocator.metadata_write_buffer_;
  buffer.size_ = kDirectIoAlignment;
  LAVIK_FAULT_INJECT(if (!mutation.started_) {
    auto paused = co_await fault_injection::PauseWhileFileExists(
        "LAVIK_FLUSH_BEFORE_EPOCH_HOLD_FILE");
    if (!paused.ok()) co_return paused;
  });
  // The allocator lock and test pause can suspend. Validate after those waits,
  // before changing pending metadata or issuing any epoch write.
  absl::Status authorized = mutation.BeginWrite();
  if (!authorized.ok()) co_return authorized;
  allocator.epoch_values_[value_index] = desired;
  const MetadataPageState current = allocator.epoch_pages_[page_index];
  const std::uint8_t next_slot = current.active_slot_ == 0 ? 1 : 0;
  const std::uint64_t next_generation = current.generation_ + 1;
  std::span<std::byte, kDirectIoAlignment> output(buffer.data_,
                                                  kDirectIoAlignment);
  EncodeMetadataPage(
      MetadataPageKind::kEpochs, static_cast<std::uint32_t>(page_index),
      next_generation,
      std::span<const std::byte>(
          reinterpret_cast<const std::byte*>(allocator.epoch_values_.data()) +
              page_byte_offset,
          payload_bytes),
      output);
  const StorageDevice& device = devices_[device_index];
  auto write = [&]() -> Task<absl::StatusOr<std::size_t>> {
    LAVIK_FAULT_INJECT(
        if (EpochIoFails("write", device_index)) {
          co_return absl::UnavailableError("injected epoch write failure");
        } if (EpochIoFails("short", device_index)) {
          co_return kDirectIoAlignment / 2;
        });
    co_return co_await WriteStorageBuffer(
        *store.worker_, store.files_[device.file_index_], output,
        store.buffers_.workspace_registered(buffer), buffer,
        MetadataPageSlotOffset(kEpochMetadataOffset, page_index, next_slot));
  };
  auto written = co_await write();
  if (!written.ok() || *written != kDirectIoAlignment) {
    epoch_metadata_failed_.store(true, std::memory_order_release);
    LatchRuntimeFailure();
    co_return written.ok()
        ? absl::Status(absl::StatusCode::kInternal,
                       "short write of device epoch metadata")
        : written.status();
  }
  LAVIK_FAULT_INJECT(if (device_index == 0) {
    auto paused = co_await fault_injection::PauseWhileFileExists(
        "LAVIK_FLUSH_AFTER_EPOCH_WRITE_HOLD_FILE");
    if (!paused.ok()) co_return paused;
  });
  auto sync = [&]() -> Task<absl::Status> {
    LAVIK_FAULT_INJECT(if (EpochIoFails("sync", device_index)) {
      co_return absl::UnavailableError("injected epoch sync failure");
    });
    co_return co_await SyncStorageFile(*store.worker_,
                                       store.files_[device.file_index_]);
  };
  absl::Status synced = co_await sync();
  if (synced.ok() && options_.archive_) {
    synced = co_await options_.archive_->WriteDevicePage(
        device.id_,
        MetadataPageSlotOffset(kEpochMetadataOffset, page_index, next_slot),
        output);
  }
  if (!synced.ok()) {
    epoch_metadata_failed_.store(true, std::memory_order_release);
    LatchRuntimeFailure();
    co_return synced;
  }
  LAVIK_FAULT_INJECT(if (device_index == 0) {
    auto paused = co_await fault_injection::PauseWhileFileExists(
        "LAVIK_FLUSH_AFTER_EPOCH_SYNC_HOLD_FILE");
    if (!paused.ok()) co_return paused;
  });
  allocator.epoch_pages_[page_index] = MetadataPageState{
      .generation_ = next_generation,
      .active_slot_ = next_slot,
  };
  const std::size_t first_value = page_byte_offset / sizeof(std::uint64_t);
  const std::size_t value_count = payload_bytes / sizeof(std::uint64_t);
  for (std::size_t i = 0; i < value_count; ++i) {
    allocator.durable_epoch_values_[first_value + i] =
        allocator.epoch_values_[first_value + i];
  }
  co_return absl::OkStatus();
}

Task<absl::Status> StorageEngine::Impl::PersistEpochValuesOnDeviceLocal(
    std::size_t device_index,
    std::span<const std::pair<std::size_t, std::uint64_t>> values,
    EpochMutation& mutation) {
  DeviceAllocator& allocator = *device_allocators_[device_index];
  assert(bycorf::ThisWorker().id_ == allocator.owner_);
  if (values.empty()) co_return absl::OkStatus();
  if (epoch_metadata_failed_.load(std::memory_order_acquire)) {
    co_return absl::Status(
        absl::StatusCode::kFailedPrecondition,
        "epoch metadata writer is stopped after an IO failure");
  }
  for (const auto& [value_index, epoch] : values) {
    if (value_index >= allocator.epoch_values_.size() || epoch == 0) {
      co_return absl::Status(absl::StatusCode::kOutOfRange,
                             "epoch metadata update is out of range");
    }
  }

  co_await allocator.mutex_.Lock();
  UnlockGuard allocator_unlock(&allocator.mutex_,
                               stores_[allocator.owner_]->worker_);
  if (epoch_metadata_failed_.load(std::memory_order_acquire)) {
    co_return absl::Status(
        absl::StatusCode::kFailedPrecondition,
        "epoch metadata writer is stopped after an IO failure");
  }

  std::vector<bool> dirty_pages(allocator.epoch_pages_.size(), false);
  for (const auto& [value_index, epoch] : values) {
    const std::uint64_t desired =
        std::max(epoch, allocator.epoch_values_[value_index]);
    if (allocator.durable_epoch_values_[value_index] < desired) {
      const std::size_t byte_offset = value_index * sizeof(std::uint64_t);
      dirty_pages[byte_offset / kMetadataPagePayloadBytes] = true;
    }
  }
  const std::size_t dirty_count =
      std::count(dirty_pages.begin(), dirty_pages.end(), true);
  if (dirty_count == 0) {
    co_return absl::OkStatus();
  }

  WorkerStore& store = *stores_[allocator.owner_];
  FixedBuffer buffer = allocator.metadata_write_buffer_;
  buffer.size_ = kDirectIoAlignment;
  // All writes share one registered buffer. The allocator lock keeps the last
  // encoded page there through fdatasync and publication; save only pages that
  // the next write will overwrite.
  std::vector<std::array<std::byte, kDirectIoAlignment>> earlier_pages;
  if (options_.archive_) earlier_pages.reserve(dirty_count - 1);
  std::vector<MetadataPageState> next_states = allocator.epoch_pages_;
  const StorageDevice& device = devices_[device_index];
  LAVIK_FAULT_INJECT(if (!mutation.started_) {
    auto paused = co_await fault_injection::PauseWhileFileExists(
        "LAVIK_FLUSH_BEFORE_EPOCH_HOLD_FILE");
    if (!paused.ok()) co_return paused;
  });
  // The allocator lock and test pause can suspend. Validate after those waits,
  // before changing pending metadata or issuing any epoch write.
  absl::Status authorized = mutation.BeginWrite();
  if (!authorized.ok()) co_return authorized;
  for (const auto& [value_index, epoch] : values) {
    allocator.epoch_values_[value_index] =
        std::max(epoch, allocator.epoch_values_[value_index]);
  }
  for (std::size_t page_index = 0; page_index < dirty_pages.size();
       ++page_index) {
    if (!dirty_pages[page_index]) continue;
    const std::size_t page_byte_offset = page_index * kMetadataPagePayloadBytes;
    const std::size_t payload_bytes = std::min(
        kMetadataPagePayloadBytes, kEpochMetadataBytes - page_byte_offset);
    const MetadataPageState current = allocator.epoch_pages_[page_index];
    const std::uint8_t next_slot = current.active_slot_ == 0 ? 1 : 0;
    const std::uint64_t next_generation = current.generation_ + 1;
    std::span<std::byte, kDirectIoAlignment> output(buffer.data_,
                                                    kDirectIoAlignment);
    EncodeMetadataPage(
        MetadataPageKind::kEpochs, static_cast<std::uint32_t>(page_index),
        next_generation,
        std::span<const std::byte>(
            reinterpret_cast<const std::byte*>(allocator.epoch_values_.data()) +
                page_byte_offset,
            payload_bytes),
        output);
    auto write = [&]() -> Task<absl::StatusOr<std::size_t>> {
      LAVIK_FAULT_INJECT(
          if (EpochIoFails("write", device_index)) {
            co_return absl::UnavailableError("injected epoch write failure");
          } if (EpochIoFails("short", device_index)) {
            co_return kDirectIoAlignment / 2;
          });
      co_return co_await WriteStorageBuffer(
          *store.worker_, store.files_[device.file_index_], output,
          store.buffers_.workspace_registered(buffer), buffer,
          MetadataPageSlotOffset(kEpochMetadataOffset, page_index, next_slot));
    };
    auto written = co_await write();
    if (!written.ok() || *written != kDirectIoAlignment) {
      epoch_metadata_failed_.store(true, std::memory_order_release);
      LatchRuntimeFailure();
      co_return written.ok()
          ? absl::Status(absl::StatusCode::kInternal,
                         "short write of device epoch metadata batch")
          : written.status();
    }
    if (options_.archive_ && earlier_pages.size() < dirty_count - 1)
      std::ranges::copy(output, earlier_pages.emplace_back().begin());
    next_states[page_index] = MetadataPageState{
        .generation_ = next_generation,
        .active_slot_ = next_slot,
    };
  }

  LAVIK_FAULT_INJECT(if (device_index == 0) {
    auto paused = co_await fault_injection::PauseWhileFileExists(
        "LAVIK_FLUSH_AFTER_EPOCH_WRITE_HOLD_FILE");
    if (!paused.ok()) co_return paused;
  });
  auto sync = [&]() -> Task<absl::Status> {
    LAVIK_FAULT_INJECT(if (EpochIoFails("sync", device_index)) {
      co_return absl::UnavailableError("injected epoch sync failure");
    });
    co_return co_await SyncStorageFile(*store.worker_,
                                       store.files_[device.file_index_]);
  };
  absl::Status synced = co_await sync();
  if (!synced.ok()) {
    epoch_metadata_failed_.store(true, std::memory_order_release);
    LatchRuntimeFailure();
    co_return synced;
  }
  LAVIK_FAULT_INJECT(if (device_index == 0) {
    auto paused = co_await fault_injection::PauseWhileFileExists(
        "LAVIK_FLUSH_AFTER_EPOCH_SYNC_HOLD_FILE");
    if (!paused.ok()) co_return paused;
  });
  auto saved = earlier_pages.cbegin();
  for (std::size_t page_index = 0; page_index < dirty_pages.size();
       ++page_index) {
    if (!dirty_pages[page_index]) continue;
    allocator.epoch_pages_[page_index] = next_states[page_index];
    const std::size_t page_byte_offset = page_index * kMetadataPagePayloadBytes;
    const std::size_t payload_bytes = std::min(
        kMetadataPagePayloadBytes, kEpochMetadataBytes - page_byte_offset);
    if (options_.archive_) {
      const auto state = next_states[page_index];
      std::span<const std::byte> page(buffer.data_, kDirectIoAlignment);
      if (saved != earlier_pages.cend()) page = *saved++;
      auto published = co_await options_.archive_->WriteDevicePage(
          device.id_,
          MetadataPageSlotOffset(kEpochMetadataOffset, page_index,
                                 state.active_slot_),
          page);
      if (!published.ok()) {
        epoch_metadata_failed_.store(true, std::memory_order_release);
        LatchRuntimeFailure();
        co_return published;
      }
    }
    const std::size_t first_value = page_byte_offset / sizeof(std::uint64_t);
    const std::size_t value_count = payload_bytes / sizeof(std::uint64_t);
    for (std::size_t i = 0; i < value_count; ++i) {
      allocator.durable_epoch_values_[first_value + i] =
          allocator.epoch_values_[first_value + i];
    }
  }
  co_return absl::OkStatus();
}

Task<absl::Status> StorageEngine::Impl::PersistEpochValue(
    std::size_t value_index, std::uint64_t epoch,
    MutationPrecondition mutation_precondition) {
  if (value_index >= kEpochValueCount) {
    co_return absl::Status(absl::StatusCode::kOutOfRange,
                           "epoch metadata index is out of range");
  }
  EpochMutation mutation{std::move(mutation_precondition)};
  for (std::size_t device_index = 0; device_index < devices_.size();
       ++device_index) {
    const bycorf::WorkerId owner = device_allocators_[device_index]->owner_;
    absl::Status persisted;
    if (owner == bycorf::ThisWorker().id_) {
      persisted = co_await PersistEpochValueOnDeviceLocal(
          device_index, value_index, epoch, mutation);
    } else {
      persisted = co_await bycorf::SubmitTaskTo(
          owner,
          [this, device_index, value_index, epoch,
           &mutation]() -> Task<absl::Status> {
            co_return co_await PersistEpochValueOnDeviceLocal(
                device_index, value_index, epoch, mutation);
          });
    }
    if (!persisted.ok()) {
      co_return persisted;
    }
  }
  co_return absl::OkStatus();
}

Task<absl::Status> StorageEngine::Impl::PersistEpochValues(
    std::span<const std::pair<std::size_t, std::uint64_t>> values,
    MutationPrecondition mutation_precondition) {
  for (const auto& [value_index, epoch] : values) {
    if (value_index >= kEpochValueCount || epoch == 0) {
      co_return absl::Status(absl::StatusCode::kOutOfRange,
                             "epoch metadata update is out of range");
    }
  }
  EpochMutation mutation{std::move(mutation_precondition)};
  for (std::size_t device_index = 0; device_index < devices_.size();
       ++device_index) {
    const bycorf::WorkerId owner = device_allocators_[device_index]->owner_;
    absl::Status persisted;
    if (owner == bycorf::ThisWorker().id_) {
      persisted = co_await PersistEpochValuesOnDeviceLocal(device_index, values,
                                                           mutation);
    } else {
      std::vector<std::pair<std::size_t, std::uint64_t>> copied(values.begin(),
                                                                values.end());
      persisted = co_await bycorf::SubmitTaskTo(
          owner,
          [this, device_index, &mutation,
           copied = std::move(copied)]() -> Task<absl::Status> {
            co_return co_await PersistEpochValuesOnDeviceLocal(
                device_index, copied, mutation);
          });
    }
    if (!persisted.ok()) co_return persisted;
  }
  co_return absl::OkStatus();
}

absl::Status StorageEngine::Impl::DiskSpaceExhausted() {
  auto exhausted =
      WithErrorDetail(absl::ResourceExhaustedError("out of disk space"),
                      ErrorDetail::kDiskSpace);
  exhausted.SetPayload(kDiskSpaceExhaustionTypeUrl, absl::Cord("foreground"));
  return exhausted;
}

Task<absl::StatusOr<ReservedBlock>> StorageEngine::Impl::AllocateBlock(
    WorkerStore& store, AllocationPurpose purpose, CompactFullerBlocks compact,
    bool wait) {
  std::vector<std::size_t> home_order(store.home_devices_.size());
  for (std::size_t i = 0; i < home_order.size(); ++i) {
    home_order[i] = i;
  }
  std::sort(
      home_order.begin(), home_order.end(),
      [this, &store](std::size_t left, std::size_t right) {
        const long double left_score =
            static_cast<long double>(store.home_device_allocations_[left] + 1) /
            static_cast<long double>(
                ForegroundBlocksForDevice(store.home_devices_[left]));
        const long double right_score =
            static_cast<long double>(store.home_device_allocations_[right] +
                                     1) /
            static_cast<long double>(
                ForegroundBlocksForDevice(store.home_devices_[right]));
        return left_score < right_score;
      });
  std::vector<std::size_t> attempt_order;
  const std::size_t device_count = devices_.size();
  std::vector<bool> included;
  if (bycorf::SpdkStorageEnabled()) {
    attempt_order.reserve(home_order.size());
  } else {
    attempt_order.reserve(device_count);
    included.assign(device_count, false);
  }
  for (const std::size_t home_index : home_order) {
    const std::size_t device_index = store.home_devices_[home_index];
    attempt_order.push_back(device_index);
    if (!bycorf::SpdkStorageEnabled()) {
      included[device_index] = true;
    }
  }
  if (!bycorf::SpdkStorageEnabled()) {
    for (std::size_t device_index = 0; device_index < device_count;
         ++device_index) {
      if (!included[device_index]) {
        attempt_order.push_back(device_index);
      }
    }
  }
  std::uint32_t raised_live_limit = kDefragLiveLimits.front();
  while (true) {
    if ((purpose == AllocationPurpose::kForeground ||
         purpose == AllocationPurpose::kDelete ||
         purpose == AllocationPurpose::kCommit ||
         purpose == AllocationPurpose::kRollback) &&
        shutdown_flush_requested_.load(std::memory_order_acquire)) {
      co_return absl::UnavailableError("storage is shutting down");
    }
    if (store.write_failed_ || RuntimeFailureLatched() ||
        epoch_metadata_failed_.load(std::memory_order_acquire)) {
      co_return absl::FailedPreconditionError(
          "storage writer is stopped after an IO failure");
    }
    const std::uint64_t generation_before =
        space_reclaim_generation_.load(std::memory_order_acquire);
    const std::uint32_t live_limit =
        defrag_live_limit_.load(std::memory_order_acquire);
    for (const std::size_t device_index : attempt_order) {
      auto allocated = co_await AllocateFromDevice(device_index, purpose);
      if (allocated.ok()) [[likely]] {
        auto home = std::find(store.home_devices_.begin(),
                              store.home_devices_.end(), device_index);
        if (home != store.home_devices_.end()) {
          const std::size_t home_index =
              static_cast<std::size_t>(home - store.home_devices_.begin());
          ++store.home_device_allocations_[home_index];
        }
        co_return *allocated;
      }
      if (allocated.status().code() != absl::StatusCode::kResourceExhausted) {
        co_return allocated.status();
      }
    }

    // Defrag allocations consume the protected reserve. Waiting for another
    // defrag from inside DefragOne would deadlock when the reserve is truly
    // exhausted, so only foreground allocation waits for reclaim progress.
    const bool relocates = purpose == AllocationPurpose::kDefrag ||
                           purpose == AllocationPurpose::kPromotion;
    if (relocates || purpose == AllocationPurpose::kRedisExportBacklog ||
        purpose == AllocationPurpose::kShutdownMetadata) {
      co_return absl::Status(
          absl::StatusCode::kResourceExhausted,
          relocates ? "defrag reserve is exhausted"
          : purpose == AllocationPurpose::kRedisExportBacklog
              ? "Redis export backlog device space is exhausted"
              : "shutdown metadata space is exhausted");
    }
    const std::uint64_t generation_after =
        space_reclaim_generation_.load(std::memory_order_acquire);
    if (generation_after != generation_before) {
      continue;
    }
    if (!wait) co_return DiskSpaceExhausted();
    // All eligible disks were tried. A batch in remote cleanup still owns
    // capacity even after releasing the allocator lock.
    if (DefragCanReclaim(attempt_order) ||
        (options_.archive_ &&
         active_archive_retirements_.load(std::memory_order_acquire) != 0) ||
        active_flushes_.load(std::memory_order_acquire) != 0 ||
        active_extent_reclaims_.load(std::memory_order_acquire) != 0) {
      absl::Status waited = co_await bycorf::SleepFor(
          *store.worker_, std::chrono::milliseconds(1));
      if (!waited.ok()) {
        co_return waited;
      }
      continue;
    }
    // Close the race where the final defrag completed between the active
    // count and generation observations. Return FULL only from a stable
    // snapshot with no reclaim work in progress.
    if (space_reclaim_generation_.load(std::memory_order_acquire) !=
        generation_after) {
      continue;
    }
    // Compacting fuller blocks costs more writes for each block it frees, but
    // that is better than a refusal while the device still holds garbage.
    const bool cleaner_helps =
        tx_cleaner_running_.load(std::memory_order_acquire) ||
        (tx_cleaner_progressed_.load(std::memory_order_acquire) &&
         HasSealedTxBacklog());
    if ((compact == CompactFullerBlocks::kAlways ||
         (compact == CompactFullerBlocks::kAfterCleaner && !cleaner_helps)) &&
        !defrag_config_.paused_.load(std::memory_order_acquire)) {
      const std::uint32_t attempt_limit =
          std::max(live_limit, raised_live_limit);
      auto raised =
          co_await RaiseDefragLiveLimit(attempt_limit, &raised_live_limit);
      if (!raised.ok()) co_return raised.status();
      if (*raised) continue;
    }
    struct FreeCounts {
      std::uint64_t ready_ = 0;
      std::uint64_t cold_ = 0;
      std::uint64_t pristine_ = 0;
    };
    std::string devices;
    for (std::size_t d = 0; d < device_allocators_.size(); ++d) {
      // Only its owner may read the state of an allocator.
      const FreeCounts free =
          co_await bycorf::SubmitTo(device_allocators_[d]->owner_, [this, d] {
            const DeviceAllocator& allocator = *device_allocators_[d];
            return FreeCounts{
                .ready_ = allocator.ready_blocks_.size(),
                .cold_ = allocator.cold_free_.size(),
                .pristine_ =
                    devices_[d].capacity_blocks_ - allocator.next_pristine_,
            };
          });
      devices += " dev" + std::to_string(d) +
                 " ready=" + std::to_string(free.ready_) +
                 " cold=" + std::to_string(free.cold_) +
                 " pristine=" + std::to_string(free.pristine_) +
                 " reserve=" + std::to_string(DefragReserveForDevice(d));
    }
    spdlog::warn(
        "allocator: out of disk space;{} flushes={} defrags={}/{} "
        "extent_reclaims={}",
        devices, active_flushes_.load(std::memory_order_relaxed),
        active_defrags_.load(std::memory_order_relaxed), PendingDefrags(),
        active_extent_reclaims_.load(std::memory_order_relaxed));
    co_return DiskSpaceExhausted();
  }
}

}  // namespace lavik::storage
