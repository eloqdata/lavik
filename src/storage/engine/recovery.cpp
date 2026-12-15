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

#include <mimalloc.h>

#include <memory>
#include <tuple>

#include "impl.h"
#include "lavik/storage/detail/stream_records.h"

namespace lavik::storage {

Task<absl::StatusOr<std::string>>
StorageEngine::Impl::LoadExternalKeyForRecovery(WorkerStore& store,
                                                ExtentManifest extents,
                                                std::size_t key_bytes) {
  if (extents == nullptr || key_bytes == 0 || key_bytes > MaxKeyBytes()) {
    co_return absl::Status(absl::StatusCode::kInternal,
                           "recovered external key manifest is invalid");
  }
  // Only the initiating recovery task borrows this image. A delegated SPDK
  // read carries it to the qpair owner and joins before it is reused, so
  // concurrent recovery requests never contend for the reader's own buffer.
  const FixedBuffer scratch =
      store.buffers_.maintenance_read_buffer(MaintenanceReadKind::kTombRaider);
  std::string key;
  key.resize(key_bytes);
  std::size_t offset = 0;
  for (std::size_t index = 0; index < extents->size() && offset < key.size();
       ++index) {
    const ExtentRef ref = extents->at(index);
    auto destination = std::span<std::byte>(
        reinterpret_cast<std::byte*>(key.data() + offset), key.size() - offset);
    absl::Status read;
    if (bycorf::SpdkStorageEnabled()) {
      const auto& owners = device_owners_[DeviceIndexForBlock(ref.block_id_)];
      const unsigned owner = owners[ref.block_id_ % owners.size()];
      if (owner == store.worker_->id()) {
        read = co_await ReadRecoveryExtentInto(
            store, ref, static_cast<std::uint32_t>(index), scratch,
            destination);
      } else {
        read = co_await bycorf::SubmitTaskTo(
            owner,
            [this, owner, ref, index, scratch,
             destination]() -> Task<absl::Status> {
              co_return co_await ReadRecoveryExtentInto(
                  *stores_[owner], ref, static_cast<std::uint32_t>(index),
                  scratch, destination);
            });
      }
    } else {
      read = co_await ReadRecoveryExtentInto(
          store, ref, static_cast<std::uint32_t>(index), scratch, destination);
    }
    if (!read.ok()) co_return read;
    offset += std::min<std::size_t>(ref.payload_bytes_, destination.size());
  }
  if (offset != key.size()) {
    co_return absl::Status(absl::StatusCode::kInternal,
                           "recovered external key is truncated");
  }
  co_return key;
}

Task<absl::Status> StorageEngine::Impl::ReadRecoveryExtentInto(
    WorkerStore& store, ExtentRef ref, std::uint32_t extent_index,
    FixedBuffer scratch, std::span<std::byte> destination,
    OrderedGroupMetadataDecoder* ordered) {
  const std::size_t read_bytes =
      AlignDirect(kBlockHeaderBytes + ref.payload_bytes_);
  if (scratch.data_ == nullptr || read_bytes > scratch.size_) {
    co_return absl::DataLossError(
        "recovered extent exceeds its read workspace");
  }
  FixedBuffer io = scratch;
  io.size_ = read_bytes;
  const auto [file_id, block_offset] = FileOffset(ref.block_id_);
  auto read = co_await ReadStorageBuffer(
      *store.worker_, store.files_[file_id], io,
      store.buffers_.workspace_registered(io), block_offset);
  if (!read.ok()) co_return read.status();
  if (*read != read_bytes) {
    co_return absl::InternalError("short recovered extent read");
  }
  BlockHeader header{};
  if (!DecodeBlockHeaderPages(std::span<const std::byte, kBlockHeaderBytes>(
                                  io.data_, kBlockHeaderBytes),
                              &header) ||
      header.kind_ != BlockKind::kPayloadExtent ||
      header.allocation_epoch_ != ref.allocation_epoch_ ||
      header.extent_index_ != extent_index ||
      header.extent_payload_bytes_ != ref.payload_bytes_ ||
      header.extent_payload_checksum_ != ref.payload_checksum_) {
    // A reclaimed or reused extent can outlive its reference in a scannable
    // auxiliary record. Classify the missing identity as data loss so grouped
    // recovery can apply its expired, unshielded winner policy. Read failures
    // above and checksum failures below remain non-discardable.
    co_return absl::DataLossError("recovered extent does not match manifest");
  }
  const auto payload = std::span<const std::byte>(io.data_ + kBlockHeaderBytes,
                                                  ref.payload_bytes_);
  if (!header.extent_no_crc_ && Crc32c(payload) != ref.payload_checksum_) {
    co_return absl::InternalError("recovered extent checksum mismatch");
  }
  if (ordered != nullptr) {
    // The caller awaits each extent before proceeding. Even an SPDK owner hop
    // has exclusive access to this bounded, non-affine decoder until return;
    // no borrowed I/O span or worker-owned metadata survives this call.
    auto status = ordered->Read(std::string_view(
        reinterpret_cast<const char*>(payload.data()), payload.size()));
    if (!status.ok()) co_return status;
  }
  if (!destination.empty()) {
    std::memcpy(destination.data(), payload.data(),
                std::min(payload.size(), destination.size()));
  }
  co_return absl::OkStatus();
}

Task<absl::StatusOr<std::string>>
StorageEngine::Impl::LoadRecoveryPayloadPrefix(
    WorkerStore& store, ExtentManifest extents, std::size_t bytes,
    OrderedGroupMetadataDecoder* ordered) {
  if (extents == nullptr || bytes > kMaxRecordPayloadBytes) {
    co_return absl::DataLossError("recovered payload prefix has no manifest");
  }
  // This third startup workspace stays distinct from both checkpoint
  // prefetch images and the ordinary block being decoded by the caller.
  const FixedBuffer scratch =
      store.buffers_.maintenance_read_buffer(MaintenanceReadKind::kTombRaider);
  std::string result(bytes, '\0');
  std::size_t copied = 0;
  for (std::size_t index = 0; index < extents->size(); ++index) {
    const ExtentRef ref = extents->at(index);
    const std::size_t count =
        std::min<std::size_t>(bytes - copied, ref.payload_bytes_);
    // The envelope is small, but every extent still crosses its CRC policy and
    // identity validation before this graph can become recovery authority.
    // Empty destinations validate the remaining payload without retaining it.
    // Ordered recovery also observes its entry headers in this same pass to
    // derive score bounds without a format change or value-sized allocation.
    const auto destination = std::span<std::byte>(
        reinterpret_cast<std::byte*>(result.data() + copied), count);
    absl::Status read;
    if (bycorf::SpdkStorageEnabled()) {
      // Scan-time extent owners may not be published yet. Use an eligible
      // device reader, exactly as external-key recovery does.
      const auto& owners = device_owners_[DeviceIndexForBlock(ref.block_id_)];
      const unsigned owner = owners[ref.block_id_ % owners.size()];
      if (owner != store.worker_->id()) {
        read = co_await bycorf::SubmitTaskTo(
            owner,
            [this, owner, ref, index, scratch, destination,
             ordered]() -> Task<absl::Status> {
              co_return co_await ReadRecoveryExtentInto(
                  *stores_[owner], ref, static_cast<std::uint32_t>(index),
                  scratch, destination, ordered);
            });
      } else {
        read = co_await ReadRecoveryExtentInto(
            store, ref, static_cast<std::uint32_t>(index), scratch, destination,
            ordered);
      }
    } else {
      read = co_await ReadRecoveryExtentInto(store, ref,
                                             static_cast<std::uint32_t>(index),
                                             scratch, destination, ordered);
    }
    if (!read.ok()) co_return read;
    copied += count;
  }
  if (copied != bytes) {
    co_return absl::DataLossError("recovered payload prefix is truncated");
  }
  co_return result;
}

std::uint16_t StorageEngine::Impl::RecoveredBlockOwner(
    const BlockHeader& block, std::uint64_t block_id) const noexcept {
  std::uint64_t mixed =
      block_id ^ (block.allocation_epoch_ + 0x9e3779b97f4a7c15ULL);
  mixed = (mixed ^ (mixed >> 30)) * 0xbf58476d1ce4e5b9ULL;
  mixed = (mixed ^ (mixed >> 27)) * 0x94d049bb133111ebULL;
  mixed ^= mixed >> 31;
  if (bycorf::SpdkStorageEnabled()) {
    const auto& owners = device_owners_[DeviceIndexForBlock(block_id)];
    if (block.layout_worker_count_ == worker_count_ &&
        std::binary_search(owners.begin(), owners.end(), block.writer_id_))
      return static_cast<std::uint16_t>(block.writer_id_);
    return owners[mixed % owners.size()];
  }
  // A durable writer ID may exceed the current topology after a scale-down.
  if (block.layout_worker_count_ == worker_count_ &&
      block.writer_id_ < worker_count_)
    return static_cast<std::uint16_t>(block.writer_id_);
  return static_cast<std::uint16_t>(mixed % worker_count_);
}

void StorageEngine::Impl::ReportRecoveryProgress(std::uint64_t records,
                                                 bool allocated) {
  const std::uint64_t scanned =
      recovery_scanned_blocks_.fetch_add(1, std::memory_order_relaxed) + 1;
  const std::uint64_t scanned_records =
      recovery_scanned_records_.fetch_add(records, std::memory_order_relaxed) +
      records;
  const std::uint64_t scanned_allocated =
      allocated ? recovery_scanned_allocated_.fetch_add(
                      1, std::memory_order_relaxed) +
                      1
                : recovery_scanned_allocated_.load(std::memory_order_relaxed);
  const auto now = std::chrono::steady_clock::now();
  const std::int64_t now_ms =
      std::chrono::duration_cast<std::chrono::milliseconds>(
          now.time_since_epoch())
          .count();
  const bool complete = scanned == total_data_blocks_;
  if (complete) {
    if (recovery_complete_logged_.exchange(true, std::memory_order_relaxed)) {
      return;
    }
  } else {
    std::int64_t next = recovery_next_log_ms_.load(std::memory_order_relaxed);
    if (now_ms < next || !recovery_next_log_ms_.compare_exchange_strong(
                             next, now_ms + 5000, std::memory_order_relaxed)) {
      return;
    }
  }

  // Free blocks are skipped without touching the disk, so the scan's workload
  // is the bitmap's allocated population, not device capacity. Rate, percent,
  // and ETA are all computed over allocated blocks.
  const std::uint64_t allocated_blocks = recovery_allocated_blocks_;
  const double elapsed_seconds = std::max(
      0.001, static_cast<double>(now_ms - recovery_started_ms_) / 1000.0);
  const double block_rate =
      static_cast<double>(scanned_allocated) / elapsed_seconds;
  const double record_rate =
      static_cast<double>(scanned_records) / elapsed_seconds;
  const double percent =
      allocated_blocks == 0 ? 100.0
                            : (static_cast<double>(scanned_allocated) * 100.0) /
                                  static_cast<double>(allocated_blocks);
  const std::uint64_t remaining = allocated_blocks > scanned_allocated
                                      ? allocated_blocks - scanned_allocated
                                      : 0;
  const double eta_seconds =
      block_rate == 0.0 ? 0.0 : static_cast<double>(remaining) / block_rate;
  spdlog::info(
      "storage recovery: blocks={}/{} ({:.1f}%) swept={}/{} records={} "
      "rate={:.0f} blocks/s {:.2f}M records/s eta={:.1f}s",
      scanned_allocated, allocated_blocks, percent, scanned, total_data_blocks_,
      scanned_records, block_rate, record_rate / 1000000.0, eta_seconds);
}

namespace {

// One scanner owns the allocations for every destination until the batches
// drain. Spend at most a tenth of the remaining share on routing so lazy
// database indexes and winner maps can grow while the batch is still live.
// Recompute after each drain. Cross-worker deliveries can change the balance
// in between, so index admission and batch-end checks remain authoritative.
std::size_t ScanBatchTarget(unsigned workers, unsigned worker_id) {
  const auto ceiling = RecoveryWorkerBatchTargetBytes(workers);
  const auto stats = GetWorkerMemoryStats(worker_id);
  if (stats.retained_limit_bytes_ == 0) return ceiling;
  auto available = stats.retained_limit_bytes_;
  for (const auto used : {stats.retained_bytes_, stats.admission_pending_bytes_,
                          stats.fullsync_reserved_bytes_}) {
    available -= std::min(available, used);
  }
  return std::min<std::uint64_t>(ceiling, available / 10);
}

}  // namespace

// One scanner lends its window to one synchronous owner merge at a time.
// A miss returns only the disk address. Index entries can move or be replaced
// by another scanner while I/O is in flight, so retry the same record from
// key lookup and check the new winner against the window again.
struct StorageEngine::Impl::RecoveryLsnWindow {
  std::uint64_t block_id_ = kInvalidBlockId;
  std::size_t start_ = 0;
  std::span<const std::byte> bytes_;

  bool needs_read() const {
    return block_id_ != kInvalidBlockId && bytes_.empty();
  }

  std::span<const std::byte> Header(const RecordIndexPrefix& winner) {
    const std::size_t offset = winner.record_offset();
    const auto size =
        std::min<std::size_t>(winner.total_disk_bytes(), kMaxRecordHeaderBytes);
    if (block_id_ == winner.block_id() && offset >= start_ &&
        offset + size <= start_ + bytes_.size())
      return bytes_.subspan(offset - start_, size);

    block_id_ = winner.block_id();
    start_ = offset - offset % kDirectIoAlignment;
    bytes_ = {};
    return {};
  }
};

Task<absl::StatusOr<std::span<const std::byte>>>
StorageEngine::Impl::ReadRecoveryHeaders(WorkerStore& scanner,
                                         std::uint64_t block_id,
                                         std::size_t start, std::size_t bytes) {
  // Checkpoint prefetch has drained. Defrag holds the current scan image
  // and Tomb Raider may be decoding an extent. The Tx cleaner is idle until
  // recovery ends. Even delegated reads borrow the initiating scanner's
  // workspace, so requests from other scanners cannot overwrite it.
  assert(scanner.checkpoint_reads_in_flight_.load(std::memory_order_acquire) ==
         0);
  auto io =
      scanner.buffers_.maintenance_read_buffer(MaintenanceReadKind::kTxCleaner);
  assert(bytes <= io.size_ && start + bytes <= kStorageBlockBytes);
  io.size_ = bytes;
  // The physical owner may still have a pending block batch. Route by device
  // eligibility, independent of the not-yet-published BlockState.
  unsigned reader = scanner.worker_->id();
  if (bycorf::SpdkStorageEnabled()) {
    const auto& owners = device_owners_[DeviceIndexForBlock(block_id)];
    if (!std::binary_search(owners.begin(), owners.end(), reader))
      reader = owners[block_id % owners.size()];
  }
  const auto [file, base] = FileOffset(block_id);
  const auto offset = base + start;
  auto read = [this, reader, io, file,
               offset]() -> Task<absl::StatusOr<std::size_t>> {
    auto& store = *stores_[reader];
    co_return co_await ReadStorageBuffer(
        *store.worker_, store.files_[file], io,
        store.buffers_.workspace_registered(io), offset);
  };
  absl::StatusOr<std::size_t> result;
  if (reader == scanner.worker_->id())
    result = co_await read();
  else
    result = co_await bycorf::SubmitTaskTo(reader, read);
  if (!result.ok()) co_return result.status();
  if (*result != io.size_)
    co_return absl::DataLossError("short recovery header read");
  co_return std::span<const std::byte>(io.data_, io.size_);
}

Task<absl::Status> StorageEngine::Impl::ResolveRecoveryTxids(
    WorkerStore& scanner, std::span<RecoveryLiveReference> roots) {
  // Index order scatters a batch across blocks. Group in place and read
  // just the aligned range covering the winning headers in each block.
  // Recovery has already checked their commit decisions and cannot recycle
  // any of these allocations until all owners finish accounting.
  std::sort(roots.begin(), roots.end(), [](const auto& a, const auto& b) {
    if (a.block_id_ != b.block_id_) return a.block_id_ < b.block_id_;
    return a.tagged_record_offset_ < b.tagged_record_offset_;
  });
  while (!roots.empty()) {
    const auto block_id = roots.front().block_id_;
    const auto next = std::find_if(
        roots.begin(), roots.end(),
        [block_id](const auto& ref) { return ref.block_id_ != block_id; });
    const auto block = std::span(roots.begin(), next);
    const std::size_t first = block.front().tagged_record_offset_;
    const std::size_t start = first - first % kDirectIoAlignment;
    const auto& last = block.back();
    const auto end =
        AlignDirect(last.tagged_record_offset_ +
                    std::min<std::size_t>(last.bytes_, kMaxRecordHeaderBytes));
    auto read =
        co_await ReadRecoveryHeaders(scanner, block_id, start, end - start);
    if (!read.ok()) co_return read.status();
    for (auto& ref : block) {
      RecordHeader header{};
      std::string_view key;
      if (!DecodeRecordHeader(read->subspan(ref.tagged_record_offset_ - start),
                              &header, &key) ||
          header.txid_ == 0 || header.kind_ == RecordKind::kTxCommit ||
          header.auxiliary_group_ ||
          header.allocation_epoch_ != ref.allocation_epoch_ ||
          header.total_disk_bytes_ != ref.bytes_)
        co_return absl::DataLossError(
            "winner changed during recovery transaction ID read");
      ref.txid_ = header.txid_;
    }
    roots = roots.subspan(block.size());
  }
  co_return absl::OkStatus();
}

Task<absl::Status> StorageEngine::Impl::ApplyRecoveryBatches(
    WorkerStore& store, std::vector<RecoveryBatch>* batches) {
  RecoveryLsnWindow window;
  for (unsigned target = 0; target < worker_count_; ++target) {
    RecoveryBatch& pending = batches->at(target);
    if (pending.blocks_.empty() && pending.records_.empty() &&
        pending.commit_records_.empty()) {
      continue;
    }
    RecoveryBatch batch;
    std::swap(batch, pending);
    std::size_t next = 0;
    for (;;) {
      auto applied = co_await bycorf::SubmitTo(
          target, [this, target, &batch, &next, &window]() {
            return ApplyRecovery(target, batch, next, window);
          });
      if (!applied.ok()) co_return applied;
      if (!window.needs_read()) break;
      // Two aligned pages cover even a straddling record header.
      auto read = co_await ReadRecoveryHeaders(
          store, window.block_id_, window.start_,
          std::min(kStorageBlockBytes - window.start_,
                   kDirectIoAlignment + kMaxRecordHeaderBytes));
      if (!read.ok()) co_return read.status();
      window.bytes_ = *read;
    }
  }
  co_return absl::OkStatus();
}

Task<absl::Status> StorageEngine::Impl::ResolveRecoveryKeyIdentities(
    WorkerStore& store) {
  // All KeyRecord and extent blocks now have owners. A relocated copy must
  // contain exactly the same key, even when its checksum was disabled.
  for (const auto& copy : store.recovery_key_copies_) {
    auto current = co_await FindIndirectKey(copy->id_);
    if (!current.ok()) co_return current.status();
    auto original = co_await LoadIndirectKey(**current);
    if (!original.ok()) co_return original.status();
    auto other = co_await LoadIndirectKey(*copy);
    if (!other.ok()) co_return other.status();
    if (*original != *other)
      co_return absl::DataLossError("inconsistent copies of indirect key");
  }
  RecoveryVector<IndirectKeyHandle>{}.swap(store.recovery_key_copies_);

  // A digest is only a filter. Distinct UUIDs may name the same bytes after
  // deletion and reinsertion, or genuinely different colliding keys. Compare
  // one pair at a time and point equal names at the first exact match.
  for (const auto& [digest, ids] : store.indirect_key_candidates_) {
    if (ids.size() < 2) continue;
    for (std::size_t i = 1; i < ids.size(); ++i) {
      auto current = co_await FindIndirectKey(ids[i]);
      if (!current.ok()) co_return current.status();
      auto original = co_await LoadIndirectKey(**current);
      if (!original.ok()) co_return original.status();
      for (std::size_t j = 0; j < i; ++j) {
        if (store.recovery_key_aliases_.contains(ids[j])) continue;
        auto candidate = co_await FindIndirectKey(ids[j]);
        if (!candidate.ok()) co_return candidate.status();
        if ((*candidate)->location_.logical_size_ != original->size()) continue;
        auto other = co_await LoadIndirectKey(**candidate);
        if (!other.ok()) co_return other.status();
        if (*original == *other) {
          store.recovery_key_aliases_.emplace(ids[i], ids[j]);
          break;
        }
      }
      // A second canonical UUID proves this digest alone cannot identify
      // the key. Equal aliases still pin their original physical UUIDs.
      if (!store.recovery_key_aliases_.contains(ids[i]))
        store.recovery_colliding_digests_.insert(digest);
    }
  }
  co_return absl::OkStatus();
}

Task<absl::Status> StorageEngine::Impl::ScanAssignedBlocks(
    WorkerStore& store, std::vector<RecoveryBatch>* batches,
    std::vector<std::uint64_t>* zero_blocks, RecoveryPass pass,
    RecoveryVector<RecoveryGroupBlock>& group_blocks,
    RecoveryDecisions* prerequisite_decisions, RecoveryGroupWindow window) {
  const bool prerequisite_pass = pass == RecoveryPass::kPrerequisites;
  const bool replay =
      pass == RecoveryPass::kGroups || pass == RecoveryPass::kGroupRoots;
  const bool children = pass == RecoveryPass::kGroups;
  // Aggregate on the scanner. A popular key should not contend on a
  // process-wide counter for each of its obsolete versions.
  std::vector<std::uint64_t> group_counts;
  assert(prerequisite_pass == (prerequisite_decisions != nullptr));
  std::size_t next_group_block = 0;
  // Startup drains checkpoint prefetch before this phase. All scan/grouped
  // recovery passes finish before maintenance can use these images; nested
  // extent validation borrows the separate Tomb Raider workspace.
  assert(store.checkpoint_reads_in_flight_.load(std::memory_order_acquire) ==
         0);
  FixedBuffer recovery =
      store.buffers_.maintenance_read_buffer(MaintenanceReadKind::kDefrag);
  FixedBuffer header_buffer = recovery;
  header_buffer.size_ = kBlockHeaderBytes;
  std::size_t batch_target_bytes = 0;
  std::size_t buffered_bytes = 0;
  // Check growth before moving the item. During reserve both allocations
  // coexist, and even unused slots count against the scanner's memory share.
  // Always allow one indivisible item in an empty batch to guarantee progress.
  auto try_append = [&]<typename T>(RecoveryVector<T>& items, T& item,
                                    std::size_t payload_bytes = 0) {
    if (buffered_bytes == 0) {
      batch_target_bytes = ScanBatchTarget(worker_count_, store.worker_->id());
    }
    const bool grow = items.size() == items.capacity();
    const auto next = std::max<std::size_t>(1, items.capacity() * 2);
    const auto allocation =
        grow ? AllocatorUsableSizeForRequest(next * sizeof(T)) : 0;
    if (buffered_bytes != 0 &&
        (buffered_bytes + payload_bytes > batch_target_bytes ||
         allocation > batch_target_bytes - buffered_bytes - payload_bytes)) {
      return false;
    }
    if (grow) {
      if (items.capacity() != 0) buffered_bytes -= mi_usable_size(items.data());
      items.reserve(next);
      buffered_bytes += mi_usable_size(items.data());
    }
    buffered_bytes += payload_bytes;
    items.push_back(std::move(item));
    return true;
  };
  std::vector<bool> cleared_header_files(store.files_.size(), false);

  // Preserve the global striped ownership of physical blocks, but visit one
  // block from each device in turn. Scanning every device to completion in
  // file order makes all workers saturate device 0 while every other NVMe is
  // idle, then move to device 1 together.
  std::vector<std::uint64_t> next_device_offsets(devices_.size());
  std::uint64_t device_linear_begin = 0;
  for (std::size_t device_index = 0; device_index < devices_.size();
       ++device_index) {
    const StorageDevice& device = devices_[device_index];
    if (bycorf::SpdkStorageEnabled()) {
      const auto& owners = device_owners_[device_index];
      const auto owner =
          std::lower_bound(owners.begin(), owners.end(), store.worker_->id());
      next_device_offsets[device_index] =
          owner == owners.end() || *owner != store.worker_->id()
              ? device.data_block_count_
              : static_cast<std::uint64_t>(owner - owners.begin());
    } else {
      next_device_offsets[device_index] =
          (store.worker_->id() + worker_count_ -
           device_linear_begin % worker_count_) %
          worker_count_;
    }
    device_linear_begin += device.data_block_count_;
  }
  while (true) {
    bool scanned_block = false;
    for (std::size_t device_index = 0; device_index < devices_.size();
         ++device_index) {
      const StorageDevice& device = devices_[device_index];
      std::uint64_t& next_device_offset = next_device_offsets[device_index];
      if (next_device_offset >= device.data_block_count_) {
        continue;
      }
      const std::uint64_t device_offset = next_device_offset;
      if (bycorf::SpdkStorageEnabled()) {
        next_device_offset += device_owners_[device_index].size();
      } else {
        next_device_offset += worker_count_;
      }
      scanned_block = true;
      const std::uint32_t local_block =
          static_cast<std::uint32_t>(device.data_block_begin_ + device_offset);
      const std::uint64_t block_id = MakeBlockId(device.id_, local_block);
      // The stripe order is stable across passes. A scanner only revisits
      // its own marked blocks, preserving device affinity and read order.
      if (replay) {
        if (next_group_block == group_blocks.size()) co_return absl::OkStatus();
        const auto& marked = group_blocks[next_group_block];
        if (marked.block_id_ != block_id) continue;
        if (!(children ? marked.children_ : marked.roots_)) {
          ++next_group_block;
          continue;
        }
      }
      const DeviceAllocator& allocator = *device_allocators_[device_index];
      const std::size_t bitmap_byte = local_block / 8;
      const unsigned bitmap_bit = local_block % 8;
      if ((std::to_integer<unsigned>(allocator.scan_bitmap_[bitmap_byte]) &
           (1U << bitmap_bit)) == 0) {
        if (replay)
          co_return absl::DataLossError("group block lost its allocation");
        if (!prerequisite_pass) ReportRecoveryProgress(0, /*allocated=*/false);
        continue;
      }
      const std::uint32_t file_id = device.file_index_;
      const std::uint64_t block_offset =
          static_cast<std::uint64_t>(local_block) * kStorageBlockBytes;
      const auto image = replay ? recovery : header_buffer;
      auto read = co_await ReadStorageBuffer(
          *store.worker_, store.files_[file_id], image,
          store.buffers_.workspace_registered(image), block_offset);
      if (!read.ok()) {
        co_return read.status();
      }
      if (*read != image.size_) {
        co_return absl::Status(absl::StatusCode::kInternal,
                               "short read while scanning block header");
      }
      std::span<const std::byte, kBlockHeaderBytes> block_bytes(
          header_buffer.data_, kBlockHeaderBytes);
      BlockHeader block{};
      if (replay) {
        const auto& expected = group_blocks[next_group_block++];
        if (!DecodeBlockHeaderPages(block_bytes, &block) ||
            block.allocation_epoch_ != expected.allocation_epoch_ ||
            block.committed_bytes_ != expected.committed_bytes_ ||
            (block.kind_ != BlockKind::kRecords &&
             block.kind_ != BlockKind::kTransaction))
          co_return absl::DataLossError("group block changed during recovery");
      } else if (IsZero(block_bytes) ||
                 !DecodeBlockHeaderPages(block_bytes, &block)) {
        // Activation can precede the first flush. A slot with no valid header
        // is reusable.
        if (!prerequisite_pass) zero_blocks->push_back(block_id);
        if (!prerequisite_pass) ReportRecoveryProgress(0, /*allocated=*/true);
        continue;
      }
      if (!RecordLocation::CanEncodeBlockIdentity(block_id,
                                                  block.allocation_epoch_)) {
        co_return absl::Status(
            absl::StatusCode::kOutOfRange,
            "durable block identity exceeds the runtime index range");
      }
      AtomicMax(&recovery_device_cursors_[device_index].next_local_,
                static_cast<std::uint64_t>(local_block) + 1);
      AtomicMax(&recovery_device_cursors_[device_index].next_allocation_epoch_,
                block.allocation_epoch_ + 1);
      AtomicMax(&recovery_max_lsn_, block.max_lsn_);

      if (block.kind_ == BlockKind::kRedisExportBacklog) {
        // Redis export history has no recovery identity. A restarted source
        // must start a new FULLRESYNC, so no command in this block is replayed.
        // Both initial passes see this header. Release and count this
        // runtime-only block only during the root pass.
        if (!prerequisite_pass) zero_blocks->push_back(block_id);
        if (!prerequisite_pass) ReportRecoveryProgress(0, /*allocated=*/true);
        continue;
      }
      if (block.kind_ == BlockKind::kCheckpointIndex) {
        // Checkpoint blocks are acceleration state, not record ownership.
        // The selected generation was already loaded through its bitmap;
        // every selected or stale checkpoint block becomes ordinary free space
        // once this startup completes.
        if (!prerequisite_pass) zero_blocks->push_back(block_id);
        if (!prerequisite_pass) ReportRecoveryProgress(0, /*allocated=*/true);
        continue;
      }

      if (block.kind_ == BlockKind::kTransaction &&
          checkpoint_active_.load(std::memory_order_acquire)) {
        // Checkpoint publication requires all transaction winners to be
        // promoted and every transaction block retired. Older allocators could
        // reactivate a retired tail without invalidating its header. Such
        // copies cannot contribute winners or decisions to this snapshot;
        // reclaim them before rebuilding runtime ownership. Failed checkpoint
        // validation still takes the ordinary transactional recovery path.
        if (!prerequisite_pass) {
          // A reusable scan slot keeps its allocation bit set. zero_blocks is
          // scan-local scratch: the caller publishes it only after this scan
          // and the recovery barriers succeed. Batch the durability fence by
          // file below instead of synchronizing every retired header.
          std::fill_n(header_buffer.data_, kBlockHeaderBytes, std::byte{0});
          auto cleared = co_await WriteStorageBuffer(
              *store.worker_, store.files_[file_id],
              std::span<const std::byte>(header_buffer.data_,
                                         kBlockHeaderBytes),
              store.buffers_.workspace_registered(header_buffer), header_buffer,
              block_offset);
          if (!cleared.ok()) co_return cleared.status();
          if (*cleared != kBlockHeaderBytes)
            co_return absl::InternalError(
                "short stale transaction header write");
          cleared_header_files[file_id] = true;
          zero_blocks->push_back(block_id);
          ReportRecoveryProgress(0, /*allocated=*/true);
        }
        continue;
      }

      const bool key_or_extent = block.kind_ == BlockKind::kIndirectKeys ||
                                 block.kind_ == BlockKind::kPayloadExtent;
      // Transaction decisions are independent of key ownership and epochs.
      // Discover them before the root pass resolves prepares. The group
      // reread neither registers physical blocks nor reports them twice.
      const bool decisions_only =
          prerequisite_pass && block.kind_ == BlockKind::kTransaction;
      if (!decisions_only && prerequisite_pass != key_or_extent) continue;
      const std::uint16_t block_owner = RecoveredBlockOwner(block, block_id);
      if (!decisions_only && !replay) {
        RecoveryBlock recovered{ActiveBlock{
            .block_id_ = block_id,
            .writer_id_ = block.writer_id_,
            .layout_worker_count_ = block.layout_worker_count_,
            .allocation_epoch_ = block.allocation_epoch_,
            .committed_bytes_ = block.committed_bytes_,
            .record_count_ = block.record_count_,
            .max_lsn_ = block.max_lsn_,
            .kind_ = block.kind_,
        }};
        while (!try_append(batches->at(block_owner).blocks_, recovered)) {
          auto applied = co_await ApplyRecoveryBatches(store, batches);
          if (!applied.ok()) co_return applied;
          buffered_bytes = 0;
        }
      }

      if (block.kind_ == BlockKind::kPayloadExtent ||
          (block.kind_ == BlockKind::kRecords &&
           checkpoint_active_.load(std::memory_order_acquire))) {
        ReportRecoveryProgress(0, /*allocated=*/true);
        continue;
      }

      if (!replay) {
        read = co_await ReadStorageBuffer(
            *store.worker_, store.files_[file_id], recovery,
            store.buffers_.workspace_registered(recovery), block_offset);
        if (!read.ok()) {
          co_return read.status();
        }
        if (*read != kStorageBlockBytes) {
          co_return absl::Status(absl::StatusCode::kInternal,
                                 "short read while scanning committed block");
        }
      }
      std::uint32_t record_offset = kBlockHeaderBytes;
      std::uint32_t records = 0;
      while (record_offset < block.committed_bytes_) {
        const std::optional<std::uint32_t> next = NextRecordOffset(
            recovery.data_, record_offset, block.committed_bytes_);
        if (!next.has_value()) {
          co_return absl::Status(absl::StatusCode::kInternal,
                                 "invalid or corrupt committed record header");
        }
        if (*next != record_offset) {
          record_offset = *next;
          continue;
        }
        RecordHeader record{};
        std::string_view key;
        std::span<const std::byte> record_bytes(
            recovery.data_ + record_offset,
            block.committed_bytes_ - record_offset);
        if (!DecodeRecordHeader(record_bytes, &record, &key) ||
            record.allocation_epoch_ != block.allocation_epoch_ ||
            record_offset + record.total_disk_bytes_ > block.committed_bytes_) {
          co_return absl::Status(absl::StatusCode::kInternal,
                                 "invalid or corrupt committed record header");
        }
        if ((block.kind_ == BlockKind::kTransaction) != (record.txid_ != 0)) {
          co_return absl::Status(
              absl::StatusCode::kInternal,
              "record txid does not match its physical block kind");
        }
        if (record.kind_ == RecordKind::kTxCommit &&
            block.kind_ != BlockKind::kTransaction) {
          co_return absl::Status(
              absl::StatusCode::kInternal,
              "TxCommit appears outside a transaction block");
        }
        // Block ownership, commit records and physical UUID dependencies
        // are registered only once, even for mixed root/auxiliary blocks.
        if (replay &&
            (!(children ? record.auxiliary_group_ : record.grouped_) ||
             record.kind_ == RecordKind::kTxCommit)) {
          record_offset += record.total_disk_bytes_;
          ++records;
          continue;
        }
        if (decisions_only) {
          if (record.kind_ == RecordKind::kTxCommit)
            prerequisite_decisions->Record(record.txid_);
          record_offset += record.total_disk_bytes_;
          ++records;
          continue;
        }
        AtomicMax(&recovery_max_lsn_, record.lsn_);
        AtomicMax(&recovery_max_txid_, record.txid_);
        // A batch prepare can survive without its decision. Never reuse that
        // id on the next boot and accidentally commit old prepared groups.
        AtomicMax(&recovery_max_txid_, record.group_batch_txid_);
        if (record.auxiliary_group_) {
          // Cleaner promotion clears transaction tags, not the independent
          // object revision. Its globally allocated id must remain reserved
          // even when this is the only surviving physical record carrying it.
          AtomicMax(&recovery_max_txid_, record.mutation_sequence_);
          AtomicMax(&recovery_max_txid_, record.group_incarnation_);
        }
        if (record.kind_ == RecordKind::kTxCommit) {
          // A commit decision, not a keyed record: exempt from the key and
          // epoch filters below — the transaction it commits may span
          // databases and partitions whose epochs are unrelated to this
          // record's own header fields.
          RecoveryBatch::CommitRecord commit{
              .block_id_ = block_id,
              .txid_ = record.txid_,
              .bytes_ = record.total_disk_bytes_,
          };
          while (
              !try_append(batches->at(block_owner).commit_records_, commit)) {
            auto applied = co_await ApplyRecoveryBatches(store, batches);
            if (!applied.ok()) co_return applied;
            buffered_bytes = 0;
          }
          record_offset += record.total_disk_bytes_;
          ++records;
          continue;
        }
        IndirectKeyHandle indirect_key;
        Digest digest{};
        if (!prerequisite_pass) {
          if (record.key_indirect_) {
            auto handle = co_await FindIndirectKey(record.key_id_);
            if (!handle.ok()) co_return handle.status();
            indirect_key = *handle;
            if (indirect_key->location_.logical_size_ != record.key_bytes_)
              co_return absl::DataLossError("indirect key length mismatch");
          }
          digest = indirect_key ? indirect_key->digest_ : ComputeDigest(key);
          // Route each grouped record exactly once, including obsolete
          // versions whose physical UUID still needs a source-block pin.
          if (record.grouped_ || record.auxiliary_group_) {
            if (!replay) {
              if (group_blocks.empty() ||
                  group_blocks.back().block_id_ != block_id)
                group_blocks.push_back({block_id, block.allocation_epoch_,
                                        block.committed_bytes_});
              auto& marked = group_blocks.back();
              marked.roots_ |= record.grouped_;
              marked.children_ |= record.auxiliary_group_;
              if (group_counts.empty())
                group_counts.resize(RecoveryGroupWindow::kBuckets);
              ++group_counts[RecoveryGroupWindow::Bucket(digest)];
            }
            if (!replay || !window.Contains(digest)) {
              record_offset += record.total_disk_bytes_;
              ++records;
              continue;
            }
          }
        }
        const std::byte* payload =
            recovery.data_ + record_offset + record.header_bytes_;
        const auto payload_span =
            std::span<const std::byte>(payload, record.payload_bytes_);
        if (!ValidateRecordPayload(record, payload_span)) {
          co_return absl::Status(absl::StatusCode::kInternal,
                                 "record payload checksum mismatch");
        }
        ExtentManifest extents;
        if (record.external_) {
          const std::uint64_t extent_bytes = record.logical_size_;
          auto decoded = DecodeManifest(
              payload_span, extent_bytes,
              record.kind_ != RecordKind::kValue ||
                  (record.value_type_ == ValueType::kString &&
                   !record.grouped_ && !record.auxiliary_group_));
          if (!decoded.ok()) {
            co_return decoded.status();
          }
          extents = std::move(*decoded);
        }
        if (block.kind_ == BlockKind::kIndirectKeys) {
          if (record.kind_ != RecordKind::kValue ||
              record.value_type_ != ValueType::kString ||
              record.key_indirect_ || record.grouped_ ||
              record.auxiliary_group_ || record.txid_ != 0 ||
              record.expire_at_ms_ != 0 || record.db_id_ != 0 ||
              record.db_epoch_ != 1 || record.replication_epoch_ != 1 ||
              key.size() != sizeof(IndirectKeyId) ||
              record.logical_size_ <= kInlineKeyMaxBytes)
            co_return absl::DataLossError("invalid indirect key record");
          IndirectKeyId id;
          std::memcpy(id.data(), key.data(), sizeof(id));
          // Hash inline KeyRecords directly in the pinned scan image. The
          // original bytes are needed again only for ambiguity or a consumer
          // that requires a complete key, such as grouped publication.
          std::string assembled;
          std::string_view original;
          if (record.external_) {
            auto loaded = co_await LoadExternalKeyForRecovery(
                store, extents, record.logical_size_);
            if (!loaded.ok()) co_return loaded.status();
            assembled = std::move(*loaded);
            original = assembled;
          } else {
            if (record.payload_bytes_ != record.logical_size_)
              co_return absl::DataLossError(
                  "indirect key payload length mismatch");
            original = std::string_view(reinterpret_cast<const char*>(payload),
                                        record.payload_bytes_);
          }
          if ((id[0] & 0x3fff) != RedisSlot(original))
            co_return absl::DataLossError("indirect key UUID slot mismatch");
          auto handle = std::make_shared<IndirectKey>();
          handle->id_ = id;
          handle->digest_ = ComputeDigest(original);
          handle->extents_ = extents;
          handle->lsn_ = record.lsn_;
          handle->physical_copies_ = 1;
          handle->location_ = RecordLocation(
              block_id, record.mutation_sequence_, record.allocation_epoch_, 0,
              record.logical_size_,
              RecordLocation::PackedMetadata::Encode(
                  record_offset, record.total_disk_bytes_, block_owner, false,
                  record.external_, false, false, false, false,
                  RecordKind::kValue, ValueType::kString, false, false));
          const unsigned owner = (id[0] & 0x3fff) % worker_count_;
          auto install = [this, owner, handle]() -> absl::Status {
            auto& target = *stores_[owner];
            const auto key = IndirectKeyIdBytes(handle->id_);
            auto* entry = target.indirect_keys_.Find(ComputeDigest(key), key);
            if (entry == nullptr) {
              auto inserted = InsertIndirectKey(target, handle);
              if (!inserted.ok()) return inserted;
              target.indirect_key_candidates_[handle->digest_].push_back(
                  handle->id_);
              if (!target.indirect_key_gc_queue_)
                target.indirect_key_gc_queue_ =
                    std::make_unique<std::deque<IndirectKeyId>>();
              target.indirect_key_gc_queue_->push_back(handle->id_);
            } else {
              auto& existing = entry->value_;
              if (existing->digest_ != handle->digest_ ||
                  existing->location_.logical_size_ !=
                      handle->location_.logical_size_)
                return absl::DataLossError(
                    "inconsistent copies of indirect key");
              const auto copies = existing->physical_copies_ + 1;
              if (existing->lsn_ < handle->lsn_) {
                target.recovery_key_copies_.push_back(std::move(existing));
                existing = handle;
              } else {
                target.recovery_key_copies_.push_back(handle);
              }
              existing->physical_copies_ = copies;
            }
            return absl::OkStatus();
          };
          absl::Status installed;
          if (owner == store.worker_->id())
            installed = install();
          else
            installed = co_await bycorf::SubmitTo(owner, std::move(install));
          if (!installed.ok()) co_return installed;
          auto note = [this, block_owner, block_id,
                       epoch = block.allocation_epoch_, id, record_offset] {
            stores_[block_owner]
                ->indirect_key_records_[{block_id, epoch}]
                .emplace_back(id, record_offset);
            return true;
          };
          if (block_owner == store.worker_->id())
            note();
          else
            co_await bycorf::SubmitTo(block_owner, std::move(note));
          record_offset += record.total_disk_bytes_;
          ++records;
          continue;
        }
        if (indirect_key) [[unlikely]] {
          auto retain = [this, block_owner, block_id,
                         epoch = block.allocation_epoch_, record_offset,
                         ref = indirect_key] {
            auto& physical = *stores_[block_owner];
            physical.indirect_key_references_[{block_id, epoch}].emplace(
                record_offset,
                PinIndirectKey(physical.local_indirect_keys_, ref));
            return true;
          };
          if (block_owner == store.worker_->id())
            retain();
          else
            co_await bycorf::SubmitTo(block_owner, std::move(retain));
        }
        if (record.db_epoch_ != DbEpoch(record.db_id_)) {
          record_offset += record.total_disk_bytes_;
          ++records;
          continue;
        }
        const std::uint16_t partition_id =
            record.key_indirect_
                ? static_cast<std::uint16_t>(record.key_id_[0] & 0x3fff)
                : RedisSlot(key);
        if (partition_id % block.layout_worker_count_ != block.writer_id_) {
          co_return absl::Status(absl::StatusCode::kInternal,
                                 "invalid or corrupt committed record header");
        }
        if (record.replication_epoch_ !=
            epoch_values_[kLogicalDatabaseCount + partition_id]) {
          record_offset += record.total_disk_bytes_;
          ++records;
          continue;
        }
        if (record.db_id_ >= options_.database_count_) {
          co_return absl::FailedPreconditionError(
              "storage contains current records in a disabled database");
        }
        const bool ordered = record.value_type_ == ValueType::kString ||
                             record.value_type_ == ValueType::kList ||
                             record.value_type_ == ValueType::kSortedSet ||
                             record.value_type_ == ValueType::kStream;
        const auto ordered_kind = OrderedKind(record.value_type_);
        std::optional<RecoveredGroupedRoot> grouped_root;
        std::optional<RecoveredGroupedRecord> auxiliary_group;
        std::optional<RecoveryOrderedMetadata> ordered_group;
        if (record.auxiliary_group_) {
          std::uint64_t group_bytes =
              record.external_ ? 0 : record.payload_bytes_;
          if (record.external_) {
            if (extents == nullptr)
              co_return absl::DataLossError("group extent manifest is missing");
            for (const auto& extent : *extents) {
              if (extent.payload_bytes_ > kMaxRecordPayloadBytes - group_bytes)
                co_return absl::DataLossError("group payload is too large");
              group_bytes += extent.payload_bytes_;
            }
          }
          // Value-only extents of an obsolete group may already have been
          // reclaimed while other live records retain this source block.
          // Its checked header contains all winner-selection metadata; touch
          // external values only after the complete root graph is selected.
          auxiliary_group = RecoveredGroupedRecord{
              .incarnation_ = record.group_incarnation_,
              .id_ = {.prefix_ = record.group_prefix_,
                      .bits_ = record.group_prefix_bits_},
              .sequence_ = record.mutation_sequence_,
              .lsn_ = record.lsn_,
              .txid_ = record.txid_,
              .batch_txid_ = record.group_batch_txid_,
              .field_count_ = record.logical_size_,
              .encoded_bytes_ = group_bytes,
              .retired_ = record.group_retired_,
          };
          if (!record.external_) {
            const std::string_view encoded(
                reinterpret_cast<const char*>(payload), record.payload_bytes_);
            if (ordered && IsOrderedPageId(auxiliary_group->id_)) {
              auto decoded = DecodeOrderedGroup(encoded);
              if (!decoded.ok()) co_return decoded.status();
              if (decoded->kind_ != ordered_kind ||
                  decoded->incarnation_ != auxiliary_group->incarnation_ ||
                  decoded->id_ != auxiliary_group->id_.prefix_ ||
                  decoded->retired_ != auxiliary_group->retired_ ||
                  OrderedGroupSize(*decoded) != auxiliary_group->field_count_) {
                co_return absl::DataLossError(
                    "ordered page disagrees with its record identity");
              }
              // Initialize only the active metadata alternative; Stream pages
              // never read score bounds, and live score bounds are known now.
              if (ordered_kind == OrderedCollectionKind::kStream) {
                ordered_group = RecoveryOrderedMetadata{
                    .previous_ = decoded->previous_,
                    .next_ = decoded->next_,
                    .max_key_ = {},
                };
                if (!decoded->retired_) {
                  auto max_key =
                      StreamRecordKey(decoded->entries_.back().value_);
                  if (!max_key.ok()) co_return max_key.status();
                  ordered_group->max_key_.Set(*max_key);
                }
              } else {
                ordered_group = RecoveryOrderedMetadata{
                    .previous_ = decoded->previous_,
                    .next_ = decoded->next_,
                    .scores_ = {.min_ = decoded->entries_.empty()
                                            ? 0
                                            : decoded->entries_.front().score_,
                                .max_ = decoded->entries_.empty()
                                            ? 0
                                            : decoded->entries_.back().score_},
                };
              }
            } else {
              auto decoded = DecodeHashGroup(encoded);
              if (!decoded.ok()) co_return decoded.status();
              if (decoded->incarnation_ != auxiliary_group->incarnation_ ||
                  decoded->id_ != auxiliary_group->id_ ||
                  decoded->retired_ != auxiliary_group->retired_ ||
                  decoded->value_.entries_.size() !=
                      auxiliary_group->field_count_) {
                co_return absl::DataLossError(
                    "Hash group payload disagrees with its record identity");
              }
            }
          }
        }
        if (record.grouped_) {
          std::size_t encoded_bytes = record.payload_bytes_;
          std::string metadata_bytes;
          std::string_view encoded;
          if (record.external_) {
            encoded_bytes = 0;
            for (const ExtentRef& ref : *extents) {
              if (encoded_bytes > kMaxRecordPayloadBytes - ref.payload_bytes_) {
                co_return absl::DataLossError(
                    "recovered group extent payload exceeds its limit");
              }
              encoded_bytes += ref.payload_bytes_;
            }
            // Root size is bounded by its payload format, independently of
            // the parent key stored in the record header or a KeyRecord.
            if (encoded_bytes > (ordered ? kIndexedSortedSetRootBytes
                                         : kGroupedHashRootBytes)) {
              co_return absl::DataLossError(
                  "recovered grouped root is too large");
            }
            auto loaded = co_await LoadRecoveryPayloadPrefix(store, extents,
                                                             encoded_bytes);
            if (!loaded.ok()) co_return loaded.status();
            metadata_bytes = std::move(*loaded);
            encoded = metadata_bytes;
          } else {
            encoded = std::string_view(reinterpret_cast<const char*>(payload),
                                       encoded_bytes);
          }
          if (ordered) {
            auto decoded = DecodeOrderedCollectionRoot(encoded);
            if (!decoded.ok()) co_return decoded.status();
            if (decoded->revision_ == 0) {
              decoded->revision_ = record.mutation_sequence_;
            }
            if (decoded->kind_ != ordered_kind ||
                decoded->logical_size() != record.logical_size_) {
              co_return absl::DataLossError(
                  "ordered root disagrees with its record header");
            }
            grouped_root = *decoded;
            AtomicMax(&recovery_max_txid_, decoded->revision_);
            AtomicMax(&recovery_max_txid_, decoded->incarnation_);
          } else {
            auto decoded = DecodeGroupedHashRoot(encoded);
            if (!decoded.ok()) co_return decoded.status();
            if (decoded->field_count_ != record.logical_size_) {
              co_return absl::DataLossError(
                  "grouped root count disagrees with its record header");
            }
            grouped_root = *decoded;
            AtomicMax(&recovery_max_txid_, decoded->revision_);
            AtomicMax(&recovery_max_txid_, decoded->incarnation_);
          }
        }
        RecoveryRecord recovered{
            .digest_ = digest,
            .key_ = record.key_indirect_ ? std::string{} : std::string(key),
            .indirect_key_ = std::move(indirect_key),
            .db_id_ = record.db_id_,
            .txid_ = record.txid_,
            .lsn_ = record.lsn_,
            .replication_epoch_ = record.replication_epoch_,
            .location_ = RecordLocation(
                block_id, record.mutation_sequence_, record.allocation_epoch_,
                record.expire_at_ms_,
                static_cast<std::uint32_t>(record.logical_size_),
                RecordLocation::PackedMetadata::Encode(
                    record_offset, record.total_disk_bytes_, block_owner, false,
                    record.external_, record.key_indirect_, false, false,
                    record.txid_ != 0, record.kind_, record.value_type_,
                    record.expire_at_ms_ != 0, record.grouped_)),
            .extents_ = extents,
            .auxiliary_group_ = auxiliary_group,
            .ordered_group_ = ordered_group,
            .grouped_root_ = grouped_root};
        std::size_t payload_bytes = recovered.key_.capacity();
        if (recovered.extents_ != nullptr) {
          payload_bytes += recovered.extents_->capacity() * sizeof(ExtentRef);
        }
        const unsigned key_owner = partition_id % worker_count_;
        while (!try_append(batches->at(key_owner).records_, recovered,
                           payload_bytes)) {
          auto applied = co_await ApplyRecoveryBatches(store, batches);
          if (!applied.ok()) co_return applied;
          buffered_bytes = 0;
        }
        record_offset += record.total_disk_bytes_;
        ++records;
      }
      if (record_offset != block.committed_bytes_ ||
          records != block.record_count_) {
        co_return absl::Status(
            absl::StatusCode::kInternal,
            "block committed boundary does not match records");
      }
      if (!decisions_only && !replay)
        ReportRecoveryProgress(records, /*allocated=*/true);
    }
    if (!scanned_block) break;
  }
  for (std::size_t i = 0; i < group_counts.size(); ++i)
    if (group_counts[i] != 0)
      recovery_group_counts_[i].fetch_add(group_counts[i],
                                          std::memory_order_relaxed);
  if (replay && next_group_block != group_blocks.size())
    co_return absl::DataLossError("incomplete grouped recovery scan");
  // Do not let the caller make any cleared slot reusable unless every write
  // is durable. A failed sync aborts recovery before allocator publication;
  // a later cold boot must not resurrect a header from a published free slot.
  for (std::size_t file_id = 0; file_id < cleared_header_files.size();
       ++file_id) {
    if (!cleared_header_files[file_id]) continue;
    auto synced =
        co_await bycorf::Fdatasync(*store.worker_, store.files_[file_id]);
    if (!synced.ok()) co_return synced;
  }
  co_return absl::OkStatus();
}

absl::Status StorageEngine::Impl::ApplyRecovery(unsigned target,
                                                RecoveryBatch& batch,
                                                std::size_t& next,
                                                RecoveryLsnWindow& window) {
  WorkerStore& store = *stores_[target];
  for (const RecoveryBlock& recovered : batch.blocks_) {
    const ActiveBlock& block = recovered.block_;
    BlockState& state =
        CreateBlockState(store, block.block_id_, block.allocation_epoch_);
    state.writer_id_ = block.writer_id_;
    state.layout_worker_count_ = block.layout_worker_count_;
    state.committed_bytes_ = block.committed_bytes_;
    state.allocated_ = true;
    state.kind_ = block.kind_;
    // Each nonempty KeyRecord block gets one directory entry and one
    // recovery pin. Ordinary read completions must not schedule defrag
    // while the live-byte count is still zero.
    if (block.kind_ == BlockKind::kIndirectKeys && block.record_count_ != 0)
      state.PinLocal();
    if (block.kind_ == BlockKind::kTransaction) {
      store.tx_blocks_.insert_or_assign(
          block.block_id_, WorkerStore::TxBlockRuntime{
                               .allocation_epoch_ = block.allocation_epoch_,
                               .txids_ = {},
                               .commit_ends_ = {},
                           });
      NoteTxBlockSealedLocal(store, block.block_id_);
    }
    // Recovered blocks have no staging buffer. Keep partial blocks sealed;
    // appending to one would otherwise dereference an absent in-memory copy.
  }

  // A retry must not reset block accounting or replay earlier candidates.
  batch.blocks_.clear();
  for (; next < batch.records_.size(); ++next) {
    RecoveryRecord& recovered = batch.records_[next];
    if (recovered.auxiliary_group_.has_value()) {
      auto applied = ApplyRecoveredGroup(store, recovered);
      if (!applied.ok()) return applied;
      continue;
    }
    if (recovered.txid_ != 0 && !recovery_decisions_.Contains(recovered.txid_))
      continue;
    absl::Status applied = ApplyRecoveredRecord(store, recovered, window);
    if (!applied.ok() || window.needs_read()) return applied;
  }
  for (const RecoveryBatch::CommitRecord& commit : batch.commit_records_) {
    BlockState* state = FindBlockState(store, commit.block_id_);
    if (state == nullptr || !state->allocated_) {
      Fail(absl::Status(absl::StatusCode::kInternal,
                        "recovered commit record has no owning block"));
      continue;
    }
    state->live_bytes_ += commit.bytes_;
    if (state->kind_ == BlockKind::kTransaction) {
      const auto tx_block = store.tx_blocks_.find(commit.block_id_);
      if (tx_block == store.tx_blocks_.end()) {
        Fail(absl::InternalError("recovered transaction block is untracked"));
        continue;
      }
      NoteTxRecordLocal(store, commit.block_id_, state->allocation_epoch_,
                        commit.txid_, commit.bytes_, true);
    }
  }
  if (WouldExceedMemoryLimit(0)) {
    return absl::ResourceExhaustedError(
        "recovery batch exceeds maxmemory including candidate metadata");
  }
  return absl::OkStatus();
}

absl::Status StorageEngine::Impl::ApplyRecoveredGroup(
    WorkerStore& store, RecoveryRecord& recovered) {
  const auto& candidate = *recovered.auxiliary_group_;
  // The outer EXEC can commit after an inner grouped command aborts.
  if ((candidate.txid_ && !recovery_decisions_.Contains(candidate.txid_)) ||
      (candidate.batch_txid_ &&
       !recovery_decisions_.Contains(candidate.batch_txid_)))
    return absl::OkStatus();

  const auto& indirect = recovered.indirect_key_;
  auto& partition = indirect ? PartitionFor(store, indirect->id_[0] & 0x3fff)
                             : PartitionForKey(store, recovered.key_);
  auto* index = partition.indexes_.Get(recovered.db_id_);
  if (!index) return absl::OkStatus();
  RecordIndex::Entry* entry = nullptr;
  if (!indirect) {
    entry = index->Find(recovered.digest_, recovered.key_);
  } else {
    // Relocated/recreated long keys may use different UUIDs. Only verified
    // aliases may match, even if two keys have the same digest and length.
    for (auto* found : index->FindIndirectCandidates(
             recovered.digest_, indirect->location_.logical_size_)) {
      auto match = store.MatchesRecoveryKey(found, *indirect);
      if (!match.ok()) return match.status();
      if (*match) {
        entry = found;
        break;
      }
    }
  }
  if (!entry || !entry->value_.grouped()) return absl::OkStatus();
  auto found = store.recovery_grouped_roots_.find(entry);
  if (found == store.recovery_grouped_roots_.end())
    return absl::DataLossError("missing grouped recovery root");
  auto& state = found->second;
  if (!state.error_.ok()) return absl::OkStatus();

  // Filter against the final incarnation and its independent revision
  // before choosing a winner. A newer prepare can be beyond the root.
  const auto* ordered = std::get_if<OrderedCollectionRoot>(&state.root_);
  const auto* hash = std::get_if<GroupedHashRoot>(&state.root_);
  if (ordered) {
    const auto revision = ordered->revision_ == 0
                              ? entry->value_.mutation_sequence_
                              : ordered->revision_;
    if (candidate.incarnation_ != ordered->incarnation_ ||
        candidate.sequence_ > revision)
      return absl::OkStatus();
    if (recovered.location_.value_type() != entry->value_.value_type()) {
      state.error_ =
          absl::DataLossError("ordered candidate has a different type");
      return absl::OkStatus();
    }
    if (!IsOrderedPageId(candidate.id_)) {
      if (!candidate.id_.IsHashPrefix()) {
        state.error_ = absl::DataLossError("invalid member group identity");
        return absl::OkStatus();
      }
      // A Sorted Set's member directory can lag its ordered pages.
      if (!ordered->member_index_) return absl::OkStatus();
      hash = &*ordered->member_index_;
    }
  }
  if (hash) {
    if (candidate.incarnation_ != hash->incarnation_ ||
        candidate.sequence_ > hash->revision_)
      return absl::OkStatus();
    if (!candidate.id_.IsHashPrefix() || candidate.sequence_ == 0 ||
        (candidate.retired_ && candidate.field_count_ != 0)) {
      state.error_ =
          absl::DataLossError("invalid recovered Hash group metadata");
      return absl::OkStatus();
    }
  }

  // The full prefix (including bit length) distinguishes retired split
  // parents from their children. LSN orders only copies of one revision.
  auto [it, inserted] = state.groups_.try_emplace(candidate.id_, recovered);
  if (inserted) return absl::OkStatus();
  const auto previous = it->second.AdjudicatedGroup();
  if (candidate.sequence_ == previous.sequence_ &&
      (candidate.field_count_ != previous.field_count_ ||
       candidate.encoded_bytes_ != previous.encoded_bytes_ ||
       candidate.retired_ != previous.retired_)) {
    state.error_ = absl::DataLossError("conflicting grouped recovery copies");
    return absl::OkStatus();
  }
  if (candidate.sequence_ > previous.sequence_ ||
      (candidate.sequence_ == previous.sequence_ &&
       candidate.lsn_ > previous.lsn_))
    it->second = RecoveryAuxiliaryRecord(recovered);
  return absl::OkStatus();
}

absl::Status StorageEngine::Impl::ApplyRecoveredRecord(
    WorkerStore& store, const RecoveryRecord& recovered,
    RecoveryLsnWindow& window) {
  auto& partition =
      recovered.indirect_key_
          ? PartitionFor(store, recovered.indirect_key_->id_[0] & 0x3fff)
          : PartitionForKey(store, recovered.key_);
  const RecoveryRecordView view{
      .digest_ = recovered.digest_,
      .key_ = recovered.key_,
      .indirect_key_ = recovered.indirect_key_.get(),
      .db_id_ = recovered.db_id_,
      .lsn_ = recovered.lsn_,
      .replication_epoch_ = recovered.replication_epoch_,
      .location_ = recovered.location_,
      .extents_ = &recovered.extents_,
      .grouped_root_ = recovered.grouped_root_.has_value()
                           ? &*recovered.grouped_root_
                           : nullptr,
  };
  return ApplyRecoveredRecord(store, partition, view, &window);
}

absl::Status StorageEngine::Impl::ApplyRecoveredRecord(
    WorkerStore& store, WorkerStore::PartitionStore& partition,
    const RecoveryRecordView& recovered, RecoveryLsnWindow* window) {
  assert(recovered.extents_ != nullptr);
  assert((window == nullptr) == recovered.checkpoint_snapshot_);
  {
    if (recovered.replication_epoch_ != partition.replication_epoch_) {
      return absl::OkStatus();
    }
    if (recovered.db_id_ >= options_.database_count_) {
      return absl::FailedPreconditionError(
          "storage contains current records in a disabled database");
    }
    const auto activation = EnsureDatabaseIndexes(store, recovered.db_id_);
    if (!activation.ok()) return activation;
    partition.mutation_sequence_ = std::max(
        partition.mutation_sequence_, recovered.location_.mutation_sequence_);
    auto& index = partition.indexes_[recovered.db_id_];
    RecordIndex::Entry* found = nullptr;
    const auto* indirect = recovered.indirect_key_;
    const auto key_bytes =
        indirect ? indirect->location_.logical_size_ : recovered.key_.size();
    const auto candidates =
        indirect ? index.FindIndirectCandidates(recovered.digest_, key_bytes)
                 : index.FindCandidates(recovered.digest_, recovered.key_);
    for (RecordIndex::Entry* candidate : candidates) {
      if (candidate->key_complete()) {
        found = candidate;
        break;
      }
      // A frozen checkpoint has only one winner per key, but no UUID in its
      // key object. Let cold recovery resolve any ambiguous snapshot.
      if (!indirect)
        return absl::DataLossError("ambiguous indirect checkpoint key");
      auto match = store.MatchesRecoveryKey(candidate, *indirect);
      if (!match.ok()) return match.status();
      if (*match) {
        found = candidate;
        break;
      }
    }
    // The shielding bit is not persisted; recovery rebuilds it exactly,
    // since every surviving record of the key passes through this merge:
    // whichever version currently wins learns whether a strictly older,
    // still-unexpired value remains on disk. Equal sequences are relocated
    // copies of the same version and shield nothing.
    const auto sequence = recovered.location_.mutation_sequence_;
    bool candidate_newer =
        found == nullptr || sequence > found->value_.mutation_sequence_;
    if (found && sequence == found->value_.mutation_sequence_) {
      // During cold merging the in-memory bit marks a validated checkpoint
      // winner on fallback. Its location takes precedence over physical LSN.
      bool compare_lsn =
          !recovered.checkpoint_snapshot_ && !found->value_.in_memory();
      if (recovered.grouped_root_ && found->value_.grouped()) {
        const auto current_root = store.recovery_grouped_roots_.find(found);
        if (current_root == store.recovery_grouped_roots_.end()) {
          return absl::DataLossError("grouped winner has no revision metadata");
        }
        // One replay envelope can modify a Hash several times. Its local
        // revision orders those mutations even across later GC copies.
        const auto revision = [](const auto& root) { return root.revision_; };
        const auto incoming_revision =
            std::visit(revision, *recovered.grouped_root_);
        const auto current_revision =
            std::visit(revision, current_root->second.root_);
        if (incoming_revision != current_revision) {
          candidate_newer = incoming_revision > current_revision;
          compare_lsn = false;
        }
      }
      if (compare_lsn) {
        // The root scan already validated this header and its allocation
        // epoch. Blocks cannot be recycled until recovery completes. Check
        // the record identity before trusting the reread LSN.
        const auto bytes = window->Header(found->value_);
        if (bytes.empty()) return absl::OkStatus();
        RecordHeader header{};
        std::string_view key;
        if (!DecodeRecordHeader(bytes, &header, &key) ||
            header.auxiliary_group_ || header.db_id_ != recovered.db_id_ ||
            header.db_epoch_ != DbEpoch(recovered.db_id_) ||
            header.replication_epoch_ != recovered.replication_epoch_ ||
            header.mutation_sequence_ != sequence ||
            header.total_disk_bytes_ != found->value_.total_disk_bytes() ||
            header.kind_ != found->value_.kind() ||
            header.value_type_ != found->value_.value_type() ||
            header.grouped_ != found->value_.grouped() ||
            header.key_bytes_ != key_bytes ||
            header.key_indirect_ != (indirect != nullptr) ||
            (indirect ? store.RecoveryKeyId(header.key_id_) !=
                            store.RecoveryKeyId(indirect->id_)
                      : key != recovered.key_))
          return absl::DataLossError("winner changed during recovery LSN read");
        candidate_newer = recovered.lsn_ > header.lsn_;
      }
    }
    if (candidate_newer) {
      if (recovered.location_.grouped() !=
          (recovered.grouped_root_ != nullptr)) {
        return absl::DataLossError(
            "recovered grouped winner has no root metadata");
      }
      const bool was_live =
          found != nullptr && found->value_.kind() == RecordKind::kValue;
      const bool is_live = recovered.location_.kind() == RecordKind::kValue;
      const bool was_expiring = was_live && ExpireAt(*found) != 0;
      const bool is_expiring =
          is_live && recovered.location_.expire_at_ms_ != 0;
      RecordLocation winner = recovered.location_;
      if (found != nullptr) {
        winner.set_shielding(
            found->value_.shielding() ||
            (found->value_.kind() == RecordKind::kValue &&
             found->value_.mutation_sequence_ <
                 recovered.location_.mutation_sequence_ &&
             (ExpireAt(*found) == 0 ||
              ExpireAt(*found) > std::max(recovered.location_.expire_at_ms_,
                                          UnixTimeMillis()))));
      }
      RecordIndex::Entry* winner_entry = found;
      if (winner_entry != nullptr) {
        auto replaced = ReplaceIndexLocation(store, index, winner_entry,
                                             recovered.digest_, winner);
        if (!replaced.ok()) return replaced.status();
        winner_entry = *replaced;
      } else {
        winner_entry =
            indirect
                ? index.InsertNewIndirect(recovered.digest_, key_bytes, winner)
                : index.InsertNew(recovered.digest_, recovered.key_, winner,
                                  !winner.key_indirect());
        if (winner_entry == nullptr) {
          return absl::ResourceExhaustedError(
              "recovery index entry capacity exhausted");
        }
        AddFullSyncCoverageEntry(partition, recovered.db_id_, key_bytes);
      }
      if (recovered.grouped_root_ != nullptr &&
          !recovered.checkpoint_snapshot_) {
        store.recovery_grouped_roots_.insert_or_assign(
            winner_entry, RecoveryGroupRoot{.root_ = *recovered.grouped_root_,
                                            .db_id_ = recovered.db_id_,
                                            .error_ = {},
                                            .groups_ = {}});
      } else {
        store.recovery_grouped_roots_.erase(winner_entry);
      }
      if (winner.external()) {
        store.external_manifests_.insert_or_assign(winner_entry,
                                                   *recovered.extents_);
      } else if (found != nullptr || !recovered.checkpoint_snapshot_) {
        store.external_manifests_.erase(winner_entry);
      }
      if (indirect &&
          store.recovery_colliding_digests_.contains(recovered.digest_)) {
        store.recovery_external_keys_.insert_or_assign(
            winner_entry, store.RecoveryKeyId(indirect->id_));
      }
      if (was_live != is_live) {
        if (is_live) {
          ++partition.live_key_count_[recovered.db_id_];
          ++store.live_key_count_[recovered.db_id_];
        } else {
          --partition.live_key_count_[recovered.db_id_];
          --store.live_key_count_[recovered.db_id_];
        }
      }
      if (was_expiring != is_expiring) {
        if (is_expiring) {
          ++partition.expiring_key_count_[recovered.db_id_];
        } else {
          --partition.expiring_key_count_[recovered.db_id_];
        }
      }
    } else if (recovered.location_.kind() == RecordKind::kValue &&
               recovered.location_.mutation_sequence_ <
                   found->value_.mutation_sequence_ &&
               (recovered.location_.expire_at_ms_ == 0 ||
                recovered.location_.expire_at_ms_ >
                    std::max(ExpireAt(*found), UnixTimeMillis()))) {
      found->value_.set_shielding(true);
    }
  }
  return absl::OkStatus();
}

StorageEngine::Impl::RecoveryExpiredTombstone
StorageEngine::Impl::ExpiredWinner(const RecordIndex::Entry& entry,
                                   std::uint8_t db_id, bool detached) const {
  RecoveryExpiredTombstone expired;
  if (entry.key_complete()) {
    expired.key_ = std::string(entry.key());
  } else {
    expired.key_ = MaterializeIndexLocation(entry);
  }
  expired.key_bytes_ = entry.logical_key_size();
  expired.db_id_ = db_id;
  expired.shielding_ = entry.value_.shielding();
  expired.detached_ = detached;
  return expired;
}

Task<absl::Status> StorageEngine::Impl::RecoverGroupedObjects(
    WorkerStore& store, std::optional<std::uint64_t> expiration_now_ms,
    std::vector<RecoveryExpiredTombstone>& expired_tombstones) {
  auto& roots = store.recovery_grouped_roots_;
  // All physical blocks are published before graph reconstruction. Send
  // references as each complete graph becomes visible, while its winners
  // still own both transaction IDs. A small batch amortizes worker hops
  // without competing with the directories being built on this owner.
  const auto target = std::min<std::size_t>(
      64 * 1024, RecoveryWorkerBatchTargetBytes(worker_count_));
  std::vector<std::vector<RecoveryLiveReference>> live(worker_count_);
  std::size_t buffered = 0;
  std::size_t released_since_collect = 0;
  for (auto it = roots.begin(); it != roots.end();) {
    // Detach this root's scratch before any failure path can erase the
    // index entry. The directory borrows winners only until publication.
    auto* entry = it->first;
    auto state = std::move(it->second);
    roots.erase(it++);
    const auto* root = &state.root_;
    const auto root_db = state.db_id_;
    RecoveryAuxiliaryRecords records;
    records.reserve(state.groups_.size());
    for (auto& [id, physical] : state.groups_) records.push_back(&physical);
    auto validate_selected = [&]() -> Task<absl::Status> {
      // An incomplete graph must not publish a side view or charge even
      // the children that passed validation before the missing child.
      for (const auto* physical : records) {
        if (!physical->grouped_reachable_) continue;
        auto checked = co_await ValidateRecoveredGroup(store, *physical);
        if (!checked.ok()) co_return checked;
      }
      co_return absl::OkStatus();
    };
    auto account_selected = [&]() -> Task<absl::Status> {
      for (const auto* physical : records) {
        if (!physical->grouped_reachable_) continue;
        const auto& location = physical->location_;
        if (location.block_owner() >= worker_count_)
          co_return absl::DataLossError(
              "recovered group has no physical owner");
        live[location.block_owner()].push_back({
            .block_id_ = location.block_id(),
            .allocation_epoch_ = location.allocation_epoch(),
            .txid_ = physical->txid_,
            .batch_txid_ = physical->batch_txid_,
            .bytes_ = location.total_disk_bytes(),
        });
        buffered += sizeof(RecoveryLiveReference);
        const auto& extents = physical->extents_;
        if (extents) {
          for (std::size_t i = 0; i < extents->size(); ++i) {
            const auto& extent = extents->at(i);
            const auto owner = BlockOwner(extent.block_id_);
            if (owner >= worker_count_)
              co_return absl::DataLossError("group has an unscanned extent");
            live[owner].push_back({
                .block_id_ = extent.block_id_,
                .allocation_epoch_ = extent.allocation_epoch_,
                .bytes_ = extent.payload_bytes_,
                .extent_ = true,
                .extent_payload_bytes_ = extent.payload_bytes_,
                .extent_index_ = static_cast<std::uint32_t>(i),
                .extent_payload_checksum_ = extent.payload_checksum_,
            });
            buffered += sizeof(RecoveryLiveReference);
            if (buffered >= target) {
              auto applied =
                  co_await ApplyRecoveryLiveReferenceBatches(store, &live);
              if (!applied.ok()) co_return applied;
              buffered = 0;
            }
          }
        }
        if (buffered >= target) {
          auto applied =
              co_await ApplyRecoveryLiveReferenceBatches(store, &live);
          if (!applied.ok()) co_return applied;
          buffered = 0;
        }
      }
      released_since_collect += records.size();
      if (released_since_collect >= 250'000) {
        state.groups_.clear();
        mi_collect(true);
        released_since_collect = 0;
      }
      co_return absl::OkStatus();
    };
    const RecordLocation location = MaterializeIndexLocation(*entry);
    std::string original;
    std::string_view key = entry->key();
    if (!entry->key_complete()) {
      auto loaded = co_await LoadOutOfIndexKey(store, location,
                                               entry->logical_key_size());
      if (!loaded.ok()) co_return loaded.status();
      original = std::move(*loaded);
      key = original;
    }
    auto& partition = PartitionForKey(store, key);
    const GroupedObjectVersion version{
        .root_ = location,
        .db_epoch_ = DbEpoch(root_db),
        .replication_epoch_ = partition.replication_epoch_,
        .index_generation_ = partition.grouped_generations_[root_db],
    };
    auto discard_expired_graph = [&](const absl::Status& failure) {
      if (!absl::IsDataLoss(failure) || !expiration_now_ms ||
          location.expire_at_ms_ == 0 ||
          location.expire_at_ms_ > *expiration_now_ms || location.shielding())
        return false;
      // Full-device expiration can retire children before the containing root
      // block is reclaimed. The dead winner must still suppress older roots,
      // but reconstructing its now-incomplete graph would prevent startup.
      // Never apply this escape valve to live or shielding winners, or to an
      // admission/I/O failure. Queue a fresh deletion before serving requests.
      expired_tombstones.push_back(ExpiredWinner(*entry, root_db, true));
      --partition.live_key_count_[root_db];
      --store.live_key_count_[root_db];
      --partition.expiring_key_count_[root_db];
      store.external_manifests_.erase(entry);
      store.recovery_external_keys_.erase(entry);
      const auto key_bytes = entry->logical_key_size();
      const bool erased = partition.indexes_[root_db].Erase(entry);
      assert(erased);
      if (erased) RemoveFullSyncCoverageEntry(partition, root_db, key_bytes);
      return true;
    };
    if (!state.error_.ok()) {
      if (!discard_expired_graph(state.error_)) co_return state.error_;
      continue;
    }
    if (const auto* ordered = std::get_if<OrderedCollectionRoot>(root)) {
      auto object =
          co_await RecoverOrderedObject(store, *ordered, version, records);
      if (!object.ok()) {
        if (!discard_expired_graph(object.status())) co_return object.status();
        continue;
      }
      auto checked = co_await validate_selected();
      if (!checked.ok()) {
        if (!discard_expired_graph(checked)) co_return checked;
        continue;
      }
      auto published = partition.grouped_objects_[root_db].Publish(
          key, nullptr, std::move(*object));
      if (!published.ok()) co_return published;
      auto accounted = co_await account_selected();
      if (!accounted.ok()) co_return accounted;
      continue;
    }
    RecoveryVector<RecoveredGroupedRecord> candidates;
    candidates.reserve(records.size());
    for (const auto* physical : records) {
      auto candidate = physical->AdjudicatedGroup();
      candidate.record_token_ = candidates.size();
      candidates.push_back(candidate);
    }
    auto directory = HashGroupDirectory::Recover(
        std::get<GroupedHashRoot>(*root), location.mutation_sequence_,
        candidates, {});
    if (!directory.ok()) {
      if (!discard_expired_graph(directory.status()))
        co_return directory.status();
      continue;
    }
    RecoveryVector<GroupedRecordLocation> locations;
    locations.reserve(directory->groups().size() +
                      directory->retired_groups().size());
    auto append_location = [&](const RecoveredGroupedRecord& selected) {
      RecoveryAuxiliaryRecord& physical = *records.at(selected.record_token_);
      physical.grouped_reachable_ = true;
      locations.push_back(GroupedRecordLocation{
          .id_ = selected.id_,
          .location_ = physical.location_,
          .extents_ = physical.extents_,
          .retired_ = selected.retired_,
      });
    };
    for (const auto& [prefix, selected] : directory->groups()) {
      append_location(selected);
    }
    // A split's retired parent remains live evidence while old parent bytes
    // can still be scanned. Forgetting it makes a later boot resurrect an
    // overlapping routing leaf even though the visible root did not change.
    for (const auto& [id, selected] : directory->retired_groups()) {
      append_location(selected);
    }
    auto checked = co_await validate_selected();
    if (!checked.ok()) {
      if (!discard_expired_graph(checked)) co_return checked;
      continue;
    }
    auto object =
        GroupedObject::Create(version, std::move(*directory), locations,
                              store.record_index_entry_arena_);
    if (!object.ok()) co_return object.status();
    auto published = partition.grouped_objects_[root_db].Publish(
        key, nullptr, std::move(*object));
    if (!published.ok()) co_return published;
    auto accounted = co_await account_selected();
    if (!accounted.ok()) co_return accounted;
  }
  roots.rehash(0);
  mi_collect(true);
  co_return co_await ApplyRecoveryLiveReferenceBatches(store, &live);
}

Task<absl::StatusOr<GroupedObject::Handle>>
StorageEngine::Impl::RecoverOrderedObject(
    WorkerStore& store, const OrderedCollectionRoot& root,
    GroupedObjectVersion version, const RecoveryAuxiliaryRecords& records) {
  const auto revision =
      root.revision_ == 0 ? version.root_.mutation_sequence_ : root.revision_;
  RecoveryVector<RecoveredGroupedRecord> member_candidates;
  RecoveryVector<RecoveredOrderedGroup> candidates;
  candidates.reserve(std::min<std::size_t>(records.size(), root.group_count_));
  for (std::size_t token = 0; token < records.size(); ++token) {
    auto& physical = *records[token];
    auto header = physical.AdjudicatedGroup();
    if (!IsOrderedPageId(header.id_)) {
      header.record_token_ = token;
      member_candidates.push_back(header);
      continue;
    }
    const auto id = header.id_.prefix_;
    RecoveredOrderedGroup candidate{{
        .incarnation_ = header.incarnation_,
        .id_ = id,
        .sequence_ = header.sequence_,
        .lsn_ = header.lsn_,
        .item_count_ = header.field_count_,
        .encoded_bytes_ = header.encoded_bytes_,
        // The standalone ordered codec reserves zero as an invalid token.
        .record_token_ = token + 1,
        .retired_ = header.retired_,
    }};
    if (physical.location_.external()) {
      const ExtentManifest& extents = physical.extents_;
      if (extents == nullptr) {
        co_return absl::DataLossError("ordered page has no extent manifest");
      }
      std::size_t bytes = 0;
      for (const auto& extent : *extents) {
        if (bytes > kMaxRecordPayloadBytes - extent.payload_bytes_)
          co_return absl::DataLossError("ordered page payload is too large");
        bytes += extent.payload_bytes_;
      }
      // Only the highest committed revision of each stable id reaches IO.
      // Superseded value-only extents may already be recycled. The selected
      // page is checked completely. Stream framing and scores into bounded
      // state while the same checksum pass skips member payloads; only the
      // routing envelope and two score bounds survive, even for huge members.
      OrderedGroupMetadataDecoder decoder(bytes);
      auto prefix = co_await LoadRecoveryPayloadPrefix(
          store, extents, kOrderedGroupHeaderBytes, &decoder);
      if (!prefix.ok()) co_return prefix.status();
      auto metadata = decoder.Finish();
      if (!metadata.ok()) co_return metadata.status();
      if (metadata->kind_ != root.kind_ ||
          metadata->incarnation_ != candidate.incarnation_ ||
          metadata->id_ != candidate.id_ ||
          metadata->retired_ != candidate.retired_ ||
          metadata->item_count_ != candidate.item_count_) {
        co_return absl::DataLossError(
            "ordered page envelope disagrees with its record identity");
      }
      candidate.previous_ = metadata->previous_;
      candidate.next_ = metadata->next_;
      candidate.min_score_ = metadata->min_score_;
      candidate.max_score_ = metadata->max_score_;
    } else {
      if (!physical.ordered_group_)
        co_return absl::DataLossError("ordered inline page has no metadata");
      candidate.previous_ = physical.ordered_group_->previous_;
      candidate.next_ = physical.ordered_group_->next_;
      if (root.kind_ == OrderedCollectionKind::kStream) {
        candidate.max_key_ = physical.ordered_group_->max_key_;
      } else {
        candidate.min_score_ = physical.ordered_group_->scores_.min_;
        candidate.max_score_ = physical.ordered_group_->scores_.max_;
      }
    }
    candidates.push_back(candidate);
  }
  std::optional<HashGroupDirectory> members;
  if (root.member_index_) {
    auto recovered = HashGroupDirectory::Recover(
        *root.member_index_, version.root_.mutation_sequence_,
        member_candidates, {});
    if (!recovered.ok()) co_return recovered.status();
    members = std::move(*recovered);
  }
  auto directory = OrderedGroupDirectory::Recover(
      root, revision, candidates, {}, version.root_.mutation_sequence_,
      std::move(members));
  if (!directory.ok()) co_return directory.status();
  RecoveryVector<GroupedRecordLocation> locations;
  locations.reserve(candidates.size());
  const auto append = [&](const OrderedGroupEntry& candidate) {
    auto& physical = *records[candidate.record_token_ - 1];
    physical.grouped_reachable_ = true;
    locations.push_back(GroupedRecordLocation{
        .id_ = {.prefix_ = candidate.id_, .bits_ = 0},
        .location_ = physical.location_,
        .extents_ = physical.extents_,
        .retired_ = candidate.retired_,
    });
  };
  for (const auto& candidate : directory->groups()) append(candidate);
  for (const auto& candidate : directory->retired_groups()) append(candidate);
  if (const auto* member_directory = directory->member_directory()) {
    auto append_member = [&](const RecoveredGroupedRecord& candidate) {
      auto& physical = *records[candidate.record_token_];
      physical.grouped_reachable_ = true;
      locations.push_back({.id_ = candidate.id_,
                           .location_ = physical.location_,
                           .extents_ = physical.extents_,
                           .retired_ = candidate.retired_});
    };
    for (const auto& [prefix, member] : member_directory->groups())
      append_member(member);
    for (const auto& [id, member] : member_directory->retired_groups())
      append_member(member);
  }
  co_return GroupedObject::CreateOrdered(version, std::move(*directory),
                                         locations,
                                         store.record_index_entry_arena_);
}

Task<absl::Status> StorageEngine::Impl::ValidateRecoveredGroup(
    WorkerStore& store, const RecoveryAuxiliaryRecord& record) {
  if (!record.location_.external()) co_return absl::OkStatus();
  // Ordered winners passed their CRC policy while resolving their links;
  // there is no reason to read their potentially huge bodies twice.
  if ((record.location_.value_type() == ValueType::kString ||
       record.location_.value_type() == ValueType::kList ||
       record.location_.value_type() == ValueType::kSortedSet ||
       record.location_.value_type() == ValueType::kStream) &&
      IsOrderedPageId(record.AdjudicatedGroup().id_))
    co_return absl::OkStatus();
  const ExtentManifest& extents = record.extents_;
  if (extents == nullptr) {
    co_return absl::DataLossError(
        "live recovered group has no extent manifest");
  }
  std::size_t encoded_bytes = 0;
  for (const ExtentRef& ref : *extents) {
    if (encoded_bytes > kMaxRecordPayloadBytes - ref.payload_bytes_) {
      co_return absl::DataLossError(
          "live recovered group payload is too large");
    }
    encoded_bytes += ref.payload_bytes_;
  }
  // This retains only a bounded envelope, but checks every byte of every
  // selected extent. Unreachable groups never reach this read: a freed or
  // reused obsolete extent cannot make an otherwise valid startup fail.
  auto prefix =
      co_await LoadRecoveryPayloadPrefix(store, extents, kHashGroupHeaderBytes);
  if (!prefix.ok()) co_return prefix.status();
  auto decoded = DecodeHashGroupMetadata(*prefix, encoded_bytes);
  if (!decoded.ok()) co_return decoded.status();
  const auto expected = record.AdjudicatedGroup();
  if (decoded->incarnation_ != expected.incarnation_ ||
      decoded->id_ != expected.id_ ||
      decoded->field_count_ != expected.field_count_ ||
      decoded->retired_ != expected.retired_) {
    co_return absl::DataLossError(
        "live Hash group envelope disagrees with its record identity");
  }
  co_return absl::OkStatus();
}

}  // namespace lavik::storage
