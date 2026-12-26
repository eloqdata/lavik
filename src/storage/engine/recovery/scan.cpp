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

#include "../impl.h"
#include "budget.h"
#include "lavik/storage/detail/stream_records.h"

namespace lavik::storage {
namespace {

// A header slot that was written once but fails its checks. Later damage and a
// header write cut short by a crash look the same. A zero slot is normal: the
// first flush of a block and a restored block use only one slot.
bool HeaderSlotDamaged(std::span<const std::byte, kBlockHeaderBytes> slots,
                       std::size_t slot) noexcept {
  const auto bytes = slots.subspan(slot * kBlockHeaderSlotBytes)
                         .first<kBlockHeaderSlotBytes>();
  BlockHeader header;
  return !IsZero(bytes) && !DecodeBlockHeader(bytes, &header);
}

}  // namespace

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
  // Discovery uses the same physical stripes and device order. Validated
  // checkpoint blocks stay allocated through UUID replay, but are not part
  // of the prerequisite scan. Fallback discards this list before scanning.
  std::span<const std::uint64_t> checkpoint_blocks;
  if (prerequisite_pass)
    checkpoint_blocks = checkpoint_load_results_[store.worker_->id()].blocks_;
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
      // Other scanners can grow this worker's index between batches.
      batch_target_bytes = RecoveryRoutingTargetBytes(
          worker_count_, GetWorkerMemoryStats(store.worker_->id()));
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
      if (!checkpoint_blocks.empty() && checkpoint_blocks.front() == block_id) {
        checkpoint_blocks = checkpoint_blocks.subspan(1);
        continue;
      }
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
      std::uint8_t header_slot = 0;
      if (replay) {
        const auto& expected = group_blocks[next_group_block++];
        if (!DecodeBlockHeaderPages(block_bytes, &block) ||
            block.allocation_epoch_ != expected.allocation_epoch_ ||
            block.committed_bytes_ != expected.committed_bytes_ ||
            (block.kind_ != BlockKind::kRecords &&
             block.kind_ != BlockKind::kTransaction))
          co_return absl::DataLossError("group block changed during recovery");
      } else if (IsZero(block_bytes) ||
                 !DecodeBlockHeaderPages(block_bytes, &block, &header_slot)) {
        // Activation can precede the first flush. A slot with no valid header
        // is reusable.
        if (!prerequisite_pass) {
          if (HeaderSlotDamaged(block_bytes, 0) ||
              HeaderSlotDamaged(block_bytes, 1))
            spdlog::warn(
                "recovery: the block at offset {} of {} has no valid header; "
                "its header is damaged or a crash cut its first write short; "
                "records in this block are ignored",
                block_offset, device.path_);
          zero_blocks->push_back(block_id);
        }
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

      const bool from_checkpoint =
          block.kind_ == BlockKind::kRecords &&
          checkpoint_active_.load(std::memory_order_acquire);
      if (const auto end = AlignDirect(block.committed_bytes_);
          !prerequisite_pass && !replay &&
          block.kind_ != BlockKind::kPayloadExtent &&
          end < kStorageBlockBytes &&
          HeaderSlotDamaged(block_bytes, 1 - header_slot)) {
        // The valid slot can be the older one. Records of this allocation
        // behind its end were flushed after it was written.
        auto tail = co_await ReadRecoveryHeaders(store, block_id, end,
                                                 kDirectIoAlignment);
        if (LAVIK_FAULT_MATCHES("LAVIK_FAIL_RECOVERY_TAIL_READ", "1"))
          tail = absl::UnavailableError("injected read failure");
        // Only the messages here need this page. The scan reads the block again
        // below if it needs its records.
        if (!tail.ok()) {
          spdlog::warn(
              "recovery: the newest header of the block at offset {} of {} can "
              "be damaged, and the page behind byte {} of the block cannot be "
              "read: writes can be missing, and older values or deleted keys "
              "can be back: {}",
              block_offset, device.path_, end, tail.status().message());
        }
        RecordHeader next{};
        std::string_view next_key;
        if (tail.ok() && DecodeRecordHeader(*tail, &next, &next_key) &&
            next.allocation_epoch_ == block.allocation_epoch_) {
          // A checkpoint still has the keys of these records, but reads take
          // the end of the block from its header. It is valid for one start.
          spdlog::warn(
              "recovery: the newest header of the block at offset {} of {} is "
              "damaged or a crash cut its write short; records behind byte {} "
              "of the block {}: writes can be missing, and older values or "
              "deleted keys can be back",
              block_offset, device.path_, end,
              from_checkpoint
                  ? "cannot be read, and a start without a checkpoint ignores "
                    "them"
                  : "are ignored");
        }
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

      if (block.kind_ == BlockKind::kPayloadExtent || from_checkpoint) {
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
                  record_offset, record.total_disk_bytes_, block_owner,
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
                target.recovery_.key_copies_.push_back(std::move(existing));
                existing = handle;
              } else {
                target.recovery_.key_copies_.push_back(handle);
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
                    record_offset, record.total_disk_bytes_, block_owner,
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

}  // namespace lavik::storage
