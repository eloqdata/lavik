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

#include "../impl.h"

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

}  // namespace lavik::storage
