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

#include <thread>

#if BYCORF_KERNEL_BYPASS
#include <spdk/env.h>
#include <spdk/env_dpdk.h>
#endif

#include "absl/strings/str_cat.h"
#include "archive_state.h"
#include "device_affinity.h"
#include "flush_policy.h"
#include "impl.h"

namespace lavik::storage {
namespace {

#if BYCORF_KERNEL_BYPASS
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
#endif

// Fixed metadata occupies an odd number of 4 KiB pages (one label followed
// by A/B pairs). The 8 MiB data boundary therefore always leaves this page
// available, even on v1 media. Its location depends on *labeled* capacity.
constexpr std::uint64_t UpgradeLabelOffset(std::uint64_t blocks) {
  return std::uint64_t{DataBlockBegin(blocks)} * kStorageBlockBytes -
         kDirectIoAlignment;
}
static_assert(kStorageBlockBytes % (2 * kDirectIoAlignment) == 0);

using LabelPage = std::array<std::byte, kDirectIoAlignment>;
// Give the temporary copy a separate signature. Its CRC is verified after
// restoring the normal signature, using the same codec as the primary.
constexpr auto kUpgradeLabelMagic = ~kDeviceLabelMagic;

absl::StatusOr<std::optional<DeviceLabel>> ReadDeviceLabel(
    const std::string& path, std::uint64_t physical_blocks, FixedBuffer scratch,
    bool& recovered_upgrade) {
  LabelPage page;
  auto status = ReadExactlyAt(path, page, kDeviceLabelOffset, scratch);
  if (!status.ok()) return status;
  DeviceLabel label;
  if (DecodeDeviceLabel(page, &label)) return label;
  bool uninitialized = IsZero(page);

  // A torn primary can lose even its capacity. Probe the last page of each
  // possible metadata prefix (at most nine reads at the 1 PiB device limit).
  // The path may have grown or shrunk since labeling. Check the candidate
  // against its own capacity and let Prepare validate the current path size.
  const auto prefixes = std::min<std::uint64_t>(
      physical_blocks, DataBlockBegin(kLocalBlockIdLimit));
  for (std::uint64_t prefix = 1; prefix <= prefixes; ++prefix) {
    const auto offset = prefix * kStorageBlockBytes - kDirectIoAlignment;
    status = ReadExactlyAt(path, page, offset, scratch);
    if (!status.ok()) return status;
    std::uint64_t magic;
    std::memcpy(&magic, page.data(), sizeof(magic));
    if (magic != kUpgradeLabelMagic) continue;
    uninitialized = false;
    std::memcpy(page.data(), &kDeviceLabelMagic, sizeof(kDeviceLabelMagic));
    if (DecodeDeviceLabel(page, &label) &&
        UpgradeLabelOffset(label.capacity_blocks_) == offset) {
      recovered_upgrade = true;
      return label;
    }
  }
  if (uninitialized) return std::optional<DeviceLabel>{};
  return absl::DataLossError(
      "invalid device label and no valid upgrade copy: " + path);
}

absl::Status PublishDeviceLabel(const std::string& path, DeviceLabel label,
                                std::uint32_t target_count, FixedBuffer scratch,
                                bool recovered_upgrade) {
  LabelPage page{};
  const auto offset = UpgradeLabelOffset(label.capacity_blocks_);
  assert(offset >= FixedMetadataBytes(label.capacity_blocks_));
  if (!recovered_upgrade && label.version_ == kStorageFormatVersion &&
      label.device_count_ == target_count) {
    // The primary may have committed just before a crash. Retire any leftover
    // shadow before allowing an operator to clear this label for
    // reprovisioning.
    auto status = ReadExactlyAt(path, page, offset, scratch);
    if (!status.ok()) return status;
    std::uint64_t magic;
    std::memcpy(&magic, page.data(), sizeof(magic));
    if (magic != kUpgradeLabelMagic) return absl::OkStatus();
    page.fill(std::byte{});
    return WriteExactlyAt(path, page, offset, true, scratch);
  }
  if (!recovered_upgrade) {
    EncodeDeviceLabel(label, page);
    std::memcpy(page.data(), &kUpgradeLabelMagic, sizeof(kUpgradeLabelMagic));
    auto status = WriteExactlyAt(path, page, offset, true, scratch);
    if (!status.ok()) return status;
  }
  // On retry the shadow may be the only valid copy. Leave it intact until
  // the canonical v2 label has reached stable storage.
  label.version_ = kStorageFormatVersion;
  label.device_count_ = target_count;
  auto status = WriteDeviceLabel(path, label, scratch);
  if (!status.ok()) return status;
  page.fill(std::byte{});
  return WriteExactlyAt(path, page, offset, true, scratch);
}

std::vector<std::uint64_t> InitialEpochValues() {
  std::vector<std::uint64_t> values(kEpochValueCount, 1);
  std::fill(values.begin() + kCheckpointGenerationIndex, values.end(), 0);
  return values;
}

struct MirroredSystemStateRoot {
  std::uint64_t generation_ = 0;
  SystemStateRoot root_{};
  std::array<std::byte, sizeof(SystemStateRoot)> payload_{};
};

absl::StatusOr<std::vector<MirroredSystemStateRoot>>
ReadSystemStateRootCandidates(const std::string& path,
                              FixedBuffer read_buffer) {
  std::vector<MirroredSystemStateRoot> candidates;
  bool saw_nonzero = false;
  for (unsigned slot = 0; slot < 2; ++slot) {
    std::array<std::byte, kDirectIoAlignment> page{};
    absl::Status read = ReadExactlyAt(
        path, page, MetadataPageSlotOffset(kSystemStateMetadataOffset, 0, slot),
        read_buffer);
    if (!read.ok()) return read;
    if (IsZero(page)) continue;
    saw_nonzero = true;
    MirroredSystemStateRoot candidate;
    if (!DecodeMetadataPage(page, MetadataPageKind::kSystemState, 0,
                            &candidate.generation_, candidate.payload_) ||
        !DecodeSystemStateRoot(candidate.payload_, &candidate.root_) ||
        candidate.root_.generation_ != candidate.generation_) {
      continue;
    }
    candidates.push_back(candidate);
  }
  if (saw_nonzero && candidates.empty()) {
    return absl::InternalError(
        "both fixed system-state root slots are corrupt: " + path);
  }
  return candidates;
}

absl::StatusOr<std::optional<MirroredSystemStateRoot>>
SelectCommonSystemStateRoot(const std::vector<std::string>& paths,
                            FixedBuffer read_buffer) {
  if (paths.empty()) return std::optional<MirroredSystemStateRoot>{};
  std::vector<std::vector<MirroredSystemStateRoot>> candidates;
  candidates.reserve(paths.size());
  bool saw_any = false;
  for (const std::string& path : paths) {
    auto loaded = ReadSystemStateRootCandidates(path, read_buffer);
    if (!loaded.ok()) return loaded.status();
    saw_any |= !loaded->empty();
    candidates.push_back(std::move(*loaded));
  }
  if (!saw_any) return std::optional<MirroredSystemStateRoot>{};
  std::optional<MirroredSystemStateRoot> selected;
  for (const MirroredSystemStateRoot& candidate : candidates.front()) {
    bool common = true;
    for (std::size_t device = 1; device < candidates.size() && common;
         ++device) {
      common =
          std::any_of(candidates[device].begin(), candidates[device].end(),
                      [&](const MirroredSystemStateRoot& other) {
                        return other.generation_ == candidate.generation_ &&
                               other.root_ == candidate.root_;
                      });
    }
    if (common && (!selected.has_value() ||
                   candidate.generation_ > selected->generation_)) {
      selected = candidate;
    }
  }
  if (!selected.has_value()) {
    return absl::FailedPreconditionError(
        "existing devices have no common valid system-state generation");
  }
  return selected;
}

}  // namespace

absl::Status ResetStorageMetadata(const std::string& path,
                                  std::uint64_t capacity_blocks,
                                  FixedBuffer write_buffer) {
  const std::size_t kResetChunkBytes = write_buffer.size_;
  const std::uint64_t bytes =
      static_cast<std::uint64_t>(DataBlockBegin(capacity_blocks)) *
      kStorageBlockBytes;
  std::fill_n(write_buffer.data_, kResetChunkBytes, std::byte{0});
  const std::span<const std::byte> zero(write_buffer.data_, kResetChunkBytes);

  if (bycorf::IsSpdkStoragePath(path)) {
    for (std::uint64_t offset = 0; offset < bytes; offset += kResetChunkBytes) {
      const std::size_t chunk = static_cast<std::size_t>(
          std::min<std::uint64_t>(kResetChunkBytes, bytes - offset));
      absl::Status status =
          WriteExactlyAt(path, zero.first(chunk), offset,
                         offset + chunk == bytes, write_buffer);
      if (!status.ok()) return status;
    }
    return absl::OkStatus();
  }

  const int fd = ::open(path.c_str(), O_RDWR | O_CLOEXEC);
  if (fd < 0) {
    return absl::InternalError(
        absl::StrCat("open storage path for reset failed: ", path, ": ",
                     std::strerror(errno)));
  }
  absl::Status status = absl::OkStatus();
  for (std::uint64_t offset = 0; offset < bytes; offset += kResetChunkBytes) {
    const std::size_t chunk = static_cast<std::size_t>(
        std::min<std::uint64_t>(kResetChunkBytes, bytes - offset));
    status = WriteExactlyAt(fd, std::span<const std::byte>(zero.data(), chunk),
                            offset);
    if (!status.ok()) break;
  }
  if (status.ok() && ::fdatasync(fd) != 0) {
    status = absl::InternalError(absl::StrCat(
        "storage reset fdatasync failed: ", path, ": ", std::strerror(errno)));
  }
  const int close_error = ::close(fd);
  if (status.ok() && close_error != 0) {
    status = absl::InternalError(
        absl::StrCat("close storage path after reset failed: ", path));
  }
  return status;
}

namespace {
absl::Status InitializeAddedDeviceMetadata(
    const std::string& path, std::uint64_t capacity_blocks,
    const std::vector<std::uint64_t>& epoch_values,
    const std::optional<MirroredSystemStateRoot>& root,
    FixedBuffer write_buffer) {
  // A zero label says nothing about either slot of the old metadata pages.
  // Start with an empty prefix before installing the inherited state.
  auto status = ResetStorageMetadata(path, capacity_blocks, write_buffer);
  if (!status.ok()) return status;

  for (std::size_t page_index = 0; page_index < kEpochMetadataPageCount;
       ++page_index) {
    const std::size_t byte_offset = page_index * kMetadataPagePayloadBytes;
    const std::size_t payload_bytes =
        std::min(kMetadataPagePayloadBytes, kEpochMetadataBytes - byte_offset);
    std::array<std::byte, kDirectIoAlignment> page{};
    EncodeMetadataPage(
        MetadataPageKind::kEpochs, static_cast<std::uint32_t>(page_index), 1,
        std::span<const std::byte>(
            reinterpret_cast<const std::byte*>(epoch_values.data()) +
                byte_offset,
            payload_bytes),
        page);
    status = WriteExactlyAt(
        path, page, MetadataPageSlotOffset(kEpochMetadataOffset, page_index, 0),
        true, write_buffer);
    if (!status.ok()) {
      return status;
    }
  }

  if (!root) return absl::OkStatus();
  std::array<std::byte, kDirectIoAlignment> page{};
  EncodeMetadataPage(MetadataPageKind::kSystemState, 0, root->generation_,
                     root->payload_, page);
  const unsigned slot = static_cast<unsigned>((root->generation_ - 1) & 1);
  return WriteExactlyAt(
      path, page, MetadataPageSlotOffset(kSystemStateMetadataOffset, 0, slot),
      true, write_buffer);
}

}  // namespace

absl::Status StorageEngine::Impl::Prepare(unsigned worker_count) {
  // Cross-owner recovery tests must retain their tagged source until the
  // client explicitly enables cleaning. Pausing after the listener opens can
  // race the autonomous cleaner's first pass over recovered sealed blocks.
  LAVIK_FAULT_INJECT(
      if (std::getenv("LAVIK_TX_CLEANER_START_PAUSED") != nullptr)
          tx_cleaner_cooldown_ms_.store(0, std::memory_order_release););
  if (options_.database_count_ == 0 ||
      options_.database_count_ > kLogicalDatabaseCount) {
    return absl::InvalidArgumentError("invalid runtime database count");
  }
  if (worker_count == 0 || options_.data_files_.empty()) {
    return absl::Status(absl::StatusCode::kInvalidArgument,
                        "storage requires workers and at least one data file");
  }
  if (worker_count > kLogicalStorageShards) {
    return absl::Status(absl::StatusCode::kInvalidArgument,
                        "storage worker count exceeds logical storage shards");
  }
  if (options_.flush_depth_ == 0) [[unlikely]]
    return absl::InvalidArgumentError("flush-depth must be positive");
  if (options_.defrag_max_active_per_device_ == 0 ||
      options_.defrag_max_active_per_device_ > kDefragReserveBlocksPerDevice) {
    return absl::Status(
        absl::StatusCode::kInvalidArgument,
        "defrag concurrency must be between 1 and the per-device reserve");
  }
  if (options_.data_files_.size() > std::numeric_limits<std::uint16_t>::max()) {
    return absl::Status(absl::StatusCode::kOutOfRange, "too many data files");
  }

  std::size_t direct_io_alignment = 1;
  std::vector<StoragePathInfo> path_info;
  path_info.reserve(options_.data_files_.size());
  std::vector<std::optional<DeviceLabel>> labels;
  for (const std::string& path : options_.data_files_) {
    auto probed = ProbeStoragePath(path);
    if (!probed.ok()) {
      return probed.status();
    }
    if (probed->size_bytes_ < 2 * kStorageBlockBytes) {
      return absl::Status(
          absl::StatusCode::kOutOfRange,
          "storage path is too small to hold metadata and data: " + path);
    }
    direct_io_alignment = std::max(direct_io_alignment, probed->io_alignment_);
    path_info.push_back(*probed);
  }

  // Bootstrap reads borrow worker zero's maintenance image before workers or
  // registered pools exist. That exact allocation remains with the worker for
  // recovery and maintenance. All synchronous uses finish before handoff.
  stores_.reserve(worker_count);
  stores_.push_back(std::make_unique<WorkerStore>());
  absl::Status prepared = stores_[0]->buffers_.PrepareMaintenanceBuffers(
      0, options_.buffers_.alignment_);
  if (!prepared.ok()) return prepared;
  const FixedBuffer startup_read = stores_[0]->buffers_.maintenance_read_buffer(
      MaintenanceReadKind::kDefrag);
  // Device ids are dense even when input paths are reordered. Allocate by id
  // now, before reset/label writes, and resolve paths to these same owners
  // below.
  device_allocators_.clear();
  device_allocators_.reserve(options_.data_files_.size());
  for (std::size_t id = 0; id < options_.data_files_.size(); ++id) {
    auto allocator = std::make_unique<DeviceAllocator>();
    allocator->owner_ = static_cast<bycorf::WorkerId>(id % worker_count);
    absl::Status status = allocator->InitMetadataWriteBuffer(id);
    if (!status.ok()) return status;
    device_allocators_.push_back(std::move(allocator));
  }

  labels.resize(options_.data_files_.size());
  std::vector<bool> recovered_upgrades(labels.size());
  if (options_.reset_data_files_) {
    // Validate the complete target set before the first destructive write.
    // The normal preparation below repeats these checks while constructing
    // device state, but this preflight prevents avoidable partial resets.
    for (std::size_t i = 0; i < path_info.size(); ++i) {
      for (std::size_t previous = 0; previous < i; ++previous) {
        if (options_.data_files_[previous] == options_.data_files_[i]) {
          return absl::FailedPreconditionError(
              "duplicate storage path configured for reset: " +
              options_.data_files_[i]);
        }
      }
      const StoragePathInfo& probed = path_info[i];
      if (!probed.is_block_device_ &&
          probed.size_bytes_ % kStorageBlockBytes != 0) {
        return absl::InvalidArgumentError(
            "new regular storage file size must be a multiple of 8 MiB: " +
            options_.data_files_[i]);
      }
      const std::uint64_t capacity_blocks =
          probed.size_bytes_ / kStorageBlockBytes;
      if (capacity_blocks > kLocalBlockIdLimit) {
        return absl::OutOfRangeError(
            "each data file or device is limited to 1 PiB: " +
            options_.data_files_[i]);
      }
      const std::uint32_t data_block_begin = DataBlockBegin(capacity_blocks);
      if (data_block_begin >= capacity_blocks ||
          capacity_blocks - data_block_begin <= kDefragReserveBlocksPerDevice) {
        return absl::OutOfRangeError(
            "storage path has no foreground block after its per-device "
            "defrag reserve; each device must be at least 80 MiB: " +
            options_.data_files_[i]);
      }
    }
    for (std::size_t i = 0; i < path_info.size(); ++i) {
      spdlog::warn("resetting all Lavik data on storage path {}",
                   options_.data_files_[i]);
      absl::Status reset =
          ResetStorageMetadata(options_.data_files_[i],
                               path_info[i].size_bytes_ / kStorageBlockBytes,
                               device_allocators_[i]->metadata_write_buffer_);
      if (!reset.ok()) return reset;
    }
  } else {
    for (std::size_t i = 0; i < options_.data_files_.size(); ++i) {
      bool recovered_upgrade = false;
      auto label =
          ReadDeviceLabel(options_.data_files_[i],
                          path_info[i].size_bytes_ / kStorageBlockBytes,
                          startup_read, recovered_upgrade);
      recovered_upgrades[i] = recovered_upgrade;
      if (!label.ok()) return label.status();
      if (label->has_value()) {
        const auto& disk = **label;
        auto state =
            ReadArchiveState(options_.data_files_[i], disk, startup_read);
        if (!state.ok()) return state.status();
        if (state->stamp.phase == ArchivePhase::kLocalRestore)
          return absl::FailedPreconditionError(
              "incomplete local restore; rerun --object-restore-local");
        if (state->stamp.phase == ArchivePhase::kUnknown)
          return absl::FailedPreconditionError(
              "unreadable archive state; rerun the intended offline restore");
        if (state->stamp.phase == ArchivePhase::kRestoreAndPublish)
          return absl::FailedPreconditionError(
              "incomplete object restore; rerun --object-restore-and-publish");
        if (!options_.archive_ && state->stamp.phase == ArchivePhase::kBound) {
          // Both native backends can write without recording remote WAL
          // markers. Persist this before admitting any such writes.
          auto status = WriteArchiveState(
              options_.data_files_[i], disk, *state, ArchivePhase::kDetached,
              std::string_view(state->stamp.generation.data(),
                               state->stamp.generation.size()),
              device_allocators_[i]->metadata_write_buffer_);
          if (!status.ok()) return status;
        }
      }
      labels[i] = std::move(*label);
    }
  }

  std::uint64_t storage_set_id = 0;
  std::uint32_t minimum_device_count = 0;
  std::uint32_t maximum_device_count = 0;
  bool has_existing_device = false;
  bool has_empty_device = false;
  absl::flat_hash_map<std::uint64_t, std::size_t> seen_device_ids;
  for (std::size_t i = 0; i < labels.size(); ++i) {
    if (!labels[i].has_value()) {
      has_empty_device = true;
      continue;
    }
    has_existing_device = true;
    const DeviceLabel& label = *labels[i];
    if (storage_set_id == 0) {
      storage_set_id = label.storage_set_id_;
    } else if (storage_set_id != label.storage_set_id_) {
      return absl::Status(
          absl::StatusCode::kFailedPrecondition,
          "configured devices belong to different storage sets");
    }
    minimum_device_count =
        minimum_device_count == 0
            ? label.device_count_
            : std::min(minimum_device_count, label.device_count_);
    maximum_device_count = std::max(maximum_device_count, label.device_count_);
    if (!seen_device_ids.try_emplace(label.device_id_, i).second) {
      return absl::Status(absl::StatusCode::kFailedPrecondition,
                          "duplicate device id in configured storage files");
    }
  }

  const std::uint32_t configured_device_count =
      static_cast<std::uint32_t>(labels.size());
  std::vector<std::uint64_t> assigned_device_ids(labels.size(),
                                                 kInvalidBlockId);
  std::uint32_t previous_device_count = 0;
  if (has_existing_device) {
    previous_device_count = minimum_device_count;
    if (maximum_device_count > configured_device_count ||
        (maximum_device_count != previous_device_count &&
         maximum_device_count != configured_device_count)) {
      return absl::Status(absl::StatusCode::kFailedPrecondition,
                          "configured devices disagree on storage-set size");
    }
    for (const auto& [id, path_index] : seen_device_ids) {
      const DeviceLabel& label = *labels[path_index];
      if (id >= configured_device_count ||
          (label.device_count_ != previous_device_count &&
           label.device_count_ != configured_device_count)) {
        return absl::Status(absl::StatusCode::kFailedPrecondition,
                            "invalid interrupted storage-set expansion state");
      }
      assigned_device_ids[path_index] = id;
    }
    // The complete old set must be present. This prevents an empty replacement
    // path from silently hiding a lost initialized device.
    for (std::uint64_t id = 0; id < previous_device_count; ++id) {
      if (!seen_device_ids.contains(id)) {
        return absl::Status(absl::StatusCode::kFailedPrecondition,
                            "configured storage set is missing existing "
                            "device id " +
                                std::to_string(id));
      }
    }
    if (configured_device_count == previous_device_count && has_empty_device) {
      return absl::Status(absl::StatusCode::kFailedPrecondition,
                          "an empty path cannot replace a missing initialized "
                          "storage device");
    }
    std::uint64_t next_id = previous_device_count;
    for (std::size_t i = 0; i < labels.size(); ++i) {
      if (labels[i].has_value()) {
        continue;
      }
      while (seen_device_ids.contains(next_id)) {
        ++next_id;
      }
      if (next_id >= configured_device_count) {
        return absl::Status(absl::StatusCode::kFailedPrecondition,
                            "storage expansion has no device id for new path");
      }
      assigned_device_ids[i] = next_id;
      seen_device_ids.emplace(next_id, i);
      ++next_id;
    }
    for (std::uint64_t id = 0; id < configured_device_count; ++id) {
      if (!seen_device_ids.contains(id)) {
        return absl::Status(absl::StatusCode::kFailedPrecondition,
                            "configured storage set is missing device id " +
                                std::to_string(id));
      }
    }
  } else {
    auto generated = RandomStorageSetId();
    if (!generated.ok()) {
      return generated.status();
    }
    storage_set_id = *generated;
    for (std::size_t i = 0; i < labels.size(); ++i) {
      assigned_device_ids[i] = i;
    }
  }

  devices_.clear();
  devices_.reserve(options_.data_files_.size());
  std::vector<std::uint64_t> capacity_by_path(labels.size(), 0);
  for (std::size_t i = 0; i < labels.size(); ++i) {
    const StoragePathInfo& probed = path_info[i];
    std::uint64_t capacity_blocks = 0;
    const std::uint64_t device_id = assigned_device_ids[i];
    if (labels[i].has_value()) {
      const DeviceLabel& label = *labels[i];
      capacity_blocks = label.capacity_blocks_;
      const std::uint64_t required_bytes = capacity_blocks * kStorageBlockBytes;
      if (probed.size_bytes_ < required_bytes) {
        return absl::Status(
            absl::StatusCode::kFailedPrecondition,
            "storage path is smaller than its persisted capacity: " +
                options_.data_files_[i]);
      }
      if (probed.size_bytes_ > required_bytes) {
        spdlog::info(
            "storage path {} has {} trailing bytes beyond its persisted "
            "capacity; ignoring them",
            options_.data_files_[i], probed.size_bytes_ - required_bytes);
      }
    } else {
      if (!probed.is_block_device_ &&
          probed.size_bytes_ % kStorageBlockBytes != 0) {
        return absl::Status(
            absl::StatusCode::kInvalidArgument,
            "new regular storage file size must be a multiple of 8 MiB: " +
                options_.data_files_[i]);
      }
      capacity_blocks = probed.size_bytes_ / kStorageBlockBytes;
      if (capacity_blocks > kLocalBlockIdLimit) {
        return absl::Status(absl::StatusCode::kOutOfRange,
                            "each data file or device is limited to 1 PiB: " +
                                options_.data_files_[i]);
      }
      const std::uint64_t ignored_bytes =
          probed.size_bytes_ - capacity_blocks * kStorageBlockBytes;
      if (ignored_bytes != 0) {
        spdlog::info(
            "block device {} has {} tail bytes outside a complete 8 MiB "
            "block; ignoring them",
            options_.data_files_[i], ignored_bytes);
      }
    }
    const std::uint32_t data_block_begin = DataBlockBegin(capacity_blocks);
    if (capacity_blocks > kLocalBlockIdLimit) {
      return absl::Status(
          absl::StatusCode::kOutOfRange,
          "persisted device capacity exceeds the 1 PiB limit: " +
              options_.data_files_[i]);
    }
    if (data_block_begin >= capacity_blocks) {
      return absl::Status(
          absl::StatusCode::kOutOfRange,
          "fixed metadata leaves no data blocks: " + options_.data_files_[i]);
    }
    if (capacity_blocks - data_block_begin <= kDefragReserveBlocksPerDevice) {
      return absl::Status(
          absl::StatusCode::kOutOfRange,
          "storage path has no foreground block after its per-device "
          "defrag reserve; each device must be at least 80 MiB: " +
              options_.data_files_[i]);
    }
    capacity_by_path[i] = capacity_blocks;
    devices_.push_back(StorageDevice{
        .path_ = options_.data_files_[i],
        .controller_id_ = probed.controller_id_,
        .id_ = device_id,
        .capacity_blocks_ = capacity_blocks,
        .io_queue_count_ = probed.io_queue_count_,
        .data_block_begin_ = data_block_begin,
        .data_block_count_ = capacity_blocks - data_block_begin,
        .file_index_ = static_cast<std::uint32_t>(i),
        .is_block_device_ = path_info[i].is_block_device_,
    });
  }
  std::sort(devices_.begin(), devices_.end(),
            [](const StorageDevice& left, const StorageDevice& right) {
              return left.id_ < right.id_;
            });

  ConfigureDefragReserves();
  active_defrags_by_device_ =
      std::make_unique<std::atomic<unsigned>[]>(devices_.size());
  defrag_ready_by_device_ =
      std::make_unique<moodycamel::ConcurrentQueue<std::uint16_t>[]>(
          devices_.size());
  for (std::size_t device_index = 0; device_index < devices_.size();
       ++device_index) {
    active_defrags_by_device_[device_index].store(0, std::memory_order_relaxed);
  }
  total_data_blocks_ = 0;
  std::uint64_t foreground_blocks = 0;
  // Sized once and never resized: BlockState pointers are held across
  // suspension points, so entries must not move.
  device_block_states_.resize(devices_.size());
  block_state_lookup_.resize(devices_.size());
  for (std::size_t device_index = 0; device_index < devices_.size();
       ++device_index) {
    const StorageDevice& device = devices_[device_index];
    device_block_states_[device_index] =
        std::vector<BlockState>(static_cast<std::size_t>(
            device.capacity_blocks_ - device.data_block_begin_));
    block_state_lookup_[device_index] = BlockStateLookup{
        .states_ = device_block_states_[device_index].data(),
        .local_begin_ = device.data_block_begin_,
        .local_end_ = static_cast<std::uint32_t>(device.capacity_blocks_),
    };
    total_data_blocks_ += device.data_block_count_;
    const std::size_t reserve = DefragReserveForDevice(device_index);
    if (device.data_block_count_ > reserve) {
      foreground_blocks += device.data_block_count_ - reserve;
    }
  }
  if (foreground_blocks == 0) {
    return absl::Status(
        absl::StatusCode::kOutOfRange,
        "storage set has no foreground blocks after the defrag reserve; "
        "a single-device storage set must be at least 80 MiB");
  }

  if (has_existing_device && configured_device_count > previous_device_count) {
    std::vector<std::uint64_t> canonical_epochs = InitialEpochValues();
    std::vector<std::string> existing_paths;
    for (std::size_t i = 0; i < labels.size(); ++i) {
      if (!labels[i].has_value()) {
        continue;
      }
      existing_paths.push_back(options_.data_files_[i]);
      for (std::size_t page_index = 0; page_index < kEpochMetadataPageCount;
           ++page_index) {
        const std::size_t byte_offset = page_index * kMetadataPagePayloadBytes;
        const std::size_t payload_bytes = std::min(
            kMetadataPagePayloadBytes, kEpochMetadataBytes - byte_offset);
        auto loaded = ReadMetadataPagePair(
            options_.data_files_[i], kEpochMetadataOffset,
            MetadataPageKind::kEpochs, static_cast<std::uint32_t>(page_index),
            payload_bytes, startup_read);
        if (!loaded.ok()) {
          return loaded.status();
        }
        const std::size_t first_value = byte_offset / sizeof(std::uint64_t);
        const std::size_t value_count = payload_bytes / sizeof(std::uint64_t);
        for (std::size_t value_index = 0; value_index < value_count;
             ++value_index) {
          std::uint64_t value = 0;
          std::memcpy(
              &value,
              loaded->payload_.data() + value_index * sizeof(std::uint64_t),
              sizeof(value));
          if (first_value + value_index < kCheckpointGenerationIndex) {
            canonical_epochs[first_value + value_index] =
                std::max(canonical_epochs[first_value + value_index], value);
          }
        }
      }
    }
    auto inherited_system_state =
        SelectCommonSystemStateRoot(existing_paths, startup_read);
    if (!inherited_system_state.ok()) {
      return inherited_system_state.status();
    }
    for (std::size_t i = 0; i < labels.size(); ++i) {
      if (labels[i].has_value()) {
        continue;
      }
      absl::Status initialized = InitializeAddedDeviceMetadata(
          options_.data_files_[i], capacity_by_path[i], canonical_epochs,
          *inherited_system_state,
          device_allocators_[assigned_device_ids[i]]->metadata_write_buffer_);
      if (!initialized.ok()) {
        return initialized;
      }
      DeviceLabel label{
          .magic_ = kDeviceLabelMagic,
          .version_ = kStorageFormatVersion,
          .header_bytes_ = kDirectIoAlignment,
          .storage_set_id_ = storage_set_id,
          .device_id_ = assigned_device_ids[i],
          .capacity_blocks_ = capacity_by_path[i],
          .device_count_ = configured_device_count,
          .block_bytes_ = kStorageBlockBytes,
      };
      absl::Status written = WriteDeviceLabel(
          options_.data_files_[i], label,
          device_allocators_[assigned_device_ids[i]]->metadata_write_buffer_);
      if (!written.ok()) {
        return written;
      }
      labels[i] = label;
    }
  } else if (!has_existing_device) {
    // Device 0 starts as a complete one-member set. Until all other labels
    // are durable, a restart can finish the ordinary expansion from that set.
    // PublishDeviceLabel advances its count before workers can write data.
    for (std::size_t i = 0; i < labels.size(); ++i) {
      const auto buffer = device_allocators_[i]->metadata_write_buffer_;
      if (!options_.reset_data_files_) {
        auto status = ResetStorageMetadata(options_.data_files_[i],
                                           capacity_by_path[i], buffer);
        if (!status.ok()) return status;
      }
      DeviceLabel label{
          .magic_ = kDeviceLabelMagic,
          .version_ = kStorageFormatVersion,
          .header_bytes_ = kDirectIoAlignment,
          .storage_set_id_ = storage_set_id,
          .device_id_ = assigned_device_ids[i],
          .capacity_blocks_ = capacity_by_path[i],
          .device_count_ = i == 0 ? 1u : configured_device_count,
          .block_bytes_ = kStorageBlockBytes,
      };
      absl::Status written =
          WriteDeviceLabel(options_.data_files_[i], label, buffer);
      if (!written.ok()) {
        return written;
      }
      labels[i] = label;
    }
  }
  for (std::size_t device_index = 0; device_index < devices_.size();
       ++device_index) {
    const StorageDevice& device = devices_[device_index];
    const std::size_t reserve = DefragReserveForDevice(device_index);
    spdlog::info(
        "storage device id={} path={} capacity-bytes={} data-blocks={} "
        "foreground-blocks={} defrag-reserve-blocks={} data-bytes={}",
        device.id_, device.path_, device.capacity_blocks_ * kStorageBlockBytes,
        device.data_block_count_, device.data_block_count_ - reserve, reserve,
        device.data_block_count_ * kStorageBlockBytes);
  }
  spdlog::info(
      "storage capacity: data-blocks={} foreground-blocks={} "
      "defrag-reserve-blocks={}",
      total_data_blocks_, foreground_blocks,
      total_data_blocks_ - foreground_blocks);
  direct_io_alignment_ = direct_io_alignment;
  // P in flight, one append block, plus headroom for Tx, indirect keys and
  // extents.
  const auto suggested_buffers = std::uint64_t{options_.flush_depth_} + 4;
  if (options_.buffers_.storage_write_buffer_count_ < suggested_buffers) {
    spdlog::warn(
        "storage-write-buffers-per-worker={} is below the suggested {} "
        "for flush-depth={}; writers may wait for a write buffer",
        options_.buffers_.storage_write_buffer_count_, suggested_buffers,
        options_.flush_depth_);
  }
  if (options_.flush_size_bytes_ < direct_io_alignment_ ||
      options_.flush_size_bytes_ > kStorageBlockBytes ||
      (options_.flush_size_bytes_ & (options_.flush_size_bytes_ - 1)) != 0 ||
      options_.flush_size_bytes_ % direct_io_alignment_ != 0) {
    return absl::Status(absl::StatusCode::kInvalidArgument,
                        "flush trigger size must be a power of two between the "
                        "direct-I/O alignment "
                        "and the 8 MiB storage block size");
  }
  spdlog::info("storage direct-I/O alignment={} bytes", direct_io_alignment_);
  spdlog::info("storage flush trigger={} bytes maximum submission={} bytes",
               options_.flush_size_bytes_, kMaxFlushWriteBytes);

  absl::Status system_state = LoadSystemState(startup_read);
  if (!system_state.ok()) return system_state;

  worker_count_ = worker_count;
  tx_commit_counters_ = std::vector<TxCommitCounters>(worker_count);
  epoch_values_ = InitialEpochValues();
  std::vector<CheckpointRoot> loaded_checkpoint_roots;
  loaded_checkpoint_roots.reserve(devices_.size());
  for (std::size_t device_index = 0; device_index < devices_.size();
       ++device_index) {
    const StorageDevice& device = devices_[device_index];
    const std::size_t bitmap_bytes = ScanBitmapBytes(device.capacity_blocks_);
    const std::size_t bitmap_page_count =
        ScanBitmapPageCount(device.capacity_blocks_);
    auto& allocator = device_allocators_[device_index];
    allocator->data_block_begin_ = device.data_block_begin_;
    allocator->next_pristine_ = device.data_block_begin_;
    allocator->scan_bitmap_.resize(bitmap_bytes, std::byte{0});
    allocator->bitmap_pages_.resize(bitmap_page_count);
    allocator->checkpoint_bitmap_.resize(bitmap_bytes, std::byte{0});
    allocator->checkpoint_bitmap_pages_.resize(bitmap_page_count);
    allocator->epoch_pages_.resize(kEpochMetadataPageCount);
    allocator->epoch_values_ = InitialEpochValues();
    allocator->durable_epoch_values_ = InitialEpochValues();

    absl::Status load_status = absl::OkStatus();
    for (std::size_t page_index = 0; page_index < kEpochMetadataPageCount;
         ++page_index) {
      const std::size_t byte_offset = page_index * kMetadataPagePayloadBytes;
      const std::size_t payload_bytes = std::min(
          kMetadataPagePayloadBytes, kEpochMetadataBytes - byte_offset);
      auto loaded = ReadMetadataPagePair(
          device.path_, kEpochMetadataOffset, MetadataPageKind::kEpochs,
          static_cast<std::uint32_t>(page_index), payload_bytes, startup_read);
      if (!loaded.ok()) {
        load_status = loaded.status();
        break;
      }
      allocator->epoch_pages_[page_index] = loaded->state_;
      const std::size_t first_value = byte_offset / sizeof(std::uint64_t);
      const std::size_t value_count = payload_bytes / sizeof(std::uint64_t);
      for (std::size_t value_index = 0; value_index < value_count;
           ++value_index) {
        std::uint64_t value = 0;
        std::memcpy(
            &value,
            loaded->payload_.data() + value_index * sizeof(std::uint64_t),
            sizeof(value));
        if (first_value + value_index < kCheckpointGenerationIndex) {
          value = std::max<std::uint64_t>(value, 1);
        }
        allocator->durable_epoch_values_[first_value + value_index] = value;
        if (first_value + value_index < kCheckpointGenerationIndex) {
          epoch_values_[first_value + value_index] =
              std::max(epoch_values_[first_value + value_index], value);
        }
      }
    }
    loaded_checkpoint_roots.push_back(CheckpointRoot{
        .generation_ =
            allocator->durable_epoch_values_[kCheckpointGenerationIndex],
        .consumed_generation_ =
            allocator
                ->durable_epoch_values_[kCheckpointConsumedGenerationIndex],
        .block_count_ =
            allocator->durable_epoch_values_[kCheckpointBlockCountIndex],
        .entry_count_ =
            allocator->durable_epoch_values_[kCheckpointEntryCountIndex],
    });
    for (std::size_t page_index = 0;
         load_status.ok() && page_index < bitmap_page_count; ++page_index) {
      const std::size_t byte_offset = page_index * kMetadataPagePayloadBytes;
      const std::size_t payload_bytes =
          std::min(kMetadataPagePayloadBytes, bitmap_bytes - byte_offset);
      auto loaded = ReadMetadataPagePair(
          device.path_, kScanBitmapMetadataOffset,
          MetadataPageKind::kScanBitmap, static_cast<std::uint32_t>(page_index),
          payload_bytes, startup_read);
      if (!loaded.ok()) {
        load_status = loaded.status();
        break;
      }
      allocator->bitmap_pages_[page_index] = loaded->state_;
      std::memcpy(allocator->scan_bitmap_.data() + byte_offset,
                  loaded->payload_.data(), payload_bytes);
    }
    const std::uint64_t checkpoint_bitmap_offset =
        CheckpointBitmapMetadataOffset(device.capacity_blocks_);
    for (std::size_t page_index = 0; page_index < bitmap_page_count;
         ++page_index) {
      const std::size_t byte_offset = page_index * kMetadataPagePayloadBytes;
      const std::size_t payload_bytes =
          std::min(kMetadataPagePayloadBytes, bitmap_bytes - byte_offset);
      auto loaded = ReadMetadataPagePair(device.path_, checkpoint_bitmap_offset,
                                         MetadataPageKind::kCheckpointBitmap,
                                         static_cast<std::uint32_t>(page_index),
                                         payload_bytes, startup_read);
      if (!loaded.ok()) {
        // Checkpoint discovery metadata is only an accelerator. A damaged page
        // disables this generation and is overwritten with zero at startup;
        // it must not make authoritative record recovery unavailable.
        allocator->checkpoint_bitmap_valid_ = false;
        continue;
      }
      allocator->checkpoint_bitmap_pages_[page_index] = loaded->state_;
      std::memcpy(allocator->checkpoint_bitmap_.data() + byte_offset,
                  loaded->payload_.data(), payload_bytes);
    }
    if (!load_status.ok()) {
      return absl::Status(
          load_status.code(),
          std::string(load_status.message()) + ": " + device.path_);
    }
    for (std::uint64_t local = device.capacity_blocks_;
         local-- > device.data_block_begin_;) {
      const std::size_t byte_index = static_cast<std::size_t>(local / 8);
      const unsigned bit_index = static_cast<unsigned>(local % 8);
      if ((std::to_integer<unsigned>(allocator->scan_bitmap_[byte_index]) &
           (1U << bit_index)) != 0) {
        allocator->next_pristine_ = local + 1;
        break;
      }
    }
    for (std::uint64_t local = device.data_block_begin_;
         local < allocator->next_pristine_; ++local) {
      const std::size_t byte_index = static_cast<std::size_t>(local / 8);
      const unsigned bit_index = static_cast<unsigned>(local % 8);
      if ((std::to_integer<unsigned>(allocator->scan_bitmap_[byte_index]) &
           (1U << bit_index)) == 0) {
        allocator->cold_free_.push_back(
            MakeBlockId(device.id_, static_cast<std::uint32_t>(local)));
      }
    }
    for (std::uint64_t local = device.data_block_begin_;
         local < device.capacity_blocks_; ++local) {
      const std::size_t byte_index = static_cast<std::size_t>(local / 8);
      const unsigned bit_index = static_cast<unsigned>(local % 8);
      if ((std::to_integer<unsigned>(allocator->scan_bitmap_[byte_index]) &
           (1U << bit_index)) != 0) {
        ++recovery_allocated_blocks_;
      }
    }
  }
  checkpoint_root_ = {};
  for (const CheckpointRoot& root : loaded_checkpoint_roots) {
    if (root.generation_ > checkpoint_root_.generation_) {
      checkpoint_root_ = root;
    } else if (root.generation_ == checkpoint_root_.generation_ &&
               root.consumed_generation_ >
                   checkpoint_root_.consumed_generation_) {
      checkpoint_root_ = root;
    }
  }
  checkpoint_root_coherent_ = std::all_of(
      loaded_checkpoint_roots.begin(), loaded_checkpoint_roots.end(),
      [this](const CheckpointRoot& root) { return root == checkpoint_root_; });
  const bool checkpoint_root_valid =
      checkpoint_root_.generation_ != 0 &&
      checkpoint_root_.generation_ > checkpoint_root_.consumed_generation_ &&
      checkpoint_root_.block_count_ >= 2 * worker_count_ &&
      checkpoint_root_.block_count_ <= recovery_allocated_blocks_;
  const bool checkpoint_bitmaps_valid =
      std::all_of(device_allocators_.begin(), device_allocators_.end(),
                  [](const std::unique_ptr<DeviceAllocator>& allocator) {
                    return allocator->checkpoint_bitmap_valid_;
                  });
  checkpoint_active_.store(
      ShutdownCheckpointEnabled() && checkpoint_root_coherent_ &&
          checkpoint_root_valid && checkpoint_bitmaps_valid,
      std::memory_order_relaxed);
  epoch_values_[kCheckpointGenerationIndex] = checkpoint_root_.generation_;
  epoch_values_[kCheckpointConsumedGenerationIndex] =
      checkpoint_root_.consumed_generation_;
  epoch_values_[kCheckpointBlockCountIndex] = checkpoint_root_.block_count_;
  epoch_values_[kCheckpointEntryCountIndex] = checkpoint_root_.entry_count_;
  // Runtime device owners start from the canonical component-wise maximum.
  // durable_epoch_values retains what each device actually contained, so a
  // later update to the same page also repairs stale mirror fields.
  for (auto& allocator : device_allocators_) {
    allocator->epoch_values_ = epoch_values_;
  }
  recovery_device_cursors_ =
      std::make_unique<RecoveryDeviceCursor[]>(devices_.size());
  for (std::size_t i = 0; i < devices_.size(); ++i) {
    recovery_device_cursors_[i].next_local_.store(
        device_allocators_[i]->next_pristine_, std::memory_order_relaxed);
    recovery_device_cursors_[i].next_allocation_epoch_.store(
        1, std::memory_order_relaxed);
  }
  const auto recovery_start = std::chrono::steady_clock::now();
  recovery_started_ms_ = std::chrono::duration_cast<std::chrono::milliseconds>(
                             recovery_start.time_since_epoch())
                             .count();
  recovery_next_log_ms_.store(recovery_started_ms_ + 5000,
                              std::memory_order_relaxed);
  for (unsigned i = 0; i < worker_count; ++i) {
    if (i != 0) stores_.push_back(std::make_unique<WorkerStore>());
    WorkerStore& store = *stores_[i];
    // Record and UUID insertion reserve a new page together with any bucket
    // growth before mutating durable staging. The arena must not reserve the
    // same bytes again after that point.
    store.record_index_entry_arena_ = std::make_shared<ScanHashMapEntryArena>(
        ScanHashMapEntryArena::kMaximumPageId,
        /*externally_admitted=*/true,
        /*externally_accounted=*/false,
        /*owner_shard=*/i + 1);
    // Charge the fixed directory to its worker before recovery/admission. Its
    // address must never change once protected handles can be resolved
    // remotely.
    if (!store.record_index_entry_arena_->PreallocateDirectory()) {
      return absl::ResourceExhaustedError(
          "cannot preallocate index page directory");
    }
    store.indirect_keys_.SetEntryArena(store.record_index_entry_arena_);
    const std::size_t partition_count =
        (kLogicalStorageShards + worker_count - 1 - i) / worker_count;
    store.partitions_.reserve(partition_count);
    for (std::uint32_t partition = i; partition < kLogicalStorageShards;
         partition += worker_count) {
      store.partitions_.emplace_back();
      WorkerStore::PartitionStore& partition_store = store.partitions_.back();
      partition_store.id_ = static_cast<std::uint16_t>(partition);
      const std::size_t offset = store.partitions_.size() - 1;
      partition_store.indexes_ = {&store.index_bases_, offset};
      partition_store.grouped_objects_ = {&store.grouped_bases_, offset};
      partition_store.replication_epoch_ =
          epoch_values_[kLogicalDatabaseCount + partition];
      remote_replication_epochs_[partition].store(
          partition_store.replication_epoch_, std::memory_order_release);
      partition_store.replica_candidate_epoch_ =
          partition_store.replication_epoch_;
    }
  }
  absl::Status affinity = ConfigureWorkerDeviceAffinity();
  if (!affinity.ok()) {
    return affinity;
  }
  for (const auto& allocator : device_allocators_) {
    absl::Status zero_header =
        stores_[allocator->owner_]->zero_header_.Init(allocator->owner_);
    if (!zero_header.ok()) return zero_header;
  }
  // All read-only preflight checks have passed. Fence older readers before
  // workers can publish any v2 blocks.
  for (std::size_t i = 0; i < labels.size(); ++i) {
    auto status = PublishDeviceLabel(
        options_.data_files_[i], *labels[i], configured_device_count,
        device_allocators_[assigned_device_ids[i]]->metadata_write_buffer_,
        recovered_upgrades[i]);
    if (!status.ok()) return status;
  }
  if (has_existing_device && configured_device_count > previous_device_count) {
    spdlog::info("expanded storage set from {} to {} devices",
                 previous_device_count, configured_device_count);
  }
  // Metadata probing is complete. Return its temporary controller qpairs so
  // a controller advertising exactly worker_count queues can still start.
  bycorf::ReleaseSpdkStorageMetadataQpairs();
  for (std::uint8_t db_id = 0; db_id < kLogicalDatabaseCount; ++db_id) {
    db_epochs_[db_id].store(epoch_values_[db_id], std::memory_order_relaxed);
  }
  open_barrier_ = std::make_unique<CoroutineBarrier>(worker_count);
  checkpoint_consumed_barrier_ =
      std::make_unique<CoroutineBarrier>(worker_count);
  checkpoint_capacity_loaded_barrier_ =
      std::make_unique<CoroutineBarrier>(worker_count);
  checkpoint_capacity_ready_barrier_ =
      std::make_unique<CoroutineBarrier>(worker_count);
  checkpoint_indexes_preallocated_barrier_ =
      std::make_unique<CoroutineBarrier>(worker_count);
  checkpoint_indexes_ready_barrier_ =
      std::make_unique<CoroutineBarrier>(worker_count);
  checkpoint_loaded_barrier_ = std::make_unique<CoroutineBarrier>(worker_count);
  checkpoint_index_validated_barrier_ =
      std::make_unique<CoroutineBarrier>(worker_count);
  metadata_barrier_ = std::make_unique<CoroutineBarrier>(worker_count);
  checkpoint_retired_barrier_ =
      std::make_unique<CoroutineBarrier>(worker_count);
  scanner_decisions_.resize(worker_count);
  indirect_key_recovery_barrier_ =
      std::make_unique<CoroutineBarrier>(worker_count);
  indirect_key_identity_barrier_ =
      std::make_unique<CoroutineBarrier>(worker_count);
  recovery_barrier_ = std::make_unique<CoroutineBarrier>(worker_count);
  recovery_group_counts_ = std::make_unique<std::atomic<std::uint64_t>[]>(
      RecoveryGroupWindow::kBuckets);
  recovery_groups_barrier_ = std::make_unique<CoroutineBarrier>(worker_count);
  recovery_accounting_barrier_ =
      std::make_unique<CoroutineBarrier>(worker_count);
  free_list_barrier_ = std::make_unique<CoroutineBarrier>(worker_count);
  orphan_extent_barrier_ = std::make_unique<CoroutineBarrier>(worker_count);
  shutdown_recovery_ready_barrier_ =
      std::make_unique<CoroutineBarrier>(worker_count);
  shutdown_recovery_published_barrier_ =
      std::make_unique<CoroutineBarrier>(worker_count);
  shutdown_checkpoint_ready_barrier_ =
      std::make_unique<CoroutineBarrier>(worker_count);
  shutdown_checkpoint_tx_cleaned_barrier_ =
      std::make_unique<CoroutineBarrier>(worker_count);
  shutdown_checkpoint_refrozen_barrier_ =
      std::make_unique<CoroutineBarrier>(worker_count);
  shutdown_checkpoint_built_barrier_ =
      std::make_unique<CoroutineBarrier>(worker_count);
  shutdown_checkpoint_published_barrier_ =
      std::make_unique<CoroutineBarrier>(worker_count);
  checkpoint_shards_.resize(worker_count);
  checkpoint_load_results_.resize(worker_count);
  for (CheckpointLoadResult& result : checkpoint_load_results_) {
    result.saw_shards_.resize(worker_count, false);
    result.saw_accounting_shards_.resize(worker_count, false);
    result.capacity_chunks_by_shard_.resize(worker_count, 0);
  }
  return redis_export_buffer_.Init();
}

Task<absl::Status> StorageEngine::Impl::ApplyRecoveryLiveReferenceBatches(
    WorkerStore& store,
    std::vector<std::vector<RecoveryLiveReference>>* batches) {
  for (unsigned owner = 0; owner < worker_count_; ++owner) {
    std::vector<RecoveryLiveReference>& pending = batches->at(owner);
    if (pending.empty()) {
      continue;
    }
    std::vector<RecoveryLiveReference> references;
    std::swap(references, pending);
    // Only cold-scan roots need a lookup. Reachable children already carry
    // both their transaction and nested batch decisions.
    const auto tagged = std::partition(
        references.begin(), references.end(),
        [](const auto& ref) { return ref.tagged_record_offset_ == 0; });
    if (tagged != references.end()) {
      auto resolved = co_await ResolveRecoveryTxids(
          store, std::span(tagged, references.end()));
      if (!resolved.ok()) co_return resolved;
    }
    auto apply_live = [this, owner,
                       references = std::move(references)]() mutable {
      WorkerStore& owner_store = *stores_[owner];
      for (const RecoveryLiveReference& reference : references) {
        BlockState* state = FindBlockState(owner_store, reference.block_id_);
        if (state == nullptr || !state->allocated_ ||
            state->allocation_epoch_ != reference.allocation_epoch_) {
          return absl::Status(absl::StatusCode::kInternal,
                              "recovery live reference has no owning block");
        }
        if (reference.extent_) {
          const auto found =
              owner_store.recovered_extents_.find(reference.block_id_);
          if (state->kind_ != BlockKind::kPayloadExtent ||
              reference.extent_payload_bytes_ == 0 ||
              state->committed_bytes_ !=
                  kBlockHeaderBytes + reference.extent_payload_bytes_ ||
              found == owner_store.recovered_extents_.end() ||
              found->second.extent_index_ != reference.extent_index_ ||
              found->second.payload_checksum_ !=
                  reference.extent_payload_checksum_) {
            return absl::Status(absl::StatusCode::kInternal,
                                "live extent header does not match manifest");
          }
        }
        if (reference.replace_live_bytes_) {
          if (reference.txid_ != 0 || state->live_bytes_ != 0) {
            return absl::Status(
                absl::StatusCode::kInternal,
                "checkpoint accounting repeats an initialized block");
          }
          state->live_bytes_ = reference.bytes_;
        } else {
          state->live_bytes_ += reference.bytes_;
        }
        if (reference.txid_ != 0) {
          if (!owner_store.tx_blocks_.contains(reference.block_id_))
            return absl::InternalError("live transaction block is untracked");
          NoteTxRecordLocal(owner_store, reference.block_id_,
                            reference.allocation_epoch_, reference.txid_,
                            reference.bytes_, false, nullptr, 0,
                            reference.batch_txid_);
        }
      }
      return absl::OkStatus();
    };
    // if/else, not ?:, to keep the co_await out of a conditional expression
    // (GCC coroutine frame-slot aliasing).
    absl::Status applied = absl::OkStatus();
    if (owner == store.worker_->id()) {
      applied = apply_live();
    } else {
      applied = co_await bycorf::SubmitTo(owner, std::move(apply_live));
    }
    if (!applied.ok()) {
      co_return applied;
    }
  }
  co_return absl::OkStatus();
}

Task<absl::Status> StorageEngine::Impl::PinRecoveryExpiryKeys(
    WorkerStore& store, std::span<RecoveryExpiredTombstone> batch) {
  for (auto& expired : batch) {
    const auto* location = std::get_if<RecordLocation>(&expired.key_);
    if (!location) continue;
    const auto owner = location->block_owner();
    auto pin = [this, owner,
                record = *location]() -> absl::StatusOr<IndirectKeyHandle> {
      auto local = PinRecordKey(*stores_[owner], record);
      if (!local.ok()) return local.status();
      return (*local)->key_;
    };
    absl::StatusOr<IndirectKeyHandle> handle;
    if (owner == store.worker_->id())
      handle = pin();
    else
      handle = co_await bycorf::SubmitTo(owner, std::move(pin));
    if (!handle.ok()) {
      co_return handle.status();
    }
    expired.key_ = std::move(*handle);
  }
  co_return absl::OkStatus();
}

Task<absl::Status> StorageEngine::Impl::RepairRecoveryExpirations(
    WorkerStore& store, std::span<RecoveryExpiredTombstone> batch,
    std::uint64_t recovery_now_ms) {
  for (auto& expired : batch) {
    std::string key;
    if (auto* handle = std::get_if<IndirectKeyHandle>(&expired.key_)) {
      auto loaded = co_await LoadIndirectKey(**handle);
      if (loaded.ok() && loaded->size() != expired.key_bytes_)
        loaded = absl::DataLossError("expired indirect key length mismatch");
      if (!loaded.ok()) {
        co_return loaded.status();
      }
      key = std::move(*loaded);
    } else {
      key = std::move(std::get<std::string>(expired.key_));
    }
    const Digest digest = ComputeDigest(key);
    absl::Status deleted;
    if (expired.detached_) {
      // DeleteLocked treats an absent index entry as a no-op. This root was
      // discarded only after winning recovery, so append its tombstone even
      // though its already-incomplete graph could not be published.
      co_await store.store_state_mutex_.Lock();
      UnlockGuard unlock(&store.store_state_mutex_, store.worker_);
      deleted = co_await AppendLocked(
          store, PartitionForKey(store, key), expired.db_id_, key, digest, {},
          RecordKind::kTombstone, ValueType::kNone, 0, nullptr, 0, nullptr,
          nullptr, nullptr, true);
      if (deleted.ok()) {
        auto current = co_await FindVerifiedEntry(
            store, PartitionForKey(store, key).indexes_[expired.db_id_], digest,
            key);
        if (!current.ok()) {
          co_return current.status();
        }
        if (*current == nullptr ||
            (*current)->value_.kind() != RecordKind::kTombstone) {
          co_return absl::InternalError("recovery deletion lost its tombstone");
        }
      }
    } else {
      auto result = co_await DeleteLocked(expired.db_id_, key, digest);
      deleted = result.status();
    }
    if (!deleted.ok()) {
      if (deleted.code() != absl::StatusCode::kResourceExhausted ||
          expired.shielding_ ||
          (expired.detached_ &&
           !deleted.GetPayload(kDiskSpaceExhaustionTypeUrl).has_value())) {
        // A detached winner cannot retain a predecessor on append failure.
        // Only confirmed disk exhaustion permits the full-device exception;
        // index or memory admission failures must not silently skip repair.
        co_return deleted;
      }

      // The same full-device escape valve used by active expiration is safe
      // for an unshielded recovered winner: no older version can become
      // visible, and this record remains expired on disk. A shielding winner
      // must still publish a tombstone before it can be forgotten.
      auto& partition = PartitionForKey(store, key);
      std::optional<RetiredRecord> retired;
      ExtentManifest value_extents;
      co_await store.store_state_mutex_.Lock();
      {
        UnlockGuard unlock(&store.store_state_mutex_, store.worker_);
        auto index_write = co_await AwaitIndexWrite(
            partition.indexes_[expired.db_id_], digest);
        auto resolved = co_await FindVerifiedEntry(
            store, partition.indexes_[expired.db_id_], digest, key);
        if (!resolved.ok()) {
          co_return resolved.status();
        }
        RecordIndex::Entry* current = *resolved;
        if (current == nullptr ||
            current->value_.kind() != RecordKind::kValue ||
            !IsExpired(*current, recovery_now_ms)) {
          continue;
        }
        if (current->value_.shielding()) {
          co_return deleted;
        }
        const RecordLocation dropped = MaterializeIndexLocation(*current);
        value_extents = ExtentsFor(store, current);
        retired = RetiredRecordOf(dropped, ExtentManifest{});
        --partition.live_key_count_[expired.db_id_];
        --store.live_key_count_[expired.db_id_];
        --partition.expiring_key_count_[expired.db_id_];
        store.external_manifests_.erase(current);
        const std::size_t logical_key_bytes = current->logical_key_size();
        const bool erased = partition.indexes_[expired.db_id_].Erase(current);
        assert(erased);
        if (erased) {
          RemoveFullSyncCoverageEntry(partition, expired.db_id_,
                                      logical_key_bytes);
        }
        if (!dropped.external()) {
          value_extents.reset();
        }
      }
      if (value_extents != nullptr) SpawnExtentReclaim(store, value_extents);
      absl::Status dead = co_await MarkRecordDead(*retired);
      if (!dead.ok()) {
        LatchRuntimeFailure(store);
        co_return dead;
      }
    }
  }
  co_return absl::OkStatus();
}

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
    checkpoint_load.status_ = co_await LoadCheckpoint(store, &checkpoint_load);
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
        checkpoint_loaded_block_count_ = loaded_blocks;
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
      spdlog::warn("failed to clear checkpoint bitmap: {}", cleared.message());
    }
  }

  status = co_await metadata_barrier_->Wait(worker);
  if (!status.ok()) {
    co_return status;
  }

  if (checkpoint_active_.load(std::memory_order_acquire)) {
    if (worker.id() == 0) {
      assert(recovery_allocated_blocks_ >= checkpoint_loaded_block_count_);
      recovery_allocated_blocks_ -= checkpoint_loaded_block_count_;
    }
    // Every scan worker retires the blocks it validated. Allocation-bitmap
    // updates remain serialized by each device owner, while devices and
    // independent metadata pages can progress concurrently.
    status = co_await ReturnColdBlocks(std::move(checkpoint_load.blocks_));
    if (!status.ok()) {
      Fail(status);
      co_return status;
    }
  } else {
    checkpoint_load.blocks_.clear();
    checkpoint_load.live_by_block_.clear();
    checkpoint_load.live_by_block_.rehash(0);
  }

  status = co_await checkpoint_retired_barrier_->Wait(worker);
  if (!status.ok()) co_return status;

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
    checkpoint_load.indirect_references_.clear();
    for (auto& partition : store.partitions_)
      for (std::uint8_t db = 0; db < options_.database_count_; ++db)
        if (auto* grouped = partition.grouped_objects_.Get(db);
            grouped && !grouped->empty())
          fallback_views.push_back(
              {partition.indexes_.Get(db), db, grouped->Detach()});
  }

  if (checkpoint_load_fell_back_.load(std::memory_order_acquire)) {
    // A validated checkpoint prefix wins ties against relocated copies.
    // No recovered entry can refer to staging, so borrow the in-memory bit
    // until its grouped window has merged. Replacement installs a disk location
    // and clears the marker automatically.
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
          assert(!entry.value_.in_memory());
          entry.value_.set_in_memory(true);
        });
        for (auto* entry : indirect) {
          if (entry->value_.kind() == RecordKind::kValue) {
            --partition.live_key_count_[db_id];
            --store.live_key_count_[db_id];
            if (ExpireAt(*entry) != 0) --partition.expiring_key_count_[db_id];
          }
          RemoveFullSyncCoverageEntry(partition, db_id,
                                      entry->logical_key_size());
          store.recovery_grouped_roots_.erase(entry);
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
  status = co_await indirect_key_identity_barrier_->Wait(worker);
  if (!status.ok()) co_return status;
  // KeyRecord recovery restores every durable UUID copy, including obsolete
  // copies and extent ownership. Reattach the checkpoint's physical user-record
  // references before any block can be reclaimed, even for deleted user keys.
  for (const auto& ref : checkpoint_load.indirect_references_) {
    auto handle = co_await FindIndirectKey(ref.key_id_);
    if (!handle.ok()) {
      Fail(handle.status());
      co_return handle.status();
    }
    auto& refs =
        store.indirect_key_references_[{ref.block_id_, ref.allocation_epoch_}];
    if (!refs.emplace(ref.record_offset_,
                      PinIndirectKey(store.local_indirect_keys_, *handle))
             .second) {
      status = absl::DataLossError("duplicate checkpoint UUID dependency");
      Fail(status);
      co_return status;
    }
  }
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

  for (const auto& ref : checkpoint_load.indirect_references_) {
    const auto* state = FindBlockState(store, ref.block_id_);
    if (!state || !state->allocated_ ||
        state->allocation_epoch_ != ref.allocation_epoch_ ||
        state->kind_ != BlockKind::kRecords ||
        ref.record_offset_ >= state->committed_bytes_) {
      status = absl::DataLossError(
          "checkpoint UUID dependency has no matching block");
      Fail(status);
      co_return status;
    }
  }
  std::vector<CheckpointIndirectReference>{}.swap(
      checkpoint_load.indirect_references_);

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
          if (!entry || !entry->value_.in_memory() || !entry->value_.grouped())
            return;
          RecoveredGroupedRoot root =
              object->is_ordered()
                  ? RecoveredGroupedRoot(object->ordered_directory().root())
                  : RecoveredGroupedRoot(object->directory().root());
          store.recovery_grouped_roots_.emplace(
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
    for (auto& [entry, root] : store.recovery_grouped_roots_)
      entry->value_.set_in_memory(false);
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
  fallback_views.clear();
  RecoveryVector<RecoveryGroupBlock>().swap(group_blocks);
  status = co_await recovery_groups_barrier_->Wait(worker);
  if (!status.ok()) co_return status;
  if (worker.id() == 0) {
    recovery_decisions_ = RecoveryDecisions{};
    recovery_group_counts_.reset();
  }
  // Every scanner has drained its root batches. Restore the disk-only
  // invariant before any entry can be materialized for graph or expiry I/O.
  if (checkpoint_load_fell_back_.load(std::memory_order_acquire)) {
    for (auto& partition : store.partitions_) {
      for (std::uint8_t db = 0; db < options_.database_count_; ++db) {
        if (auto* index = partition.indexes_.Get(db)) {
          index->ForEach([](RecordIndex::Entry& entry) {
            entry.value_.set_in_memory(false);
          });
        }
      }
    }
  }
  store.recovery_key_aliases_.clear();
  store.recovery_key_aliases_.rehash(0);
  store.recovery_external_keys_.clear();
  store.recovery_external_keys_.rehash(0);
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

  const std::size_t batch_target_bytes =
      RecoveryWorkerBatchTargetBytes(worker_count_);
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
  // Auxiliary records and their extents are independent physical owners.
  // Only complete graph reconstruction marks a candidate reachable; neither
  // an uncommitted prepare nor a superseded incarnation contributes bytes.
  // Flush per extent as well as per group, keeping a single oversized Hash
  // from defeating the worker's bounded recovery-batch memory target.
  for (const RecoveryLiveGroup& recovered : store.recovery_live_groups_) {
    const RecordLocation& location = recovered.location_;
    if (location.block_owner() >= worker_count_) {
      status =
          absl::DataLossError("recovered Hash group has no physical owner");
      Fail(status);
      co_return status;
    }
    live_by_owner[location.block_owner()].push_back(RecoveryLiveReference{
        .block_id_ = location.block_id(),
        .allocation_epoch_ = location.allocation_epoch(),
        .txid_ = recovered.txid_,
        .batch_txid_ = recovered.batch_txid_,
        .bytes_ = location.total_disk_bytes(),
    });
    buffered_bytes += sizeof(RecoveryLiveReference);
    const ExtentManifest& extents = recovered.extents_;
    if (extents != nullptr) {
      for (std::size_t index = 0; index < extents->size(); ++index) {
        const ExtentRef& extent = extents->at(index);
        const std::uint16_t owner = BlockOwner(extent.block_id_);
        if (owner >= worker_count_) {
          status = absl::DataLossError("Hash group has an unscanned extent");
          Fail(status);
          co_return status;
        }
        live_by_owner[owner].push_back(RecoveryLiveReference{
            .block_id_ = extent.block_id_,
            .allocation_epoch_ = extent.allocation_epoch_,
            .bytes_ = extent.payload_bytes_,
            .extent_ = true,
            .extent_payload_bytes_ = extent.payload_bytes_,
            .extent_index_ = static_cast<std::uint32_t>(index),
            .extent_payload_checksum_ = extent.payload_checksum_,
        });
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
  RecoveryLiveGroups{}.swap(store.recovery_live_groups_);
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
  // Every worker's live-reference pass has run, so no manifest still needs
  // to be matched against a recovered extent header.
  store.recovered_extents_.clear();
  store.recovered_extents_.rehash(0);

  std::vector<std::vector<std::uint64_t>> free_by_device(devices_.size());
  for (std::uint64_t block_id : zero_blocks) {
    const std::size_t device_index = DeviceIndexForBlock(block_id);
    const std::uint64_t pristine =
        recovery_device_cursors_[device_index].next_local_.load(
            std::memory_order_acquire);
    if (LocalBlockId(block_id) < pristine) {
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
  status = co_await RepairRecoveryExpirations(store, detached_tombstones,
                                              recovery_now_ms);
  if (!status.ok()) {
    Fail(status);
    co_return status;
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
            status = co_await RepairRecoveryExpirations(store, batch,
                                                        recovery_now_ms);
          }
          if (!status.ok()) {
            Fail(status);
            co_return status;
          }
        } while (repeat || cursor != 0);
      }
    }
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

absl::Status StorageEngine::Impl::EnsureDatabaseIndexes(WorkerStore& store,
                                                        std::uint8_t db_id) {
  if (db_id >= options_.database_count_)
    return absl::InvalidArgumentError("invalid logical database");
  if (store.index_bases_[db_id] != nullptr) [[likely]]
    return absl::OkStatus();
  const std::size_t count = store.partitions_.size();
  // Admit both arrays, including allocator rounding/alignment, before either
  // becomes reachable. Entry pages and buckets retain their existing separate
  // pre-publication admission. A later write failure may retain empty arrays,
  // but never changes the logical contents of the database.
  const std::size_t bytes =
      AllocatorUsableSizeForRequest(count * sizeof(RecordIndex)) +
      alignof(RecordIndex) +
      AllocatorUsableSizeForRequest(count * sizeof(GroupedObjectIndex)) +
      alignof(GroupedObjectIndex);
  auto reservation = TryReserveMemory(bytes);
  if (!reservation) {
    RecordMemoryRejection();
    return MemoryLimitError("OOM logical database indexes");
  }
  const auto& domain = store.record_index_entry_arena_->allocation_domain();
  auto& db = store.database_indexes_[db_id];
  db.primary_ = decltype(db.primary_)(RetainedAllocator<RecordIndex>(domain));
  db.grouped_ =
      decltype(db.grouped_)(RetainedAllocator<GroupedObjectIndex>(domain));
  db.primary_.reserve(count);
  db.grouped_.reserve(count);
  for (std::size_t i = 0; i < count; ++i) {
    db.primary_.emplace_back(store.record_index_entry_arena_);
    db.grouped_.emplace_back(store.record_index_entry_arena_);
    db.primary_.back().SetReaderNotifier(&store, &NotifyIndexReaders);
  }
  store.grouped_bases_[db_id] = db.grouped_.data();
  store.index_bases_[db_id] = db.primary_.data();
  PublishDatabaseReads(store, db_id);
  return absl::OkStatus();
}

void StorageEngine::Impl::PublishDatabaseReads(WorkerStore& store,
                                               std::uint8_t db_id) {
  auto& db = store.database_indexes_[db_id];
  if (db.reads_published_ || db.unpublished_intents_ != 0 ||
      store.index_bases_[db_id] == nullptr ||
      !store.remote_reads_ready_.load(std::memory_order_relaxed))
    return;
  // No intent can span this owner-local, non-suspending transition. Until it
  // happens even newly arriving intents join the coarse count; afterwards
  // all closures use the existing per-partition stripes. Under uninterrupted
  // overlapping intents, owner fallback remains correct until the DB drains.
  for (auto& index : db.primary_) index.EnableConcurrentReads();
  db.reads_published_ = true;
  store.published_indexes_[db_id].store(db.primary_.data(),
                                        std::memory_order_release);
}

void StorageEngine::Impl::NotifyIndexReaders(void* context) noexcept {
  auto& store = *static_cast<WorkerStore*>(context);
  // Notifications name worker-lifetime state, never a suspended frame. The
  // server drains all workers and I/O before destroying any WorkerStore.
  bycorf::PostNotification(bycorf::ThisWorker().cross_core_,
                           store.worker_->id(),
                           {nullptr, 0, [](void*, std::uint64_t) noexcept {
                              tx::CurrentTxShard().ReadersDrained();
                            }});
}

void StorageEngine::Impl::ChangeReadIntent(void* context, const tx::KeyRef& key,
                                           bool close) {
  auto& store = *static_cast<WorkerStore*>(context);
  auto change = [&](RecordIndex& index) {
    if (close)
      index.CloseReadIntent(key.fp_);
    else
      index.ReleaseReadIntent(key.fp_);
  };
  if (key.db_ >= store.engine_->options_.database_count_) return;
  auto& db = store.database_indexes_[key.db_];
  if (!db.reads_published_) [[unlikely]] {
    if (close) {
      ++db.unpublished_intents_;
    } else {
      assert(db.unpublished_intents_ != 0);
      --db.unpublished_intents_;
      PublishDatabaseReads(store, key.db_);
    }
    return;
  }
  if (key.slot_ < kLogicalStorageShards) {
    change(store.engine_->PartitionFor(store, key.slot_).indexes_[key.db_]);
  } else {
    // Legacy/internal callers without a route are conservative. A full digest
    // collision merged from different slots also takes this bounded path.
    for (auto& partition : store.partitions_)
      change(partition.indexes_[key.db_]);
  }
}

bool StorageEngine::Impl::ReadIntentReady(void* context,
                                          const tx::KeyRef& key) {
  auto& store = *static_cast<WorkerStore*>(context);
  if (key.db_ >= store.engine_->options_.database_count_) return true;
  if (!store.database_indexes_[key.db_].reads_published_) return true;
  if (key.slot_ < kLogicalStorageShards)
    return store.engine_->PartitionFor(store, key.slot_)
        .indexes_[key.db_]
        .ReadIntentReady(key.fp_);
  for (const auto& partition : store.partitions_)
    if (!partition.indexes_[key.db_].ReadIntentReady(key.fp_)) return false;
  return true;
}

void StorageEngine::Impl::FinalizeWorker(unsigned worker_id) noexcept {
  // Finalizers run after all workers have left their loops and all detached
  // coroutines have been destroyed. An unexpected runtime exit can destroy a
  // periodic flusher before it acknowledges a concurrent Close. Fail that
  // drain and wake its caller once no worker can advance the count.
  if (shutdown_flush_completed_.load(std::memory_order_acquire) <
      worker_count_) {
    shutdown_flush_failed_.store(true, std::memory_order_release);
    shutdown_flush_completed_.store(worker_count_, std::memory_order_release);
    shutdown_flush_completed_.notify_all();
  }
  assert(worker_id < stores_.size());
  tx::CurrentTxShard().BindReadAdmission({});
  stores_[worker_id]->remote_reads_ready_.store(false,
                                                std::memory_order_release);
  // Bycorf has quiesced every backend and destroyed all request frames on all
  // workers. No foreign result can now post another return to these objects.
  auto& store = *stores_[worker_id];
  if (store.read_flights_) store.read_flights_->FinalizeQuiesced();
  store.buffers_.FinalizeReadSharing();
  if (abandon_worker_state_on_finalize_.load(std::memory_order_acquire)) {
    // Worker::Shutdown has already drained IO and closed io_uring/SPDK state,
    // and detached coroutine frames were destroyed before this callback. The
    // production caller exits the process after joining these workers, so
    // traversing every index node has no correctness benefit; releasing the
    // pointer leaves the address space for the kernel to reclaim in bulk.
    (void)stores_[worker_id].release();
    return;
  }
  stores_[worker_id].reset();
}

bool StorageEngine::Impl::AbandonWorkerStateForProcessExit() noexcept {
#if LAVIK_ASAN_BUILD
  // ASan enables LeakSanitizer on supported platforms. Keep the ordinary
  // return path intact so intentional production process-exit abandonment
  // cannot hide unrelated leaks from its exit-time reachability scan.
  return false;
#else
  if (!shutdown_checkpoint_published_.load(std::memory_order_acquire)) {
    return false;
  }
  abandon_worker_state_on_finalize_.store(true, std::memory_order_release);
  return true;
#endif
}

absl::Status StorageEngine::Impl::FlushForShutdown() {
  BeginShutdown();
  if (DurabilityFailed()) {
    return absl::FailedPreconditionError(
        "storage durability failure forbids a clean-shutdown checkpoint");
  }
  // Shutdown must not certify a population while acknowledged transactions
  // still lack durable decisions. A bounded wait fails closed on timeout.
  const auto commit_deadline =
      std::chrono::steady_clock::now() + std::chrono::seconds(5);
  while (ActiveTxCommits() != 0 &&
         std::chrono::steady_clock::now() < commit_deadline) {
    if (DurabilityFailed())
      return absl::FailedPreconditionError(
          "transaction durability failed during shutdown");
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
  if (ActiveTxCommits() != 0) {
    return absl::DeadlineExceededError(
        "transaction commits did not drain for shutdown");
  }
  if (DurabilityFailed())
    return absl::FailedPreconditionError(
        "transaction durability failed during shutdown");
  // Request admission is already closed and drained, so CONFIG can no longer
  // change this process's policy. Publish one latched decision to every worker;
  // letting workers sample the live atomic independently could split barrier
  // participation and deadlock shutdown.
  shutdown_checkpoint_for_flush_ = ShutdownCheckpointEnabled();
  shutdown_flush_requested_.store(true, std::memory_order_release);
  unsigned completed =
      shutdown_flush_completed_.load(std::memory_order_acquire);
  while (completed < worker_count_) {
    shutdown_flush_completed_.wait(completed, std::memory_order_acquire);
    completed = shutdown_flush_completed_.load(std::memory_order_acquire);
  }
  if (shutdown_flush_failed_.load(std::memory_order_acquire)) {
    return absl::Status(absl::StatusCode::kInternal,
                        "one or more workers failed to flush during shutdown");
  }
  if (RuntimeFailureLatched()) {
    return absl::FailedPreconditionError(
        "runtime storage failure raced the shutdown flush");
  }
  return absl::OkStatus();
}

void StorageEngine::Impl::Fail(const absl::Status& status) {
  open_barrier_->Abort(status);
  checkpoint_consumed_barrier_->Abort(status);
  checkpoint_capacity_loaded_barrier_->Abort(status);
  checkpoint_capacity_ready_barrier_->Abort(status);
  checkpoint_indexes_preallocated_barrier_->Abort(status);
  checkpoint_indexes_ready_barrier_->Abort(status);
  checkpoint_loaded_barrier_->Abort(status);
  checkpoint_index_validated_barrier_->Abort(status);
  metadata_barrier_->Abort(status);
  checkpoint_retired_barrier_->Abort(status);
  indirect_key_recovery_barrier_->Abort(status);
  indirect_key_identity_barrier_->Abort(status);
  recovery_barrier_->Abort(status);
  recovery_group_failed_.store(true, std::memory_order_release);
  recovery_groups_barrier_->Abort(status);
  recovery_accounting_barrier_->Abort(status);
  free_list_barrier_->Abort(status);
  orphan_extent_barrier_->Abort(status);
  shutdown_recovery_ready_barrier_->Abort(status);
  shutdown_recovery_published_barrier_->Abort(status);
  shutdown_checkpoint_ready_barrier_->Abort(status);
  shutdown_checkpoint_tx_cleaned_barrier_->Abort(status);
  shutdown_checkpoint_refrozen_barrier_->Abort(status);
  shutdown_checkpoint_built_barrier_->Abort(status);
  shutdown_checkpoint_published_barrier_->Abort(status);
}

absl::Status StorageEngine::Impl::ConfigureWorkerDeviceAffinity() {
  if (bycorf::SpdkStorageEnabled()) {
    struct ControllerPlan {
      std::string id_;
      unsigned io_queue_count_ = 0;
      std::uint64_t weight_ = 0;
      std::vector<std::size_t> devices_;
      std::vector<std::uint16_t> workers_;
    };

    std::map<std::string, ControllerPlan> grouped;
    for (std::size_t device_index = 0; device_index < devices_.size();
         ++device_index) {
      const StorageDevice& device = devices_[device_index];
      if (device.controller_id_.empty() || device.io_queue_count_ == 0) {
        return absl::FailedPreconditionError(
            "SPDK controller did not report an available I/O qpair: " +
            device.path_);
      }
      auto [entry, inserted] = grouped.try_emplace(
          device.controller_id_,
          ControllerPlan{.id_ = device.controller_id_,
                         .io_queue_count_ = device.io_queue_count_,
                         .weight_ = 0,
                         .devices_ = {},
                         .workers_ = {}});
      ControllerPlan& controller = entry->second;
      if (!inserted && controller.io_queue_count_ != device.io_queue_count_) {
        return absl::FailedPreconditionError(
            "SPDK namespaces on one controller reported inconsistent qpair "
            "counts: " +
            device.controller_id_);
      }
      controller.devices_.push_back(device_index);
      controller.weight_ += ForegroundBlocksForDevice(device_index);
    }
    if (grouped.empty()) {
      return absl::FailedPreconditionError("SPDK storage has no controllers");
    }

    std::vector<ControllerPlan*> controllers;
    controllers.reserve(grouped.size());
    for (auto& [_, controller] : grouped) {
      controllers.push_back(&controller);
    }
    std::vector<ControllerAffinityInput> inputs;
    inputs.reserve(controllers.size());
    for (const ControllerPlan* controller : controllers) {
      inputs.push_back(ControllerAffinityInput{
          .id_ = controller->id_,
          .foreground_weight_ = controller->weight_,
          .io_qpair_count_ = controller->io_queue_count_,
      });
    }
    auto planned = PlanControllerAffinity(inputs, worker_count_);
    if (!planned.ok()) return planned.status();

    device_owners_.assign(devices_.size(), {});
    auto assign_controller = [this](ControllerPlan& controller,
                                    unsigned worker) {
      controller.workers_.push_back(static_cast<std::uint16_t>(worker));
      for (const std::size_t device_index : controller.devices_) {
        stores_[worker]->home_devices_.push_back(device_index);
      }
    };

    for (unsigned worker = 0; worker < worker_count_; ++worker) {
      for (const std::size_t controller :
           planned->worker_controllers_[worker]) {
        assign_controller(*controllers[controller], worker);
      }
    }

    for (std::size_t i = 0; i < controllers.size(); ++i) {
      const auto& home_workers = controllers[i]->workers_;
      assert(!home_workers.empty());
      for (const std::size_t device_index : controllers[i]->devices_) {
        device_owners_[device_index] = planned->controller_qpair_workers_[i];
        // Extra read access must not move the device's allocator or alter its
        // weighted home assignment. Every home worker also owns a qpair.
        device_allocators_[device_index]->owner_ =
            home_workers[devices_[device_index].id_ % home_workers.size()];
      }
    }
    for (auto& store : stores_) {
      if (store->home_devices_.empty()) {
        return absl::InternalError(
            "SPDK controller assignment left a worker without a qpair");
      }
      store->home_device_allocations_.assign(store->home_devices_.size(), 0);
    }
    for (std::size_t i = 0; i < controllers.size(); ++i) {
      const ControllerPlan* controller = controllers[i];
      std::string home_workers;
      for (const std::uint16_t worker : controller->workers_) {
        if (!home_workers.empty()) home_workers += ',';
        home_workers += std::to_string(worker);
      }
      std::string qpair_workers;
      for (const std::uint16_t worker : planned->controller_qpair_workers_[i]) {
        if (!qpair_workers.empty()) qpair_workers += ',';
        qpair_workers += std::to_string(worker);
      }
      spdlog::info(
          "SPDK controller={} io-qpairs={} foreground-weight={} "
          "home-workers=[{}] qpair-workers=[{}]",
          controller->id_, controller->io_queue_count_, controller->weight_,
          home_workers, qpair_workers);
    }
    return absl::OkStatus();
  } else {
    std::vector<std::size_t> usable_devices;
    std::uint64_t total_weight = 0;
    for (std::size_t device_index = 0; device_index < devices_.size();
         ++device_index) {
      const std::uint64_t weight = ForegroundBlocksForDevice(device_index);
      if (weight != 0) {
        usable_devices.push_back(device_index);
        total_weight += weight;
      }
    }
    assert(!usable_devices.empty());

    if (worker_count_ >= usable_devices.size()) {
      std::vector<unsigned> quotas(devices_.size(), 0);
      for (const std::size_t device_index : usable_devices) {
        quotas[device_index] = 1;
      }
      const unsigned remaining_workers =
          worker_count_ - static_cast<unsigned>(usable_devices.size());
      std::vector<std::pair<std::uint64_t, std::size_t>> remainders;
      remainders.reserve(usable_devices.size());
      unsigned assigned_workers = static_cast<unsigned>(usable_devices.size());
      for (const std::size_t device_index : usable_devices) {
        const std::uint64_t weighted =
            remaining_workers * ForegroundBlocksForDevice(device_index);
        quotas[device_index] += static_cast<unsigned>(weighted / total_weight);
        assigned_workers += static_cast<unsigned>(weighted / total_weight);
        remainders.emplace_back(weighted % total_weight, device_index);
      }
      std::sort(remainders.begin(), remainders.end(),
                [](const auto& left, const auto& right) {
                  if (left.first != right.first) {
                    return left.first > right.first;
                  }
                  return left.second < right.second;
                });
      for (unsigned i = assigned_workers; i < worker_count_; ++i) {
        ++quotas[remainders[i - assigned_workers].second];
      }

      std::vector<unsigned> quota_remaining = quotas;
      std::vector<std::int64_t> smooth_current(devices_.size(), 0);
      for (unsigned worker = 0; worker < worker_count_; ++worker) {
        std::size_t selected = usable_devices.front();
        bool selected_valid = false;
        for (const std::size_t device_index : usable_devices) {
          smooth_current[device_index] += quotas[device_index];
          if (quota_remaining[device_index] != 0 &&
              (!selected_valid ||
               smooth_current[device_index] > smooth_current[selected])) {
            selected = device_index;
            selected_valid = true;
          }
        }
        assert(selected_valid);
        smooth_current[selected] -= worker_count_;
        --quota_remaining[selected];
        stores_[worker]->home_devices_.push_back(selected);
      }
    } else {
      std::sort(usable_devices.begin(), usable_devices.end(),
                [this](std::size_t left, std::size_t right) {
                  return ForegroundBlocksForDevice(left) >
                         ForegroundBlocksForDevice(right);
                });
      std::vector<std::uint64_t> worker_weights(worker_count_, 0);
      for (const std::size_t device_index : usable_devices) {
        const auto lightest =
            std::min_element(worker_weights.begin(), worker_weights.end());
        const unsigned worker =
            static_cast<unsigned>(lightest - worker_weights.begin());
        stores_[worker]->home_devices_.push_back(device_index);
        *lightest += ForegroundBlocksForDevice(device_index);
      }
    }

    std::vector<unsigned> home_workers(devices_.size(), 0);
    for (auto& store : stores_) {
      assert(!store->home_devices_.empty());
      store->home_device_allocations_.assign(store->home_devices_.size(), 0);
      for (const std::size_t device_index : store->home_devices_) {
        ++home_workers[device_index];
      }
    }
    for (std::size_t device_index = 0; device_index < devices_.size();
         ++device_index) {
      spdlog::info("storage device id={} foreground-weight={} home-workers={}",
                   devices_[device_index].id_,
                   ForegroundBlocksForDevice(device_index),
                   home_workers[device_index]);
    }
    return absl::OkStatus();
  }
}

Task<absl::Status> StorageEngine::Impl::FlushWorkerForShutdown(
    WorkerStore* store) {
  // shutdown_flush_requested_ prevents a new cycle from beginning, but one
  // cycle may already have crossed that check and be suspended in a delete.
  // Join it locally before freezing append streams; doing this through the
  // global QuiesceExpiration helper would make workers submit to and wait on
  // themselves while every periodic flush owns the same shutdown barrier.
  // Tomb Raider and the Tx cleaner also touch indexes and record accounting
  // across workers. Join their rounds before any worker freezes append streams;
  // a queued Tx cleaner is included even before its coroutine starts running.
  while (store->expiry_cycle_running_ || store->indirect_key_cleaner_running_ ||
         tomb_raider_running_.load(std::memory_order_acquire) ||
         tx_cleaner_scheduled_.load(std::memory_order_acquire) ||
         tx_cleaner_running_.load(std::memory_order_acquire)) {
    absl::Status status = co_await bycorf::SleepFor(
        *store->worker_, std::chrono::milliseconds(1));
    if (!status.ok()) co_return status;
  }

  while (active_defrags_.load(std::memory_order_acquire) != 0) {
    absl::Status status = co_await bycorf::SleepFor(
        *store->worker_, std::chrono::milliseconds(1));
    if (!status.ok()) {
      co_return status;
    }
  }

  // No detached replication allocator remains: subsequent backlog blocks are
  // allocated by the publisher on demand. Release an unused initial block.
  co_await store->replication_log_.mutex_.Lock();
  store->replication_log_.standby_block_.reset();
  store->replication_log_.mutex_.Unlock(*store->worker_);

  // A prefetch task may be off-worker in the device allocator. Its pending bit
  // remains set until any stale reservation has been returned, so WorkerStore
  // and the allocator cannot be torn down under that detached coroutine.
  while (true) {
    co_await store->store_state_mutex_.Lock();
    const bool prefetch_pending = store->standby_prefetch_pending_;
    store->store_state_mutex_.Unlock(*store->worker_);
    if (!prefetch_pending) break;
    absl::Status status = co_await bycorf::SleepFor(
        *store->worker_, std::chrono::milliseconds(1));
    if (!status.ok()) co_return status;
  }

  co_await store->active_block_allocation_mutex_.Lock();
  UnlockGuard allocation_guard(&store->active_block_allocation_mutex_,
                               store->worker_);
  // Both append streams can install a block after their allocator wait.
  // Join both allocation gates before sealing so neither can publish a new
  // stream outside the shutdown flush.
  co_await store->active_tx_block_allocation_mutex_.Lock();
  UnlockGuard tx_allocation_guard(&store->active_tx_block_allocation_mutex_,
                                  store->worker_);
  std::optional<ReservedBlock> standby;
  co_await store->store_state_mutex_.Lock();
  {
    UnlockGuard guard(&store->store_state_mutex_, store->worker_);
    standby = std::exchange(store->standby_block_, std::nullopt);
    SealActiveBlocks(*store);
  }
  if (standby.has_value()) {
    absl::Status returned = co_await ReturnReservedBlock(*standby);
    if (!returned.ok()) co_return returned;
  }

  while (true) {
    co_await store->store_state_mutex_.Lock();
    bool done = false;
    bool failed = false;
    {
      UnlockGuard guard(&store->store_state_mutex_, store->worker_);
      // Extent reclaims are detached and hop to whichever worker owns the
      // device allocator, so one can still be mid-flight across workers
      // here. Draining the flush queue is not enough: flush completion is
      // itself what spawns them, and letting a worker tear down under one
      // frees the coroutine frame it is running on.
      done = !store->flush_running_ && store->flush_queue_.empty() &&
             store->archive_marker_deletes_.empty() &&
             active_extent_reclaims_.load(std::memory_order_acquire) == 0 &&
             active_settlements_.load(std::memory_order_acquire) == 0;
      // A sibling flush can still own a staging buffer after one fails.
      failed = !store->flush_running_ &&
               (store->write_failed_ || RuntimeFailureLatched());
    }
    if (failed) {
      co_return absl::Status(
          absl::StatusCode::kInternal,
          "storage write failed while draining shutdown buffers");
    }
    if (done) {
      co_return absl::OkStatus();
    }
    absl::Status status = co_await bycorf::SleepFor(
        *store->worker_, std::chrono::milliseconds(1));
    if (!status.ok()) {
      co_return status;
    }
  }
}

void StorageEngine::Impl::CompleteShutdownFlush(const absl::Status& status) {
  if (!status.ok()) {
    spdlog::error("shutdown durability failed: {}", status.ToString());
    shutdown_flush_failed_.store(true, std::memory_order_release);
  }
  shutdown_flush_completed_.fetch_add(1, std::memory_order_acq_rel);
  shutdown_flush_completed_.notify_all();
}

}  // namespace lavik::storage
