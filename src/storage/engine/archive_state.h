/*
 * Copyright (C) 2026 EloqData Inc.
 * SPDX-License-Identifier: Apache-2.0
 */
#pragma once
#include "impl.h"

namespace lavik::storage {

// The archive stores its generation binding on the lowest-ID device in the set.
// Its A/B pages occupy existing alignment padding before the label-upgrade
// shadow. Fixed metadata starts with an odd number of pages (1 modulo 4),
// followed by four pages per bitmap index, so these two pages always fit.
static_assert(kScanBitmapMetadataOffset / kDirectIoAlignment % 4 == 1);
static_assert(kStorageBlockBytes % (4 * kDirectIoAlignment) == 0);
enum class ArchivePhase : std::uint32_t {
  kUntracked,
  kBound,
  kRestoring = 3,
  kDetached,  // Native writes without a provider leave no remote slot markers.
  kLocalRestore,  // CURRENT names the source and cannot certify completion.
  kUnknown        // Read result only: no intact copy of a recognized marker.
};
struct ArchiveStamp {
  std::uint64_t storage_set = 0;
  std::uint64_t device = 0;
  ArchivePhase phase = ArchivePhase::kUntracked;
  std::array<char, 36> generation{};
};
static_assert(sizeof(ArchiveStamp) == 56);
struct ArchiveState {
  ArchiveStamp stamp;
  MetadataPageState page;
};

inline absl::StatusOr<ArchiveState> ReadArchiveState(const std::string& path,
                                                     const DeviceLabel& label,
                                                     FixedBuffer scratch = {}) {
  ArchiveState result{};
  bool recognized = false;
  for (unsigned slot = 0; slot < 2; ++slot) {
    std::array<std::byte, kDirectIoAlignment> bytes;
    auto status =
        ReadExactlyAt(path, bytes,
                      MetadataPageSlotOffset(
                          FixedMetadataBytes(label.capacity_blocks_), 0, slot),
                      scratch);
    if (!status.ok()) return status;
    MetadataPageHeader header;
    std::memcpy(&header, bytes.data(), sizeof(header));
    // Older disks never reserved these bytes and may contain unrelated data.
    if (header.magic_ != kMetadataPageMagic ||
        header.kind_ != MetadataPageKind::kArchiveState)
      continue;
    ArchiveStamp stamp{};
    std::uint64_t seq;
    if (header.payload_bytes_ != sizeof(stamp) ||
        !DecodeMetadataPage(bytes, MetadataPageKind::kArchiveState, 0, &seq,
                            std::as_writable_bytes(std::span(&stamp, 1)))) {
      recognized = true;
      continue;
    }
    if (stamp.storage_set != label.storage_set_id_ ||
        stamp.device != label.device_id_)
      continue;
    if (stamp.phase < ArchivePhase::kBound ||
        stamp.phase > ArchivePhase::kLocalRestore)
      return absl::DataLossError("invalid local archive state");
    // Both earlier normal-running and normal-shutdown encodings identify
    // a bound generation. Neither affects WAL reconciliation.
    if (stamp.phase < ArchivePhase::kRestoring)
      stamp.phase = ArchivePhase::kBound;
    if (seq > result.page.generation_)
      result = {stamp, {seq, static_cast<std::uint8_t>(slot)}};
  }
  if (recognized && !result.page.generation_)
    result.stamp.phase = ArchivePhase::kUnknown;
  return result;
}

inline absl::Status WriteArchiveState(const std::string& path,
                                      const DeviceLabel& label,
                                      const ArchiveState& previous,
                                      ArchivePhase phase, std::string_view uuid,
                                      FixedBuffer scratch = {}) {
  ArchiveStamp stamp{label.storage_set_id_, label.device_id_, phase, {}};
  if (uuid.size() != stamp.generation.size() ||
      previous.page.generation_ == UINT64_MAX)
    return absl::InvalidArgumentError("invalid archive state transition");
  std::copy(uuid.begin(), uuid.end(), stamp.generation.begin());
  std::array<std::byte, kDirectIoAlignment> page;
  EncodeMetadataPage(MetadataPageKind::kArchiveState, 0,
                     previous.page.generation_ + 1,
                     std::as_bytes(std::span(&stamp, 1)), page);
  return WriteExactlyAt(
      path, page,
      MetadataPageSlotOffset(FixedMetadataBytes(label.capacity_blocks_), 0,
                             1 - previous.page.active_slot_),
      true, scratch);
}
}  // namespace lavik::storage
