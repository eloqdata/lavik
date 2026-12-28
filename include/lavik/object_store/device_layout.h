/*
 * Copyright (C) 2026 EloqData Inc.
 * SPDX-License-Identifier: Apache-2.0
 */
#pragma once

#include <algorithm>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "absl/status/statusor.h"
#include "lavik/storage/format.h"

namespace lavik::object_store {

// Geometry comes from the durable device label. Weights default to equal
// shares and are fixed for the lifetime of this object generation.
struct LayoutDevice {
  std::uint64_t device_id;
  std::uint64_t capacity_blocks;
  std::uint32_t weight = 1;
};

// Immutable device geometry and weighted slot order for restore placement.
// Generation object keys use the physical device ID and local slot directly.
class DeviceLayout {
 public:
  // Database archives use epoch-qualified fragments. Standalone v1
  // catalogs and readers retain their original physical-slot keys.
  static absl::StatusOr<DeviceLayout> Create(std::vector<LayoutDevice> devices,
                                             bool epoch_keys = false);
  bool epoch_keys() const { return epoch_keys_; }
  static absl::StatusOr<DeviceLayout> Decode(std::string_view bytes);
  std::string Encode() const;
  std::vector<LayoutDevice> devices() const {
    std::vector<LayoutDevice> result;
    for (const auto& disk : devices_) result.push_back(disk.label);
    return result;
  }
  // Number of usable slots. Remote IDs can have holes above smaller disks.
  std::uint64_t size() const { return size_; }
  std::size_t device_count() const { return devices_.size(); }

  // Slots on one disk have increasing remote IDs. Restore merges those
  // sequences to visit real slots without walking holes in the ID space.
  std::optional<std::uint64_t> NthRemoteId(std::size_t i,
                                           std::uint32_t local) const {
    if (i >= devices_.size()) return {};
    const auto& disk = devices_[i];
    if (local >= disk.count) return {};
    if (disk.share == 1)
      return static_cast<std::uint64_t>(local) * full_width_ + disk.prefix;
    const std::uint64_t round = local / disk.share;
    return round * full_width_ + disk.prefix + local % disk.share;
  }

  // Returns nullopt for an unknown disk, metadata slot, or out-of-range slot.
  std::optional<std::uint64_t> ToRemote(std::uint64_t block_id) const {
    const auto id = storage::DeviceIdForBlock(block_id);
    std::size_t i = id;
    if (i >= devices_.size() || devices_[i].label.device_id != id) {
      auto it = std::ranges::lower_bound(
          devices_, id, {}, [](const Disk& d) { return d.label.device_id; });
      if (it == devices_.end() || it->label.device_id != id) return {};
      i = it - devices_.begin();
    }
    const auto& disk = devices_[i];
    const auto slot = storage::LocalBlockId(block_id);
    if (slot < disk.first) return {};
    return NthRemoteId(i, slot - disk.first);
  }

  // Returns a physical block ID, including the device's metadata-slot offset.
  std::optional<std::uint64_t> ToLocal(std::uint64_t remote_id) const {
    if (full_width_ == devices_.size()) {
      const auto& disk = devices_[remote_id % full_width_];
      const auto local = remote_id / full_width_;
      if (local >= disk.count) return {};
      return storage::MakeBlockId(disk.label.device_id, disk.first + local);
    }
    return LocalInRound(remote_id);
  }

 private:
  struct Disk {
    LayoutDevice label;
    std::uint32_t first, count, share;
    std::uint64_t prefix;  // Full-round share of all preceding disks.
  };
  DeviceLayout() = default;
  std::optional<std::uint64_t> LocalInRound(std::uint64_t index) const;

  bool epoch_keys_ = false;
  std::vector<Disk> devices_;
  std::uint64_t size_ = 0, full_width_ = 0;
};

}  // namespace lavik::object_store
