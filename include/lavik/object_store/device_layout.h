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

// Immutable mapping of physical block IDs to dense, one-based remote IDs.
// Create or decode once before starting workers and share by const reference.
class DeviceLayout {
 public:
  static absl::StatusOr<DeviceLayout> Create(std::vector<LayoutDevice> devices);
  static absl::StatusOr<DeviceLayout> Decode(std::string_view bytes);
  std::string Encode() const;
  std::vector<LayoutDevice> devices() const {
    std::vector<LayoutDevice> result;
    for (const auto& disk : devices_) result.push_back(disk.label);
    return result;
  }
  std::uint64_t size() const { return size_; }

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
    if (slot < disk.first || slot >= disk.label.capacity_blocks) return {};
    const auto local = slot - disk.first;
    if (equal_ && local < common_rounds_)
      return static_cast<std::uint64_t>(local) * full_width_ + i + 1;
    return RemoteInRound(i, local);
  }

  // Returns a physical block ID, including the device's metadata-slot offset.
  std::optional<std::uint64_t> ToLocal(std::uint64_t remote_id) const {
    if (remote_id == 0 || remote_id > size_) return {};
    const auto index = remote_id - 1;
    if (equal_ && index < common_slots_) {
      const auto& disk = devices_[index % full_width_];
      return storage::MakeBlockId(disk.label.device_id,
                                  disk.first + index / full_width_);
    }
    return LocalInRound(index);
  }

 private:
  struct Disk {
    LayoutDevice label;
    std::uint32_t first, count, share;
    std::uint64_t prefix;  // Full-round share of all preceding disks.
  };
  // Starts of intervals of full or partial rounds with constant width.
  struct Tier {
    std::uint64_t round, index, width;
  };
  DeviceLayout() = default;
  std::uint64_t RemoteInRound(std::size_t device, std::uint32_t local) const;
  std::uint64_t LocalInRound(std::uint64_t index) const;

  std::vector<Disk> devices_;
  std::vector<Tier> tiers_;
  std::uint64_t size_ = 0, common_slots_ = 0, full_width_ = 0;
  std::uint32_t common_rounds_ = 0, columns_ = 1;
  bool equal_ = true;
};

}  // namespace lavik::object_store
