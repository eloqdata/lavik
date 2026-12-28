/*
 * Copyright (C) 2026 EloqData Inc.
 * SPDX-License-Identifier: Apache-2.0
 */
#include "lavik/object_store/device_layout.h"

#include <charconv>
#include <numeric>

#include "absl/strings/str_cat.h"
#include "absl/strings/str_split.h"

namespace lavik::object_store {
namespace {
constexpr std::string_view kFormat = "lavik-layout-v1\n";
constexpr std::string_view kEpochFormat = "lavik-layout-v2\n";

template <typename T>
bool Number(std::string_view text, T& value) {
  if (text.empty()) [[unlikely]] {
    return false;
  }
  const auto [end, error] =
      std::from_chars(text.data(), text.data() + text.size(), value);
  return error == std::errc{} && end == text.data() + text.size();
}
}  // namespace

absl::StatusOr<DeviceLayout> DeviceLayout::Create(
    std::vector<LayoutDevice> devices, bool epoch_keys) {
  if (devices.empty()) [[unlikely]] {
    return absl::InvalidArgumentError("empty device layout");
  }
  std::ranges::sort(devices, {}, &LayoutDevice::device_id);
  std::uint32_t divisor = 0;
  for (const auto& d : devices) divisor = std::gcd(divisor, d.weight);
  DeviceLayout layout;
  layout.epoch_keys_ = epoch_keys;
  layout.devices_.reserve(devices.size());
  std::uint64_t last_round = 0;
  for (const auto& d : devices) {
    if (!d.weight || d.device_id >= storage::kDeviceIdLimit ||
        (!layout.devices_.empty() &&
         d.device_id == layout.devices_.back().label.device_id) ||
        !d.capacity_blocks || d.capacity_blocks > storage::kLocalBlockIdLimit)
        [[unlikely]] {
      return absl::InvalidArgumentError(
          "invalid layout device ID, weight or capacity");
    }
    const auto first = storage::DataBlockBegin(d.capacity_blocks);
    if (d.capacity_blocks <= first) [[unlikely]] {
      return absl::InvalidArgumentError("device has no data slots");
    }
    const auto count = static_cast<std::uint32_t>(d.capacity_blocks - first);
    const auto share = d.weight / divisor;
    if (share > UINT64_MAX - layout.full_width_) [[unlikely]] {
      return absl::InvalidArgumentError("layout round width overflows");
    }
    layout.devices_.push_back({d, first, count, share, layout.full_width_});
    layout.full_width_ += share;
    layout.size_ += count;
    last_round = std::max<std::uint64_t>(last_round, (count - 1) / share);
  }
  // Every address in a round containing a physical slot must fit the object
  // key.
  if (last_round > (UINT64_MAX - (layout.full_width_ - 1)) / layout.full_width_)
      [[unlikely]] {
    return absl::OutOfRangeError(
        "weighted device layout exceeds 64-bit remote IDs");
  }
  return layout;
}

std::optional<std::uint64_t> DeviceLayout::LocalInRound(
    std::uint64_t id) const {
  const auto position = id % full_width_;
  const auto& disk = *std::prev(
      std::ranges::upper_bound(devices_, position, {}, &Disk::prefix));
  const auto start = (id / full_width_) * disk.share;
  const auto offset = position - disk.prefix;
  if (start >= disk.count || offset >= disk.count - start) return {};
  return storage::MakeBlockId(disk.label.device_id,
                              disk.first + start + offset);
}

std::string DeviceLayout::Encode() const {
  std::string rows;
  for (const auto& disk : devices_)
    absl::StrAppend(&rows, disk.label.device_id, " ",
                    disk.label.capacity_blocks, " ", disk.label.weight, "\n");
  return absl::StrCat(epoch_keys_ ? kEpochFormat : kFormat,
                      storage::Crc32c(std::as_bytes(std::span(rows))), "\n",
                      rows);
}

absl::StatusOr<DeviceLayout> DeviceLayout::Decode(std::string_view bytes) {
  const bool epoch_keys = bytes.starts_with(kEpochFormat);
  if (!epoch_keys && !bytes.starts_with(kFormat)) [[unlikely]] {
    return absl::DataLossError("unknown device layout format");
  }
  bytes.remove_prefix(epoch_keys ? kEpochFormat.size() : kFormat.size());
  const auto newline = bytes.find('\n');
  std::uint32_t crc = 0;
  if (newline == bytes.npos || !Number(bytes.substr(0, newline), crc))
      [[unlikely]] {
    return absl::DataLossError("invalid device layout checksum");
  }
  bytes.remove_prefix(newline + 1);
  if (storage::Crc32c(std::as_bytes(std::span(bytes))) != crc ||
      !bytes.ends_with('\n')) [[unlikely]] {
    return absl::DataLossError("incomplete device layout");
  }
  bytes.remove_suffix(1);
  std::vector<LayoutDevice> devices;
  for (std::string_view row : absl::StrSplit(bytes, '\n')) {
    const std::vector<std::string_view> fields = absl::StrSplit(row, ' ');
    LayoutDevice d;
    if (fields.size() != 3 || !Number(fields[0], d.device_id) ||
        !Number(fields[1], d.capacity_blocks) || !Number(fields[2], d.weight))
        [[unlikely]] {
      return absl::DataLossError("invalid device layout row");
    }
    devices.push_back(d);
  }
  auto layout = Create(std::move(devices), epoch_keys);
  if (!layout.ok()) [[unlikely]] {
    return absl::DataLossError(layout.status().message());
  }
  return layout;
}
}  // namespace lavik::object_store
