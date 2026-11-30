/*
 * Copyright (C) 2026 EloqData Inc.
 * SPDX-License-Identifier: Apache-2.0
 */
#include "lavik/object_store/device_layout.h"

#include <charconv>
#include <map>
#include <numeric>

#include "absl/strings/str_cat.h"
#include "absl/strings/str_split.h"

namespace lavik::object_store {
namespace {
constexpr std::string_view kFormatV1 = "lavik-layout-v1\n";
constexpr std::string_view kFormatV2 = "lavik-layout-v2\n";

// The v1 checksum covers only rows. Bind the numbering rule into the v2
// checksum so a damaged version marker cannot silently rename every block.
std::uint32_t LayoutChecksum(std::string_view format, std::string_view rows) {
  if (format == kFormatV1)
    return storage::Crc32c(std::as_bytes(std::span(rows)));
  const auto payload = absl::StrCat(format, rows);
  return storage::Crc32c(std::as_bytes(std::span(payload)));
}

std::uint64_t RoundShare(std::uint64_t count, std::uint64_t weight,
                         std::uint64_t round) {
  auto start = round * weight;
  return start >= count ? 0 : std::min(weight, count - start);
}

// A round has one contiguous run per device laid out in rows, then read
// down each column. Transposing the ragged final row uses constant space,
// even when the requested weights are large and relatively prime.
struct Round {
  std::uint64_t columns, rows, longer;

  Round(std::uint64_t width, std::uint64_t max_share)
      : columns(std::min(width, max_share)),
        rows(width / columns),
        longer(width % columns) {}

  std::uint64_t Position(std::uint64_t cell) const {
    const auto col = cell % columns;
    return col * rows + std::min(col, longer) + cell / columns;
  }
  std::uint64_t Cell(std::uint64_t position) const {
    const auto split = longer * (rows + 1);
    if (position < split)
      return position / (rows + 1) + position % (rows + 1) * columns;
    position -= split;
    return longer + position / rows + position % rows * columns;
  }
};

template <typename T>
bool Number(std::string_view text, T& value) {
  if (text.empty()) return false;
  const auto [end, error] =
      std::from_chars(text.data(), text.data() + text.size(), value);
  return error == std::errc{} && end == text.data() + text.size();
}
}  // namespace

absl::StatusOr<DeviceLayout> DeviceLayout::Create(
    std::vector<LayoutDevice> devices) {
  if (devices.empty()) return absl::InvalidArgumentError("empty device layout");
  std::ranges::sort(devices, {}, &LayoutDevice::device_id);
  std::uint32_t divisor = 0;
  for (const auto& d : devices) divisor = std::gcd(divisor, d.weight);
  DeviceLayout layout;
  layout.devices_.reserve(devices.size());
  layout.common_rounds_ = UINT32_MAX;
  for (const auto& d : devices) {
    if (!d.weight || d.device_id >= storage::kDeviceIdLimit ||
        (!layout.devices_.empty() &&
         d.device_id == layout.devices_.back().label.device_id) ||
        !d.capacity_blocks || d.capacity_blocks > storage::kLocalBlockIdLimit)
      return absl::InvalidArgumentError(
          "invalid layout device ID, weight or capacity");
    const auto first = storage::DataBlockBegin(d.capacity_blocks);
    if (d.capacity_blocks <= first)
      return absl::InvalidArgumentError("device has no data slots");
    const auto count = static_cast<std::uint32_t>(d.capacity_blocks - first);
    const auto share = d.weight / divisor;
    if (share > UINT64_MAX - layout.full_width_)
      return absl::InvalidArgumentError("layout round width overflows");
    layout.devices_.push_back({d, first, count, share, layout.full_width_});
    layout.columns_ = std::max(layout.columns_, share);
    layout.full_width_ += share;
    layout.size_ += count;
    layout.common_rounds_ = std::min(layout.common_rounds_, count / share);
  }
  layout.equal_ = layout.columns_ == 1;
  layout.common_slots_ = layout.common_rounds_ * layout.full_width_;
  if (layout.common_slots_ == layout.size_) return layout;

  // At q = count / share the next round loses share - remainder slots.
  // Its remaining slots disappear at q+1. At most two events per disk.
  std::map<std::uint64_t, std::uint64_t> loss;
  for (const auto& disk : layout.devices_) {
    const auto q = disk.count / disk.share, rem = disk.count % disk.share;
    loss[q] += disk.share - rem;
    if (rem) loss[static_cast<std::uint64_t>(q) + 1] += rem;
  }
  std::uint64_t round = 0, index = 0, width = layout.full_width_;
  for (auto [next, reduction] : loss) {
    if (round != next) layout.tiers_.push_back({round, index, width});
    index += (next - round) * width;
    width -= reduction;
    round = next;
  }
  return layout;
}

std::uint64_t DeviceLayout::RemoteInRound(std::size_t i,
                                          std::uint32_t local) const {
  const auto& disk = devices_[i];
  const auto r = local / disk.share;
  auto width = full_width_, prefix = disk.prefix;
  std::uint64_t start = 0;
  if (r < common_rounds_) {
    start = r * width;
  } else {
    const auto& tier =
        *std::prev(std::ranges::upper_bound(tiers_, r, {}, &Tier::round));
    width = tier.width;
    start = tier.index + (r - tier.round) * width;
    prefix = 0;
    for (std::size_t n = 0; n < i; ++n)
      prefix += RoundShare(devices_[n].count, devices_[n].share, r);
  }
  if (equal_) return start + prefix;
  return start + Round(width, columns_).Position(prefix + local % disk.share);
}

std::uint64_t DeviceLayout::LocalInRound(std::uint64_t index) const {
  std::uint64_t start = 0, width = full_width_, first_round = 0;
  if (index >= common_slots_) {
    const auto& tier =
        *std::prev(std::ranges::upper_bound(tiers_, index, {}, &Tier::index));
    start = tier.index;
    width = tier.width;
    first_round = tier.round;
  }
  const auto r = first_round + (index - start) / width;
  const auto position = (index - start) % width;
  const auto cell = equal_ ? position : Round(width, columns_).Cell(position);
  auto it = devices_.begin();
  std::uint64_t prefix = 0;
  if (index < common_slots_) {
    it = std::prev(std::ranges::upper_bound(devices_, cell, {}, &Disk::prefix));
    prefix = it->prefix;
  } else {
    for (; it != devices_.end(); ++it) {
      const auto next = prefix + RoundShare(it->count, it->share, r);
      if (cell < next) break;
      prefix = next;
    }
  }
  return storage::MakeBlockId(it->label.device_id,
                              it->first + r * it->share + (cell - prefix));
}

std::string DeviceLayout::Encode() const {
  std::string rows;
  for (const auto& disk : devices_)
    absl::StrAppend(&rows, disk.label.device_id, " ",
                    disk.label.capacity_blocks, " ", disk.label.weight, "\n");
  const auto format = first_remote_id_ == 0 ? kFormatV2 : kFormatV1;
  return absl::StrCat(format, LayoutChecksum(format, rows), "\n", rows);
}

absl::StatusOr<DeviceLayout> DeviceLayout::Decode(std::string_view bytes) {
  const auto format = bytes.substr(0, kFormatV2.size());
  if (format != kFormatV2 && format != kFormatV1)
    return absl::DataLossError("unknown device layout format");
  bytes.remove_prefix(format.size());
  const auto newline = bytes.find('\n');
  std::uint32_t crc = 0;
  if (newline == bytes.npos || !Number(bytes.substr(0, newline), crc))
    return absl::DataLossError("invalid device layout checksum");
  bytes.remove_prefix(newline + 1);
  if (LayoutChecksum(format, bytes) != crc || !bytes.ends_with('\n'))
    return absl::DataLossError("incomplete device layout");
  bytes.remove_suffix(1);
  std::vector<LayoutDevice> devices;
  for (std::string_view row : absl::StrSplit(bytes, '\n')) {
    const std::vector<std::string_view> fields = absl::StrSplit(row, ' ');
    LayoutDevice d;
    if (fields.size() != 3 || !Number(fields[0], d.device_id) ||
        !Number(fields[1], d.capacity_blocks) || !Number(fields[2], d.weight))
      return absl::DataLossError("invalid device layout row");
    devices.push_back(d);
  }
  auto layout = Create(std::move(devices));
  if (!layout.ok()) return absl::DataLossError(layout.status().message());
  layout->first_remote_id_ = format == kFormatV1 ? 1 : 0;
  return layout;
}
}  // namespace lavik::object_store
