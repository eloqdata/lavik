/*
 * Copyright (C) 2026 EloqData Inc.
 * SPDX-License-Identifier: Apache-2.0
 */
#pragma once

#include <array>
#include <cstring>
#include <span>

#include "absl/strings/str_cat.h"
#include "lavik/object_store/generation.h"
#include "lavik/storage/detail/record_location.h"

namespace lavik::object_store {

// Only a new generation creates these pages. Once CURRENT references them,
// treating a missing page as zero could reuse an epoch or resurrect old data.
inline std::string WatermarkKey(const GenerationId& gen, std::uint64_t device) {
  return absl::StrCat(gen.BlockPrefix(), "meta/", device, "/epoch-watermark");
}
inline constexpr std::size_t kTombEntries =
    storage::kMetadataPagePayloadBytes / sizeof(std::uint64_t);
inline std::string TombKey(const GenerationId& gen, std::uint64_t block) {
  return absl::StrCat(gen.BlockPrefix(), "meta/",
                      storage::DeviceIdForBlock(block), "/tomb/",
                      storage::LocalBlockId(block) / kTombEntries);
}

// Use the native checksummed metadata codec. The sequence advances on
// every modification; the content of a mutable key never cycles back.
template <storage::MetadataPageKind Kind, std::size_t N>
struct ArchiveEpochPage {
  std::uint64_t sequence = 1;
  std::array<std::uint64_t, N> epochs{};
  std::string Encode(std::uint32_t index) const {
    std::array<std::byte, storage::kDirectIoAlignment> page;
    storage::EncodeMetadataPage(Kind, index, sequence,
                                std::as_bytes(std::span(epochs)), page);
    return {reinterpret_cast<const char*>(page.data()), page.size()};
  }
  absl::Status Decode(std::string_view data, std::uint32_t index) {
    if (data.size() != storage::kDirectIoAlignment)
      return absl::DataLossError("invalid archive epoch page size");
    storage::MetadataPageHeader header;
    std::memcpy(&header, data.data(), sizeof(header));
    if (header.payload_bytes_ != sizeof(epochs) ||
        !storage::DecodeMetadataPage(
            std::as_bytes(std::span(data))
                .template first<storage::kDirectIoAlignment>(),
            Kind, index, &sequence, std::as_writable_bytes(std::span(epochs))))
      return absl::DataLossError("invalid archive epoch page");
    for (const auto epoch : epochs)
      if (epoch > storage::RecordLocationCore::kAllocationEpochMask)
        return absl::DataLossError("archive epoch exceeds identity range");
    return absl::OkStatus();
  }
};
using TombPage = ArchiveEpochPage<storage::MetadataPageKind::kArchiveTombstone,
                                  kTombEntries>;
using Watermark =
    ArchiveEpochPage<storage::MetadataPageKind::kArchiveEpochWatermark, 1>;

}  // namespace lavik::object_store
