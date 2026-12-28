/*
 * Copyright (C) 2026 EloqData Inc.
 * SPDX-License-Identifier: Apache-2.0
 */
#pragma once
#include <map>
#include <optional>
#include <set>

#include "lavik/object_store/database_archive.h"
#include "lavik/object_store/record_block_objects.h"
#include "offline_network.h"

namespace lavik::object_store {
using Page = std::array<std::byte, storage::kDirectIoAlignment>;
struct RawDisk {
  std::string path;
  storage::DeviceLabel label;
};
using RawSet = std::vector<RawDisk>;
// Persistent ID order makes the coordinator independent of the command-line
// order.
inline const RawDisk& ArchiveAnchor(const RawSet& disks) {
  return *std::ranges::min_element(
      disks, {}, [](const RawDisk& d) { return d.label.device_id_; });
}
// Validate conditional replacement before enabling any archive writer.
bycorf::Task<absl::Status> ProbeConditionalPut(const ArchiveClient& client);
absl::Status CheckArchivePaths(const std::vector<std::string>& paths);
absl::StatusOr<RawSet> ReadRawSet(const std::vector<std::string>& paths);
absl::StatusOr<DeviceLayout> MakeLayout(const RawSet& disks,
                                        std::string_view weights);
// Device order is canonical in both layouts. Compare durable IDs/capacities
// on every reopen; only an explicit weight request constrains weights.
bool CompatibleLayout(const DeviceLayout& actual, const DeviceLayout& saved,
                      bool compare_weights);
// Enforces the binding between durable device labels and a remote generation.
std::string SetIdentity(const RawSet& disks);
std::string PageKey(const GenerationId& gen, std::uint64_t device,
                    std::uint64_t offset);
// A legacy fragment has epoch zero in the key. Headless v1 tails from
// interrupted deletions are invisible.
struct RemoteBlock {
  std::uint64_t epoch = 0;
  bool has_first = false;
};
// List live allocations for restore, or restrict reconciliation to one
// physical slot across all of its epochs.
absl::StatusOr<std::map<std::uint64_t, RemoteBlock>> RemoteBlocks(
    OfflineNetwork& net, const ArchiveClient& client, const GenerationId& gen,
    const DeviceLayout& layout,
    std::optional<std::uint64_t> only_block = std::nullopt);
// Seed the high end of each device's published epochs and all tombstone
// pages before a generation can become current.
absl::Status InitializeEpochPages(
    OfflineNetwork& net, const ArchiveClient& client, const GenerationId& gen,
    const DeviceLayout& layout,
    const std::map<std::uint64_t, std::uint64_t>& maxima);
// The caller owns the device. Retry a concurrent update from a fresh page.
bycorf::Task<absl::Status> PublishTombstone(const ArchiveClient& client,
                                            const GenerationId& gen,
                                            std::uint64_t block,
                                            std::uint64_t epoch);
absl::Status PublishRawMetadata(OfflineNetwork& net,
                                const ArchiveClient& client,
                                const GenerationId& gen, const RawSet& disks,
                                bool fresh);
absl::Status Reconcile(OfflineNetwork& net, const ArchiveClient& client,
                       const GenerationId& gen, const DeviceLayout& layout,
                       const RawSet& disks);
// Publish a full local baseline in an isolated generation. CURRENT keeps its
// old value until every allocated slot and fixed page is durable.
absl::StatusOr<GenerationId> PublishLocalGeneration(OfflineNetwork& net,
                                                    const ArchiveClient& client,
                                                    const DeviceLayout& layout,
                                                    const RawSet& disks,
                                                    const std::string& etag);
}  // namespace lavik::object_store
