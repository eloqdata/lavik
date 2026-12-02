/*
 * Copyright (C) 2026 EloqData Inc.
 * SPDX-License-Identifier: Apache-2.0
 */
#pragma once
#include <map>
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
// Delete the first fragment before any tail, and drain the prefix before reuse.
bycorf::Task<absl::Status> RetireBlock(const ArchiveClient& client,
                                       std::string prefix);
// Per physical block, records whether listing found the first fragment on any
// page.
absl::StatusOr<std::map<std::uint64_t, bool>> RemoteBlocks(
    OfflineNetwork& net, const ArchiveClient& client, const GenerationId& gen,
    const DeviceLayout& layout);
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
