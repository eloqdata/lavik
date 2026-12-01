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
absl::Status CheckRawDevices(const std::vector<std::string>& paths);
absl::StatusOr<RawSet> ReadRawSet(const std::vector<std::string>& paths);
absl::StatusOr<DeviceLayout> MakeLayout(const RawSet& disks,
                                        std::string_view weights);
// Enforces the binding between durable device labels and a remote generation.
std::string SetIdentity(const RawSet& disks);
std::string PageKey(const GenerationId& gen, std::uint64_t device,
                    std::uint64_t offset);
// Delete the first fragment before any tail, and drain the prefix before reuse.
bycorf::Task<absl::Status> RetireBlock(const ArchiveClient& client,
                                       std::string prefix);
absl::Status Reconcile(OfflineNetwork& net, const ArchiveClient& client,
                       const GenerationId& gen, const DeviceLayout& layout,
                       const RawSet& disks, bool fresh);
}  // namespace lavik::object_store
