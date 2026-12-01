/*
 * Copyright (C) 2026 EloqData Inc.
 * SPDX-License-Identifier: Apache-2.0
 */
#pragma once
#include "lavik/object_store/archive_client.h"
#include "lavik/object_store/generation.h"
#include "lavik/storage/engine.h"

namespace lavik::object_store {
// One writer storage set per bucket/container. Prepare on the provisioning
// thread before worker startup. The server owns this object through shutdown.
class DatabaseArchive {
 public:
  explicit DatabaseArchive(ArchiveClient client) : client_(std::move(client)) {}
  void Attach(storage::StorageEngineOptions& options);
  // Publishes a durable epoch or system-root page at its original A/B offset.
  // The caller keeps the encoded page alive until the PUT completes.
  bycorf::Task<absl::Status> WriteDevicePage(
      std::uint64_t device_id, std::uint64_t offset,
      std::span<const std::byte> page) const;
  // Removes the current generation's fragments for a local block before reuse.
  bycorf::Task<absl::Status> RetireRemoteBlock(std::uint64_t block_id) const;
  // Bootstrap an existing local set or repair the published generation using
  // authoritative local headers, then let workers enter normal recovery.
  absl::Status Prepare(const std::vector<std::string>& paths,
                       const ArchiveOptions& options);

 private:
  bycorf::Task<absl::Status> Flush(storage::RecordBlockFlush flush) const;
  ArchiveClient client_;
  std::optional<DeviceLayout> layout_;
  std::optional<GenerationId> generation_;
};
}  // namespace lavik::object_store
