/*
 * Copyright (C) 2026 EloqData Inc.
 * SPDX-License-Identifier: Apache-2.0
 */
#pragma once

#include <array>
#include <memory>
#include <string>
#include <vector>

#include "lavik/object_store/archive_client.h"
#include "lavik/object_store/generation.h"
#include "lavik/storage/engine.h"
#include "lavik/storage/format.h"

namespace lavik::object_store {
// Restores CURRENT onto exclusively owned data files or block devices with one
// of the two restore flags enabled. Local restore preserves
// physical slots and only reads the archive. Conversion publishes the rebuilt
// layout in a new generation and collects obsolete generations.
absl::Status RestoreDatabase(const ArchiveOptions&,
                             const std::vector<std::string>& paths,
                             unsigned workers);

// One writer storage set per bucket/container. Prepare on the provisioning
// thread before worker startup. The server owns this object through shutdown.
class DatabaseArchive {
 public:
  explicit DatabaseArchive(ArchiveClient client);
  ~DatabaseArchive();
  void Attach(storage::StorageEngineOptions& options);
  // Publishes a durable epoch or system-root page at its original A/B offset.
  // Only the device owner may call this. It serializes writes to the same
  // slot and keeps the encoded page alive until publication completes.
  bycorf::Task<absl::Status> WriteDevicePage(
      std::uint64_t device_id, std::uint64_t offset,
      std::span<const std::byte> page) const;
  // The device allocator serializes reservations. The returned inclusive
  // range is usable only after the high end has been conditionally stored.
  bycorf::Task<absl::StatusOr<std::pair<std::uint64_t, std::uint64_t>>>
  ReserveEpochs(std::uint64_t device, std::uint64_t minimum) const;
  // Persist retirement of exactly this allocation before allowing slot reuse.
  bycorf::Task<absl::Status> RetireRemoteBlock(std::uint64_t block_id,
                                               std::uint64_t epoch) const;
  // Best-effort reclamation can overlap later incarnations of the same slot.
  bycorf::Task<absl::Status> CollectFragments(std::uint64_t block_id,
                                              std::uint64_t epoch) const;
  // Bootstrap an existing local set or repair the published generation using
  // authoritative local headers, then let workers enter normal recovery.
  absl::Status Prepare(storage::StorageEngine& storage, unsigned workers,
                       const std::vector<std::string>& paths,
                       const ArchiveOptions& options, bool reset_devices);

  // Called after all workers stop following a successful storage drain.
  absl::Status FinishCleanShutdown(const std::vector<std::string>& paths) const;

 private:
  bycorf::Task<absl::Status> Flush(storage::RecordBlockFlush flush) const;

  ArchiveClient client_;
  // Lazy per-device pages. Only the owning allocator worker touches a map.
  struct Tombstones;
  std::vector<std::unique_ptr<Tombstones>> tombstones_;
  // Epoch and system-root A/B slots occupy consecutive pages before the scan
  // bitmap. Prepare fixes the vector size before workers start. Each device
  // owner accesses only its own array, indexed by physical page slot.
  static constexpr std::size_t kPageSlots =
      (storage::kScanBitmapMetadataOffset - storage::kEpochMetadataOffset) /
      storage::kDirectIoAlignment;
  mutable std::vector<std::array<std::string, kPageSlots>> device_page_etags_;
  bycorf::Task<absl::Status> DeleteObject(std::string key) const;
  std::optional<GenerationId> generation_;
};
}  // namespace lavik::object_store
