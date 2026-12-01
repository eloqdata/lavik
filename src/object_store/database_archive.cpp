/*
 * Copyright (C) 2026 EloqData Inc.
 * SPDX-License-Identifier: Apache-2.0
 */
#include "../storage/engine/archive_state.h"
#include "absl/strings/str_cat.h"
#include "raw_archive.h"

namespace lavik::object_store {
using namespace storage;
void DatabaseArchive::Attach(StorageEngineOptions& options) {
  auto flush = [this](RecordBlockFlush part) { return Flush(part); };
  options.record_block_flush_ = flush;
  options.transaction_block_flush_ = flush;
  options.dependency_block_flush_ = flush;
  options.archive_ = this;
}

bycorf::Task<absl::Status> DatabaseArchive::MarkBlock(std::uint64_t id) const {
  auto put = co_await client_.Put(MarkerKey(id), "");
  co_return put.status();
}
std::string DatabaseArchive::MarkerKey(std::uint64_t id) const {
  return absl::StrCat(generation_->BlockPrefix(), "wal/", run_id_, "/",
                      DeviceIdForBlock(id), "/", LocalBlockId(id));
}
bycorf::Task<absl::Status> DatabaseArchive::UnmarkBlock(
    std::uint64_t id) const {
  auto status = co_await client_.Delete(MarkerKey(id));
  co_return absl::IsNotFound(status) ? absl::OkStatus() : status;
}
bycorf::Task<absl::Status> DatabaseArchive::RetireRemoteBlock(
    std::uint64_t block_id) const {
  auto status =
      co_await RetireBlock(client_, generation_->FragmentPrefix(block_id));
  if (!status.ok()) co_return status;
  co_return co_await UnmarkBlock(block_id);
}
bycorf::Task<absl::Status> DatabaseArchive::WriteDevicePage(
    std::uint64_t device_id, std::uint64_t offset,
    std::span<const std::byte> page) const {
  auto put = co_await client_.Put(
      PageKey(*generation_, device_id, offset),
      {reinterpret_cast<const char*>(page.data()), page.size()});
  co_return put.status();
}
bycorf::Task<absl::Status> DatabaseArchive::Flush(RecordBlockFlush part) const {
  auto key = absl::StrCat(generation_->FragmentPrefix(part.source_block_id_),
                          part.offset_);
  std::string body(reinterpret_cast<const char*>(part.header_.data()),
                   part.header_.size());
  body.append(reinterpret_cast<const char*>(part.data_.data()),
              part.data_.size());
  auto put = co_await client_.Put(key, body);
  if (absl::IsDeadlineExceeded(put.status()))
    put = co_await client_.Put(key, body);
  co_return put.status();
}
absl::Status DatabaseArchive::Prepare(StorageEngine& storage, unsigned workers,
                                      const std::vector<std::string>& paths,
                                      const ArchiveOptions& options,
                                      bool reset_devices) {
  OfflineNetwork net;
  auto status = net.Start();
  if (!status.ok()) return status;
  GenerationCatalog<ArchiveClient> catalog(client_);
  std::string etag;
  auto current = net.Run(catalog.Current(&etag));
  const bool fresh = absl::IsNotFound(current.status());
  if (!fresh && !current.ok()) return current.status();
  if (fresh) {
    // Provisioning may format blank targets. Check all paths before the
    // native prepare can create files or change an existing device label.
    status = CheckRawDevices(paths);
    if (!status.ok()) return status;
    status = storage.Prepare(workers);
    if (!status.ok()) return status;
  } else if (reset_devices) {
    return absl::FailedPreconditionError(
        "replacing a local storage set requires a fresh object namespace");
  }
  auto disks = ReadRawSet(paths);
  if (!disks.ok()) return disks.status();
  auto local = MakeLayout(*disks, options.weights);
  if (!local.ok()) return local.status();
  const auto& anchor = ArchiveAnchor(*disks);
  auto state = ReadArchiveState(anchor.path, anchor.label);
  if (!state.ok()) return state.status();
  const bool detached = state->stamp.phase == ArchivePhase::kDetached;
  bool clean = false;
  if (!fresh) {
    auto key = absl::StrCat(current->BlockPrefix(), "meta/storage-set");
    auto binding = net.Run(client_.Get(key));
    if (!binding.ok()) return binding.status();
    if (*binding != SetIdentity(*disks))
      return absl::FailedPreconditionError(
          "different local storage set; use offline object restore");
    auto published = net.Run(catalog.LoadDeviceLayout(*current));
    if (!published.ok()) return published.status();
    if (!CompatibleLayout(*local, *published, !options.weights.empty()))
      return absl::FailedPreconditionError(
          "published layout differs; convert to a new generation");
    local = std::move(published);
    const auto& uuid = state->stamp.generation;
    const bool matches =
        std::string_view(uuid.data(), uuid.size()) == current->str();
    if (state->stamp.phase == ArchivePhase::kRestoring && !matches)
      return absl::FailedPreconditionError(
          "incomplete object restore; rerun --object-restore");
    clean = matches && state->stamp.phase == ArchivePhase::kClean;
    if (!detached) {
      // Consume the certificate before native recovery or any local writes.
      status = WriteArchiveState(anchor.path, anchor.label, *state,
                                 ArchivePhase::kDirty, current->str());
      if (!status.ok()) return status;
    }
    status = storage.Prepare(workers);
    if (!status.ok()) return status;
  }
  if (fresh || detached) {
    // Keep the detached stamp until publication succeeds: unmarked writes
    // and retired slots cannot be reconciled from the old generation's WAL.
    current = PublishLocalGeneration(net, client_, *local, *disks, etag);
    if (!current.ok()) return current.status();
    if (detached && !fresh) {
      status = net.Run(catalog.Collect());
      if (!status.ok()) return status;
    }
    status = WriteArchiveState(anchor.path, anchor.label, *state,
                               ArchivePhase::kDirty, current->str());
    if (!status.ok()) return status;
  } else if (!clean) {
    spdlog::info("reconciling local blocks with the object archive");
    status = Reconcile(net, client_, *current, *local, *disks);
    if (!status.ok()) return status;
  } else {
    spdlog::info("verified clean object archive shutdown");
  }
  auto run = GenerationId::Random();
  if (!run.ok()) return run.status();
  run_id_ = run->str();
  generation_.emplace(*std::move(current));
  return absl::OkStatus();
}
absl::Status DatabaseArchive::FinishCleanShutdown(
    const std::vector<std::string>& paths) const {
  auto disks = ReadRawSet(paths);
  if (!disks.ok()) return disks.status();
  OfflineNetwork net;
  auto status = net.Start();
  if (!status.ok()) return status;
  GenerationCatalog<ArchiveClient> catalog(client_);
  auto current = net.Run(catalog.Current());
  if (!current.ok()) return current.status();
  if (*current != *generation_)
    return absl::FailedPreconditionError(
        "published generation changed during server run");
  // Native shutdown can update checkpoint fields in the epoch pages after
  // the last data flush. Publish the final metadata before certifying the set.
  status = PublishRawMetadata(net, client_, *current, *disks, false);
  if (!status.ok()) return status;
  // Workers are stopped and all local writes and uploads have drained.
  status = net.Run(client_.Drain(absl::StrCat(current->BlockPrefix(), "wal/")));
  if (!status.ok()) return status;
  const auto& anchor = ArchiveAnchor(*disks);
  auto state = ReadArchiveState(anchor.path, anchor.label);
  if (!state.ok()) return state.status();
  const auto& uuid = state->stamp.generation;
  if (state->stamp.phase != ArchivePhase::kDirty ||
      std::string_view(uuid.data(), uuid.size()) != current->str())
    return absl::FailedPreconditionError(
        "archive shutdown marker disagrees with running generation");
  return WriteArchiveState(anchor.path, anchor.label, *state,
                           ArchivePhase::kClean, current->str());
}
}  // namespace lavik::object_store
