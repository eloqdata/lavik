/*
 * Copyright (C) 2026 EloqData Inc.
 * SPDX-License-Identifier: Apache-2.0
 */
#include <queue>

#include "../storage/engine/archive_state.h"
#include "absl/strings/str_cat.h"
#include "lavik/fault_injection.h"
#include "raw_archive.h"

namespace lavik::object_store {
namespace {
using namespace storage;
using Catalog = GenerationCatalog<ArchiveClient>;

struct RemotePage {
  std::uint64_t generation;
  std::vector<std::byte> payload;
};
// Keep both valid root copies: a torn multi-device root commit is resolved
// using the highest root common to every source disk.
absl::StatusOr<std::vector<RemotePage>> Pages(
    OfflineNetwork& net, const ArchiveClient& client, const GenerationId& gen,
    std::uint64_t device, std::uint64_t base, MetadataPageKind kind,
    std::uint32_t index, std::size_t length) {
  std::vector<RemotePage> pages;
  bool nonzero = false;
  for (unsigned slot = 0; slot < 2; ++slot) {
    auto object = net.Run(client.Get(
        PageKey(gen, device, MetadataPageSlotOffset(base, index, slot))));
    if (!object.ok()) return object.status();
    if (object->size() != kDirectIoAlignment)
      return absl::DataLossError("truncated fixed metadata page");
    auto page = std::as_bytes(std::span(*object)).first<kDirectIoAlignment>();
    if (IsZero(page)) continue;
    nonzero = true;
    RemotePage candidate{0, std::vector<std::byte>(length)};
    if (DecodeMetadataPage(page, kind, index, &candidate.generation,
                           candidate.payload))
      pages.push_back(std::move(candidate));
  }
  if (nonzero && pages.empty())
    return absl::DataLossError("no valid metadata copy");
  std::ranges::sort(pages, {}, &RemotePage::generation);
  return pages;
}

struct SourceMetadata {
  std::array<std::uint64_t, kEpochValueCount> epochs{};
  std::optional<SystemStateRoot> root;
};
absl::StatusOr<SourceMetadata> ReadSourceMetadata(OfflineNetwork& net,
                                                  const ArchiveClient& client,
                                                  const GenerationId& gen,
                                                  const DeviceLayout& layout) {
  SourceMetadata result;
  std::vector<SystemStateRoot> common;
  bool first = true, any_root = false;
  for (const auto& disk : layout.devices()) {
    for (std::size_t p = 0; p < kEpochMetadataPageCount; ++p) {
      auto offset = p * kMetadataPagePayloadBytes;
      auto length =
          std::min(kMetadataPagePayloadBytes, kEpochMetadataBytes - offset);
      auto pages = Pages(net, client, gen, disk.device_id, kEpochMetadataOffset,
                         MetadataPageKind::kEpochs, p, length);
      if (!pages.ok()) return pages.status();
      if (pages->empty()) continue;
      for (std::size_t i = 0; i < length / 8; ++i) {
        std::uint64_t value;
        std::memcpy(&value, pages->back().payload.data() + 8 * i, 8);
        const auto n = offset / 8 + i;
        if (n < kCheckpointGenerationIndex)
          result.epochs[n] = std::max(result.epochs[n], value);
      }
    }
    auto pages =
        Pages(net, client, gen, disk.device_id, kSystemStateMetadataOffset,
              MetadataPageKind::kSystemState, 0, sizeof(SystemStateRoot));
    if (!pages.ok()) return pages.status();
    std::vector<SystemStateRoot> roots;
    for (auto& page : *pages) {
      SystemStateRoot root;
      if (DecodeSystemStateRoot(page.payload, &root) &&
          root.generation_ == page.generation)
        roots.push_back(root);
    }
    if (!pages->empty() && roots.empty())
      return absl::DataLossError("invalid system-state roots");
    any_root |= !roots.empty();
    if (first) {
      common = roots;
      first = false;
    } else
      std::erase_if(common, [&](const auto& root) {
        return std::ranges::find(roots, root) == roots.end();
      });
  }
  if (!common.empty())
    result.root =
        *std::ranges::max_element(common, {}, &SystemStateRoot::generation_);
  else if (any_root)
    return absl::DataLossError(
        "no common system-state root across source devices");
  return result;
}

struct Placement {
  std::uint64_t target_block;
  BlockKind kind;
  std::uint64_t epoch;
  std::uint32_t payload_size, checksum;
};
using Plan = std::map<std::uint64_t, Placement>;

absl::StatusOr<Plan> PlanRestore(OfflineNetwork& net,
                                 const ArchiveClient& client,
                                 const GenerationId& gen,
                                 const DeviceLayout& source,
                                 const DeviceLayout& target) {
  auto ids = RemoteBlocks(net, client, gen, source);
  if (!ids.ok()) return ids.status();
  // Merge the disks' sorted streams of real slots. A gap in the remote
  // numbering can span billions of IDs when weights and capacities differ.
  struct NextSlot {
    std::uint64_t id;
    std::size_t disk;
    std::uint32_t ordinal;
    bool operator>(const NextSlot& other) const { return id > other.id; }
  };
  std::priority_queue<NextSlot, std::vector<NextSlot>, std::greater<>>
      available;
  auto enqueue = [&](std::size_t disk, std::uint32_t ordinal) {
    if (auto next = target.NthRemoteId(disk, ordinal))
      available.push({*next, disk, ordinal});
  };
  for (std::size_t disk = 0; disk < target.device_count(); ++disk)
    enqueue(disk, 0);
  Plan plan;
  for (const auto& [id, has_first] : *ids) {
    if (!has_first)
      continue;  // Only a tail from interrupted retirement remains.
    auto head = net.Run(
        client.Get(absl::StrCat(gen.FragmentPrefix(id), kBlockHeaderBytes)));
    if (!head.ok()) return head.status();
    BlockHeader first;
    if (head->size() < kBlockHeaderSlotBytes ||
        !DecodeBlockHeader(
            std::as_bytes(std::span(*head)).first<kBlockHeaderSlotBytes>(),
            &first))
      return absl::DataLossError("invalid first fragment in restore plan");
    if (available.empty())
      return absl::ResourceExhaustedError("insufficient target data slots");
    const auto next = available.top();
    available.pop();
    auto dest = target.ToLocal(next.id);
    if (!dest)
      return absl::InternalError("restore candidate has no physical slot");
    enqueue(next.disk, next.ordinal + 1);
    plan.emplace(id, Placement{*dest, first.kind_, first.allocation_epoch_,
                               first.extent_payload_bytes_,
                               first.extent_payload_checksum_});
  }
  return plan;
}

absl::Status Translate(ExtentRef& ref, const Plan& plan,
                       std::optional<std::uint64_t> record_block = {}) {
  auto pos = plan.find(ref.block_id_);
  if (pos == plan.end() || pos->second.kind != BlockKind::kPayloadExtent ||
      pos->second.epoch != ref.allocation_epoch_) {
    if (!record_block)
      return absl::DataLossError("referenced system extent is missing");
    // A superseded record can outlive its extent. Keep this reference
    // unresolvable through native winner selection: its own record block
    // cannot be an extent, even when the old slot number now names live data.
    ref.block_id_ = *record_block;
    return absl::OkStatus();
  }
  if (pos->second.payload_size != ref.payload_bytes_ ||
      pos->second.checksum != ref.payload_checksum_)
    return absl::DataLossError(
        "extent checksum or size disagrees with reference");
  ref.block_id_ = pos->second.target_block;
  return absl::OkStatus();
}

absl::Status RewriteRecords(const BlockHeader& h, std::string& bytes,
                            const Plan& plan, std::uint64_t target_block) {
  auto data = std::as_writable_bytes(std::span(bytes));
  unsigned count = 0;
  for (std::uint32_t at = 0; at < data.size();) {
    if (data.size() - at < sizeof(std::uint64_t))
      return absl::DataLossError("truncated record magic");
    auto next = NextRecordOffset(data.data(), at, data.size());
    if (!next) return absl::DataLossError("invalid record padding");
    if (*next != at) {
      at = *next;
      continue;
    }
    RecordHeader record;
    std::string_view key;
    auto tail = data.subspan(at);
    if (!DecodeRecordHeader(tail, &record, &key) ||
        record.allocation_epoch_ != h.allocation_epoch_ ||
        record.total_disk_bytes_ > tail.size() || !record.total_disk_bytes_ ||
        record.header_bytes_ > tail.size() ||
        record.payload_bytes_ > tail.size() - record.header_bytes_)
      return absl::DataLossError("invalid record in source block");
    auto payload = tail.subspan(record.header_bytes_, record.payload_bytes_);
    if (!ValidateRecordPayload(record, payload))
      return absl::DataLossError("source record checksum mismatch");
    if (record.external_) {
      auto refs =
          DecodeManifest(payload, record.logical_size_,
                         record.kind_ != RecordKind::kValue ||
                             (record.value_type_ == ValueType::kString &&
                              !record.grouped_ && !record.auxiliary_group_));
      if (!refs.ok()) return refs.status();
      auto relocated = **refs;
      for (auto& ref : relocated) {
        auto status = Translate(ref, plan, target_block);
        if (!status.ok()) return status;
      }
      auto encoded = EncodeManifest(relocated);
      if (encoded.size() != payload.size())
        return absl::DataLossError("relocated manifest changed size");
      std::memcpy(payload.data(), encoded.data(), encoded.size());
      RefreshRecordChecksums(record, tail.first(record.header_bytes_), payload);
    }
    at += record.total_disk_bytes_;
    ++count;
  }
  if (count != h.record_count_)
    return absl::DataLossError("record count mismatch");
  return absl::OkStatus();
}

absl::StatusOr<RecordBlockImage> RewriteImage(
    const RecordBlockImage& image, const Plan& plan, std::uint64_t target_block,
    bool system_manifest, std::optional<SystemStateRoot>& target_root) {
  BlockHeader header;
  DecodeBlockHeader(image.encoded_header(), &header);
  std::string bytes(image.data());
  if (system_manifest) {
    auto encoded = StorageEngine::RelocateSystemManifest(
        bytes, [&](ExtentRef& ref) { return Translate(ref, plan); });
    if (!encoded.ok()) return encoded.status();
    if (encoded->size() != bytes.size())
      return absl::DataLossError("system manifest changed size");
    bytes = *std::move(encoded);
    header.extent_payload_checksum_ = Crc32c(std::as_bytes(std::span(bytes)));
    target_root->manifest_.payload_checksum_ = header.extent_payload_checksum_;
  } else if (IsRecordFlushKind(header.kind_)) {
    auto status = RewriteRecords(header, bytes, plan, target_block);
    if (!status.ok()) return status;
  }
  std::array<std::byte, kBlockHeaderSlotBytes> encoded;
  EncodeBlockHeader(header, encoded);
  return RecordBlockImage::FromBytes(encoded, std::move(bytes));
}

// The whole target set is marked restoring and inaccessible to native
// recovery. Stage data and headers without activating any slot yet.
absl::Status StageBlock(const RecordBlockImage& image, const RawDisk& disk,
                        std::uint64_t block) {
  BlockHeader header;
  if (!DecodeBlockHeader(image.encoded_header(), &header) ||
      !RecordLocation::CanEncodeBlockIdentity(block, header.allocation_epoch_))
    return absl::OutOfRangeError(
        "target block identity exceeds recovery index range");
  const auto base = LocalBlockOffset(LocalBlockId(block));
  std::array<std::byte, kBlockHeaderBytes> headers{};
  std::ranges::copy(image.encoded_header(),
                    headers.begin() + HeaderSlot(header.header_sequence_) *
                                          kBlockHeaderSlotBytes);
  auto status =
      WriteExactlyAt(disk.path, std::as_bytes(std::span(image.data())),
                     base + kBlockHeaderBytes, false);
  if (!status.ok()) return status;
  return WriteExactlyAt(disk.path, headers, base, true);
}

absl::Status WriteFixed(const RawSet& disks, const SourceMetadata& metadata,
                        const std::optional<SystemStateRoot>& root,
                        const Plan& plan) {
  std::map<std::uint64_t, std::vector<std::byte>> bitmaps;
  for (const auto& disk : disks)
    bitmaps[disk.label.device_id_].resize(
        ScanBitmapBytes(disk.label.capacity_blocks_));
  for (const auto& [source, placement] : plan) {
    const auto slot = LocalBlockId(placement.target_block);
    bitmaps.at(DeviceIdForBlock(placement.target_block))[slot / 8] |=
        std::byte(1u << (slot % 8));
  }
  Page page{}, zero{};
  for (const auto& disk : disks) {
    const auto bitmap = std::span(bitmaps.at(disk.label.device_id_));
    for (std::size_t i = 0;
         i < ScanBitmapPageCount(disk.label.capacity_blocks_); ++i) {
      const auto tail = bitmap.subspan(i * kMetadataPagePayloadBytes);
      EncodeMetadataPage(
          MetadataPageKind::kScanBitmap, i, 1,
          tail.first(std::min(tail.size(), kMetadataPagePayloadBytes)), page);
      auto status = WriteExactlyAt(
          disk.path, page,
          MetadataPageSlotOffset(kScanBitmapMetadataOffset, i, 0), true);
      if (!status.ok()) return status;
      status = WriteExactlyAt(
          disk.path, zero,
          MetadataPageSlotOffset(kScanBitmapMetadataOffset, i, 1), true);
      if (!status.ok()) return status;
    }
    for (std::size_t i = 0; i < kEpochMetadataPageCount; ++i) {
      auto offset = i * kMetadataPagePayloadBytes;
      auto length =
          std::min(kMetadataPagePayloadBytes, kEpochMetadataBytes - offset);
      EncodeMetadataPage(
          MetadataPageKind::kEpochs, i, 1,
          std::as_bytes(std::span(metadata.epochs)).subspan(offset, length),
          page);
      auto status = WriteExactlyAt(
          disk.path, page, MetadataPageSlotOffset(kEpochMetadataOffset, i, 0),
          true);
      if (!status.ok()) return status;
      status = WriteExactlyAt(
          disk.path, zero, MetadataPageSlotOffset(kEpochMetadataOffset, i, 1),
          true);
      if (!status.ok()) return status;
    }
    page.fill(std::byte{});
    if (root) {
      std::array<std::byte, sizeof(SystemStateRoot)> bytes;
      EncodeSystemStateRoot(*root, bytes);
      EncodeMetadataPage(MetadataPageKind::kSystemState, 0, root->generation_,
                         bytes, page);
    }
    // The next native commit must retain the previous common root even
    // if it stops after updating only the first target device.
    const unsigned slot = root ? (root->generation_ - 1) & 1 : 0;
    auto status = WriteExactlyAt(
        disk.path, page,
        MetadataPageSlotOffset(kSystemStateMetadataOffset, 0, slot), true);
    if (!status.ok()) return status;
    status = WriteExactlyAt(
        disk.path, zero,
        MetadataPageSlotOffset(kSystemStateMetadataOffset, 0, 1 - slot), true);
    if (!status.ok()) return status;
  }
  return absl::OkStatus();
}

absl::Status Pristine(const RawDisk& disk) {
  auto size = ScanBitmapBytes(disk.label.capacity_blocks_);
  for (std::size_t p = 0; p < ScanBitmapPageCount(disk.label.capacity_blocks_);
       ++p) {
    auto n = std::min(kMetadataPagePayloadBytes,
                      size - p * kMetadataPagePayloadBytes);
    auto page = ReadMetadataPagePair(disk.path, kScanBitmapMetadataOffset,
                                     MetadataPageKind::kScanBitmap, p, n);
    if (!page.ok()) return page.status();
    if (!IsZero(page->payload_))
      return absl::FailedPreconditionError("target contains allocated data");
  }
  for (unsigned slot = 0; slot < 2; ++slot) {
    Page root;
    auto s = ReadExactlyAt(
        disk.path, root,
        MetadataPageSlotOffset(kSystemStateMetadataOffset, 0, slot));
    if (!s.ok()) return s;
    if (!IsZero(root))
      return absl::FailedPreconditionError(
          "target contains an existing system root");
  }
  return absl::OkStatus();
}
absl::StatusOr<RawSet> PrepareTargets(const std::vector<std::string>& paths,
                                      unsigned workers,
                                      std::string_view source_identity) {
  if (paths.empty())
    return absl::InvalidArgumentError("missing target raw devices");
  bool format = false;
  RawSet labeled;
  for (const auto& path : paths) {
    auto geometry = ProbeBlockDevice(path);
    if (!geometry.ok()) return geometry.status();
    Page page;
    auto status = ReadExactlyAt(path, page, kDeviceLabelOffset);
    if (!status.ok()) return status;
    if (IsZero(page)) {
      format = true;
      continue;
    }
    DeviceLabel label;
    if (!DecodeDeviceLabel(page, &label))
      return absl::FailedPreconditionError(
          "target has an unrecognized device label");
    labeled.push_back({path, label});
  }
  if (format) {
    // A partially formatted destination is resumable. Never extend the source
    // set or reset another initialized disk to make room for a conversion.
    for (const auto& disk : labeled) {
      if (absl::StrCat(disk.label.storage_set_id_) == source_identity)
        return absl::FailedPreconditionError(
            "source device supplied as a restore target");
      auto s = Pristine(disk);
      if (!s.ok()) return s;
    }
    StorageEngineOptions options;
    options.data_files_ = paths;
    StorageEngine storage(std::move(options));
    auto status = storage.Prepare(workers);
    if (!status.ok()) return status;
  }
  return ReadRawSet(paths);
}
}  // namespace

absl::Status RestoreDatabase(const ArchiveOptions& options,
                             const std::vector<std::string>& paths,
                             unsigned workers) {
  auto provider = ArchiveClient::Open(options);
  if (!provider.ok()) return provider.status();
  auto& client = *provider;
  OfflineNetwork net;
  auto status = net.Start();
  if (!status.ok()) return status;
  Catalog catalog(client);
  std::string etag;
  auto source = net.Run(catalog.Current(&etag));
  if (!source.ok()) return source.status();
  auto source_layout = net.Run(catalog.LoadDeviceLayout(*source));
  if (!source_layout.ok()) return source_layout.status();
  auto source_identity = net.Run(
      client.Get(absl::StrCat(source->BlockPrefix(), "meta/storage-set")));
  if (!source_identity.ok()) return source_identity.status();
  auto targets = PrepareTargets(paths, workers, *source_identity);
  if (!targets.ok()) return targets.status();
  const auto identity = SetIdentity(*targets);
  auto layout = MakeLayout(*targets, options.weights);
  if (!layout.ok()) return layout.status();
  const auto& anchor = ArchiveAnchor(*targets);
  auto state = ReadArchiveState(anchor.path, anchor.label);
  if (!state.ok()) return state.status();
  const bool interrupted = state->stamp.phase == ArchivePhase::kRestoring;
  std::string saved_id(state->stamp.generation.begin(),
                       state->stamp.generation.end());
  if (identity == *source_identity) {
    if (!CompatibleLayout(*layout, *source_layout, false))
      return absl::FailedPreconditionError("current device geometry changed");
    if (interrupted) {
      // CURRENT was switched after all target metadata was synced. A crash
      // before the local completion stamp only needs this final transition.
      if (saved_id != source->str())
        return absl::FailedPreconditionError(
            "target restore marker disagrees with CURRENT");
      status = WriteArchiveState(anchor.path, anchor.label, *state,
                                 ArchivePhase::kClean, source->str());
      if (!status.ok()) return status;
    }
    if (options.weights.empty() ||
        CompatibleLayout(*layout, *source_layout, true))
      return net.Run(catalog.Collect());
    // The new generation changes the placement weights for later restores.
    // Keeping physical slots fixed also keeps all durable references valid
    // through a crash on either side of CURRENT publication.
    state = ReadArchiveState(anchor.path, anchor.label);
    if (!state.ok()) return state.status();
    status = WriteArchiveState(anchor.path, anchor.label, *state,
                               ArchivePhase::kDirty, source->str());
    if (!status.ok()) return status;
    status = Reconcile(net, client, *source, *source_layout, *targets, false);
    if (!status.ok()) return status;
    auto next = net.Run(catalog.Begin(*layout));
    if (!next.ok()) return next.status();
    auto bound = net.Run(client.PutIfAbsent(
        absl::StrCat(next->BlockPrefix(), "meta/storage-set"), identity));
    if (!bound.ok()) return bound.status();
    status = Reconcile(net, client, *next, *layout, *targets, true);
    if (!status.ok()) return status;
    status = net.Run(catalog.Publish(*next, etag));
    if (!status.ok()) return status;
    state = ReadArchiveState(anchor.path, anchor.label);
    if (!state.ok()) return state.status();
    status = WriteArchiveState(anchor.path, anchor.label, *state,
                               ArchivePhase::kClean, next->str());
    if (!status.ok()) return status;
    return net.Run(catalog.Collect());
  }
  auto meta = ReadSourceMetadata(net, client, *source, *source_layout);
  if (!meta.ok()) return meta.status();
  if (interrupted && options.weights.empty()) {
    // The old candidate is only a source of the operator's target weights.
    // Source data always comes from the CURRENT read by this invocation.
    auto previous = GenerationId::Parse(saved_id);
    if (!previous.ok()) return previous.status();
    auto saved = net.Run(catalog.LoadDeviceLayout(*previous));
    if (saved.ok()) {
      if (!CompatibleLayout(*layout, *saved, false))
        return absl::FailedPreconditionError(
            "interrupted target geometry differs");
      layout = *std::move(saved);
    } else if (!absl::IsNotFound(saved.status())) {
      return saved.status();
    }
  }
  auto plan = PlanRestore(net, client, *source, *source_layout, *layout);
  if (!plan.ok()) return plan.status();
  std::optional<SystemStateRoot> root = meta->root;
  if (root) {
    status = Translate(root->manifest_, *plan);
    if (!status.ok()) return status;
  }
  for (const auto& disk : *targets) {
    if (disk.label.version_ != kStorageFormatVersion)
      return absl::FailedPreconditionError(
          "restore requires current-format target devices");
    if (!interrupted) {
      status = Pristine(disk);
      if (!status.ok()) return status;
    }
  }
  auto target = net.Run(catalog.Begin(*layout));
  if (!target.ok()) return target.status();
  auto bound = net.Run(client.PutIfAbsent(
      absl::StrCat(target->BlockPrefix(), "meta/storage-set"), identity));
  if (!bound.ok()) return bound.status();
  status = WriteArchiveState(anchor.path, anchor.label, *state,
                             ArchivePhase::kRestoring, target->str());
  if (!status.ok()) return status;
  for (const auto& [old, where] : *plan) {
    RecordBlockObjects<ArchiveClient> reader(client, *source, old);
    auto image = net.Run(reader.Download());
    if (!image.ok()) return image.status();
    auto changed = RewriteImage(
        *image, *plan, where.target_block,
        meta->root && meta->root->manifest_.block_id_ == old, root);
    if (!changed.ok()) return changed.status();
    auto dev = std::ranges::find_if(*targets, [&](const auto& d) {
      return d.label.device_id_ == DeviceIdForBlock(where.target_block);
    });
    if (dev == targets->end())
      return absl::DataLossError("unmapped target device");
    status = StageBlock(*changed, *dev, where.target_block);
    if (!status.ok()) return status;
    std::string body(
        reinterpret_cast<const char*>(changed->encoded_header().data()),
        kBlockHeaderSlotBytes);
    body.append(changed->data());
    auto put = net.Run(
        client.Put(absl::StrCat(target->FragmentPrefix(where.target_block),
                                kBlockHeaderBytes),
                   body));
    if (!put.ok()) return put.status();
    LAVIK_MAYBE_CRASH_AT("object-restore-block-installed");
  }
  status = WriteFixed(*targets, *meta, root, *plan);
  if (!status.ok()) return status;
  status = PublishRawMetadata(net, client, *target, *targets, true);
  if (!status.ok()) return status;
  LAVIK_MAYBE_CRASH_AT("object-restore-before-publish");
  status = net.Run(catalog.Publish(*target, etag));
  if (!status.ok()) return status;
  LAVIK_MAYBE_CRASH_AT("object-restore-after-publish");
  state = ReadArchiveState(anchor.path, anchor.label);
  if (!state.ok()) return state.status();
  status = WriteArchiveState(anchor.path, anchor.label, *state,
                             ArchivePhase::kClean, target->str());
  if (!status.ok()) return status;
  return net.Run(catalog.Collect());
}
}  // namespace lavik::object_store
