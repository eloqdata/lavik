/*
 * Copyright (C) 2026 EloqData Inc.
 * SPDX-License-Identifier: Apache-2.0
 */
#include "raw_archive.h"

#include "../storage/engine/impl.h"
#include "absl/strings/numbers.h"
#include "absl/strings/str_split.h"
#include "generation_impl.h"

namespace lavik::object_store {
using namespace storage;

absl::StatusOr<RawSet> ReadRawSet(const std::vector<std::string>& paths) {
  RawSet disks;
  std::set<std::uint64_t> ids;
  for (const auto& path : paths) {
    auto geometry = ProbeBlockDevice(path);
    if (!geometry.ok()) return geometry.status();
    Page page;
    auto status = ReadExactlyAt(path, page, kDeviceLabelOffset);
    if (!status.ok()) return status;
    DeviceLabel label;
    if (!DecodeDeviceLabel(page, &label) ||
        label.device_count_ != paths.size() ||
        label.capacity_blocks_ > geometry->size_bytes_ / kStorageBlockBytes ||
        (!disks.empty() &&
         disks.front().label.storage_set_id_ != label.storage_set_id_) ||
        !ids.insert(label.device_id_).second)
      return absl::FailedPreconditionError(
          "incomplete or mismatched local storage set");
    disks.push_back({path, label});
  }
  if (disks.empty()) return absl::InvalidArgumentError("empty storage set");
  return disks;
}
absl::StatusOr<DeviceLayout> MakeLayout(const RawSet& disks,
                                        std::string_view weights) {
  std::map<std::uint64_t, std::uint32_t> specified;
  if (!weights.empty()) {
    for (std::string_view pair : absl::StrSplit(weights, ',')) {
      auto sep = pair.find('=');
      std::uint64_t id;
      std::uint32_t weight;
      if (sep == pair.npos || !absl::SimpleAtoi(pair.substr(0, sep), &id) ||
          !absl::SimpleAtoi(pair.substr(sep + 1), &weight) || !weight ||
          !specified.emplace(id, weight).second)
        return absl::InvalidArgumentError("expected device-id=weight entries");
    }
  }
  std::vector<LayoutDevice> devices;
  for (const auto& disk : disks) {
    auto weight = specified.extract(disk.label.device_id_);
    devices.push_back({disk.label.device_id_, disk.label.capacity_blocks_,
                       weight.empty() ? 1u : weight.mapped()});
  }
  if (!specified.empty())
    return absl::InvalidArgumentError("weight supplied for unknown disk");
  return DeviceLayout::Create(std::move(devices));
}
std::string SetIdentity(const RawSet& disks) {
  return absl::StrCat(disks.front().label.storage_set_id_);
}
std::string PageKey(const GenerationId& gen, std::uint64_t device,
                    std::uint64_t offset) {
  return absl::StrCat(gen.BlockPrefix(), "meta/", device, "/", offset);
}
std::string FragmentPrefix(const GenerationId& gen, std::uint64_t id) {
  return absl::StrCat(gen.BlockPrefix(), id, "_");
}

bycorf::Task<absl::Status> RetireBlock(const ArchiveClient& client,
                                       std::string prefix) {
  auto status = co_await client.Delete(absl::StrCat(prefix, kBlockHeaderBytes));
  if (!status.ok() && !absl::IsNotFound(status)) co_return status;
  co_return co_await client.Drain(std::move(prefix));
}

absl::StatusOr<std::map<std::uint64_t, bool>> RemoteBlocks(
    OfflineNetwork& net, const ArchiveClient& client, const GenerationId& gen,
    const DeviceLayout& layout) {
  const auto prefix = gen.BlockPrefix();
  generation_internal::ListCursor cursor;
  std::map<std::uint64_t, bool> ids;
  do {
    auto keys = net.Run(cursor.Next(client, prefix, 1000));
    if (!keys.ok()) return keys.status();
    for (const auto& key : *keys) {
      const auto name = std::string_view(key).substr(prefix.size());
      if (name.starts_with("meta/")) continue;
      std::uint64_t id;
      auto split = name.find('_');
      if (split == name.npos || !absl::SimpleAtoi(name.substr(0, split), &id) ||
          !layout.ToLocal(id) || absl::StrCat(id) != name.substr(0, split))
        return absl::DataLossError("invalid generation block ID");
      const auto suffix = name.substr(split + 1);
      std::uint32_t offset;
      if (!absl::SimpleAtoi(suffix, &offset) ||
          absl::StrCat(offset) != suffix || offset < kBlockHeaderBytes ||
          offset >= kStorageBlockBytes || offset % kDirectIoAlignment)
        return absl::DataLossError("invalid flush object offset");
      if (offset == kBlockHeaderBytes)
        ids[id] = true;
      else
        ids.try_emplace(id, false);
    }
  } while (!cursor.done);
  return ids;
}

namespace {
absl::Status SyncBlock(OfflineNetwork& net, const ArchiveClient& client,
                       const GenerationId& gen, std::uint64_t id,
                       const RecordBlockImage& local, bool existed) {
  const auto bytes = local.encoded_header();
  BlockHeader header;
  DecodeBlockHeader(bytes, &header);
  std::uint32_t offset = kBlockHeaderBytes;
  if (existed) {
    RecordBlockObjects<ArchiveClient> reader(client, gen, id);
    auto remote = net.Run(reader.Download());
    if (!remote.ok()) return remote.status();
    BlockHeader previous;
    DecodeBlockHeader(remote->encoded_header(), &previous);
    if (previous.allocation_epoch_ != header.allocation_epoch_ ||
        previous.kind_ != header.kind_ ||
        previous.header_sequence_ > header.header_sequence_ ||
        !local.data().starts_with(remote->data()))
      return absl::DataLossError(
          "published block disagrees with local allocation");
    if (std::ranges::equal(bytes, remote->encoded_header()))
      return absl::OkStatus();
    if (previous.header_sequence_ + 1 != header.header_sequence_ ||
        previous.committed_bytes_ >= header.committed_bytes_)
      return absl::DataLossError("local block is not exactly one flush ahead");
    offset = previous.committed_bytes_;
  }
  std::string body(reinterpret_cast<const char*>(bytes.data()), bytes.size());
  body.append(local.data().substr(offset - kBlockHeaderBytes));
  return net
      .Run(client.Put(absl::StrCat(FragmentPrefix(gen, id), offset), body))
      .status();
}
absl::Status MirrorPagePair(OfflineNetwork& net, const ArchiveClient& client,
                            const GenerationId& gen, const RawDisk& disk,
                            std::uint64_t base, std::size_t index, bool fresh) {
  for (unsigned slot = 0; slot < 2; ++slot) {
    const auto offset = MetadataPageSlotOffset(base, index, slot);
    Page page;
    auto status = ReadExactlyAt(disk.path, page, offset);
    if (!status.ok()) return status;
    std::string_view contents(reinterpret_cast<const char*>(page.data()),
                              page.size());
    auto key = PageKey(gen, disk.label.device_id_, offset);
    if (!fresh) {
      auto prev = net.Run(client.Get(key));
      if (!prev.ok()) return prev.status();
      if (*prev == contents) continue;
    }
    auto put = net.Run(client.Put(key, contents));
    if (!put.ok()) return put.status();
  }
  return absl::OkStatus();
}
}  // namespace

absl::Status Reconcile(OfflineNetwork& net, const ArchiveClient& client,
                       const GenerationId& gen, const DeviceLayout& layout,
                       const RawSet& disks, bool fresh) {
  std::set<std::uint64_t> stale;
  if (!fresh) {
    auto listed = RemoteBlocks(net, client, gen, layout);
    if (!listed.ok()) return listed.status();
    for (const auto& [id, has_first] : *listed) {
      if (has_first) {
        stale.insert(id);
      } else {
        // Interrupted retirement. Clear the tail before a local baseline can
        // make this ID visible again with a new first fragment.
        auto status = net.Run(client.Drain(FragmentPrefix(gen, id)));
        if (!status.ok()) return status;
      }
    }
  }
  for (const auto& disk : disks) {
    const auto capacity = disk.label.capacity_blocks_;
    for (std::size_t index = 0; index < ScanBitmapPageCount(capacity);
         ++index) {
      const auto start = index * kMetadataPagePayloadBytes;
      const auto bytes = std::min(kMetadataPagePayloadBytes,
                                  ScanBitmapBytes(capacity) - start);
      auto bitmap =
          ReadMetadataPagePair(disk.path, kScanBitmapMetadataOffset,
                               MetadataPageKind::kScanBitmap, index, bytes);
      if (!bitmap.ok()) return bitmap.status();
      for (std::uint64_t slot =
               std::max<std::uint64_t>(start * 8, DataBlockBegin(capacity));
           slot < std::min(capacity, (start + bytes) * 8); ++slot) {
        if ((bitmap->payload_[slot / 8 - start] &
             std::byte(1u << (slot % 8))) == std::byte{})
          continue;
        std::array<std::byte, kBlockHeaderBytes> headers;
        auto status = ReadExactlyAt(disk.path, headers, LocalBlockOffset(slot));
        if (!status.ok()) return status;
        BlockHeader h;
        std::uint8_t copy;
        auto id = layout.ToRemote(MakeBlockId(disk.label.device_id_, slot));
        if (!id)
          return absl::DataLossError(
              "allocated block is outside its generation layout");
        if (!DecodeBlockHeaderPages(headers, &h, &copy)) {
          if (stale.contains(*id))
            return absl::DataLossError(
                "local scan bit is set but a published block lost its local "
                "header");
          // Activated slots may crash before a first committed header.
          continue;
        }
        if (!IsRecordFlushKind(h.kind_) && h.kind_ != BlockKind::kPayloadExtent)
          continue;
        std::string data(h.committed_bytes_ - kBlockHeaderBytes, '\0');
        status =
            ReadExactlyAt(disk.path, std::as_writable_bytes(std::span(data)),
                          LocalBlockOffset(slot) + kBlockHeaderBytes);
        if (!status.ok()) return status;
        auto local = RecordBlockImage::FromBytes(
            std::span<const std::byte>(headers)
                .subspan(copy * kBlockHeaderSlotBytes)
                .first<kBlockHeaderSlotBytes>(),
            std::move(data));
        if (!local.ok()) return local.status();
        status =
            SyncBlock(net, client, gen, *id, *local, stale.erase(*id) != 0);
        if (!status.ok()) return status;
      }
    }
  }
  // A new root may reference any disk. All block repairs precede publishing
  // its epoch and system-root pages.
  for (const auto& disk : disks) {
    for (std::size_t p = 0; p < kEpochMetadataPageCount; ++p) {
      auto s = MirrorPagePair(net, client, gen, disk, kEpochMetadataOffset, p,
                              fresh);
      if (!s.ok()) return s;
    }
    auto s = MirrorPagePair(net, client, gen, disk, kSystemStateMetadataOffset,
                            0, fresh);
    if (!s.ok()) return s;
  }
  for (auto id : stale) {
    auto status = net.Run(RetireBlock(client, FragmentPrefix(gen, id)));
    if (!status.ok()) return status;
  }
  return absl::OkStatus();
}
}  // namespace lavik::object_store
