/*
 * Copyright (C) 2026 EloqData Inc.
 * SPDX-License-Identifier: Apache-2.0
 */
#include "raw_archive.h"

#include <linux/loop.h>
#include <linux/major.h>
#include <sys/sysmacros.h>

#include "../storage/engine/impl.h"
#include "absl/cleanup/cleanup.h"
#include "absl/strings/numbers.h"
#include "absl/strings/str_split.h"
#include "generation_impl.h"

namespace lavik::object_store {
using namespace storage;

absl::Status CheckArchivePaths(const std::vector<std::string>& paths) {
  if (paths.empty())
    return absl::InvalidArgumentError(
        "archive requires at least one storage path");
  std::set<dev_t> devices;
  using FileId = std::pair<dev_t, ino_t>;
  struct Range {
    std::uint64_t start;
    std::uint64_t end;
  };
  std::map<FileId, std::vector<Range>> file_ranges;
  for (const auto& path : paths) {
    struct stat st{};
    if (::stat(path.c_str(), &st) != 0)
      return absl::ErrnoToStatus(errno, "cannot stat archive target: " + path);

    FileId file{st.st_dev, st.st_ino};
    Range range{0, UINT64_MAX};
    if (S_ISBLK(st.st_mode)) {
      if (!devices.insert(st.st_rdev).second)
        return absl::InvalidArgumentError("duplicate archive target: " + path);
      if (major(st.st_rdev) != LOOP_MAJOR) continue;

      // The loop driver returns the backing inode even if its file was
      // renamed or reached through another link. Compare only exposed bytes
      // so independent slices of the same file remain usable together.
      const int fd = ::open(path.c_str(), O_RDONLY | O_CLOEXEC);
      if (fd < 0)
        return absl::ErrnoToStatus(errno, "cannot open loop device: " + path);
      absl::Cleanup close = [fd] { ::close(fd); };
      loop_info64 info{};
      std::uint64_t size;
      if (::ioctl(fd, LOOP_GET_STATUS64, &info) < 0 ||
          ::ioctl(fd, BLKGETSIZE64, &size) < 0)
        return absl::ErrnoToStatus(errno,
                                   "cannot identify loop range: " + path);
      file = {info.lo_device, info.lo_inode};
      range = {info.lo_offset, info.lo_offset + size};
    } else if (!S_ISREG(st.st_mode)) {
      return absl::InvalidArgumentError(
          "archive target must be a regular file or block device: " + path);
    }
    auto& ranges = file_ranges[file];
    if (std::ranges::any_of(ranges, [&](Range other) {
          return range.start < other.end && other.start < range.end;
        }))
      return absl::InvalidArgumentError("duplicate archive target: " + path);
    ranges.push_back(range);
  }
  return absl::OkStatus();
}
absl::StatusOr<RawSet> ReadRawSet(const std::vector<std::string>& paths) {
  RawSet disks;
  std::set<std::uint64_t> ids;
  for (const auto& path : paths) {
    auto geometry = ProbeStoragePath(path);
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
bool CompatibleLayout(const DeviceLayout& actual, const DeviceLayout& saved,
                      bool compare_weights) {
  return std::ranges::equal(
      actual.devices(), saved.devices(),
      [compare_weights](const LayoutDevice& lhs, const LayoutDevice& rhs) {
        return lhs.device_id == rhs.device_id &&
               lhs.capacity_blocks == rhs.capacity_blocks &&
               (!compare_weights || lhs.weight == rhs.weight);
      });
}
std::string SetIdentity(const RawSet& disks) {
  return absl::StrCat(disks.front().label.storage_set_id_);
}
std::string PageKey(const GenerationId& gen, std::uint64_t device,
                    std::uint64_t offset) {
  return absl::StrCat(gen.BlockPrefix(), "meta/", device, "/", offset);
}
namespace {
absl::StatusOr<std::uint64_t> ParseSlot(std::string_view name,
                                        std::span<const LayoutDevice> devices) {
  auto slash = name.find('/');
  std::uint64_t device;
  std::uint32_t slot;
  if (slash == name.npos || !absl::SimpleAtoi(name.substr(0, slash), &device) ||
      !absl::SimpleAtoi(name.substr(slash + 1), &slot) ||
      absl::StrCat(device, "/", slot) != name)
    return absl::DataLossError("invalid archive device/slot");
  auto disk =
      std::ranges::lower_bound(devices, device, {}, &LayoutDevice::device_id);
  if (disk == devices.end() || disk->device_id != device ||
      slot < DataBlockBegin(disk->capacity_blocks) ||
      slot >= disk->capacity_blocks)
    return absl::DataLossError("archive slot outside device geometry");
  return MakeBlockId(device, slot);
}
}  // namespace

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
  auto devices = layout.devices();
  generation_internal::ListCursor cursor;
  std::map<std::uint64_t, bool> ids;
  do {
    auto keys = net.Run(cursor.Next(client, prefix, 1000));
    if (!keys.ok()) return keys.status();
    for (const auto& key : *keys) {
      const auto name = std::string_view(key).substr(prefix.size());
      if (name.starts_with("meta/") || name.starts_with("wal/")) continue;
      auto split = name.rfind('/');
      if (split == name.npos)
        return absl::DataLossError("invalid block fragment");
      auto id = ParseSlot(name.substr(0, split), devices);
      if (!id.ok()) return id.status();
      const auto suffix = name.substr(split + 1);
      std::uint32_t offset;
      if (!absl::SimpleAtoi(suffix, &offset) ||
          absl::StrCat(offset) != suffix || offset < kBlockHeaderBytes ||
          offset >= kStorageBlockBytes || offset % kDirectIoAlignment)
        return absl::DataLossError("invalid flush object offset");
      if (offset == kBlockHeaderBytes)
        ids[*id] = true;
      else
        ids.try_emplace(*id, false);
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
  return net.Run(client.Put(absl::StrCat(gen.FragmentPrefix(id), offset), body))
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
      if (!prev.ok() && !absl::IsNotFound(prev.status())) return prev.status();
      if (prev.ok() && *prev == contents) continue;
    }
    auto put = net.Run(client.Put(key, contents));
    if (!put.ok()) return put.status();
  }
  return absl::OkStatus();
}
}  // namespace

absl::Status PublishRawMetadata(OfflineNetwork& net,
                                const ArchiveClient& client,
                                const GenerationId& gen, const RawSet& disks,
                                bool fresh) {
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
  return absl::OkStatus();
}

namespace {
absl::Status SyncAllocatedSlot(OfflineNetwork& net, const ArchiveClient& client,
                               const GenerationId& gen, const RawDisk& disk,
                               std::uint32_t slot, bool has_first) {
  const auto id = MakeBlockId(disk.label.device_id_, slot);
  std::array<std::byte, kBlockHeaderBytes> headers;
  auto status = ReadExactlyAt(disk.path, headers, LocalBlockOffset(slot));
  if (!status.ok()) return status;
  BlockHeader h;
  std::uint8_t copy;
  if (!DecodeBlockHeaderPages(headers, &h, &copy)) {
    if (has_first)
      return absl::DataLossError(
          "local scan bit is set but a published block lost its local "
          "header");
    // Activated slots may crash before a first committed header.
    return absl::OkStatus();
  }
  if (!IsRecordFlushKind(h.kind_) && h.kind_ != BlockKind::kPayloadExtent)
    return absl::OkStatus();
  std::string data(h.committed_bytes_ - kBlockHeaderBytes, '\0');
  status = ReadExactlyAt(disk.path, std::as_writable_bytes(std::span(data)),
                         LocalBlockOffset(slot) + kBlockHeaderBytes);
  if (!status.ok()) return status;
  auto local =
      RecordBlockImage::FromBytes(std::span<const std::byte>(headers)
                                      .subspan(copy * kBlockHeaderSlotBytes)
                                      .first<kBlockHeaderSlotBytes>(),
                                  std::move(data));
  if (!local.ok()) return local.status();
  return SyncBlock(net, client, gen, id, *local, has_first);
}

absl::Status PublishBaseline(OfflineNetwork& net, const ArchiveClient& client,
                             const GenerationId& gen, const RawSet& disks) {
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
      for (auto slot =
               std::max<std::uint64_t>(start * 8, DataBlockBegin(capacity));
           slot < std::min(capacity, (start + bytes) * 8); ++slot) {
        if ((bitmap->payload_[slot / 8 - start] &
             std::byte(1u << (slot % 8))) == std::byte{})
          continue;
        auto status = SyncAllocatedSlot(net, client, gen, disk, slot, false);
        if (!status.ok()) return status;
      }
    }
  }
  return absl::OkStatus();
}
}  // namespace

absl::Status Reconcile(OfflineNetwork& net, const ArchiveClient& client,
                       const GenerationId& gen, const DeviceLayout& layout,
                       const RawSet& disks) {
  // Finish the entire listing before deleting markers. Multiple crashed
  // processes may have registered the same slot; reconcile its bytes once.
  const auto prefix = absl::StrCat(gen.BlockPrefix(), "wal/");
  auto devices = layout.devices();
  std::map<std::uint64_t, std::vector<std::string>> marked;
  generation_internal::ListCursor cursor;
  do {
    auto keys = net.Run(cursor.Next(client, prefix, 1000));
    if (!keys.ok()) return keys.status();
    for (auto& key : *keys) {
      auto name = std::string_view(key).substr(prefix.size());
      auto split = name.find('/');
      if (split == name.npos ||
          !GenerationId::Parse(std::string(name.substr(0, split))).ok())
        return absl::DataLossError("invalid archive marker");
      auto id = ParseSlot(name.substr(split + 1), devices);
      if (!id.ok()) return id.status();
      marked[*id].push_back(std::move(key));
    }
  } while (!cursor.done);

  std::vector<std::uint64_t> retired;
  for (const auto& [id, keys] : marked) {
    const auto& disk = *std::ranges::find_if(disks, [&](const RawDisk& d) {
      return d.label.device_id_ == DeviceIdForBlock(id);
    });
    const auto slot = LocalBlockId(id);
    const auto byte = slot / 8;
    const auto page_index = byte / kMetadataPagePayloadBytes;
    const auto bytes = std::min(kMetadataPagePayloadBytes,
                                ScanBitmapBytes(disk.label.capacity_blocks_) -
                                    page_index * kMetadataPagePayloadBytes);
    auto bitmap =
        ReadMetadataPagePair(disk.path, kScanBitmapMetadataOffset,
                             MetadataPageKind::kScanBitmap, page_index, bytes);
    if (!bitmap.ok()) return bitmap.status();
    if ((bitmap->payload_[byte % kMetadataPagePayloadBytes] &
         std::byte(1u << (slot % 8))) == std::byte{}) {
      retired.push_back(id);
      continue;
    }
    const auto fragments = gen.FragmentPrefix(id);
    const auto first = absl::StrCat(fragments, kBlockHeaderBytes);
    generation_internal::ListCursor fragments_cursor;
    bool has_first = false;
    bool has_tail = false;
    do {
      auto page = net.Run(fragments_cursor.Next(client, fragments, 1000));
      if (!page.ok()) return page.status();
      for (const auto& key : *page) {
        if (key == first)
          has_first = true;
        else
          has_tail = true;
      }
    } while (!fragments_cursor.done && !has_first);
    if (has_tail && !has_first) {
      // The missing first fragment makes a retired chain invisible. Remove
      // its tails before a newly activated slot can publish another baseline.
      auto status = net.Run(client.Drain(fragments));
      if (!status.ok()) return status;
    }
    auto status = SyncAllocatedSlot(net, client, gen, disk, slot, has_first);
    if (!status.ok()) return status;
  }
  auto status = PublishRawMetadata(net, client, gen, disks, false);
  if (!status.ok()) return status;
  for (auto id : retired) {
    status = net.Run(RetireBlock(client, gen.FragmentPrefix(id)));
    if (!status.ok()) return status;
  }
  for (const auto& [id, keys] : marked) {
    for (const auto& key : keys) {
      status = net.Run(client.Delete(key));
      if (!status.ok() && !absl::IsNotFound(status)) return status;
    }
  }
  return absl::OkStatus();
}
absl::StatusOr<GenerationId> PublishLocalGeneration(OfflineNetwork& net,
                                                    const ArchiveClient& client,
                                                    const DeviceLayout& layout,
                                                    const RawSet& disks,
                                                    const std::string& etag) {
  GenerationCatalog<ArchiveClient> catalog(client);
  auto next = net.Run(catalog.Begin(layout));
  if (!next.ok()) return next.status();
  auto bound = net.Run(
      client.PutIfAbsent(absl::StrCat(next->BlockPrefix(), "meta/storage-set"),
                         SetIdentity(disks)));
  if (!bound.ok()) return bound.status();
  auto status = PublishBaseline(net, client, *next, disks);
  if (!status.ok()) return status;
  status = PublishRawMetadata(net, client, *next, disks, true);
  if (!status.ok()) return status;
  status = net.Run(catalog.Publish(*next, etag));
  if (!status.ok()) return status;
  return next;
}
}  // namespace lavik::object_store
