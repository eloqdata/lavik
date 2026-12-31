/*
 * Copyright (C) 2026 EloqData Inc.
 * SPDX-License-Identifier: Apache-2.0
 */
#include "raw_archive.h"

#include <linux/loop.h>
#include <linux/major.h>
#include <sys/sysmacros.h>

#include "../storage/engine/archive_state.h"
#include "absl/cleanup/cleanup.h"
#include "absl/strings/numbers.h"
#include "absl/strings/str_split.h"
#include "archive_epoch.h"
#include "generation_impl.h"
#include "lavik/fault_injection.h"
#include "record_block_objects_impl.h"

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
    bool recovered = false;
    auto loaded = ReadDeviceLabel(
        path, geometry->size_bytes_ / kStorageBlockBytes, {}, recovered);
    if (!loaded.ok()) return loaded.status();
    if (!*loaded)
      return absl::FailedPreconditionError(
          "incomplete or mismatched local storage set");
    const auto& label = **loaded;
    if (label.device_count_ != paths.size() ||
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
  return DeviceLayout::Create(std::move(devices), true);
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

absl::Status InitializeEpochPages(
    OfflineNetwork& net, const ArchiveClient& client, const GenerationId& gen,
    const DeviceLayout& layout,
    const std::map<std::uint64_t, std::uint64_t>& maxima) {
  for (const auto& disk : layout.devices()) {
    auto id = disk.device_id;
    Watermark page;
    if (auto it = maxima.find(id); it != maxima.end())
      page.epochs[0] = it->second;
    auto body = page.Encode(id);
    auto put = net.Run(client.PutIfAbsent(WatermarkKey(gen, id), body));
    if (!put.ok()) return put.status();
    // Precreate every page so a missing tombstone can never silently
    // become a zero and make an old incarnation visible after GC.
    for (std::uint64_t slot = 0; slot < disk.capacity_blocks;
         slot += kTombEntries) {
      body = TombPage{}.Encode(slot / kTombEntries);
      put = net.Run(
          client.PutIfAbsent(TombKey(gen, MakeBlockId(id, slot)), body));
      if (!put.ok()) return put.status();
    }
  }
  return absl::OkStatus();
}

absl::StatusOr<std::map<std::uint64_t, RemoteBlock>> RemoteBlocks(
    OfflineNetwork& net, const ArchiveClient& client, const GenerationId& gen,
    const DeviceLayout& layout, std::optional<std::uint64_t> only_block) {
  const auto root = gen.BlockPrefix();
  const auto prefix = only_block ? gen.FragmentPrefix(*only_block) : root;
  auto devices = layout.devices();
  generation_internal::ListCursor cursor;
  std::map<std::uint64_t, RemoteBlock> ids;
  // Restore is offline. Cache each touched page once across lexicographically
  // ordered keys; no ordinary restart walks this namespace.
  std::map<std::string, TombPage> tombs;
  do {
    auto keys = net.Run(cursor.Next(client, prefix, 1000));
    if (!keys.ok()) return keys.status();
    for (const auto& key : *keys) {
      const auto name = std::string_view(key).substr(root.size());
      if (name.starts_with("meta/") || name.starts_with("wal/")) continue;
      auto split = name.rfind('/');
      if (split == name.npos)
        return absl::DataLossError("invalid block fragment");
      auto slotName = name.substr(0, split);
      std::uint64_t epoch = 0;
      if (layout.epoch_keys()) {
        const auto slash = slotName.rfind('/');
        if (slash == slotName.npos ||
            !absl::SimpleAtoi(slotName.substr(slash + 1), &epoch) || !epoch ||
            epoch > RecordLocation::kAllocationEpochMask ||
            absl::StrCat(epoch) != slotName.substr(slash + 1))
          return absl::DataLossError("invalid fragment epoch");
        slotName = slotName.substr(0, slash);
      }
      auto id = ParseSlot(slotName, devices);
      if (!id.ok()) return id.status();
      if (epoch) {
        const auto key = TombKey(gen, *id);
        auto [it, inserted] = tombs.try_emplace(key);
        const auto slot = LocalBlockId(*id);
        if (inserted) {
          auto body = net.Run(client.Get(key));
          if (!body.ok()) return body.status();
          auto status = it->second.Decode(*body, slot / kTombEntries);
          if (!status.ok()) return status;
        }
        if (epoch <= it->second.epochs[slot % kTombEntries]) continue;
      }
      const auto suffix = name.substr(split + 1);
      std::uint32_t offset;
      if (!absl::SimpleAtoi(suffix, &offset) ||
          absl::StrCat(offset) != suffix || offset < kBlockHeaderBytes ||
          offset >= kStorageBlockBytes || offset % kDirectIoAlignment)
        return absl::DataLossError("invalid flush object offset");
      auto [it, inserted] = ids.try_emplace(*id, RemoteBlock{epoch, false});
      if (!inserted && it->second.epoch != epoch)
        return absl::DataLossError("multiple live epochs for one archive slot");
      if (offset == kBlockHeaderBytes) it->second.has_first = true;
    }
  } while (!cursor.done);
  for (auto& [id, remote] : ids)
    if (remote.epoch && !remote.has_first)
      return absl::DataLossError(
          "missing first fragment for a live allocation");
  return ids;
}

namespace {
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
    std::string etag;
    if (!fresh) {
      auto prev = net.Run(client.Get(key, &etag));
      if (!prev.ok() && !absl::IsNotFound(prev.status())) return prev.status();
      if (prev.ok() && *prev == contents) continue;
    }
    auto put = etag.empty() ? net.Run(client.PutIfAbsent(key, contents))
                            : net.Run(client.Put(key, contents, etag));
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
// A block cannot start its next local flush until the current fragment
// has been acknowledged. The other header therefore gives the start offset
// of the only possibly missing fragment. A new baseline starts at 8192.
absl::Status SyncAllocatedSlot(OfflineNetwork& net, const ArchiveClient& client,
                               const GenerationId& gen,
                               const DeviceLayout& layout, const RawDisk& disk,
                               std::uint32_t slot,
                               std::uint64_t* baseline_max) {
  auto id = MakeBlockId(disk.label.device_id_, slot);
  std::array<std::byte, kBlockHeaderBytes> headers;
  auto status = ReadExactlyAt(disk.path, headers, LocalBlockOffset(slot));
  if (!status.ok()) return status;
  BlockHeader h;
  std::uint8_t copy;
  if (!DecodeBlockHeaderPages(headers, &h, &copy)) {
    if (IsZero(headers)) return absl::OkStatus();
    // The first flush syncs a zero B before writing A and cannot publish
    // until A is durable. A damaged A has no trustworthy epoch. Only the
    // bound generation can tell us whether this slot has published data.
    if (!baseline_max &&
        IsZero(std::span(headers).last<kBlockHeaderSlotBytes>())) {
      auto live = RemoteBlocks(net, client, gen, layout, id);
      if (!live.ok()) return live.status();
      if (live->empty()) return absl::OkStatus();  // Native scan reclaims it.
    }
    return absl::DataLossError(
        absl::StrCat("no usable header for archive synchronization on device ",
                     disk.label.device_id_, " slot ", slot));
  }
  if (!IsRecordFlushKind(h.kind_) && h.kind_ != BlockKind::kPayloadExtent)
    return absl::OkStatus();
  if (!h.allocation_epoch_ ||
      !RecordLocation::CanEncodeBlockIdentity(id, h.allocation_epoch_))
    return absl::DataLossError("invalid allocation epoch");
  const auto prefix = gen.FragmentPrefix(id, h.allocation_epoch_);
  BlockHeader predecessor;
  std::uint32_t offset = kBlockHeaderBytes;
  if (baseline_max)
    *baseline_max = std::max(*baseline_max, h.allocation_epoch_);
  else if (h.header_sequence_ > 1) {
    BlockHeader previous;
    auto other = std::span(headers)
                     .subspan((1 - copy) * kBlockHeaderSlotBytes)
                     .first<kBlockHeaderSlotBytes>();
    if (DecodeBlockHeader(other, &previous) &&
        previous.allocation_epoch_ == h.allocation_epoch_ &&
        previous.kind_ == h.kind_ &&
        previous.header_sequence_ + 1 == h.header_sequence_ &&
        previous.committed_bytes_ < h.committed_bytes_) {
      predecessor = previous;
      offset = previous.committed_bytes_;
    } else {
      // A torn subsequent header can destroy the previous boundary. Check
      // just this chain; never invent a new fragment at an existing offset.
      RecordBlockObjects<ArchiveClient> reader(client, gen, id,
                                               h.allocation_epoch_);
      auto remote = net.Run(reader.Download());
      if (!remote.ok()) return remote.status();
      BlockHeader last;
      if (!DecodeBlockHeader(remote->encoded_header(), &last) ||
          (last.header_sequence_ != h.header_sequence_ &&
           last.header_sequence_ + 1 != h.header_sequence_))
        return absl::DataLossError("ambiguous dirty block boundary");
      if (last.header_sequence_ == h.header_sequence_) {
        if (!std::ranges::equal(
                remote->encoded_header(),
                std::span(headers).subspan(copy * kBlockHeaderSlotBytes,
                                           kBlockHeaderSlotBytes)))
          return absl::DataLossError("archive allocation header mismatch");
        return absl::OkStatus();
      }
      predecessor = last;
      offset = last.committed_bytes_;
    }
  }
  if (offset >= h.committed_bytes_)
    return absl::DataLossError("invalid archive fragment boundary");
  std::string body(reinterpret_cast<const char*>(headers.data() +
                                                 copy * kBlockHeaderSlotBytes),
                   kBlockHeaderSlotBytes);
  body.resize(kBlockHeaderSlotBytes + h.committed_bytes_ - offset);
  status = ReadExactlyAt(
      disk.path,
      std::as_writable_bytes(std::span(body)).subspan(kBlockHeaderSlotBytes),
      LocalBlockOffset(slot) + offset);
  if (!status.ok()) return status;
  const auto bytes = std::as_bytes(std::span(body));
  auto valid = record_block_internal::NextHeader(
      predecessor, offset, bytes.first<kBlockHeaderSlotBytes>(),
      bytes.subspan(kBlockHeaderSlotBytes));
  if (!valid.ok()) return valid.status();
  const auto key = absl::StrCat(prefix, offset);
  if (!baseline_max) {
    auto old = net.Run(client.Get(key));
    if (old.ok())
      return *old == body ? absl::OkStatus()
                          : absl::DataLossError("conflicting archive fragment");
    if (!absl::IsNotFound(old.status())) return old.status();
  }
  // An unanswered original PUT can win this race with identical bytes.
  auto put = net.Run(client.PutIfAbsent(key, body));
  if (!put.ok() && absl::IsFailedPrecondition(put.status())) {
    auto old = net.Run(client.Get(key));
    if (old.ok() && *old == body) return absl::OkStatus();
  }
  return put.status();
}

absl::StatusOr<std::uint64_t> RetiredEpoch(const RawDisk& disk,
                                           std::uint32_t slot) {
  std::array<std::byte, kBlockHeaderBytes> headers;
  auto status = ReadExactlyAt(disk.path, headers, LocalBlockOffset(slot));
  if (!status.ok()) return status;
  BlockHeader h;
  if (!DecodeBlockHeaderPages(headers, &h) || !h.allocation_epoch_ ||
      h.allocation_epoch_ > RecordLocation::kAllocationEpochMask ||
      (!IsRecordFlushKind(h.kind_) && h.kind_ != BlockKind::kPayloadExtent))
    return absl::DataLossError("missing retired allocation header");
  return h.allocation_epoch_;
}

absl::Status PublishBaseline(OfflineNetwork& net, const ArchiveClient& client,
                             const GenerationId& gen, const RawSet& disks,
                             const DeviceLayout& layout) {
  std::map<std::uint64_t, std::uint64_t> maxima;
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
      auto dirty = ReadMetadataPagePair(
          disk.path, CheckpointBitmapMetadataOffset(capacity),
          MetadataPageKind::kCheckpointBitmap, index, bytes);
      if (!dirty.ok()) return dirty.status();
      auto& maximum = maxima[disk.label.device_id_];
      for (auto slot =
               std::max<std::uint64_t>(start * 8, DataBlockBegin(capacity));
           slot < std::min(capacity, (start + bytes) * 8); ++slot) {
        const auto mask = std::byte(1u << (slot % 8));
        const auto byte = slot / 8 - start;
        if ((bitmap->payload_[byte] & mask) == std::byte{}) {
          // A crash after rebinding can replay a pending retirement into
          // the new generation. Keep its epoch below all future allocations.
          if (dirty->kind_ == MetadataPageKind::kArchiveDirtyBitmap &&
              (dirty->payload_[byte] & mask) != std::byte{}) {
            auto epoch = RetiredEpoch(disk, slot);
            if (!epoch.ok()) return epoch.status();
            maximum = std::max(maximum, *epoch);
          }
          continue;
        }
        auto status =
            SyncAllocatedSlot(net, client, gen, layout, disk, slot, &maximum);
        if (!status.ok()) return status;
      }
    }
  }
  return InitializeEpochPages(net, client, gen, layout, maxima);
}
}  // namespace

absl::Status Reconcile(OfflineNetwork& net, const ArchiveClient& client,
                       const GenerationId& gen, const DeviceLayout& layout,
                       const RawSet& disks) {
  if (!layout.epoch_keys())
    return absl::FailedPreconditionError("legacy archive needs a new baseline");
  std::vector<ReservedBlock> retired;
  for (const auto& disk : disks) {
    const auto capacity = disk.label.capacity_blocks_;
    for (std::size_t index = 0; index < ScanBitmapPageCount(capacity);
         ++index) {
      const auto start = index * kMetadataPagePayloadBytes;
      const auto bytes = std::min(kMetadataPagePayloadBytes,
                                  ScanBitmapBytes(capacity) - start);
      auto dirty = ReadMetadataPagePair(
          disk.path, CheckpointBitmapMetadataOffset(capacity),
          MetadataPageKind::kCheckpointBitmap, index, bytes);
      if (!dirty.ok()) return dirty.status();
      if (dirty->kind_ != MetadataPageKind::kArchiveDirtyBitmap ||
          IsZero(dirty->payload_))
        continue;
      auto scan =
          ReadMetadataPagePair(disk.path, kScanBitmapMetadataOffset,
                               MetadataPageKind::kScanBitmap, index, bytes);
      if (!scan.ok()) return scan.status();
      for (std::size_t b = 0; b < bytes; ++b) {
        auto bits = std::to_integer<unsigned>(dirty->payload_[b]);
        for (; bits; bits &= bits - 1) {
          const auto bit = std::countr_zero(bits);
          const auto slot = (start + b) * 8 + bit;
          if (slot < DataBlockBegin(capacity) || slot >= capacity)
            return absl::DataLossError("dirty bit outside data region");
          if ((scan->payload_[b] & std::byte(1u << bit)) != std::byte{}) {
            auto status = SyncAllocatedSlot(net, client, gen, layout, disk,
                                            slot, nullptr);
            if (!status.ok()) return status;
          } else {
            auto epoch = RetiredEpoch(disk, slot);
            if (!epoch.ok()) return epoch.status();
            retired.push_back(
                {MakeBlockId(disk.label.device_id_, slot), *epoch});
          }
        }
      }
    }
  }
  auto status = PublishRawMetadata(net, client, gen, disks, false);
  if (!status.ok()) return status;
  for (const auto& block : retired) {
    status = net.Run(PublishTombstone(client, gen, block.block_id_,
                                      block.allocation_epoch_));
    if (!status.ok()) return status;
  }
  // Worker startup consumes these pages only after all repairs succeed.
  return absl::OkStatus();
}
absl::StatusOr<GenerationId> PublishLocalGeneration(OfflineNetwork& net,
                                                    const ArchiveClient& client,
                                                    const DeviceLayout& layout,
                                                    const RawSet& disks,
                                                    const ArchiveState& state,
                                                    const std::string& etag) {
  GenerationCatalog<ArchiveClient> catalog(client);
  auto next = net.Run(catalog.Begin(layout));
  if (!next.ok()) return next.status();
  auto bound = net.Run(
      client.PutIfAbsent(absl::StrCat(next->BlockPrefix(), "meta/storage-set"),
                         SetIdentity(disks)));
  if (!bound.ok()) return bound.status();
  auto status = PublishBaseline(net, client, *next, disks, layout);
  if (!status.ok()) return status;
  status = PublishRawMetadata(net, client, *next, disks, true);
  if (!status.ok()) return status;
  // A matching CURRENT must be enough to resume even if the writer dies
  // before receiving the PUT reply. Leave the binding in place on failure:
  // the PUT may still arrive, and a mismatch forces a fresh baseline.
  const auto& anchor = ArchiveAnchor(disks);
  status = WriteArchiveState(anchor.path, anchor.label, state,
                             ArchivePhase::kBound, next->str());
  if (!status.ok()) return status;
  LAVIK_MAYBE_CRASH_AT("object-baseline-before-publish");
  status = net.Run(catalog.Publish(*next, etag));
  if (!status.ok()) return status;
  LAVIK_MAYBE_CRASH_AT("object-baseline-after-publish");
  return next;
}
}  // namespace lavik::object_store
