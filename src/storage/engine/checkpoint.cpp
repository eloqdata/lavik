/*
 * Copyright (C) 2026 EloqData Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#include <cstring>

#include "impl.h"
#include "lavik/error_detail.h"

namespace lavik::storage {
namespace {

constexpr std::uint64_t kCheckpointChunkMagic =
    0x3150434b4843564cULL;  // LVCHKCP1
constexpr std::uint32_t kCheckpointWireVersion = 1;
// Version 1 is intentionally replaced in place during development. Requiring
// this layout tag rejects snapshots without ordered object fragments,
// indirect-key dependencies, or the counters below; ordinary record formats
// remain unchanged.
constexpr std::uint32_t kCheckpointLayoutTag = 0x47525033;  // GRP3

enum class CheckpointChunkKind : std::uint32_t {
  kIndexEntries = 1,
  kBlockAccounting = 2,
  kIndexCapacity = 3,
  kObjectFragment = 4,
  kIndirectReferences = 5,
};

enum CheckpointEntryFlag : std::uint8_t {
  kExternal = 1U << 0,
  kKeyIndirect = 1U << 1,
  kShielding = 1U << 2,
  kUnclaimed = 1U << 3,
  kHasExpiry = 1U << 4,
};

constexpr unsigned kCheckpointOffsetShift = 0;
constexpr unsigned kCheckpointLengthShift = 20;
constexpr unsigned kCheckpointOwnerShift = 40;
constexpr unsigned kCheckpointDbShift = 50;
constexpr unsigned kCheckpointTypeShift = 54;
constexpr unsigned kCheckpointFlagsShift = 57;
constexpr std::uint64_t kCheckpointOffsetMask = (std::uint64_t{1} << 20) - 1;
constexpr std::uint64_t kCheckpointLengthMask = (std::uint64_t{1} << 20) - 1;
constexpr std::uint64_t kCheckpointOwnerMask = (std::uint64_t{1} << 10) - 1;
constexpr std::uint64_t kCheckpointDbMask = (std::uint64_t{1} << 4) - 1;
constexpr std::uint64_t kCheckpointTypeMask = (std::uint64_t{1} << 3) - 1;
constexpr std::uint64_t kCheckpointFlagsMask = (std::uint64_t{1} << 5) - 1;
constexpr std::uint64_t kCheckpointLocationMetadataMask =
    (kCheckpointOffsetMask << kCheckpointOffsetShift) |
    (kCheckpointLengthMask << kCheckpointLengthShift) |
    (kCheckpointOwnerMask << kCheckpointOwnerShift) |
    (kCheckpointDbMask << kCheckpointDbShift) |
    (kCheckpointTypeMask << kCheckpointTypeShift) |
    (kCheckpointFlagsMask << kCheckpointFlagsShift);
constexpr std::uint8_t kCheckpointTombstoneType = 7;
constexpr std::uint64_t kCheckpointAllocationEpochLowMask =
    (std::uint64_t{1} << RecordLocation::kAllocationEpochLowBits) - 1;
constexpr unsigned kCheckpointKeyBytesBits = 32;
constexpr unsigned kCheckpointExtentCountBits = 18;
constexpr unsigned kCheckpointPartitionBits = 14;
constexpr unsigned kCheckpointExtentCountShift = kCheckpointKeyBytesBits;
constexpr unsigned kCheckpointPartitionShift =
    kCheckpointExtentCountShift + kCheckpointExtentCountBits;
constexpr std::uint64_t kCheckpointKeyBytesMask =
    (std::uint64_t{1} << kCheckpointKeyBytesBits) - 1;
constexpr std::uint64_t kCheckpointExtentCountMask =
    (std::uint64_t{1} << kCheckpointExtentCountBits) - 1;
constexpr std::uint64_t kCheckpointPartitionMask =
    (std::uint64_t{1} << kCheckpointPartitionBits) - 1;

struct CheckpointChunkHeader {
  std::uint64_t magic_ = kCheckpointChunkMagic;
  std::uint64_t generation_ = 0;
  std::uint32_t version_ = kCheckpointWireVersion;
  std::uint32_t header_bytes_ = sizeof(CheckpointChunkHeader);
  std::uint32_t shard_id_ = 0;
  CheckpointChunkKind kind_ = CheckpointChunkKind::kIndexEntries;
  std::uint32_t entry_count_ = 0;
  std::uint32_t layout_tag_ = kCheckpointLayoutTag;
  // A checkpoint digest is meaningful only under this seed. Clean restarts
  // retain it so index construction can consume the serialized digest; cold
  // recovery remains free to start with a newly randomized process seed.
  DigestSeed digest_seed_{};
  // Orders fragmented metadata independently of reusable physical block IDs.
  // The capacity chunk stores the last allocated transaction id here instead.
  std::uint64_t sequence_ = 0;
};

struct CheckpointEntryHeader {
  Digest digest_{};
  std::uint64_t mutation_sequence_ = 0;
  // Block id and the low 21 allocation-epoch bits share one word. The
  // remaining epoch bits retain the full runtime reuse horizon below.
  std::uint64_t block_and_epoch_low_ = 0;
  // Aligned offset, aligned length, owner, database, type, and flags occupy
  // 62 explicitly assigned bits. The top two bits must remain zero.
  std::uint64_t location_metadata_ = 0;
  std::uint32_t allocation_epoch_high_ = 0;
  std::uint32_t logical_size_ = 0;
  // These fields consume 32 + 18 + 14 bits respectively. Keeping them in one
  // word records the logical partition without increasing the 48-byte entry;
  // startup can trust the CRC-protected routing decision instead of hashing
  // every complete key through the Redis slot algorithm again.
  std::uint64_t key_extent_partition_ = 0;
};

struct CheckpointAccountingEntry {
  std::uint64_t block_id_ = 0;
  std::uint64_t allocation_epoch_ = 0;
  std::uint32_t live_bytes_ = 0;
  // Extent identity remains outside the dense runtime BlockState. Persist it
  // here so restoring accounting preserves the same manifest/header checks as
  // cold recovery without charging ordinary blocks more resident memory.
  std::uint32_t extent_payload_bytes_ = 0;
  std::uint32_t extent_index_ = 0;
  std::uint32_t extent_payload_checksum_ = 0;
  std::uint16_t owner_ = kUnownedBlock;
  std::uint8_t extent_ = 0;
  std::uint8_t reserved_ = 0;
  std::uint32_t reserved_tail_ = 0;
};

struct CheckpointCapacityEntry {
  std::uint64_t entry_count_ = 0;
  // The partition counter can exceed every indexed sequence: a reclaimed
  // tombstone leaves the index while its record stays on disk. A cold scan
  // sees that record again, so new writes must still sort after it.
  std::uint64_t mutation_sequence_ = 0;
  std::uint16_t partition_id_ = 0;
  std::uint8_t db_id_ = 0;
  std::array<std::uint8_t, 5> reserved_{};
};

static_assert(std::is_trivially_copyable_v<CheckpointChunkHeader>);
static_assert(std::is_trivially_copyable_v<CheckpointEntryHeader>);
static_assert(std::is_trivially_copyable_v<CheckpointAccountingEntry>);
static_assert(std::is_trivially_copyable_v<CheckpointCapacityEntry>);
static_assert(sizeof(CheckpointChunkHeader) == 64);
static_assert(sizeof(CheckpointEntryHeader) == 48);
static_assert(sizeof(CheckpointAccountingEntry) == 40);
static_assert(sizeof(CheckpointCapacityEntry) == 24);
static_assert(sizeof(CheckpointChunkHeader) +
                  std::size_t{kLogicalStorageShards} * kLogicalDatabaseCount *
                      sizeof(CheckpointCapacityEntry) <=
              kExtentPayloadBytes);
static_assert(kMaxMemoryWorkers <= kCheckpointOwnerMask + 1);
static_assert(kLogicalDatabaseCount <= kCheckpointDbMask + 1);
static_assert(static_cast<std::uint8_t>(ValueType::kStream) <
              kCheckpointTombstoneType);
static_assert(kCheckpointTombstoneType <= kCheckpointTypeMask);
static_assert(kStorageBlockBytes / kRecordAlignment - 1 <=
              kCheckpointOffsetMask);
static_assert((kStorageBlockBytes - kBlockHeaderBytes) / kRecordAlignment <=
              kCheckpointLengthMask);
static_assert(RecordLocation::kBlockIdBits +
                  RecordLocation::kAllocationEpochLowBits ==
              64);
static_assert(RecordLocation::kAllocationEpochBits -
                  RecordLocation::kAllocationEpochLowBits <=
              32);
static_assert(kCheckpointPartitionShift + kCheckpointPartitionBits == 64);
static_assert(MaxKeyBytes() <= kCheckpointKeyBytesMask);
static_assert(kMaxStringExtents <= kCheckpointExtentCountMask);
static_assert(kLogicalStorageShards <= kCheckpointPartitionMask + 1);
static_assert(kCheckpointFlagsShift + 5 <= 64);
static_assert((kExternal | kKeyIndirect | kShielding | kUnclaimed |
               kHasExpiry) == kCheckpointFlagsMask);

constexpr std::uint64_t EncodeCheckpointLocationMetadata(
    std::uint32_t record_offset, std::uint32_t total_disk_bytes,
    std::uint16_t block_owner, std::uint8_t db_id, RecordKind kind,
    ValueType value_type, std::uint8_t flags) noexcept {
  const std::uint8_t type = kind == RecordKind::kTombstone
                                ? kCheckpointTombstoneType
                                : static_cast<std::uint8_t>(value_type);
  return (static_cast<std::uint64_t>(record_offset / kRecordAlignment)
          << kCheckpointOffsetShift) |
         (static_cast<std::uint64_t>(total_disk_bytes / kRecordAlignment)
          << kCheckpointLengthShift) |
         (static_cast<std::uint64_t>(block_owner) << kCheckpointOwnerShift) |
         (static_cast<std::uint64_t>(db_id) << kCheckpointDbShift) |
         (static_cast<std::uint64_t>(type) << kCheckpointTypeShift) |
         (static_cast<std::uint64_t>(flags) << kCheckpointFlagsShift);
}

constexpr std::uint32_t CheckpointRecordOffset(
    std::uint64_t metadata) noexcept {
  return static_cast<std::uint32_t>((metadata >> kCheckpointOffsetShift) &
                                    kCheckpointOffsetMask) *
         kRecordAlignment;
}

constexpr std::uint32_t CheckpointTotalDiskBytes(
    std::uint64_t metadata) noexcept {
  return static_cast<std::uint32_t>((metadata >> kCheckpointLengthShift) &
                                    kCheckpointLengthMask) *
         kRecordAlignment;
}

constexpr std::uint16_t CheckpointBlockOwner(std::uint64_t metadata) noexcept {
  return static_cast<std::uint16_t>((metadata >> kCheckpointOwnerShift) &
                                    kCheckpointOwnerMask);
}

constexpr std::uint8_t CheckpointDb(std::uint64_t metadata) noexcept {
  return static_cast<std::uint8_t>((metadata >> kCheckpointDbShift) &
                                   kCheckpointDbMask);
}

constexpr std::uint8_t CheckpointTypeCode(std::uint64_t metadata) noexcept {
  return static_cast<std::uint8_t>((metadata >> kCheckpointTypeShift) &
                                   kCheckpointTypeMask);
}

constexpr RecordKind CheckpointKind(std::uint64_t metadata) noexcept {
  return CheckpointTypeCode(metadata) == kCheckpointTombstoneType
             ? RecordKind::kTombstone
             : RecordKind::kValue;
}

constexpr ValueType CheckpointValueType(std::uint64_t metadata) noexcept {
  return CheckpointTypeCode(metadata) == kCheckpointTombstoneType
             ? ValueType::kNone
             : static_cast<ValueType>(CheckpointTypeCode(metadata));
}

constexpr std::uint8_t CheckpointFlags(std::uint64_t metadata) noexcept {
  return static_cast<std::uint8_t>((metadata >> kCheckpointFlagsShift) &
                                   kCheckpointFlagsMask);
}

constexpr std::uint64_t EncodeCheckpointKeyExtentPartition(
    std::uint32_t key_bytes, std::uint32_t extent_count,
    std::uint16_t partition_id) noexcept {
  return static_cast<std::uint64_t>(key_bytes) |
         (static_cast<std::uint64_t>(extent_count)
          << kCheckpointExtentCountShift) |
         (static_cast<std::uint64_t>(partition_id)
          << kCheckpointPartitionShift);
}

constexpr std::uint32_t CheckpointKeyBytes(std::uint64_t packed) noexcept {
  return static_cast<std::uint32_t>(packed & kCheckpointKeyBytesMask);
}

constexpr std::uint32_t CheckpointExtentCount(std::uint64_t packed) noexcept {
  return static_cast<std::uint32_t>((packed >> kCheckpointExtentCountShift) &
                                    kCheckpointExtentCountMask);
}

constexpr std::uint16_t CheckpointPartition(std::uint64_t packed) noexcept {
  return static_cast<std::uint16_t>((packed >> kCheckpointPartitionShift) &
                                    kCheckpointPartitionMask);
}

constexpr std::uint64_t kCheckpointPackedFieldTest =
    EncodeCheckpointKeyExtentPartition(0xfedcba98U, 0x2aaaaU, 0x2aaaU);
static_assert(CheckpointKeyBytes(kCheckpointPackedFieldTest) == 0xfedcba98U);
static_assert(CheckpointExtentCount(kCheckpointPackedFieldTest) == 0x2aaaaU);
static_assert(CheckpointPartition(kCheckpointPackedFieldTest) == 0x2aaaU);

// Object metadata is framed across checkpoint blocks. Values never enter this
// stream: even a large collection contributes only its root and page directory.
// Explicit coordinates avoid persisting runtime pointers or compact locations
// whose allocation epoch is supplied by the live BlockState table.
struct CheckpointLocation {
  std::uint64_t block = 0, epoch = 0, sequence = 0, expiry = 0;
  std::uint32_t size = 0, offset = 0, bytes = 0;
  std::uint16_t owner = 0;
  std::uint8_t type = 0, flags = 0;
};
struct CheckpointObjectHeader {
  CheckpointLocation location;
  Digest digest{};
  std::uint64_t groups = 0;
  std::uint32_t key_bytes = 0, extent_count = 0, root_bytes = 0;
  std::uint16_t partition = 0;
  std::uint8_t db = 0, reserved = 0;
};
struct CheckpointGroupHeader {
  CheckpointLocation location;
  std::uint64_t id = 0, previous = 0, next = 0, lsn = 0, encoded_bytes = 0;
  double min_score = 0, max_score = 0;
  std::uint32_t extent_count = 0;
  std::uint8_t bits = 0, retired = 0;
  std::array<std::uint8_t, 2> reserved{};
};
static_assert(sizeof(CheckpointLocation) == 48);
static_assert(sizeof(CheckpointObjectHeader) == 80);
static_assert(sizeof(CheckpointGroupHeader) == 112);
static_assert(sizeof(CheckpointIndirectReference) == 40);

CheckpointLocation SaveLocation(const RecordLocation& loc) {
  return {.block = loc.block_id(),
          .epoch = loc.allocation_epoch(),
          .sequence = loc.mutation_sequence_,
          .expiry = loc.expire_at_ms_,
          .size = loc.logical_size_,
          .offset = loc.record_offset(),
          .bytes = loc.total_disk_bytes(),
          .owner = loc.block_owner(),
          .type = static_cast<std::uint8_t>(loc.value_type()),
          .flags = static_cast<std::uint8_t>(
              (loc.external() ? 1 : 0) | (loc.key_indirect() ? 2 : 0) |
              (loc.shielding() ? 4 : 0) | (loc.unclaimed() ? 8 : 0) |
              (loc.grouped() ? 16 : 0) |
              (loc.kind() == RecordKind::kTombstone ? 32 : 0))};
}

absl::StatusOr<RecordLocation> LoadLocation(const CheckpointLocation& loc,
                                            unsigned workers) {
  const bool tombstone = (loc.flags & 32) != 0;
  if (!RecordLocation::CanEncodeBlockIdentity(loc.block, loc.epoch) ||
      loc.epoch == 0 || loc.owner >= workers || (loc.flags & ~63) != 0 ||
      loc.offset < kBlockHeaderBytes || loc.offset % kRecordAlignment != 0 ||
      loc.bytes == 0 || loc.bytes % kRecordAlignment != 0 ||
      loc.offset > kStorageBlockBytes ||
      loc.bytes > kStorageBlockBytes - loc.offset ||
      loc.size > RecordIndexValue::kLogicalSizeMask ||
      (tombstone
           ? loc.type != static_cast<std::uint8_t>(ValueType::kNone)
           : loc.type < static_cast<std::uint8_t>(ValueType::kString) ||
                 loc.type > static_cast<std::uint8_t>(ValueType::kStream)) ||
      (tombstone && (loc.flags & 17) != 0)) {
    return absl::DataLossError("invalid checkpoint object location");
  }
  return RecordLocation(
      loc.block, loc.sequence, loc.epoch, loc.expiry, loc.size,
      RecordLocation::PackedMetadata::Encode(
          loc.offset, loc.bytes, loc.owner, loc.flags & 1, loc.flags & 2,
          loc.flags & 4, /*unclaimed=*/false, false,
          tombstone ? RecordKind::kTombstone : RecordKind::kValue,
          static_cast<ValueType>(loc.type), loc.expiry != 0, loc.flags & 16));
}

class CheckpointObjectReader {
 public:
  explicit CheckpointObjectReader(std::span<const std::byte> bytes)
      : remaining_(bytes) {}
  template <typename T>
  bool Read(T& value) {
    static_assert(std::is_trivially_copyable_v<T>);
    if (remaining_.size() < sizeof(T)) return false;
    std::memcpy(&value, remaining_.data(), sizeof(T));
    remaining_ = remaining_.subspan(sizeof(T));
    return true;
  }
  bool ReadBytes(std::size_t size, std::string_view& value) {
    if (size > remaining_.size()) return false;
    value = {reinterpret_cast<const char*>(remaining_.data()), size};
    remaining_ = remaining_.subspan(size);
    return true;
  }
  absl::StatusOr<ExtentManifest> ReadExtents(std::uint32_t count,
                                             bool external) {
    if (external != (count != 0) || count > kMaxStringExtents ||
        count > remaining_.size() / sizeof(ExtentRef))
      return absl::DataLossError("invalid checkpoint object manifest");
    if (count == 0) return ExtentManifest{};
    auto extents = std::make_shared<std::vector<ExtentRef>>(count);
    std::memcpy(extents->data(), remaining_.data(), count * sizeof(ExtentRef));
    remaining_ = remaining_.subspan(count * sizeof(ExtentRef));
    for (const auto& extent : *extents) {
      if (!RecordLocation::CanEncodeBlockIdentity(extent.block_id_,
                                                  extent.allocation_epoch_) ||
          extent.allocation_epoch_ == 0 || extent.payload_bytes_ == 0 ||
          extent.payload_bytes_ > kExtentPayloadBytes)
        return absl::DataLossError("invalid checkpoint extent identity");
    }
    return ExtentManifest(std::move(extents));
  }
  std::size_t remaining() const { return remaining_.size(); }

 private:
  std::span<const std::byte> remaining_;
};

// The decoded key must survive until the side view and index are installed.
// Keep short keys in bounded worker scratch so the much larger serialized
// directory can be released before constructing its resident replacement.
// Indirect keys can themselves span fragments. Borrow them in place to
// avoid a second unbounded copy.
struct CheckpointObjectFrame {
  std::vector<std::byte> bytes;
  std::optional<MemoryReservation> reservation;
  std::array<char, kInlineKeyMaxBytes> inline_key;

  void KeepKey(std::string_view& key) {
    if (key.size() > inline_key.size()) return;
    key.copy(inline_key.data(), key.size());
    key = {inline_key.data(), key.size()};
    Reset();
  }

  void Reset() {
    std::vector<std::byte>().swap(bytes);
    reservation.reset();
  }
};

struct CheckpointObjectData {
  CheckpointObjectHeader header;
  std::string_view key;
  RecordLocation location;
  ExtentManifest extents;
  std::optional<RecoveredGroupedRoot> root;
  GroupedObject::Handle object;
};

absl::StatusOr<CheckpointObjectData> DecodeCheckpointObject(
    CheckpointObjectFrame& frame, unsigned workers, unsigned owner,
    unsigned databases,
    const std::function<GroupedObjectVersion(std::uint16_t, std::uint8_t,
                                             const RecordLocation&)>& version,
    const std::shared_ptr<ScanHashMapEntryArena>& arena) {
  CheckpointObjectReader reader(frame.bytes);
  CheckpointObjectData result;
  auto& h = result.header;
  if (!reader.Read(h) || h.reserved != 0 || h.db >= databases ||
      h.partition >= kLogicalStorageShards || h.partition % workers != owner ||
      h.key_bytes > MaxKeyBytes() || !reader.ReadBytes(h.key_bytes, result.key))
    return absl::DataLossError("invalid checkpoint object header");
  auto location = LoadLocation(h.location, workers);
  if (!location.ok()) return location.status();
  result.location = *location;
  // Unlike the hot inline checkpoint path, complex keys pay this validation
  // once per object. A malformed fragment must not publish a cross-shard view.
  if (location->key_indirect() != (h.key_bytes > kInlineKeyMaxBytes) ||
      RedisSlot(result.key) != h.partition ||
      ComputeDigest(result.key) != h.digest)
    return absl::DataLossError("checkpoint object key identity mismatch");
  auto extents = reader.ReadExtents(h.extent_count, location->external());
  if (!extents.ok()) return extents.status();
  result.extents = std::move(*extents);
  std::string_view root_bytes;
  if (!reader.ReadBytes(h.root_bytes, root_bytes) ||
      location->grouped() != (h.root_bytes != 0) ||
      h.groups > reader.remaining() / sizeof(CheckpointGroupHeader))
    return absl::DataLossError("invalid checkpoint object directory size");
  if (!location->grouped()) {
    if (h.groups != 0 || reader.remaining() != 0)
      return absl::DataLossError("unexpected compact checkpoint directory");
    return result;
  }
  const bool ordered = location->value_type() != ValueType::kHash &&
                       location->value_type() != ValueType::kSet;
  std::uint64_t incarnation;
  if (ordered) {
    auto root = DecodeOrderedCollectionRoot(root_bytes);
    if (!root.ok()) return root.status();
    incarnation = root->incarnation_;
    result.root = *root;
  } else {
    auto root = DecodeGroupedHashRoot(root_bytes);
    if (!root.ok()) return root.status();
    incarnation = root->incarnation_;
    result.root = *root;
  }
  RecoveryVector<RecoveredGroupedRecord> hash_records;
  RecoveryVector<RecoveredOrderedGroup> ordered_records;
  RecoveryVector<GroupedRecordLocation> locations;
  locations.reserve(h.groups);
  absl::flat_hash_set<std::pair<std::uint64_t, std::uint8_t>> identities;
  for (std::uint64_t i = 0; i < h.groups; ++i) {
    CheckpointGroupHeader g;
    if (!reader.Read(g) || g.retired > 1 ||
        g.reserved != std::array<std::uint8_t, 2>{} ||
        !identities.emplace(g.id, g.bits).second)
      return absl::DataLossError("invalid or duplicate checkpoint group");
    auto physical = LoadLocation(g.location, workers);
    if (!physical.ok()) return physical.status();
    auto manifest = reader.ReadExtents(g.extent_count, physical->external());
    if (!manifest.ok()) return manifest.status();
    GroupedRecordId id{.prefix_ = g.id, .bits_ = g.bits};
    locations.push_back({.id_ = id,
                         .location_ = *physical,
                         .extents_ = std::move(*manifest),
                         .retired_ = g.retired != 0});
    if (ordered && IsOrderedPageId(id)) {
      ordered_records.push_back(
          RecoveredOrderedGroup{{.incarnation_ = incarnation,
                                 .id_ = g.id,
                                 .previous_ = g.previous,
                                 .next_ = g.next,
                                 .sequence_ = physical->mutation_sequence_,
                                 .lsn_ = g.lsn,
                                 .item_count_ = physical->logical_size_,
                                 .encoded_bytes_ = g.encoded_bytes,
                                 .record_token_ = i + 1,
                                 .retired_ = g.retired != 0,
                                 .min_score_ = g.min_score,
                                 .max_score_ = g.max_score}});
    } else {
      if (g.previous != 0 || g.next != 0 || g.min_score != 0 ||
          g.max_score != 0)
        return absl::DataLossError("unexpected checkpoint prefix ordering");
      hash_records.push_back({.incarnation_ = incarnation,
                              .id_ = id,
                              .sequence_ = physical->mutation_sequence_,
                              .lsn_ = g.lsn,
                              .field_count_ = physical->logical_size_,
                              .encoded_bytes_ = g.encoded_bytes,
                              .record_token_ = i + 1,
                              .retired_ = g.retired != 0});
    }
  }
  if (reader.remaining() != 0)
    return absl::DataLossError("checkpoint object trailing bytes");
  // Every other decoded field owns its bytes. No reader or root view is
  // accessed after this point, including on a failed directory validation.
  frame.KeepKey(result.key);
  identities.clear();
  const absl::flat_hash_set<std::uint64_t> committed;
  const auto object_version = version(h.partition, h.db, *location);
  absl::StatusOr<GroupedObject::Handle> object;
  if (ordered) {
    const auto& root = std::get<OrderedCollectionRoot>(*result.root);
    std::optional<HashGroupDirectory> member_directory;
    if (root.member_index_) {
      auto members = HashGroupDirectory::Recover(*root.member_index_,
                                                 location->mutation_sequence_,
                                                 hash_records, committed);
      if (!members.ok()) return members.status();
      member_directory = std::move(*members);
      RecoveryVector<RecoveredGroupedRecord>().swap(hash_records);
    } else if (!hash_records.empty()) {
      return absl::DataLossError("checkpoint member graph on non-ZSet");
    }
    // Root locations carry the command sequence; page locations and the
    // directory root carry the independent local graph revision.
    auto directory = OrderedGroupDirectory::Recover(
        root, root.revision_, ordered_records, committed,
        location->mutation_sequence_, std::move(member_directory),
        [&] { RecoveryVector<RecoveredOrderedGroup>().swap(ordered_records); });
    if (!directory.ok()) return directory.status();
    object = GroupedObject::CreateOrdered(object_version, std::move(*directory),
                                          locations, arena);
  } else {
    auto directory = HashGroupDirectory::Recover(
        std::get<GroupedHashRoot>(*result.root), location->mutation_sequence_,
        hash_records, committed);
    if (!directory.ok()) return directory.status();
    RecoveryVector<RecoveredGroupedRecord>().swap(hash_records);
    object = GroupedObject::Create(object_version, std::move(*directory),
                                   locations, arena);
  }
  if (!object.ok()) return object.status();
  result.object = std::move(*object);
  return result;
}

// After the final shutdown drain, borrow two ordinary write slots to overlap
// encoding with I/O without allocating more DMA memory. Completion state owns
// each loan even if a serialization error abandons the coroutine: returning a
// slot before its write completes would allow reuse while the device reads it.
class CheckpointWriteSlot {
  struct State;

 public:
  CheckpointWriteSlot() = default;
  CheckpointWriteSlot(const CheckpointWriteSlot&) = delete;
  CheckpointWriteSlot& operator=(const CheckpointWriteSlot&) = delete;
  ~CheckpointWriteSlot() { Release(); }

  absl::Status Initialize(RegisteredBufferPool& pool) {
    assert(state_ == nullptr);
    std::uint16_t buffer_id = 0;
    // No ordinary writer remains after the freeze. A missing slot is a broken
    // drain invariant; fail this optional checkpoint instead of waiting
    // forever.
    if (!pool.TryAcquireWriteBuffer(&buffer_id)) {
      return absl::FailedPreconditionError(
          "shutdown checkpoint requires two available storage write buffers "
          "after drain");
    }
    if (pool.write_buffer(buffer_id).size_ < kStorageBlockBytes) {
      pool.ReleaseWriteBuffer(buffer_id);
      return absl::InvalidArgumentError(
          "checkpoint write buffer is smaller than a storage block");
    }
    State* state = new (std::nothrow) State(pool, buffer_id);
    if (state == nullptr) {
      pool.ReleaseWriteBuffer(buffer_id);
      return absl::ResourceExhaustedError(
          "failed to allocate checkpoint write completion state");
    }
    state_ = state;
    return absl::OkStatus();
  }

  bool active() const noexcept {
    assert(state_ != nullptr);
    return state_->active_;
  }

  std::size_t size() const noexcept {
    assert(state_ != nullptr);
    return state_->payload_bytes_;
  }

  std::span<std::byte> payload() noexcept {
    assert(state_ != nullptr);
    return {state_->data_ + kBlockHeaderBytes, state_->payload_bytes_};
  }

  void Clear() noexcept {
    assert(state_ != nullptr);
    assert(!state_->active_);
    state_->payload_bytes_ = 0;
  }

  template <typename T>
  void AppendPod(const T& value) noexcept {
    static_assert(std::is_trivially_copyable_v<T>);
    AppendBytes(&value, sizeof(value));
  }

  void AppendBytes(const void* source, std::size_t bytes) noexcept {
    assert(state_ != nullptr);
    assert(!state_->active_);
    assert(bytes <= kExtentPayloadBytes - state_->payload_bytes_);
    if (bytes == 0) return;
    std::memcpy(state_->data_ + kBlockHeaderBytes + state_->payload_bytes_,
                source, bytes);
    state_->payload_bytes_ += bytes;
  }

  std::size_t Finalize(std::uint64_t allocation_epoch, std::uint64_t generation,
                       std::uint32_t shard_id, std::uint32_t record_count,
                       unsigned worker_count) noexcept {
    assert(state_ != nullptr);
    assert(!state_->active_);
    std::byte* const data = state_->data_;
    const auto payload = std::span<const std::byte>(data + kBlockHeaderBytes,
                                                    state_->payload_bytes_);
    BlockHeader header{
        .magic_ = kBlockMagic,
        .allocation_epoch_ = allocation_epoch,
        .header_bytes_ = kBlockHeaderBytes,
        .block_bytes_ = kStorageBlockBytes,
        .writer_id_ = shard_id,
        .committed_bytes_ = static_cast<std::uint32_t>(kBlockHeaderBytes +
                                                       state_->payload_bytes_),
        .record_count_ = record_count,
        .max_lsn_ = 0,
        .header_sequence_ = 1,
        .checksum_ = 0,
        .layout_worker_count_ = worker_count,
        .kind_ = BlockKind::kCheckpointIndex,
        .reserved_ = {},
        .extent_index_ = shard_id,
        .extent_payload_bytes_ =
            static_cast<std::uint32_t>(state_->payload_bytes_),
        .extent_payload_checksum_ = Crc32c(payload),
        .reserved_runtime_ = {},
        .checkpoint_generation_ = generation,
    };
    std::fill_n(data, kBlockHeaderBytes, std::byte{0});
    EncodeBlockHeader(header, std::span<std::byte, kBlockHeaderSlotBytes>(
                                  data, kBlockHeaderSlotBytes));
    const std::size_t write_bytes =
        AlignDirect(kBlockHeaderBytes + state_->payload_bytes_);
    std::fill(data + kBlockHeaderBytes + state_->payload_bytes_,
              data + write_bytes, std::byte{0});
    return write_bytes;
  }

  absl::Status Start(Worker& worker, FixedFile file, std::uint64_t offset,
                     std::size_t write_bytes) {
    assert(state_ != nullptr);
    return state_->Start(worker, file, offset, write_bytes);
  }

  struct Awaiter {
    State* state_;

    bool await_ready() const noexcept { return state_->complete_; }

    bool await_suspend(std::coroutine_handle<> awaiting) noexcept {
      assert(!state_->complete_);
      assert(!state_->waiter_);
      state_->waiter_ = awaiting;
      return true;
    }

    absl::Status await_resume() {
      assert(state_->complete_);
      assert(state_->result_.has_value());
      state_->active_ = false;
      state_->complete_ = false;
      absl::Status result = std::move(*state_->result_);
      state_->result_.reset();
      return result;
    }
  };

  Awaiter Wait() noexcept {
    assert(state_ != nullptr);
    assert(state_->active_);
    return Awaiter{state_};
  }

 private:
  struct State final : bycorf::IoCompletion {
    State(RegisteredBufferPool& pool, std::uint16_t buffer_id)
        : data_(pool.write_buffer(buffer_id).data_),
          pool_(&pool),
          buffer_id_(buffer_id) {}

    ~State() override { pool_->ReleaseWriteBuffer(buffer_id_); }

    absl::Status Start(Worker& worker, FixedFile file, std::uint64_t offset,
                       std::size_t write_bytes) {
      assert(!active_);
      worker_ = &worker;
      file_ = file;
      offset_ = offset;
      retry_ = {};
      expected_bytes_ = write_bytes;
      active_ = true;
      complete_ = false;
      orphaned_ = false;
      waiter_ = {};
      result_.reset();
      // A failed builder can abandon this slot before the device responds.
      // Keep the request visible until the completion releases it.
      pending_.emplace(PendingDeviceWrites::Local());
      absl::Status submitted = Submit();
      if (!submitted.ok()) {
        pending_.reset();
        active_ = false;
      }
      return submitted;
    }

    absl::Status Submit() {
      FixedBuffer buffer = pool_->write_buffer(buffer_id_);
      buffer.size_ = expected_bytes_;
      return pool_->buffer_registered(buffer_id_)
                 ? worker_->SubmitWriteFixed(file_, buffer, offset_, this)
                 : worker_->SubmitWrite(file_, {data_, expected_bytes_},
                                        offset_, this);
    }

    void Complete(Worker& worker, int result, unsigned flags) override {
      (void)flags;
      assert(&worker == worker_);
      // The image stays unchanged until Wait() returns, and the checkpoint
      // root that makes it reachable is written after that.
      if (retry_.Handle(worker, result, StorageIoKind::kWrite, this,
                        [this] { return Submit(); }))
        return;
      if (result < 0) {
        Finish(absl::ErrnoToStatus(-result, "checkpoint write failed"));
        return;
      }
      const std::size_t bytes = static_cast<std::size_t>(result);
      worker.RecordStorageWriteCompletion(bytes);
      Finish(bytes == expected_bytes_
                 ? absl::OkStatus()
                 : absl::InternalError("short checkpoint block write"));
    }

    void Finish(absl::Status result) {
      pending_.reset();
      result_.emplace(std::move(result));
      complete_ = true;
      if (orphaned_) {
        delete this;
        return;
      }
      if (waiter_) worker_->Enqueue(std::exchange(waiter_, {}));
    }

    std::byte* data_ = nullptr;
    RegisteredBufferPool* pool_ = nullptr;
    std::uint16_t buffer_id_ = 0;
    std::size_t payload_bytes_ = 0;
    std::size_t expected_bytes_ = 0;
    Worker* worker_ = nullptr;
    std::uint64_t offset_ = 0;
    FixedFile file_{};
    RefusedIoRetry retry_;
    bool active_ = false;
    bool complete_ = false;
    bool orphaned_ = false;
    std::optional<PendingDeviceWrites::Scope> pending_;
    std::coroutine_handle<> waiter_{};
    std::optional<absl::Status> result_;
  };

  void Release() noexcept {
    if (state_ == nullptr) return;
    if (state_->active_ && !state_->complete_) {
      state_->orphaned_ = true;
      state_->waiter_ = {};
    } else {
      delete state_;
    }
    state_ = nullptr;
  }

  State* state_ = nullptr;
};

bool CheckpointBlockAllocated(
    const std::vector<std::unique_ptr<DeviceAllocator>>& allocators,
    std::uint64_t block_id) {
  const std::size_t device_index = DeviceIdForBlock(block_id);
  if (device_index >= allocators.size()) return false;
  const DeviceAllocator& allocator = *allocators[device_index];
  const std::uint32_t local = LocalBlockId(block_id);
  if (local < allocator.data_block_begin_ ||
      local / 8 >= allocator.scan_bitmap_.size()) {
    return false;
  }
  return (std::to_integer<unsigned>(allocator.scan_bitmap_[local / 8]) &
          (1U << (local % 8))) != 0;
}

absl::StatusOr<CheckpointChunkHeader> ValidateCheckpointChunk(
    const std::byte* data, const BlockHeader& block, std::uint64_t generation,
    unsigned worker_count, bool validate_payload) {
  BlockHeader reread{};
  if (!DecodeBlockHeaderPages(std::span<const std::byte, kBlockHeaderBytes>(
                                  data, kBlockHeaderBytes),
                              &reread) ||
      reread.allocation_epoch_ != block.allocation_epoch_ ||
      reread.kind_ != BlockKind::kCheckpointIndex ||
      reread.checkpoint_generation_ != generation ||
      reread.layout_worker_count_ != worker_count ||
      reread.extent_index_ != block.extent_index_ ||
      reread.extent_payload_bytes_ != block.extent_payload_bytes_ ||
      reread.extent_payload_checksum_ != block.extent_payload_checksum_ ||
      reread.record_count_ != block.record_count_) {
    return absl::InternalError("checkpoint header changed while reading");
  }
  if (block.extent_index_ >= worker_count ||
      block.extent_payload_bytes_ < sizeof(CheckpointChunkHeader) ||
      block.extent_payload_bytes_ > kExtentPayloadBytes ||
      block.committed_bytes_ !=
          kBlockHeaderBytes + block.extent_payload_bytes_) {
    return absl::InternalError("invalid checkpoint block bounds");
  }
  const auto payload = std::span<const std::byte>(data + kBlockHeaderBytes,
                                                  block.extent_payload_bytes_);
  if (validate_payload && Crc32c(payload) != block.extent_payload_checksum_) {
    return absl::InternalError("checkpoint payload checksum mismatch");
  }
  CheckpointChunkHeader chunk{};
  std::memcpy(&chunk, payload.data(), sizeof(chunk));
  if (chunk.magic_ != kCheckpointChunkMagic ||
      chunk.version_ != kCheckpointWireVersion ||
      chunk.header_bytes_ != sizeof(chunk) || chunk.generation_ != generation ||
      chunk.shard_id_ != block.extent_index_ ||
      chunk.entry_count_ != block.record_count_ ||
      chunk.layout_tag_ != kCheckpointLayoutTag ||
      (chunk.kind_ != CheckpointChunkKind::kIndexEntries &&
       chunk.kind_ != CheckpointChunkKind::kBlockAccounting &&
       chunk.kind_ != CheckpointChunkKind::kIndexCapacity &&
       chunk.kind_ != CheckpointChunkKind::kObjectFragment &&
       chunk.kind_ != CheckpointChunkKind::kIndirectReferences)) {
    return absl::InternalError("invalid checkpoint chunk header");
  }
  return chunk;
}

}  // namespace

// A checkpoint reader alternates two of these slots. Each slot submits the
// header immediately and chains the payload read from that completion, so the
// next block remains in flight while the worker decodes the current block.
// The buffer belongs to the worker's maintenance pool. If a decoder abandons
// prefetch on corruption, completion reclaims State and drops its in-flight
// count; startup drains that count before another phase reuses the buffer.
class StorageEngine::Impl::CheckpointPrefetchSlot {
  struct State;

 public:
  using Result = absl::StatusOr<std::optional<BlockHeader>>;
  enum class ReadKind { kPrefix, kCapacity, kBody, kReferences };

  CheckpointPrefetchSlot() = default;
  CheckpointPrefetchSlot(const CheckpointPrefetchSlot&) = delete;
  CheckpointPrefetchSlot& operator=(const CheckpointPrefetchSlot&) = delete;
  ~CheckpointPrefetchSlot() { Release(); }

  absl::Status Initialize(FixedBuffer buffer, bool registered,
                          std::atomic<unsigned>& in_flight) {
    assert(state_ == nullptr);
    if (buffer.data_ == nullptr || buffer.size_ < kStorageBlockBytes) {
      return absl::FailedPreconditionError(
          "checkpoint prefetch requires an initialized maintenance read "
          "buffer");
    }
    State* state = new (std::nothrow) State(buffer, registered, in_flight);
    if (state == nullptr) {
      return absl::ResourceExhaustedError(
          "failed to allocate checkpoint prefetch state");
    }
    state_ = state;
    return absl::OkStatus();
  }

  void Start(WorkerStore& reader, std::uint64_t block_id, ReadKind kind) {
    assert(state_ != nullptr);
    assert(!state_->active_);
    state_->Start(reader, block_id, kind);
  }

  struct Awaiter {
    State* state_;

    bool await_ready() const noexcept { return state_->complete_; }

    bool await_suspend(std::coroutine_handle<> awaiting) noexcept {
      assert(!state_->complete_);
      assert(!state_->waiter_);
      state_->waiter_ = awaiting;
      return true;
    }

    Result await_resume() {
      assert(state_->complete_);
      assert(state_->result_.has_value());
      state_->active_ = false;
      state_->complete_ = false;
      Result result = std::move(*state_->result_);
      state_->result_.reset();
      return result;
    }
  };

  Awaiter Wait() noexcept {
    assert(state_ != nullptr);
    assert(state_->active_);
    return Awaiter{state_};
  }

  std::byte* data() const noexcept {
    assert(state_ != nullptr);
    return state_->data_;
  }

 private:
  struct State final : bycorf::IoCompletion {
    State(FixedBuffer buffer, bool registered, std::atomic<unsigned>& in_flight)
        : data_(buffer.data_),
          buffer_index_(buffer.index_),
          // SPDK may delegate this image to a different qpair worker. Fixed
          // ring indices are meaningful only for local io_uring submissions.
          registered_(registered && !bycorf::SpdkStorageEnabled()),
          in_flight_(&in_flight) {}

    void Start(WorkerStore& reader, std::uint64_t block_id, ReadKind kind) {
      engine_ = reader.engine_;
      block_id_ = block_id;
      const auto [file_id, offset] = engine_->FileOffset(block_id);
      worker_ = reader.worker_;
      file_ = reader.files_[file_id];
      offset_ = offset;
      generation_ = engine_->checkpoint_root_.generation_;
      worker_count_ = engine_->worker_count_;
      kind_ = kind;
      phase_ = Phase::kHeader;
      retry_ = {};
      active_ = true;
      complete_ = false;
      orphaned_ = false;
      waiter_ = {};
      result_.reset();
      in_flight_->fetch_add(1, std::memory_order_relaxed);
      absl::Status submitted = Submit();
      if (!submitted.ok()) Finish(std::move(submitted));
    }

    void Complete(Worker& worker, int result, unsigned flags) override {
      (void)flags;
      assert(&worker == worker_);
      if (retry_.Handle(worker, result, StorageIoKind::kRead, this,
                        [this] { return Submit(); }))
        return;
      LAVIK_FAULT_INJECT(
          if (phase_ == Phase::kPayload &&
              ((kind_ == ReadKind::kBody &&
                LAVIK_FAULT_MATCHES("LAVIK_FAIL_CHECKPOINT_BODY_READ", "1")) ||
               (kind_ == ReadKind::kPrefix &&
                LAVIK_FAULT_MATCHES("LAVIK_FAIL_CHECKPOINT_PREFIX_READ", "1"))))
              result = -EIO;);
      if (result < 0) {
        Finish(absl::ErrnoToStatus(-result, "checkpoint read failed"));
        return;
      }
      const std::size_t bytes = static_cast<std::size_t>(result);
      worker.RecordStorageReadCompletion(bytes);
      const std::size_t expected =
          phase_ == Phase::kHeader ? kBlockHeaderBytes : payload_read_bytes_;
      if (bytes != expected) {
        Finish(absl::InternalError(phase_ == Phase::kHeader
                                       ? "short checkpoint header read"
                                       : "short checkpoint payload read"));
        return;
      }
      if (phase_ == Phase::kPayload) {
        Finish(std::optional<BlockHeader>{header_});
        return;
      }

      BlockHeader header{};
      if (!DecodeBlockHeaderPages(std::span<const std::byte, kBlockHeaderBytes>(
                                      data_, kBlockHeaderBytes),
                                  &header) ||
          header.kind_ != BlockKind::kCheckpointIndex ||
          header.checkpoint_generation_ != generation_ ||
          header.layout_worker_count_ != worker_count_) {
        // The discovery bitmap can retain blocks from an interrupted
        // generation. Do not spend a full-block read on a non-matching header.
        Finish(std::optional<BlockHeader>{});
        return;
      }
      header_ = header;
      payload_read_bytes_ =
          kind_ == ReadKind::kPrefix
              ? AlignDirect(kBlockHeaderBytes + sizeof(CheckpointChunkHeader))
              : AlignDirect(header.committed_bytes_);
      phase_ = Phase::kPayload;
      retry_ = {};
      absl::Status submitted = Submit();
      if (!submitted.ok()) {
        Finish(std::move(submitted));
        return;
      }
    }

    absl::Status Submit() {
      const std::size_t bytes =
          phase_ == Phase::kHeader ? kBlockHeaderBytes : payload_read_bytes_;
      return SubmitStorageRead(
          *worker_, file_,
          {.data_ = data_, .size_ = bytes, .index_ = buffer_index_},
          registered_, offset_, this);
    }

    void Finish(Result result) {
      // A failed decoder can abandon this slot before or after completion.
      // Record device errors before releasing the in-flight count so fallback
      // cannot recycle a bad block after reading only its valid header.
      if (!result.ok()) engine_->NoteReadError(block_id_, result.status());
      result_.emplace(std::move(result));
      complete_ = true;
      auto* in_flight = in_flight_;
      if (orphaned_) {
        delete this;
      } else if (waiter_) {
        worker_->Enqueue(std::exchange(waiter_, {}));
      }
      // Publish only after all access to the borrowed image has ended, even
      // when this completion was delegated to another worker's SPDK qpair.
      in_flight->fetch_sub(1, std::memory_order_release);
    }

    enum class Phase : std::uint8_t { kHeader, kPayload };

    std::byte* data_ = nullptr;
    std::uint16_t buffer_index_ = 0;
    bool registered_ = false;
    std::atomic<unsigned>* in_flight_;
    Worker* worker_ = nullptr;
    FixedFile file_{};
    std::uint64_t offset_ = 0;
    std::uint64_t generation_ = 0;
    unsigned worker_count_ = 0;
    std::size_t payload_read_bytes_ = 0;
    BlockHeader header_{};
    Phase phase_ = Phase::kHeader;
    RefusedIoRetry retry_;
    bool active_ = false;
    bool complete_ = false;
    bool orphaned_ = false;
    Impl* engine_ = nullptr;
    std::uint64_t block_id_ = 0;
    ReadKind kind_ = ReadKind::kPrefix;
    std::coroutine_handle<> waiter_{};
    std::optional<Result> result_;
  };

  void Release() noexcept {
    if (state_ == nullptr) return;
    if (state_->active_ && !state_->complete_) {
      // Completion owns the state from here. Clearing waiter_ prevents a
      // shutdown-destroyed recovery coroutine from being resumed later.
      state_->orphaned_ = true;
      state_->waiter_ = {};
    } else {
      delete state_;
    }
    state_ = nullptr;
  }

  State* state_ = nullptr;
};

Task<absl::Status> StorageEngine::Impl::DrainCheckpointReads(
    WorkerStore& store) {
  // A corrupt checkpoint can leave the next header/payload read in flight.
  // Barriers rendezvous decoder tasks, not their orphaned I/O completions.
  // This startup-only wait also precedes cold-scan and maintenance reuse.
  while (store.checkpoint_reads_in_flight_.load(std::memory_order_acquire) !=
         0) {
    auto status =
        co_await bycorf::SleepFor(*store.worker_, std::chrono::milliseconds(1));
    if (!status.ok()) co_return status;
  }
  co_return absl::OkStatus();
}

Task<absl::Status> StorageEngine::Impl::PersistCheckpointRootOnDeviceLocal(
    std::size_t device_index, const CheckpointRoot& root) {
  DeviceAllocator& allocator = *device_allocators_[device_index];
  assert(bycorf::ThisWorker().id_ == allocator.owner_);
  if (epoch_metadata_failed_.load(std::memory_order_acquire)) {
    co_return absl::FailedPreconditionError(
        "checkpoint-root metadata writer is stopped after an IO failure");
  }
  co_await allocator.mutex_.Lock();
  UnlockGuard unlock(&allocator.mutex_, stores_[allocator.owner_]->worker_);
  if (epoch_metadata_failed_.load(std::memory_order_acquire)) {
    co_return absl::FailedPreconditionError(
        "checkpoint-root metadata writer is stopped after an IO failure");
  }

  const std::array<std::uint64_t, 4> values{
      root.generation_, root.consumed_generation_, root.block_count_,
      root.entry_count_};
  for (std::size_t i = 0; i < values.size(); ++i) {
    allocator.epoch_values_[kCheckpointGenerationIndex + i] = values[i];
  }
  const std::size_t byte_offset =
      kCheckpointGenerationIndex * sizeof(std::uint64_t);
  const std::size_t page_index = byte_offset / kMetadataPagePayloadBytes;
  const std::size_t page_byte_offset = page_index * kMetadataPagePayloadBytes;
  const std::size_t payload_bytes = std::min(
      kMetadataPagePayloadBytes, kEpochMetadataBytes - page_byte_offset);
  WorkerStore& store = *stores_[allocator.owner_];
  FixedBuffer buffer = allocator.metadata_write_buffer_;
  buffer.size_ = kDirectIoAlignment;
  const MetadataPageState current = allocator.epoch_pages_[page_index];
  const std::uint8_t next_slot = current.active_slot_ == 0 ? 1 : 0;
  const std::uint64_t next_page_generation = current.generation_ + 1;
  std::span<std::byte, kDirectIoAlignment> output(buffer.data_,
                                                  kDirectIoAlignment);
  EncodeMetadataPage(
      MetadataPageKind::kEpochs, static_cast<std::uint32_t>(page_index),
      next_page_generation,
      std::span<const std::byte>(
          reinterpret_cast<const std::byte*>(allocator.epoch_values_.data()) +
              page_byte_offset,
          payload_bytes),
      output);
  const StorageDevice& device = devices_[device_index];
  auto written = co_await WriteStorageBuffer(
      *store.worker_, store.files_[device.file_index_], output,
      store.buffers_.workspace_registered(buffer), buffer,
      MetadataPageSlotOffset(kEpochMetadataOffset, page_index, next_slot));
  if (!written.ok() || *written != kDirectIoAlignment) {
    epoch_metadata_failed_.store(true, std::memory_order_release);
    LatchRuntimeFailure();
    co_return written.ok()
        ? absl::InternalError("short checkpoint-root metadata write")
        : written.status();
  }
  absl::Status synced = co_await SyncStorageFile(
      *store.worker_, store.files_[device.file_index_]);
  if (!synced.ok()) {
    epoch_metadata_failed_.store(true, std::memory_order_release);
    LatchRuntimeFailure();
    co_return synced;
  }
  allocator.epoch_pages_[page_index] = {.generation_ = next_page_generation,
                                        .active_slot_ = next_slot};
  const std::size_t first = page_byte_offset / sizeof(std::uint64_t);
  const std::size_t count = payload_bytes / sizeof(std::uint64_t);
  for (std::size_t i = 0; i < count; ++i) {
    allocator.durable_epoch_values_[first + i] =
        allocator.epoch_values_[first + i];
  }
  co_return absl::OkStatus();
}

Task<absl::Status> StorageEngine::Impl::PersistCheckpointRoot(
    const CheckpointRoot& root) {
  for (std::size_t device_index = 0; device_index < devices_.size();
       ++device_index) {
    const bycorf::WorkerId owner = device_allocators_[device_index]->owner_;
    absl::Status status;
    if (owner == bycorf::ThisWorker().id_) {
      status = co_await PersistCheckpointRootOnDeviceLocal(device_index, root);
    } else {
      status = co_await bycorf::SubmitTaskTo(
          owner, [this, device_index, root]() -> Task<absl::Status> {
            co_return co_await PersistCheckpointRootOnDeviceLocal(device_index,
                                                                  root);
          });
    }
    if (!status.ok()) co_return status;
  }
  checkpoint_root_ = root;
  epoch_values_[kCheckpointGenerationIndex] = root.generation_;
  epoch_values_[kCheckpointConsumedGenerationIndex] = root.consumed_generation_;
  epoch_values_[kCheckpointBlockCountIndex] = root.block_count_;
  epoch_values_[kCheckpointEntryCountIndex] = root.entry_count_;
  co_return absl::OkStatus();
}

Task<absl::Status> StorageEngine::Impl::BuildShutdownCheckpointShard(
    WorkerStore& store, std::uint64_t generation) {
  CheckpointShardResult& result = checkpoint_shards_[store.worker_->id()];
  result = {};
  std::array<CheckpointWriteSlot, 2> write_slots;
  for (CheckpointWriteSlot& slot : write_slots) {
    absl::Status initialized = slot.Initialize(store.buffers_);
    if (!initialized.ok()) co_return initialized;
  }
  std::size_t payload_slot = 0;
  CheckpointWriteSlot* payload = &write_slots[payload_slot];

  auto submit_payload =
      [this, &store, generation, &result, &write_slots, &payload_slot,
       &payload](std::uint32_t record_count) -> Task<absl::Status> {
    auto reserved =
        co_await AllocateBlock(store, AllocationPurpose::kShutdownMetadata);
    if (!reserved.ok()) co_return reserved.status();
    const std::size_t write_bytes =
        payload->Finalize(reserved->allocation_epoch_, generation,
                          store.worker_->id(), record_count, worker_count_);
    const auto [file_id, block_offset] = FileOffset(reserved->block_id_);
    absl::Status submitted = payload->Start(
        *store.worker_, store.files_[file_id], block_offset, write_bytes);
    if (!submitted.ok()) co_return submitted;
    result.blocks_.push_back(reserved->block_id_);
    LAVIK_FAULT_INJECT(
        if (LAVIK_FAULT_MATCHES("LAVIK_FAIL_CHECKPOINT_AFTER_SUBMIT", "1")) {
          co_return absl::InternalError(
              "injected checkpoint failure after write submission");
        });

    payload_slot = (payload_slot + 1) % write_slots.size();
    payload = &write_slots[payload_slot];
    if (payload->active()) {
      absl::Status completed = co_await payload->Wait();
      if (!completed.ok()) co_return completed;
    }
    payload->Clear();
    co_return absl::OkStatus();
  };

  // Every logical index is represented, including empty ones. Besides making
  // a missing or duplicate directory entry detectable before installation,
  // this keeps the startup allocation decision independent of whatever entry
  // chunks happen to share a physical checkpoint block.
  CheckpointChunkHeader capacity_chunk{
      .generation_ = generation,
      .shard_id_ = static_cast<std::uint32_t>(store.worker_->id()),
      .kind_ = CheckpointChunkKind::kIndexCapacity,
      .digest_seed_ = CurrentDigestSeed(),
      // Transaction ids also name object incarnations and revisions. Records
      // of deleted objects keep them on disk, so they must not be reused.
      .sequence_ =
          tx::TxRuntime::Get()->next_txid_.load(std::memory_order_relaxed) - 1,
  };
  payload->AppendPod(capacity_chunk);
  std::uint32_t capacity_entries = 0;
  for (const WorkerStore::PartitionStore& partition : store.partitions_) {
    for (std::uint8_t db_id = 0; db_id < kLogicalDatabaseCount; ++db_id) {
      payload->AppendPod(CheckpointCapacityEntry{
          // Keep the fixed 16-DB capacity table compatible with cold and
          // checkpoint recovery in either server mode.
          .entry_count_ =
              db_id < options_.database_count_ && partition.indexes_.Get(db_id)
                  ? partition.indexes_[db_id].size()
                  : 0,
          .mutation_sequence_ = partition.mutation_sequence_,
          .partition_id_ = partition.id_,
          .db_id_ = db_id,
      });
      ++capacity_entries;
    }
  }
  auto* capacity_header =
      reinterpret_cast<CheckpointChunkHeader*>(payload->payload().data());
  capacity_header->entry_count_ = capacity_entries;
  absl::Status submitted = co_await submit_payload(capacity_entries);
  if (!submitted.ok()) co_return submitted;

  CheckpointChunkHeader chunk{
      .generation_ = generation,
      .shard_id_ = static_cast<std::uint32_t>(store.worker_->id()),
      .digest_seed_ = CurrentDigestSeed()};
  payload->AppendPod(chunk);
  std::uint32_t chunk_entries = 0;
  absl::flat_hash_map<std::uint64_t, RecoveryLiveReference> extent_identities;

  auto flush_chunk = [&store, generation, &payload, &chunk_entries,
                      &submit_payload]() -> Task<absl::Status> {
    auto* header =
        reinterpret_cast<CheckpointChunkHeader*>(payload->payload().data());
    header->entry_count_ = chunk_entries;
    absl::Status submitted = co_await submit_payload(chunk_entries);
    if (!submitted.ok()) co_return submitted;
    CheckpointChunkHeader next{
        .generation_ = generation,
        .shard_id_ = static_cast<std::uint32_t>(store.worker_->id()),
        .digest_seed_ = CurrentDigestSeed()};
    payload->AppendPod(next);
    chunk_entries = 0;
    co_return absl::OkStatus();
  };

  std::uint64_t fragment_sequence = 0;
  auto account_extents =
      [&extent_identities](const ExtentManifest& refs) -> absl::Status {
    if (!refs) return absl::OkStatus();
    for (std::size_t i = 0; i < refs->size(); ++i) {
      const auto& e = refs->at(i);
      RecoveryLiveReference identity{
          .block_id_ = e.block_id_,
          .allocation_epoch_ = e.allocation_epoch_,
          .bytes_ = e.payload_bytes_,
          .extent_ = true,
          .extent_payload_bytes_ = e.payload_bytes_,
          .extent_index_ = static_cast<std::uint32_t>(i),
          .extent_payload_checksum_ = e.payload_checksum_};
      auto [pos, inserted] =
          extent_identities.try_emplace(e.block_id_, identity);
      if (!inserted) {
        const auto& old = pos->second;
        if (old.allocation_epoch_ != identity.allocation_epoch_ ||
            old.extent_payload_bytes_ != identity.extent_payload_bytes_ ||
            old.extent_index_ != identity.extent_index_ ||
            old.extent_payload_checksum_ != identity.extent_payload_checksum_ ||
            identity.bytes_ >
                std::numeric_limits<std::uint32_t>::max() - old.bytes_)
          return absl::DataLossError(
              "conflicting checkpoint extent identities");
        pos->second.bytes_ += identity.bytes_;
      }
    }
    return absl::OkStatus();
  };
  // Small objects share stream chunks; a large key/directory spans chunks.
  // This avoids reserving an 8 MiB physical block for every grouped key.
  std::vector<std::byte> object_stream;
  constexpr std::size_t stream_capacity =
      kExtentPayloadBytes - sizeof(CheckpointChunkHeader);
  auto flush_object_stream = [&]() -> Task<absl::Status> {
    if (object_stream.empty()) co_return absl::OkStatus();
    if (chunk_entries != 0) {
      auto status = co_await flush_chunk();
      if (!status.ok()) co_return status;
    }
    payload->Clear();
    payload->AppendPod(CheckpointChunkHeader{
        .generation_ = generation,
        .shard_id_ = static_cast<std::uint32_t>(store.worker_->id()),
        .kind_ = CheckpointChunkKind::kObjectFragment,
        .entry_count_ = 1,
        .digest_seed_ = CurrentDigestSeed(),
        .sequence_ = ++fragment_sequence});
    payload->AppendBytes(object_stream.data(), object_stream.size());
    auto status = co_await submit_payload(1);
    if (!status.ok()) co_return status;
    payload->AppendPod(chunk);
    object_stream.clear();
    co_return absl::OkStatus();
  };
  auto append_object_stream =
      [&](std::span<const std::byte> bytes) -> Task<absl::Status> {
    while (!bytes.empty()) {
      const auto count =
          std::min(bytes.size(), stream_capacity - object_stream.size());
      object_stream.insert(object_stream.end(), bytes.begin(),
                           bytes.begin() + count);
      bytes = bytes.subspan(count);
      if (object_stream.size() == stream_capacity) {
        auto status = co_await flush_object_stream();
        if (!status.ok()) co_return status;
      }
    }
    co_return absl::OkStatus();
  };
  auto write_object = [&](WorkerStore::PartitionStore& partition,
                          std::uint8_t db, std::string_view key,
                          const RecordLocation& location,
                          const ExtentManifest& extents) -> Task<absl::Status> {
    GroupedObject::Handle object;
    std::string root;
    if (location.grouped()) {
      auto found = partition.grouped_objects_[db].Lookup(
          key, GroupedObjectVersion{
                   .root_ = location,
                   .db_epoch_ = DbEpoch(db),
                   .replication_epoch_ = partition.replication_epoch_,
                   .index_generation_ = partition.grouped_generations_[db]});
      if (!found.ok()) co_return found.status();
      object = std::move(*found);
      if (!object)
        co_return absl::DataLossError("checkpoint grouped root has no view");
      auto encoded =
          object->is_ordered()
              ? EncodeOrderedCollectionRoot(object->ordered_directory().root())
              : EncodeGroupedHashRoot(object->directory().root());
      if (!encoded.ok()) co_return encoded.status();
      root = std::move(*encoded);
    }
    const std::size_t prefix_bytes =
        sizeof(CheckpointObjectHeader) + key.size() + root.size() +
        (extents ? extents->size() * sizeof(ExtentRef) : 0);
    std::size_t total = prefix_bytes;
    if (object)
      object->ForEachRecord([&](auto, const auto&, const auto& refs, bool) {
        total += sizeof(CheckpointGroupHeader) +
                 (refs ? refs->size() * sizeof(ExtentRef) : 0);
      });
    // The frozen view is stable across fragment writes. Stream the frame
    // directly into the shared chunk instead of duplicating a whole key and
    // directory while the online index is still resident.
    // Repeated small group appends can otherwise grow the vector past the
    // fragment limit and keep both allocations during the last resize.
    if (total > stream_capacity / 2) object_stream.reserve(stream_capacity);
    const std::uint64_t object_size = total;
    CheckpointObjectHeader header{
        .location = SaveLocation(location),
        .digest = ComputeDigest(key),
        .groups = object ? object->record_count() : 0,
        .key_bytes = static_cast<std::uint32_t>(key.size()),
        .extent_count =
            static_cast<std::uint32_t>(extents ? extents->size() : 0),
        .root_bytes = static_cast<std::uint32_t>(root.size()),
        .partition = partition.id_,
        .db = db};
    auto status = account_extents(extents);
    if (!status.ok()) co_return status;
    for (auto part :
         {std::as_bytes(std::span(&object_size, 1)),
          std::as_bytes(std::span(&header, 1)), std::as_bytes(std::span(key)),
          extents ? std::as_bytes(std::span(*extents))
                  : std::span<const std::byte>{},
          std::as_bytes(std::span(root))}) {
      status = co_await append_object_stream(part);
      if (!status.ok()) co_return status;
    }
    // A group and its bounded manifest fit in an empty fragment. Stop the
    // synchronous visitor before the first record that would overflow, then
    // resume at that ordinal after the write. Never borrow an entry over IO.
    static_assert(sizeof(CheckpointGroupHeader) +
                      kMaxStringExtents * sizeof(ExtentRef) <=
                  stream_capacity);
    std::size_t written = prefix_bytes;
    std::size_t consumed = 0;
    while (consumed < header.groups) {
      const bool full = object->VisitRecordsUntil(
          [&](auto id, const auto& value, const auto& refs, bool retired) {
            if (refs && refs->size() > kMaxStringExtents) {
              status =
                  absl::DataLossError("checkpoint group manifest too large");
              return true;
            }
            const auto bytes = sizeof(CheckpointGroupHeader) +
                               (refs ? refs->size() * sizeof(ExtentRef) : 0);
            if (bytes > stream_capacity - object_stream.size()) return true;
            const auto physical = MaterializeIndexLocation(value);
            if (physical.tx_tagged()) {
              status = absl::FailedPreconditionError(
                  "checkpoint group still transaction-tagged");
              return true;
            }
            CheckpointGroupHeader group{
                .location = SaveLocation(physical),
                .id = id.prefix_,
                .extent_count =
                    static_cast<std::uint32_t>(refs ? refs->size() : 0),
                .bits = id.bits_,
                .retired = static_cast<std::uint8_t>(retired)};
            if (object->is_ordered() && IsOrderedPageId(id)) {
              const auto* route =
                  object->ordered_directory().FindRecord(id.prefix_);
              if (!route) {
                status =
                    absl::DataLossError("checkpoint ordered route missing");
                return true;
              }
              group.previous = route->previous_;
              group.next = route->next_;
              group.lsn = route->lsn_;
              group.encoded_bytes = route->encoded_bytes_;
              group.min_score = route->min_score_;
              group.max_score = route->max_score_;
            } else {
              const auto& directory = object->directory();
              const RecoveredGroupedRecord* route = nullptr;
              if (retired) {
                const auto it = directory.retired_groups().find(id);
                if (it != directory.retired_groups().end()) route = &it->second;
              } else {
                const auto it = directory.groups().find(id.prefix_);
                if (it != directory.groups().end()) route = &it->second;
              }
              if (!route) {
                status = absl::DataLossError("checkpoint prefix route missing");
                return true;
              }
              group.lsn = route->lsn_;
              group.encoded_bytes = route->encoded_bytes_;
            }
            status = account_extents(refs);
            if (!status.ok()) return true;
            auto append = [&](auto values) {
              auto data = std::as_bytes(values);
              object_stream.insert(object_stream.end(), data.begin(),
                                   data.end());
            };
            append(std::span(&group, 1));
            if (refs) append(std::span(*refs));
            written += bytes;
            ++consumed;
            return false;
          },
          consumed);
      if (!status.ok()) co_return status;
      if (!full) break;
      status = co_await flush_object_stream();
      if (!status.ok()) co_return status;
    }
    if (written != total || consumed != header.groups)
      co_return absl::InternalError(
          "checkpoint object size changed during freeze");
    ++result.entry_count_;
    co_return absl::OkStatus();
  };

  for (WorkerStore::PartitionStore& partition : store.partitions_) {
    for (std::uint8_t db_id = 0; db_id < options_.database_count_; ++db_id) {
      if (!partition.indexes_.Get(db_id)) continue;
      RecordIndex& index = partition.indexes_[db_id];
      RecordIndex::StableScanCursor cursor;
      bool exhausted = false;
      while (!exhausted) {
        RecordIndex::Entry* entry = nullptr;
        exhausted = index.ScanStableWhile(
            &cursor, [&entry](RecordIndex::Entry& candidate) {
              entry = &candidate;
              return false;
            });
        if (entry == nullptr) continue;
        const RecordLocation location = MaterializeIndexLocation(*entry);
        if (location.tx_tagged()) {
          co_return absl::FailedPreconditionError(
              "shutdown transaction cleanup left a transaction-tagged index "
              "winner");
        }
        const ExtentManifest extents = ExtentsFor(store, entry);
        std::string key;
        if (entry->key_complete()) {
          key = entry->CopyKey();
        } else {
          auto loaded = co_await LoadOutOfIndexKey(store, location,
                                                   entry->logical_key_size());
          if (!loaded.ok()) co_return loaded.status();
          key = std::move(*loaded);
        }
        if (key.size() > std::numeric_limits<std::uint32_t>::max()) {
          co_return absl::ResourceExhaustedError("checkpoint key is too large");
        }
        if (location.grouped() || location.key_indirect()) {
          auto written =
              co_await write_object(partition, db_id, key, location, extents);
          if (!written.ok()) co_return written;
          continue;
        }
        const std::size_t extent_count =
            extents == nullptr ? 0 : extents->size();
        if (extent_count > std::numeric_limits<std::uint32_t>::max()) {
          co_return absl::ResourceExhaustedError(
              "checkpoint extent manifest is too large");
        }
        const bool has_expiry = location.expire_at_ms_ != 0;
        const std::size_t entry_bytes =
            sizeof(CheckpointEntryHeader) +
            (has_expiry ? sizeof(std::uint64_t) : 0) + key.size() +
            extent_count * sizeof(ExtentRef);
        if (entry_bytes > kExtentPayloadBytes - sizeof(CheckpointChunkHeader)) {
          co_return absl::ResourceExhaustedError(
              "one checkpoint index entry exceeds a storage block");
        }
        if (payload->size() + entry_bytes > kExtentPayloadBytes) {
          absl::Status flushed = co_await flush_chunk();
          if (!flushed.ok()) co_return flushed;
        }
        std::uint8_t flags = 0;
        if (location.external()) flags |= kExternal;
        if (location.key_indirect()) flags |= kKeyIndirect;
        if (location.shielding()) flags |= kShielding;
        if (location.unclaimed()) flags |= kUnclaimed;
        if (has_expiry) flags |= kHasExpiry;
        CheckpointEntryHeader encoded{
            .digest_ = ComputeDigest(key),
            .mutation_sequence_ = location.mutation_sequence_,
            .block_and_epoch_low_ =
                location.block_id() | ((location.allocation_epoch() &
                                        kCheckpointAllocationEpochLowMask)
                                       << RecordLocation::kBlockIdBits),
            .location_metadata_ = EncodeCheckpointLocationMetadata(
                location.record_offset(), location.total_disk_bytes(),
                location.block_owner(), db_id, location.kind(),
                location.value_type(), flags),
            .allocation_epoch_high_ = static_cast<std::uint32_t>(
                location.allocation_epoch() >>
                RecordLocation::kAllocationEpochLowBits),
            .logical_size_ = location.logical_size_,
            .key_extent_partition_ = EncodeCheckpointKeyExtentPartition(
                static_cast<std::uint32_t>(key.size()),
                static_cast<std::uint32_t>(extent_count), partition.id_),
        };
        payload->AppendPod(encoded);
        if (has_expiry) {
          payload->AppendPod(location.expire_at_ms_);
        }
        payload->AppendBytes(key.data(), key.size());
        if (extents != nullptr) {
          payload->AppendBytes(extents->data(),
                               extents->size() * sizeof(ExtentRef));
          for (std::size_t extent_index = 0; extent_index < extents->size();
               ++extent_index) {
            const ExtentRef& extent = extents->at(extent_index);
            RecoveryLiveReference identity{
                .block_id_ = extent.block_id_,
                .allocation_epoch_ = extent.allocation_epoch_,
                .bytes_ = extent.payload_bytes_,
                .extent_ = true,
                .extent_payload_bytes_ = extent.payload_bytes_,
                .extent_index_ = static_cast<std::uint32_t>(extent_index),
                .extent_payload_checksum_ = extent.payload_checksum_,
            };
            auto [position, inserted] =
                extent_identities.try_emplace(extent.block_id_, identity);
            if (!inserted) {
              const RecoveryLiveReference& existing = position->second;
              if (existing.allocation_epoch_ != identity.allocation_epoch_ ||
                  existing.extent_payload_bytes_ !=
                      identity.extent_payload_bytes_ ||
                  existing.extent_index_ != identity.extent_index_ ||
                  existing.extent_payload_checksum_ !=
                      identity.extent_payload_checksum_ ||
                  identity.bytes_ > std::numeric_limits<std::uint32_t>::max() -
                                        position->second.bytes_) {
                co_return absl::InternalError(
                    "checkpoint has inconsistent extent identities");
              }
              position->second.bytes_ += identity.bytes_;
            }
          }
        }
        ++chunk_entries;
        ++result.entry_count_;
      }
    }
  }
  absl::Status streamed = co_await flush_object_stream();
  if (!streamed.ok()) co_return streamed;
  absl::Status flushed = co_await flush_chunk();
  if (!flushed.ok()) co_return flushed;

  payload->Clear();
  CheckpointChunkHeader accounting_chunk{
      .generation_ = generation,
      .shard_id_ = static_cast<std::uint32_t>(store.worker_->id()),
      .kind_ = CheckpointChunkKind::kBlockAccounting,
      .digest_seed_ = CurrentDigestSeed(),
  };
  payload->AppendPod(accounting_chunk);
  chunk_entries = 0;
  auto flush_accounting_chunk = [&store, generation, &payload, &chunk_entries,
                                 &submit_payload]() -> Task<absl::Status> {
    auto* header =
        reinterpret_cast<CheckpointChunkHeader*>(payload->payload().data());
    header->entry_count_ = chunk_entries;
    absl::Status submitted = co_await submit_payload(chunk_entries);
    if (!submitted.ok()) co_return submitted;
    CheckpointChunkHeader next{
        .generation_ = generation,
        .shard_id_ = static_cast<std::uint32_t>(store.worker_->id()),
        .kind_ = CheckpointChunkKind::kBlockAccounting,
        .digest_seed_ = CurrentDigestSeed(),
    };
    payload->AppendPod(next);
    chunk_entries = 0;
    co_return absl::OkStatus();
  };

  const std::uint16_t owner = static_cast<std::uint16_t>(store.worker_->id());
  for (std::size_t device_index = 0; device_index < devices_.size();
       ++device_index) {
    const StorageDevice& device = devices_[device_index];
    std::vector<BlockState>& states = device_block_states_[device_index];
    for (std::size_t slot = 0; slot < states.size(); ++slot) {
      BlockState& state = states[slot];
      if (state.owner_.load(std::memory_order_acquire) != owner ||
          !state.allocated_ || state.live_bytes_ == 0) {
        continue;
      }
      // Extent ownership is reassigned from the physical block id during
      // recovery and need not match the key-index shard. Their sparse
      // accounting is emitted from the manifests below instead.
      // KeyRecords and their extents are accounted by the existing UUID
      // recovery pass. Do not install a second absolute charge here.
      if (state.kind_ == BlockKind::kPayloadExtent ||
          state.kind_ == BlockKind::kIndirectKeys)
        continue;
      const std::uint64_t block_id = MakeBlockId(
          device.id_,
          static_cast<std::uint32_t>(slot + device.data_block_begin_));
      CheckpointAccountingEntry entry{
          .block_id_ = block_id,
          .allocation_epoch_ = state.allocation_epoch_,
          .live_bytes_ = state.live_bytes_,
          .owner_ = owner,
      };
      if (state.kind_ != BlockKind::kRecords) {
        co_return absl::FailedPreconditionError(
            "checkpoint accounting found a live non-record block");
      }
      if (payload->size() + sizeof(entry) > kExtentPayloadBytes) {
        flushed = co_await flush_accounting_chunk();
        if (!flushed.ok()) co_return flushed;
      }
      payload->AppendPod(entry);
      ++chunk_entries;
      ++result.accounting_entry_count_;
    }
  }
  for (const auto& [block_id, identity] : extent_identities) {
    CheckpointAccountingEntry entry{
        .block_id_ = block_id,
        .allocation_epoch_ = identity.allocation_epoch_,
        .live_bytes_ = identity.bytes_,
        .extent_payload_bytes_ = identity.extent_payload_bytes_,
        .extent_index_ = identity.extent_index_,
        .extent_payload_checksum_ = identity.extent_payload_checksum_,
        // The block-header scan determines the current physical owner.
        .owner_ = kUnownedBlock,
        .extent_ = 1,
    };
    if (payload->size() + sizeof(entry) > kExtentPayloadBytes) {
      flushed = co_await flush_accounting_chunk();
      if (!flushed.ok()) co_return flushed;
    }
    payload->AppendPod(entry);
    ++chunk_entries;
    ++result.accounting_entry_count_;
  }
  flushed = co_await flush_accounting_chunk();
  if (!flushed.ok()) co_return flushed;
  payload->Clear();
  CheckpointChunkHeader dependencies{
      .generation_ = generation,
      .shard_id_ = static_cast<std::uint32_t>(store.worker_->id()),
      .kind_ = CheckpointChunkKind::kIndirectReferences,
      .digest_seed_ = CurrentDigestSeed()};
  payload->AppendPod(dependencies);
  std::uint32_t references = 0;
  auto flush_references = [&]() -> Task<absl::Status> {
    reinterpret_cast<CheckpointChunkHeader*>(payload->payload().data())
        ->entry_count_ = references;
    auto status = co_await submit_payload(references);
    if (!status.ok()) co_return status;
    payload->AppendPod(dependencies);
    references = 0;
    co_return absl::OkStatus();
  };
  // Retain references from obsolete/aborted records too. Their original UUID
  // must remain resolvable if a later boot falls back to ordinary scanning.
  for (const auto& [block, refs] : store.indirect_key_references_) {
    for (const auto& [offset, pin] : refs) {
      if (payload->size() + sizeof(CheckpointIndirectReference) >
          kExtentPayloadBytes) {
        auto status = co_await flush_references();
        if (!status.ok()) co_return status;
      }
      payload->AppendPod(
          CheckpointIndirectReference{.block_id_ = block.first,
                                      .allocation_epoch_ = block.second,
                                      .key_id_ = pin->key_->id_,
                                      .record_offset_ = offset});
      ++references;
    }
  }
  if (references != 0) {
    flushed = co_await flush_references();
    if (!flushed.ok()) co_return flushed;
  }
  for (CheckpointWriteSlot& slot : write_slots) {
    if (!slot.active()) continue;
    absl::Status completed = co_await slot.Wait();
    if (!completed.ok()) co_return completed;
  }
  co_return absl::OkStatus();
}

Task<absl::Status> StorageEngine::Impl::PersistCheckpointBitmapOnDeviceLocal(
    std::size_t device_index, std::vector<std::uint64_t> block_ids) {
  DeviceAllocator& allocator = *device_allocators_[device_index];
  assert(bycorf::ThisWorker().id_ == allocator.owner_);
  co_await allocator.mutex_.Lock();
  UnlockGuard unlock(&allocator.mutex_, stores_[allocator.owner_]->worker_);

  // Startup clears the shared pages only after archive repair. Shutdown
  // may take them over only after every dirty allocation has drained.
  if (options_.archive_ &&
      shutdown_flush_requested_.load(std::memory_order_acquire) &&
      (allocator.failed_ || !IsZero(allocator.checkpoint_bitmap_)))
    co_return absl::FailedPreconditionError(
        "archive bitmap still in use at checkpoint publication");

  std::vector<std::byte> desired(allocator.checkpoint_bitmap_.size(),
                                 std::byte{0});
  for (const std::uint64_t block_id : block_ids) {
    if (DeviceIndexForBlock(block_id) != device_index) {
      co_return absl::InternalError(
          "checkpoint bitmap received a block from another device");
    }
    const std::uint32_t local = LocalBlockId(block_id);
    if (local < allocator.data_block_begin_ || local / 8 >= desired.size() ||
        !BitmapBit(allocator, local)) {
      co_return absl::InternalError(
          "checkpoint bitmap references an unallocated block");
    }
    desired[local / 8] |= static_cast<std::byte>(1U << (local % 8));
  }

  std::vector<std::size_t> dirty_pages;
  for (std::size_t page_index = 0;
       page_index < allocator.checkpoint_bitmap_pages_.size(); ++page_index) {
    const std::size_t byte_offset = page_index * kMetadataPagePayloadBytes;
    const std::size_t payload_bytes =
        std::min(kMetadataPagePayloadBytes, desired.size() - byte_offset);
    if (!allocator.checkpoint_bitmap_valid_ ||
        std::memcmp(desired.data() + byte_offset,
                    allocator.checkpoint_bitmap_.data() + byte_offset,
                    payload_bytes) != 0) {
      dirty_pages.push_back(page_index);
    }
  }
  WorkerStore& store = *stores_[allocator.owner_];
  FixedBuffer buffer = allocator.metadata_write_buffer_;
  buffer.size_ = kDirectIoAlignment;
  const StorageDevice& device = devices_[device_index];
  const std::uint64_t base_offset =
      CheckpointBitmapMetadataOffset(device.capacity_blocks_);
  std::vector<MetadataPageState> committed;
  committed.reserve(dirty_pages.size());
  for (const std::size_t page_index : dirty_pages) {
    const std::size_t byte_offset = page_index * kMetadataPagePayloadBytes;
    const std::size_t payload_bytes =
        std::min(kMetadataPagePayloadBytes, desired.size() - byte_offset);
    const MetadataPageState current =
        allocator.checkpoint_bitmap_pages_[page_index];
    if (current.generation_ == UINT64_MAX)
      co_return absl::ResourceExhaustedError("bitmap generation exhausted");
    const std::uint8_t next_slot = current.active_slot_ == 0 ? 1 : 0;
    const std::uint64_t next_generation = current.generation_ + 1;
    std::span<std::byte, kDirectIoAlignment> output(buffer.data_,
                                                    kDirectIoAlignment);
    EncodeMetadataPage(
        MetadataPageKind::kCheckpointBitmap,
        static_cast<std::uint32_t>(page_index), next_generation,
        std::span<const std::byte>(desired.data() + byte_offset, payload_bytes),
        output);
    auto written = co_await WriteStorageBuffer(
        *store.worker_, store.files_[device.file_index_], output,
        store.buffers_.workspace_registered(buffer), buffer,
        MetadataPageSlotOffset(base_offset, page_index, next_slot));
    if (!written.ok() || *written != kDirectIoAlignment) {
      allocator.checkpoint_bitmap_valid_ = false;
      co_return written.ok()
          ? absl::InternalError("short checkpoint-bitmap metadata write")
          : written.status();
    }
    committed.push_back(
        {.generation_ = next_generation, .active_slot_ = next_slot});
  }
  // All shard builders rendezvous before publication reaches this function.
  // This namespace/file barrier therefore covers their completed checkpoint
  // block writes together with the bitmap pages above. It is still required
  // when the bitmap is unchanged: reused block ids may contain a new
  // generation whose data has not otherwise crossed a durability barrier.
  absl::Status synced = co_await SyncStorageFile(
      *store.worker_, store.files_[device.file_index_]);
  if (!synced.ok()) {
    allocator.checkpoint_bitmap_valid_ = false;
    co_return synced;
  }
  for (std::size_t i = 0; i < dirty_pages.size(); ++i) {
    allocator.checkpoint_bitmap_pages_[dirty_pages[i]] = committed[i];
  }
  allocator.checkpoint_bitmap_ = std::move(desired);
  allocator.checkpoint_bitmap_valid_ = true;
  co_return absl::OkStatus();
}

Task<absl::Status> StorageEngine::Impl::PersistCheckpointBitmap(
    std::span<const std::uint64_t> block_ids) {
  std::vector<std::vector<std::uint64_t>> by_device(devices_.size());
  for (const std::uint64_t block_id : block_ids) {
    by_device[DeviceIndexForBlock(block_id)].push_back(block_id);
  }
  for (std::size_t device_index = 0; device_index < devices_.size();
       ++device_index) {
    const bycorf::WorkerId owner = device_allocators_[device_index]->owner_;
    absl::Status status;
    if (owner == bycorf::ThisWorker().id_) {
      status = co_await PersistCheckpointBitmapOnDeviceLocal(
          device_index, std::move(by_device[device_index]));
    } else {
      status = co_await bycorf::SubmitTaskTo(
          owner,
          [this, device_index,
           blocks = std::move(
               by_device[device_index])]() mutable -> Task<absl::Status> {
            co_return co_await PersistCheckpointBitmapOnDeviceLocal(
                device_index, std::move(blocks));
          });
    }
    if (!status.ok()) co_return status;
  }
  co_return absl::OkStatus();
}

Task<absl::Status> StorageEngine::Impl::PublishShutdownCheckpoint(
    std::uint64_t generation) {
  std::uint64_t entry_count = 0;
  std::vector<std::uint64_t> blocks;
  for (const CheckpointShardResult& shard : checkpoint_shards_) {
    if (!shard.status_.ok()) co_return shard.status_;
    entry_count += shard.entry_count_;
    blocks.insert(blocks.end(), shard.blocks_.begin(), shard.blocks_.end());
  }
  if (blocks.size() < 3 * worker_count_) {
    co_return absl::InternalError(
        "checkpoint bitmap does not contain all chunk kinds for every worker");
  }
  std::sort(blocks.begin(), blocks.end());
  if (std::adjacent_find(blocks.begin(), blocks.end()) != blocks.end()) {
    co_return absl::InternalError(
        "checkpoint bitmap contains a duplicate block");
  }
  absl::Status bitmap = co_await PersistCheckpointBitmap(blocks);
  if (!bitmap.ok()) co_return bitmap;
  CheckpointRoot root{
      .generation_ = generation,
      .consumed_generation_ = checkpoint_root_.consumed_generation_,
      .block_count_ = blocks.size(),
      .entry_count_ = entry_count,
  };
  co_return co_await PersistCheckpointRoot(root);
}

Task<absl::Status> StorageEngine::Impl::DiscoverCheckpoint(
    WorkerStore& store, CheckpointLoadResult* result) {
  assert(result != nullptr);
  *result = {};
  result->saw_shards_.resize(worker_count_, false);
  result->saw_accounting_shards_.resize(worker_count_, false);
  result->capacity_chunks_by_shard_.resize(worker_count_, 0);
  if (!checkpoint_active_.load(std::memory_order_acquire)) {
    co_return absl::OkStatus();
  }

  std::vector<std::uint64_t> next_device_offsets(devices_.size());
  std::uint64_t device_linear_begin = 0;
  for (std::size_t device_index = 0; device_index < devices_.size();
       ++device_index) {
    const StorageDevice& device = devices_[device_index];
    if (bycorf::SpdkStorageEnabled()) {
      const auto& owners = device_owners_[device_index];
      const auto owner =
          std::lower_bound(owners.begin(), owners.end(), store.worker_->id());
      next_device_offsets[device_index] =
          owner == owners.end() || *owner != store.worker_->id()
              ? device.data_block_count_
              : static_cast<std::uint64_t>(owner - owners.begin());
    } else {
      next_device_offsets[device_index] =
          (store.worker_->id() + worker_count_ -
           device_linear_begin % worker_count_) %
          worker_count_;
    }
    device_linear_begin += device.data_block_count_;
  }

  std::vector<std::uint64_t> candidates;
  while (true) {
    bool scanned_block = false;
    for (std::size_t device_index = 0; device_index < devices_.size();
         ++device_index) {
      const DeviceAllocator& allocator = *device_allocators_[device_index];
      const StorageDevice& device = devices_[device_index];
      std::uint64_t& next_device_offset = next_device_offsets[device_index];
      if (next_device_offset >= device.data_block_count_) continue;
      const std::uint64_t device_offset = next_device_offset;
      if (bycorf::SpdkStorageEnabled()) {
        next_device_offset += device_owners_[device_index].size();
      } else {
        next_device_offset += worker_count_;
      }
      scanned_block = true;
      const std::uint32_t local =
          static_cast<std::uint32_t>(device.data_block_begin_ + device_offset);
      if ((std::to_integer<unsigned>(allocator.checkpoint_bitmap_[local / 8]) &
           (1U << (local % 8))) == 0) {
        continue;
      }
      const std::uint64_t block_id = MakeBlockId(device.id_, local);
      if (CheckpointBlockAllocated(device_allocators_, block_id)) {
        candidates.push_back(block_id);
      }
    }
    if (!scanned_block) break;
  }

  std::array<CheckpointPrefetchSlot, 2> prefetch;
  constexpr std::array kinds{MaintenanceReadKind::kDefrag,
                             MaintenanceReadKind::kTxCleaner};
  for (std::size_t i = 0; i < prefetch.size(); ++i) {
    const auto buffer = store.buffers_.maintenance_read_buffer(kinds[i]);
    absl::Status initialized = prefetch[i].Initialize(
        buffer, store.buffers_.workspace_registered(buffer),
        store.checkpoint_reads_in_flight_);
    if (!initialized.ok()) co_return initialized;
  }
  using ReadKind = CheckpointPrefetchSlot::ReadKind;

  std::vector<std::uint64_t> capacity_blocks;
  if (!candidates.empty())
    prefetch[0].Start(store, candidates[0], ReadKind::kPrefix);
  LAVIK_FAULT_INJECT(
      if (!candidates.empty() &&
          LAVIK_FAULT_MATCHES("LAVIK_FAIL_CHECKPOINT_PREFETCH_AFTER_SUBMIT",
                              "discovery")) {
        co_return absl::InternalError(
            "injected checkpoint discovery failure after read submission");
      });
  for (std::size_t index = 0; index < candidates.size(); ++index) {
    CheckpointPrefetchSlot& current = prefetch[index % prefetch.size()];
    auto candidate = co_await current.Wait();
    if (!candidate.ok()) co_return candidate.status();
    if (index + 1 < candidates.size()) {
      prefetch[(index + 1) % prefetch.size()].Start(
          store, candidates[index + 1], ReadKind::kPrefix);
    }
    if (!candidate->has_value()) continue;
    auto chunk = ValidateCheckpointChunk(current.data(), **candidate,
                                         checkpoint_root_.generation_,
                                         worker_count_, false);
    if (!chunk.ok()) co_return chunk.status();
    if (!result->digest_seed_.has_value()) {
      result->digest_seed_ = chunk->digest_seed_;
    } else if (*result->digest_seed_ != chunk->digest_seed_) {
      co_return absl::InternalError(
          "checkpoint blocks disagree on the digest seed");
    }
    result->blocks_.push_back(candidates[index]);
    if (chunk->kind_ == CheckpointChunkKind::kIndexCapacity) {
      capacity_blocks.push_back(candidates[index]);
    } else {
      result->discovered_body_blocks_.push_back(
          {.sequence_ = chunk->sequence_,
           .block_id_ = candidates[index],
           .shard_id_ = static_cast<std::uint16_t>(chunk->shard_id_)});
    }
  }

  if (!capacity_blocks.empty()) {
    prefetch[0].Start(store, capacity_blocks[0], ReadKind::kCapacity);
  }
  for (std::size_t index = 0; index < capacity_blocks.size(); ++index) {
    CheckpointPrefetchSlot& current = prefetch[index % prefetch.size()];
    auto candidate = co_await current.Wait();
    if (!candidate.ok()) co_return candidate.status();
    if (index + 1 < capacity_blocks.size()) {
      prefetch[(index + 1) % prefetch.size()].Start(
          store, capacity_blocks[index + 1], ReadKind::kCapacity);
    }
    if (!candidate->has_value()) {
      co_return absl::InternalError(
          "checkpoint capacity header changed after discovery");
    }
    const BlockHeader& block = **candidate;
    auto chunk = ValidateCheckpointChunk(current.data(), block,
                                         checkpoint_root_.generation_,
                                         worker_count_, true);
    if (!chunk.ok()) co_return chunk.status();
    if (chunk->kind_ != CheckpointChunkKind::kIndexCapacity) {
      co_return absl::InternalError(
          "checkpoint capacity chunk changed kind after discovery");
    }
    if (!result->digest_seed_.has_value() ||
        chunk->digest_seed_ != *result->digest_seed_) {
      co_return absl::InternalError(
          "checkpoint capacity digest seed changed after discovery");
    }
    const std::size_t entries_bytes =
        block.extent_payload_bytes_ - sizeof(CheckpointChunkHeader);
    if (entries_bytes != static_cast<std::size_t>(chunk->entry_count_) *
                             sizeof(CheckpointCapacityEntry)) {
      co_return absl::InternalError("invalid checkpoint capacity chunk size");
    }
    AtomicMax(&recovery_max_txid_, chunk->sequence_);
    const std::byte* cursor =
        current.data() + kBlockHeaderBytes + sizeof(CheckpointChunkHeader);
    for (std::uint32_t entry_index = 0; entry_index < chunk->entry_count_;
         ++entry_index) {
      CheckpointCapacityEntry entry{};
      std::memcpy(&entry, cursor, sizeof(entry));
      cursor += sizeof(entry);
      if (entry.partition_id_ >= kLogicalStorageShards ||
          entry.db_id_ >= kLogicalDatabaseCount ||
          entry.partition_id_ % worker_count_ != block.extent_index_ ||
          std::any_of(entry.reserved_.begin(), entry.reserved_.end(),
                      [](std::uint8_t byte) { return byte != 0; })) {
        co_return absl::InternalError("invalid checkpoint capacity entry");
      }
      result->index_capacities_.push_back(
          {.entry_count_ = entry.entry_count_,
           .mutation_sequence_ = entry.mutation_sequence_,
           .partition_id_ = entry.partition_id_,
           .shard_id_ = static_cast<std::uint16_t>(block.extent_index_),
           .db_id_ = entry.db_id_});
    }
    ++result->capacity_chunks_by_shard_[block.extent_index_];
  }
  co_return absl::OkStatus();
}

Task<absl::Status> StorageEngine::Impl::PrepareCheckpointIndexes() {
  assert(bycorf::ThisWorker().id_ == 0);
  constexpr std::uint64_t kMissing = std::numeric_limits<std::uint64_t>::max();
  std::vector<std::uint64_t> expected(
      static_cast<std::size_t>(kLogicalStorageShards) * kLogicalDatabaseCount,
      kMissing);
  std::vector<std::uint64_t> sequences(kLogicalStorageShards, 0);
  std::vector<std::uint32_t> capacity_chunks(worker_count_, 0);
  std::vector<std::vector<CheckpointBodyBlock>> body_blocks_by_owner(
      worker_count_);
  std::optional<DigestSeed> checkpoint_digest_seed;
  std::uint64_t discovered_blocks = 0;
  std::uint64_t declared_entries = 0;

  for (const CheckpointLoadResult& loaded : checkpoint_load_results_) {
    if (!loaded.status_.ok()) co_return loaded.status_;
    if (loaded.digest_seed_.has_value()) {
      if (!checkpoint_digest_seed.has_value()) {
        checkpoint_digest_seed = loaded.digest_seed_;
      } else if (*checkpoint_digest_seed != *loaded.digest_seed_) {
        co_return absl::InternalError(
            "checkpoint scanners disagree on the digest seed");
      }
    }
    if (std::numeric_limits<std::uint64_t>::max() - discovered_blocks <
        loaded.blocks_.size()) {
      co_return absl::InternalError("checkpoint block total overflows");
    }
    discovered_blocks += loaded.blocks_.size();
    for (const CheckpointBodyBlock& body : loaded.discovered_body_blocks_) {
      if (body.shard_id_ >= worker_count_) {
        co_return absl::InternalError(
            "checkpoint body block has an invalid owner");
      }
      body_blocks_by_owner[body.shard_id_].push_back(body);
    }
    for (unsigned shard = 0; shard < worker_count_; ++shard) {
      if (std::numeric_limits<std::uint32_t>::max() - capacity_chunks[shard] <
          loaded.capacity_chunks_by_shard_[shard]) {
        co_return absl::InternalError("checkpoint capacity total overflows");
      }
      capacity_chunks[shard] += loaded.capacity_chunks_by_shard_[shard];
    }
    for (const CheckpointIndexCapacity& capacity : loaded.index_capacities_) {
      if (capacity.partition_id_ >= kLogicalStorageShards ||
          capacity.db_id_ >= kLogicalDatabaseCount ||
          capacity.partition_id_ % worker_count_ != capacity.shard_id_) {
        co_return absl::InternalError("invalid checkpoint capacity owner");
      }
      const std::size_t slot =
          static_cast<std::size_t>(capacity.partition_id_) *
              kLogicalDatabaseCount +
          capacity.db_id_;
      if (expected[slot] != kMissing) {
        co_return absl::InternalError(
            "checkpoint repeats an index capacity entry");
      }
      expected[slot] = capacity.entry_count_;
      sequences[capacity.partition_id_] = std::max(
          sequences[capacity.partition_id_], capacity.mutation_sequence_);
      if (std::numeric_limits<std::uint64_t>::max() - declared_entries <
          capacity.entry_count_) {
        co_return absl::InternalError("checkpoint capacity sum overflows");
      }
      declared_entries += capacity.entry_count_;
    }
  }
  if (discovered_blocks != checkpoint_root_.block_count_) {
    co_return absl::InternalError("checkpoint block count mismatch");
  }
  if (!checkpoint_digest_seed.has_value()) {
    co_return absl::InternalError("checkpoint omits the digest seed");
  }
  if (std::any_of(capacity_chunks.begin(), capacity_chunks.end(),
                  [](std::uint32_t count) { return count != 1; })) {
    co_return absl::InternalError(
        "checkpoint must contain one capacity chunk per worker");
  }
  if (std::find(expected.begin(), expected.end(), kMissing) != expected.end()) {
    co_return absl::InternalError("checkpoint omits an index capacity entry");
  }
  if (declared_entries != checkpoint_root_.entry_count_) {
    co_return absl::InternalError("checkpoint capacity entry count mismatch");
  }

  // No recovered key has been hashed yet. Publish the seed before owners pass
  // the capacity-ready barrier and begin constructing their local indexes.
  RestoreDigestSeed(*checkpoint_digest_seed);

  for (unsigned owner = 0; owner < worker_count_; ++owner) {
    std::vector<std::array<std::uint64_t, kLogicalDatabaseCount>> capacities(
        stores_[owner]->partitions_.size());
    for (std::size_t partition_index = 0; partition_index < capacities.size();
         ++partition_index) {
      const std::uint16_t partition_id =
          static_cast<std::uint16_t>(owner + partition_index * worker_count_);
      auto& partition = stores_[owner]->partitions_[partition_index];
      partition.mutation_sequence_ =
          std::max(partition.mutation_sequence_, sequences[partition_id]);
      for (std::uint8_t db_id = 0; db_id < kLogicalDatabaseCount; ++db_id) {
        capacities[partition_index][db_id] =
            expected[static_cast<std::size_t>(partition_id) *
                         kLogicalDatabaseCount +
                     db_id];
      }
    }
    // Worker 0 is the sole writer until checkpoint_capacity_ready_barrier_.
    // It distributes only small descriptors here; each owner allocates its
    // large bucket arrays after the barrier so NUMA placement remains local
    // and all worker allocations can proceed concurrently.
    stores_[owner]->checkpoint_index_capacities_ = std::move(capacities);
    auto& bodies = body_blocks_by_owner[owner];
    std::stable_sort(
        bodies.begin(), bodies.end(),
        [](const auto& a, const auto& b) { return a.sequence_ < b.sequence_; });
    for (const auto& body : bodies)
      checkpoint_load_results_[owner].body_blocks_.push_back(body.block_id_);
  }
  co_return absl::OkStatus();
}

absl::Status StorageEngine::Impl::PreallocateCheckpointIndexes(
    WorkerStore& store) {
  assert(bycorf::ThisWorker().id_ == store.worker_->id());
  for (std::size_t partition_index = 0;
       partition_index < store.partitions_.size(); ++partition_index) {
    auto& partition = store.partitions_[partition_index];
    for (std::uint8_t db_id = 0; db_id < kLogicalDatabaseCount; ++db_id) {
      const std::uint64_t count =
          store.checkpoint_index_capacities_[partition_index][db_id];
      if (db_id >= options_.database_count_) {
        if (count != 0) {
          return absl::FailedPreconditionError(
              "checkpoint contains entries in a disabled database");
        }
        continue;
      }
      if (count == 0) continue;
      const auto activation = EnsureDatabaseIndexes(store, db_id);
      if (!activation.ok()) return activation;
      if (count > std::numeric_limits<std::size_t>::max() ||
          !partition.indexes_[db_id].PreallocateForExpectedSize(
              static_cast<std::size_t>(count))) {
        return absl::ResourceExhaustedError(
            "checkpoint index capacity exceeds address space");
      }
    }
  }
  return absl::OkStatus();
}

absl::Status StorageEngine::Impl::ValidateCheckpointIndexSizes(
    const WorkerStore& store) const {
  if (store.checkpoint_index_capacities_.size() != store.partitions_.size()) {
    return absl::InternalError("checkpoint index capacities were not prepared");
  }
  for (std::size_t partition_index = 0;
       partition_index < store.partitions_.size(); ++partition_index) {
    const auto& partition = store.partitions_[partition_index];
    for (std::uint8_t db_id = 0; db_id < kLogicalDatabaseCount; ++db_id) {
      const std::size_t size =
          db_id < options_.database_count_ && partition.indexes_.Get(db_id)
              ? partition.indexes_[db_id].size()
              : 0;
      if (size != store.checkpoint_index_capacities_[partition_index][db_id]) {
        return absl::InternalError(
            "checkpoint index size differs from declared capacity");
      }
    }
  }
  return absl::OkStatus();
}

Task<absl::Status> StorageEngine::Impl::LoadCheckpoint(
    WorkerStore& store, CheckpointLoadResult* result, CheckpointPass pass) {
  assert(result != nullptr);
  if (!checkpoint_active_.load(std::memory_order_acquire)) {
    co_return absl::OkStatus();
  }
  std::array<CheckpointPrefetchSlot, 2> prefetch;
  constexpr std::array kinds{MaintenanceReadKind::kDefrag,
                             MaintenanceReadKind::kTxCleaner};
  for (std::size_t i = 0; i < prefetch.size(); ++i) {
    const auto buffer = store.buffers_.maintenance_read_buffer(kinds[i]);
    absl::Status initialized = prefetch[i].Initialize(
        buffer, store.buffers_.workspace_registered(buffer),
        store.checkpoint_reads_in_flight_);
    if (!initialized.ok()) co_return initialized;
  }

  std::uint64_t fragment_sequence = 0, object_size = 0;
  CheckpointObjectFrame frame;
  auto install_object = [&]() -> absl::Status {
    auto decoded = DecodeCheckpointObject(
        frame, worker_count_, store.worker_->id(), options_.database_count_,
        [&](std::uint16_t partition_id, std::uint8_t db,
            const RecordLocation& location) {
          auto& partition = PartitionFor(store, partition_id);
          return GroupedObjectVersion{
              .root_ = location,
              .db_epoch_ = DbEpoch(db),
              .replication_epoch_ = partition.replication_epoch_,
              .index_generation_ = partition.grouped_generations_[db]};
        },
        store.record_index_entry_arena_);
    if (!decoded.ok()) return decoded.status();
    auto& object = *decoded;
    auto& partition = PartitionFor(store, object.header.partition);
    // The published view owns root metadata through global validation.
    // Only a failed checkpoint needs it again during the cold merge.
    RecoveryRecordView recovered{
        .digest_ = object.header.digest,
        .key_ = object.key,
        .db_id_ = object.header.db,
        .replication_epoch_ = partition.replication_epoch_,
        .location_ = object.location,
        .extents_ = &object.extents,
        .grouped_root_ = object.root ? &*object.root : nullptr,
        .checkpoint_snapshot_ = true};
    auto installed = ApplyRecoveredRecord(store, partition, recovered);
    if (!installed.ok()) return installed;
    if (object.object) {
      auto published = partition.grouped_objects_[object.header.db].Publish(
          object.key, nullptr, object.object);
      if (!published.ok()) return published;
      AtomicMax(&recovery_max_txid_, object.object->incarnation());
      AtomicMax(&recovery_max_txid_, object.object->revision());
    }
    ++result->entry_count_;
    frame.Reset();
    object_size = 0;
    return absl::OkStatus();
  };
  const bool attach = pass == CheckpointPass::kAttachReferences;
  const auto block_count =
      attach ? result->reference_blocks_.size() : result->body_blocks_.size();
  auto block_at = [result, attach](std::size_t index) {
    return attach ? result->reference_blocks_[index].block_id_
                  : result->body_blocks_[index];
  };
  auto decode_block = [this, &store, result, &fragment_sequence, &object_size,
                       &frame, &install_object,
                       attach](const std::byte* data, std::uint64_t block_id,
                               const BlockHeader& block) -> Task<absl::Status> {
    auto decoded_chunk = ValidateCheckpointChunk(
        data, block, checkpoint_root_.generation_, worker_count_, true);
    if (!decoded_chunk.ok()) co_return decoded_chunk.status();
    if (decoded_chunk->digest_seed_ != CurrentDigestSeed()) {
      co_return absl::InternalError(
          "checkpoint digest seed changed after discovery");
    }
    if (block.extent_index_ != store.worker_->id()) {
      co_return absl::InternalError(
          "checkpoint body block changed owner after discovery");
    }
    if (decoded_chunk->kind_ == CheckpointChunkKind::kIndexCapacity) {
      co_return absl::InternalError(
          "checkpoint capacity chunk reached the body decoder");
    }
    const std::byte* cursor = data + kBlockHeaderBytes;
    const std::byte* end = cursor + block.extent_payload_bytes_;
    CheckpointChunkHeader chunk = *decoded_chunk;
    cursor += sizeof(chunk);
    if (attach && chunk.kind_ != CheckpointChunkKind::kIndirectReferences)
      co_return absl::DataLossError("checkpoint UUID chunk changed kind");
    if (chunk.kind_ == CheckpointChunkKind::kIndirectReferences) {
      if (chunk.sequence_ != 0 ||
          static_cast<std::size_t>(end - cursor) !=
              static_cast<std::size_t>(chunk.entry_count_) *
                  sizeof(CheckpointIndirectReference))
        co_return absl::DataLossError("invalid checkpoint UUID references");
      for (std::uint32_t i = 0; i < chunk.entry_count_; ++i) {
        CheckpointIndirectReference ref;
        std::memcpy(&ref, cursor, sizeof(ref));
        cursor += sizeof(ref);
        if (ref.reserved_ != 0 || ref.allocation_epoch_ == 0 ||
            !RecordLocation::CanEncodeBlockIdentity(ref.block_id_,
                                                    ref.allocation_epoch_) ||
            ref.record_offset_ < kBlockHeaderBytes ||
            ref.record_offset_ >= kStorageBlockBytes ||
            ref.record_offset_ % kRecordAlignment != 0)
          co_return absl::DataLossError(
              "invalid checkpoint UUID reference identity");
        // Check all identities while a corrupt checkpoint can still fall
        // back. Only the second pass has a complete UUID registry. Its
        // current image stays pinned across remote lookups.
        if (!attach) continue;
        auto handle = co_await FindIndirectKey(ref.key_id_);
        if (!handle.ok()) co_return handle.status();
        auto& refs = store.indirect_key_references_[{ref.block_id_,
                                                     ref.allocation_epoch_}];
        if (!refs.emplace(ref.record_offset_,
                          PinIndirectKey(store.local_indirect_keys_, *handle))
                 .second)
          co_return absl::DataLossError("duplicate checkpoint UUID dependency");
      }
      if (!attach) result->reference_blocks_.push_back({block_id, block});
      co_return absl::OkStatus();
    }
    if (chunk.kind_ == CheckpointChunkKind::kObjectFragment) {
      if (chunk.sequence_ != ++fragment_sequence || chunk.entry_count_ != 1 ||
          cursor == end)
        co_return absl::DataLossError("invalid checkpoint fragment sequence");
      while (cursor != end) {
        if (object_size == 0) {
          const auto count = std::min<std::size_t>(
              sizeof(std::uint64_t) - frame.bytes.size(), end - cursor);
          frame.bytes.insert(frame.bytes.end(), cursor, cursor + count);
          cursor += count;
          if (frame.bytes.size() != sizeof(std::uint64_t)) continue;
          std::memcpy(&object_size, frame.bytes.data(), sizeof(object_size));
          // The complete checkpoint bounds any single frame before allocation.
          if (object_size < sizeof(CheckpointObjectHeader) ||
              object_size / kExtentPayloadBytes > checkpoint_root_.block_count_)
            co_return absl::DataLossError(
                "invalid checkpoint object frame size");
          frame.reservation =
              TryReserveMemory(AllocatorUsableSizeForRequest(object_size));
          if (!frame.reservation)
            co_return MemoryLimitError("OOM checkpoint object recovery");
          frame.bytes.clear();
          frame.bytes.reserve(object_size);
        }
        const auto count = std::min<std::size_t>(
            object_size - frame.bytes.size(), end - cursor);
        frame.bytes.insert(frame.bytes.end(), cursor, cursor + count);
        cursor += count;
        if (frame.bytes.size() == object_size) {
          auto status = install_object();
          if (!status.ok()) co_return status;
        }
      }
      co_return absl::OkStatus();
    }
    if (chunk.sequence_ != 0)
      co_return absl::DataLossError("unexpected checkpoint stream sequence");
    if (chunk.kind_ == CheckpointChunkKind::kBlockAccounting) {
      if (chunk.entry_count_ > static_cast<std::size_t>(end - cursor) /
                                   sizeof(CheckpointAccountingEntry) ||
          static_cast<std::size_t>(end - cursor) !=
              static_cast<std::size_t>(chunk.entry_count_) *
                  sizeof(CheckpointAccountingEntry)) {
        co_return absl::InternalError(
            "invalid checkpoint accounting chunk size");
      }
      for (std::uint32_t i = 0; i < chunk.entry_count_; ++i) {
        CheckpointAccountingEntry entry{};
        std::memcpy(&entry, cursor, sizeof(entry));
        cursor += sizeof(entry);
        if (entry.live_bytes_ == 0 || entry.allocation_epoch_ == 0 ||
            entry.extent_ > 1 ||
            (entry.extent_ && entry.owner_ != kUnownedBlock) ||
            (!entry.extent_ && (entry.owner_ != block.extent_index_ ||
                                entry.owner_ >= worker_count_)) ||
            entry.reserved_ != 0 || entry.reserved_tail_ != 0 ||
            !RecordLocation::CanEncodeBlockIdentity(entry.block_id_,
                                                    entry.allocation_epoch_) ||
            (entry.extent_ &&
             (entry.extent_payload_bytes_ == 0 ||
              entry.extent_payload_bytes_ > kExtentPayloadBytes)) ||
            (!entry.extent_ &&
             (entry.extent_payload_bytes_ != 0 || entry.extent_index_ != 0 ||
              entry.extent_payload_checksum_ != 0))) {
          co_return absl::InternalError("invalid checkpoint accounting entry");
        }
        RecoveryLiveReference reference{
            .block_id_ = entry.block_id_,
            .allocation_epoch_ = entry.allocation_epoch_,
            .bytes_ = entry.live_bytes_,
            .extent_ = entry.extent_ != 0,
            .replace_live_bytes_ = true,
            .extent_payload_bytes_ = entry.extent_payload_bytes_,
            .extent_index_ = entry.extent_index_,
            .extent_payload_checksum_ = entry.extent_payload_checksum_,
        };
        if (!result->live_by_block_.try_emplace(entry.block_id_, reference)
                 .second) {
          co_return absl::InternalError(
              "checkpoint accounting repeats a physical block");
        }
        ++result->accounting_entry_count_;
      }
      result->saw_accounting_shards_[block.extent_index_] = true;
      co_return absl::OkStatus();
    }
    if (chunk.entry_count_ > static_cast<std::size_t>(end - cursor) /
                                 sizeof(CheckpointEntryHeader)) {
      co_return absl::InternalError("invalid checkpoint index entry count");
    }
    result->saw_shards_[block.extent_index_] = true;
    const std::byte* const entries_begin = cursor;
    auto install_entries = [&]() -> absl::Status {
      const std::byte* entry_cursor = entries_begin;
      for (std::uint32_t i = 0; i < chunk.entry_count_; ++i) {
        if (static_cast<std::size_t>(end - entry_cursor) <
            sizeof(CheckpointEntryHeader)) {
          return absl::InternalError("checkpoint entry is truncated");
        }
        CheckpointEntryHeader entry{};
        std::memcpy(&entry, entry_cursor, sizeof(entry));
        const std::uint64_t entry_block_id =
            entry.block_and_epoch_low_ & RecordLocation::kBlockIdMask;
        const std::uint64_t allocation_epoch =
            (entry.block_and_epoch_low_ >> RecordLocation::kBlockIdBits) |
            (static_cast<std::uint64_t>(entry.allocation_epoch_high_)
             << RecordLocation::kAllocationEpochLowBits);
        const std::uint16_t block_owner =
            CheckpointBlockOwner(entry.location_metadata_);
        const std::uint8_t db_id = CheckpointDb(entry.location_metadata_);
        const RecordKind kind = CheckpointKind(entry.location_metadata_);
        const ValueType value_type =
            CheckpointValueType(entry.location_metadata_);
        const std::uint8_t flags = CheckpointFlags(entry.location_metadata_);
        const std::uint32_t record_offset =
            CheckpointRecordOffset(entry.location_metadata_);
        const std::uint32_t total_disk_bytes =
            CheckpointTotalDiskBytes(entry.location_metadata_);
        const std::uint32_t key_bytes =
            CheckpointKeyBytes(entry.key_extent_partition_);
        const std::uint32_t extent_count =
            CheckpointExtentCount(entry.key_extent_partition_);
        const std::uint16_t partition_id =
            CheckpointPartition(entry.key_extent_partition_);
        const bool has_expiry = (flags & kHasExpiry) != 0;
        const std::size_t fixed_bytes =
            sizeof(entry) + (has_expiry ? sizeof(std::uint64_t) : 0);
        if ((entry.location_metadata_ & ~kCheckpointLocationMetadataMask) !=
                0 ||
            db_id >= options_.database_count_ || block_owner >= worker_count_ ||
            (flags & ~(kExternal | kKeyIndirect | kShielding | kUnclaimed |
                       kHasExpiry)) != 0 ||
            (kind != RecordKind::kValue && kind != RecordKind::kTombstone) ||
            (kind == RecordKind::kTombstone &&
             value_type != ValueType::kNone) ||
            (kind == RecordKind::kValue && (value_type < ValueType::kString ||
                                            value_type > ValueType::kStream)) ||
            entry.logical_size_ > RecordIndexValue::kLogicalSizeMask ||
            record_offset < kBlockHeaderBytes || total_disk_bytes == 0 ||
            static_cast<std::uint64_t>(record_offset) + total_disk_bytes >
                kStorageBlockBytes ||
            partition_id >= kLogicalStorageShards ||
            partition_id % worker_count_ != block.extent_index_ ||
            fixed_bytes > static_cast<std::size_t>(end - entry_cursor) ||
            key_bytes >
                static_cast<std::size_t>(end - entry_cursor) - fixed_bytes ||
            extent_count > (static_cast<std::size_t>(end - entry_cursor) -
                            fixed_bytes - key_bytes) /
                               sizeof(ExtentRef)) {
          return absl::InternalError("invalid checkpoint entry");
        }
        const std::size_t entry_bytes =
            fixed_bytes + key_bytes +
            static_cast<std::size_t>(extent_count) * sizeof(ExtentRef);
        std::uint64_t expire_at_ms = 0;
        if (has_expiry) {
          std::memcpy(&expire_at_ms, entry_cursor + sizeof(entry),
                      sizeof(expire_at_ms));
          if (expire_at_ms == 0) {
            return absl::InternalError("checkpoint expiry extension is zero");
          }
        }
        const char* key_data =
            reinterpret_cast<const char*>(entry_cursor + fixed_bytes);
        const std::string_view key(key_data, key_bytes);
        const bool external = (flags & kExternal) != 0;
        const bool key_indirect = (flags & kKeyIndirect) != 0;
        if (key_indirect != (key_bytes > kInlineKeyMaxBytes) ||
            external != (extent_count != 0) ||
            !RecordLocation::CanEncodeBlockIdentity(entry_block_id,
                                                    allocation_epoch)) {
          return absl::InternalError("invalid checkpoint record location");
        }
        ExtentManifest extents;
        if (extent_count != 0) {
          auto mutable_extents =
              std::make_shared<std::vector<ExtentRef>>(extent_count);
          std::memcpy(mutable_extents->data(),
                      entry_cursor + fixed_bytes + key_bytes,
                      extent_count * sizeof(ExtentRef));
          extents = std::move(mutable_extents);
        }
        const RecordLocation location(
            entry_block_id, entry.mutation_sequence_, allocation_epoch,
            expire_at_ms, entry.logical_size_,
            RecordLocation::PackedMetadata::Encode(
                record_offset, total_disk_bytes, block_owner, external,
                key_indirect, (flags & kShielding) != 0,
                /*unclaimed=*/false, false, kind, value_type));
        auto& partition = PartitionFor(store, partition_id);
        if (!partition.indexes_.Get(db_id)) {
          return absl::InternalError(
              "checkpoint entry has no declared database capacity");
        }
        RecordIndex::Entry* installed =
            partition.indexes_[db_id].InsertNew(entry.digest_, key, location);
        if (installed == nullptr) {
          return absl::ResourceExhaustedError(
              "checkpoint index entry capacity exhausted");
        }

        // A frozen checkpoint has exactly one final winner per key. Direct
        // insertion skips cold-scan version arbitration while publishing the
        // same owner-local accounting as ordinary recovery insertion.
        partition.mutation_sequence_ =
            std::max(partition.mutation_sequence_, location.mutation_sequence_);
        AddFullSyncCoverageEntry(partition, db_id, key.size());
        if (location.external()) {
          store.external_manifests_.insert_or_assign(installed,
                                                     std::move(extents));
        }
        if (location.kind() == RecordKind::kValue) {
          ++partition.live_key_count_[db_id];
          ++store.live_key_count_[db_id];
          if (location.expire_at_ms_ != 0) {
            ++partition.expiring_key_count_[db_id];
          }
        }
        entry_cursor += entry_bytes;
      }
      if (entry_cursor != end) {
        return absl::InternalError("checkpoint chunk has trailing bytes");
      }
      return absl::OkStatus();
    };

    // Payload CRC is already validated before this loop. Validated entries are
    // installed directly into its final index; if a later entry is invalid,
    // normal checkpoint fallback retains the valid prefix and merges the
    // authoritative record scan into it. The pinned block remains alive until
    // its final string_view has been copied.
    absl::Status installed = install_entries();
    if (!installed.ok()) co_return installed;
    result->entry_count_ += chunk.entry_count_;
    co_return absl::OkStatus();
  };

  auto reader_for = [this, &store](std::uint64_t block_id) {
    const auto shard = static_cast<std::uint16_t>(store.worker_->id());
    if (!bycorf::SpdkStorageEnabled()) return shard;
    const auto& owners = device_owners_[DeviceIndexForBlock(block_id)];
    if (std::binary_search(owners.begin(), owners.end(), shard)) return shard;
    return owners[block_id % owners.size()];
  };
  const auto kind = attach ? CheckpointPrefetchSlot::ReadKind::kReferences
                           : CheckpointPrefetchSlot::ReadKind::kBody;
  auto start_prefetch = [&store, &reader_for, kind](
                            CheckpointPrefetchSlot& slot,
                            std::uint64_t block_id) {
    // Preserve the local double-buffered path. A changed controller topology
    // needs a remote read, which is awaited below before the slot is decoded
    // or reused. Only the I/O worker accesses its completion state until the
    // awaited handoff back to the shard.
    if (reader_for(block_id) != store.worker_->id()) return;
    slot.Start(store, block_id, kind);
  };
  if (block_count != 0) start_prefetch(prefetch[0], block_at(0));
  LAVIK_FAULT_INJECT(if (store.checkpoint_reads_in_flight_.load(
                             std::memory_order_relaxed) != 0 &&
                         LAVIK_FAULT_MATCHES(
                             "LAVIK_FAIL_CHECKPOINT_PREFETCH_AFTER_SUBMIT",
                             attach ? "references" : "body")) {
    co_return absl::InternalError(
        attach ? "injected checkpoint UUID replay failure after read submission"
               : "injected checkpoint body failure after read submission");
  });
  std::size_t remote_reads = 0;
  for (std::size_t index = 0; index < block_count; ++index) {
    CheckpointPrefetchSlot& current = prefetch[index % prefetch.size()];
    const std::uint64_t block_id = block_at(index);
    const auto reader = reader_for(block_id);
    CheckpointPrefetchSlot::Result candidate;
    if (reader == store.worker_->id()) {
      candidate = co_await current.Wait();
    } else {
      ++remote_reads;
      // Only I/O moves to a worker with a qpair. The original shard retains
      // its index and fragment stream, and SubmitTaskTo returns before it
      // touches the DMA buffer or completion state again. No decoded keys
      // cross workers and the durable checkpoint format is unchanged.
      candidate = co_await bycorf::SubmitTaskTo(
          reader,
          [this, reader, block_id, kind,
           &current]() -> Task<CheckpointPrefetchSlot::Result> {
            current.Start(*stores_[reader], block_id, kind);
            co_return co_await current.Wait();
          });
    }
    if (!candidate.ok()) co_return candidate.status();
    if (index + 1 < block_count) {
      start_prefetch(prefetch[(index + 1) % prefetch.size()],
                     block_at(index + 1));
    }
    if (!candidate->has_value()) {
      co_return absl::InternalError(
          "checkpoint body header changed after discovery");
    }
    // On replay compare the reread header and payload CRC with the
    // originally validated chunk, even if the new image is self-consistent.
    const auto& expected =
        attach ? result->reference_blocks_[index].header_ : **candidate;
    if (expected.committed_bytes_ != (**candidate).committed_bytes_)
      co_return absl::DataLossError("checkpoint UUID chunk changed length");
    absl::Status decoded =
        co_await decode_block(current.data(), block_id, expected);
    if (!decoded.ok()) co_return decoded;
  }
  if (object_size != 0 || !frame.bytes.empty())
    co_return absl::DataLossError("incomplete checkpoint object stream");
  if (remote_reads != 0) {
    spdlog::info(
        "checkpoint shard={} delegated {} body reads to current SPDK "
        "qpair owners",
        store.worker_->id(), remote_reads);
  }
  co_return absl::OkStatus();
}

}  // namespace lavik::storage
