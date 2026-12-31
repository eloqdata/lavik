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

#pragma once

#include <array>
#include <bit>
#include <cassert>
#include <cstdint>
#include <cstring>
#include <limits>
#include <optional>
#include <type_traits>

#include "absl/base/optimization.h"
#include "lavik/memory.h"
#include "lavik/storage/detail/pinned_string.h"
#include "lavik/storage/detail/record_location.h"
#include "lavik/storage/format.h"
#include "lavik/storage/scan_hash_map.h"

namespace lavik::storage {

// Only the primary index interprets the arena's opaque page tag. The tag
// follows the lifetime of every live entry even after its map is detached.
struct IndexBlockLayout {
  std::uint8_t local_bits_ = kLocalBlockIdBits;
  static constexpr unsigned kInlineBits = 18;
  std::uint8_t extra_bytes_ = 4;

  // A dense device id and the largest labeled capacity bound every record,
  // including a future relocation to a different device in this engine.
  static constexpr IndexBlockLayout For(
      std::uint64_t devices, std::uint64_t largest_capacity) noexcept {
    assert(devices && devices <= 65536 && largest_capacity &&
           largest_capacity <= kLocalBlockIdLimit);
    const unsigned local = std::bit_width(largest_capacity - 1);
    const unsigned bits = local + std::bit_width(devices - 1);
    return {static_cast<std::uint8_t>(local),
            static_cast<std::uint8_t>(
                bits <= kInlineBits ? 0 : (bits - kInlineBits + 7) / 8)};
  }
  // Five bits hold the local width plus one. The upper three count
  // 0..4 extension bytes. Tag zero selects full-width standalone IDs.
  constexpr std::uint8_t page_tag() const noexcept {
    return (extra_bytes_ << 5) | (local_bits_ + 1);
  }
  static constexpr IndexBlockLayout FromPageTag(std::uint8_t tag) noexcept {
    if (tag == 0) return {};
    assert((tag & 31) && (tag & 31) <= kLocalBlockIdBits + 1 &&
           (tag >> 5) <= 4);
    return {static_cast<std::uint8_t>((tag & 31) - 1),
            static_cast<std::uint8_t>(tag >> 5)};
  }

  // Keep the 27-bit device-local numbering outside the primary index.
  std::uint64_t Encode(std::uint64_t id) const noexcept {
    const auto packed =
        (DeviceIdForBlock(id) << local_bits_) | LocalBlockId(id);
    assert(LocalBlockId(id) < (1ULL << local_bits_) &&
           packed >> (kInlineBits + 8 * extra_bytes_) == 0);
    return packed;
  }
  std::uint64_t Decode(std::uint64_t packed) const noexcept {
    return MakeBlockId(packed >> local_bits_,
                       packed & ((1ULL << local_bits_) - 1));
  }
};

// A fixed six-byte absolute Unix timestamp follows the 12-byte prefix.
// Writes and recovery reject larger deadlines before publishing an entry.
// Copy only those six bytes so an update cannot overwrite the next field.
struct RecordIndexExpiry {
  RecordIndexExpiry() noexcept = default;
  RecordIndexExpiry(std::uint64_t value) noexcept { *this = value; }
  RecordIndexExpiry& operator=(std::uint64_t value) noexcept {
    static_assert(std::endian::native == std::endian::little);
    assert(value <= kMaxExpireAtMs);
    std::memcpy(bytes_.data(), &value, bytes_.size());
    return *this;
  }
  operator std::uint64_t() const noexcept {
    std::uint64_t value = 0;
    std::memcpy(&value, bytes_.data(), bytes_.size());
    return value;
  }
  std::array<std::byte, 6> bytes_{};
};
static_assert(sizeof(RecordIndexExpiry) == 6);
static_assert(kMaxExpireAtMs == (1ULL << (8 * sizeof(RecordIndexExpiry))) - 1);

// Block owner and allocation epoch stay in BlockState. Materialize a
// complete RecordLocation before carrying a location across suspension.
// Only arena-backed primary entries use the storage set's block layout.
// Independent auxiliary copies always use the full-width representation.
// Primary entries have a 12-byte prefix, then optional expiry, block
// extension, physical length escape, logical size, sequence high word and
// pin. The original key length varint follows these fields on every page.
#pragma pack(push, 1)
template <bool Primary>
class BasicRecordIndexPrefix {
 public:
  static constexpr unsigned kBlockIdBits = RecordLocation::kBlockIdBits;
  static constexpr std::uint64_t kBlockIdMask = RecordLocation::kBlockIdMask;
  static constexpr unsigned kLogicalSizeBits = 30;
  static constexpr std::uint32_t kLogicalSizeMask =
      (1U << kLogicalSizeBits) - 1;
  static constexpr std::uint8_t kTombstoneTypeCode =
      RecordLocation::PackedMetadata::kTombstoneTypeCode;
  static constexpr std::uint32_t kPhysicalMask = (1U << 20) - 1;
  static_assert(kBlockIdBits == 43);
  static_assert(kMaxBitmapBytes <= kLogicalSizeMask);
  static_assert(kStorageBlockBytes / kRecordAlignment - 1 <= kPhysicalMask);
  static_assert((kStorageBlockBytes - kBlockHeaderBytes) / kRecordAlignment <=
                kPhysicalMask);
  // Primary metadata shares one word with the upper block bits. Auxiliary
  // arrays keep their 20-bit lengths and independent high block byte.
  static constexpr unsigned kLengthBits = Primary ? 11 : 20;
  static constexpr unsigned kLengthMask = (1U << kLengthBits) - 1;
  static constexpr unsigned kExternalShift = kLengthBits;
  // The indirect-key flag lives beside the physical offset.
  static constexpr unsigned kPinSlotShift = kExternalShift + 1;
  static constexpr unsigned kShieldingShift = kExternalShift + 2;
  static constexpr unsigned kUnclaimedShift = kExternalShift + 3;
  static constexpr unsigned kTxTaggedShift = kExternalShift + 4;
  static constexpr unsigned kTypeCodeShift = kExternalShift + 5;
  static constexpr unsigned kHasExpiryShift = kExternalShift + 8;
  static constexpr unsigned kGroupedShift = kExternalShift + 9;
  static constexpr unsigned kWidthShift = kExternalShift + 10;
  static_assert(!Primary || kWidthShift + 3 == 24);
  static constexpr unsigned kStateShift =
      RecordLocation::PackedMetadata::kExternalShift - kExternalShift;
  static constexpr std::uint32_t kStateMask =
      ((1U << kWidthShift) - 1) & ~kLengthMask & ~(1U << kPinSlotShift);
  static_assert(kRecordAlignment == 8);
  static constexpr unsigned kLengthExtensionBytes = 3;

  // The top bit marks space reserved for the high sequence word. Rollback
  // can restore a smaller sequence without moving the pin or key. Auxiliary
  // entries retain all 64 bits.
  static constexpr unsigned SequenceExtraFor(std::uint64_t sequence) noexcept {
    return Primary && sequence > UINT32_MAX ? 4 : 0;
  }
  unsigned sequence_extra() const noexcept {
    if constexpr (!Primary) return 0;
    return (metadata_ >> 31) * 4;
  }
  std::uint64_t mutation_sequence() const noexcept {
    if (!sequence_extra()) return sequence_low_;
    return SequenceWithHigh(logical_data());
  }

  static unsigned LogicalBytesFor(std::uint32_t size) noexcept {
    return (std::bit_width(size | 1U) + 7) / 8;
  }
  // A zero logical width means a short inline String (or an empty
  // tombstone). The three bits then carry String padding instead of width.
  struct SizeLayout {
    unsigned logical;
    bool extended;
    unsigned bytes() const noexcept {
      return logical + extended * kLengthExtensionBytes;
    }
  };
  static SizeLayout SizesFor(std::uint32_t disk_bytes, std::uint32_t logical,
                             bool plain_string, bool tombstone,
                             std::size_t header_bytes) noexcept {
    // Keep explicit lengths for older on-disk layouts. The 8 KiB promotion
    // threshold governs new writes. Recovery can encounter a large compact
    // record before it sees the newer version that supersedes it.
    // TODO: Retire the extension in a future format version once writes,
    // replication and recovery guarantee that primary record lengths fit
    // in 11 bits in 8-byte units and inline String sizes are derivable.
    const bool wide = ABSL_PREDICT_FALSE(
        disk_bytes / kRecordAlignment >= kLengthMask ||
        (plain_string && disk_bytes != AlignRecord(header_bytes + logical)));
    return {(!wide && plain_string) || (tombstone && !logical)
                ? 0U
                : LogicalBytesFor(logical),
            wide};
  }
  unsigned logical_bytes() const noexcept {
    if constexpr (!Primary) return 4;
    if (derived_string()) return 0;
    return size_code();
  }
  unsigned size_bytes() const noexcept {
    return logical_bytes() + length_extension();
  }
  // Assignments cannot move the key, pin or high sequence word. An empty
  // tombstone can retain the previous logical width, including zero.
  bool FitsSizes(SizeLayout sizes, bool tombstone) const noexcept {
    if (sizes.extended != extended_length()) [[unlikely]]
      return false;
    const auto width = logical_bytes();
    return sizes.logical ? sizes.logical <= width : tombstone || width == 0;
  }
  std::uint64_t block_id() const noexcept { return BlockId(block_layout()); }
  std::uint32_t logical_size() const noexcept {
    return LogicalSize(logical_data());
  }

  std::uint32_t record_offset() const noexcept {
    return (offset_and_block_ & kPhysicalMask) * kRecordAlignment;
  }
  std::uint32_t total_disk_bytes() const noexcept {
    const auto units = metadata_ & kLengthMask;
    if (extended_length()) [[unlikely]] {
      std::uint32_t wide = 0;
      std::memcpy(&wide, extension() + block_layout().extra_bytes_,
                  kLengthExtensionBytes);
      return wide * kRecordAlignment;
    }
    return units * kRecordAlignment;
  }
  // Tomb Raider starts after recovery has cleared all fallback markers.
  // Its per-round scratch bit is always reset when loading checkpoints.
  bool checkpoint_winner() const noexcept { return unclaimed(); }
  bool has_pin_slot() const noexcept { return Bit(kPinSlotShift); }
  PinSlot pin() const noexcept {
    PinSlot slot;
    if (has_pin_slot()) std::memcpy(&slot, pin_data(), sizeof(slot));
    return slot;
  }
  // Requires exclusive stripe ownership. Keep an empty slot on unpin so
  // releasing memory and undoing a deletion never need another allocation.
  void SetPin(PinnedString::Ref next) noexcept {
    assert(has_pin_slot());
    PinnedString::Ref old(pin());
    const auto slot = next.release();
    std::memcpy(const_cast<std::byte*>(pin_data()), &slot, sizeof(slot));
    if (bool(old) == bool(slot)) return;
    if (slot)
      PinnedString::keys_.fetch_add(1, std::memory_order_relaxed);
    else
      PinnedString::keys_.fetch_sub(1, std::memory_order_relaxed);
  }
  bool external() const noexcept { return Bit(kExternalShift); }
  bool key_indirect() const noexcept {
    return (offset_and_block_ & (1U << 20)) != 0;
  }
  bool shielding() const noexcept { return Bit(kShieldingShift); }
  bool unclaimed() const noexcept { return Bit(kUnclaimedShift); }
  bool tx_tagged() const noexcept { return Bit(kTxTaggedShift); }
  bool has_expiry() const noexcept { return Bit(kHasExpiryShift); }
  bool grouped() const noexcept { return Bit(kGroupedShift); }
  RecordKind kind() const noexcept {
    return type_code() == kTombstoneTypeCode ? RecordKind::kTombstone
                                             : RecordKind::kValue;
  }
  ValueType value_type() const noexcept {
    return type_code() == kTombstoneTypeCode
               ? ValueType::kNone
               : static_cast<ValueType>(type_code());
  }
  RecordLocation::PackedMetadata MaterializeMetadata(
      std::uint16_t owner) const noexcept {
    using Runtime = RecordLocation::PackedMetadata;
    static_assert(Runtime::kOffsetBits == 20 && Runtime::kLengthBits == 20);
    static_assert(Runtime::kKeyIndirectShift == kPinSlotShift + kStateShift);
    static_assert(Runtime::kGroupedShift == kGroupedShift + kStateShift);
    assert(owner < kMaxMemoryWorkers);
    return Runtime(
        (offset_and_block_ & kPhysicalMask) |
        (std::uint64_t{total_disk_bytes() / kRecordAlignment} << 20) |
        (std::uint64_t{owner} << Runtime::kOwnerShift) |
        (std::uint64_t{metadata_ & kStateMask} << kStateShift) |
        (std::uint64_t{key_indirect()} << Runtime::kKeyIndirectShift));
  }
  void set_checkpoint_winner(bool value) noexcept { set_unclaimed(value); }
  void set_shielding(bool value) noexcept { SetBit(kShieldingShift, value); }
  void set_unclaimed(bool value) noexcept { SetBit(kUnclaimedShift, value); }
  void set_tx_tagged(bool value) noexcept {
    // A change of header length requires assigning the new location.
    assert(!derived_string() || tx_tagged() == value);
    SetBit(kTxTaggedShift, value);
  }

 private:
  bool extended_length() const noexcept {
    return Primary &&
           ABSL_PREDICT_FALSE((metadata_ & kLengthMask) == kLengthMask);
  }
  unsigned length_extension() const noexcept {
    return extended_length() * kLengthExtensionBytes;
  }
  unsigned size_code() const noexcept {
    return (metadata_ >> kWidthShift) & 7U;
  }
  bool derived_string() const noexcept {
    constexpr unsigned mask =
        (7U << kTypeCodeShift) | (1U << kExternalShift) | (1U << kGroupedShift);
    return Primary && !extended_length() &&
           (metadata_ & mask) ==
               (static_cast<unsigned>(ValueType::kString) << kTypeCodeShift);
  }
  std::uint8_t block_middle() const noexcept {
    if constexpr (Primary)
      return metadata_ >> 24;
    else
      return auxiliary_block_;
  }

  std::uint64_t SequenceWithHigh(const std::byte* logical) const noexcept {
    std::uint32_t high;
    std::memcpy(&high, logical + logical_bytes(), sizeof(high));
    return (std::uint64_t{high} << 32) | sequence_low_;
  }

  std::uint64_t BlockId(IndexBlockLayout layout) const noexcept {
    std::uint64_t packed =
        (offset_and_block_ >> 21) | (std::uint64_t{block_middle()} << 11);
    if constexpr (Primary) packed &= (1U << kInlineBits) - 1;
    if (layout.extra_bytes_ != 0) {
      const auto high = LoadNarrow(extension(), layout.extra_bytes_);
      packed |= std::uint64_t{high} << kInlineBits;
    }
    return layout.Decode(packed);
  }
  static std::uint32_t InlineKeyBytes(const std::byte* key) noexcept;
  std::uint32_t LogicalSize(
      const std::byte* logical,
      std::uint32_t key_bytes = UINT32_MAX) const noexcept {
    if (derived_string()) {
      // The on-disk header uses the original key length, even when the
      // arena packs the key. Indirect records store a fixed-size ID.
      if (key_indirect()) {
        key_bytes = 0;
      } else {
        const auto* key =
            logical + sequence_extra() + has_pin_slot() * sizeof(PinSlot);
        if (key_bytes == UINT32_MAX) key_bytes = InlineKeyBytes(key);
        assert(key_bytes == InlineKeyBytes(key));
      }
      const auto header = RecordHeaderBytes(key_bytes, key_indirect(),
                                            tx_tagged(), has_expiry());
      return total_disk_bytes() - header - size_code();
    }
    return LoadNarrow(logical, logical_bytes());
  }

  // An in-place update may retain more logical and sequence bytes than
  // a new entry. Use those widths when rebuilding its metadata.
  void Assign(const RecordLocation& value, std::byte* tail,
              IndexBlockLayout layout) noexcept {
    assert(value.has_expiry() == has_expiry());
    const auto extra = sequence_extra();
    assert(SequenceExtraFor(value.mutation_sequence_) <= extra);
    const auto width = logical_bytes();
    const bool slot = has_pin_slot();
    *this = BasicRecordIndexPrefix(value, {width, extended_length()}, layout,
                                   extra);
    SetBit(kPinSlotShift, slot);
    auto* logical = StoreSizes(tail, value, layout);
    assert(!width || LogicalBytesFor(value.logical_size_) <= width);
    StoreNarrow(logical, value.logical_size_, width);
    StoreSequenceHigh(logical, value.mutation_sequence_);
  }

  template <typename, unsigned, typename, std::size_t>
  friend class ScanHashMap;
  friend struct RecordIndexEntryPolicy;
  friend class RecordIndexValue;
  // Destruction returns the entire arena slot. Avoid writing to the tail
  // of an entry that can no longer be observed.
  void DestroyPin() noexcept {
    if (PinnedString::Ref old{pin()}) {
      PinnedString::keys_.fetch_sub(1, std::memory_order_relaxed);
    }
  }
  BasicRecordIndexPrefix() noexcept = default;
  BasicRecordIndexPrefix(const BasicRecordIndexPrefix&) = default;
  BasicRecordIndexPrefix& operator=(const BasicRecordIndexPrefix&) = default;

  static constexpr unsigned kInlineBits =
      Primary ? IndexBlockLayout::kInlineBits : 19;
  using SequenceWord =
      std::conditional_t<Primary, std::uint32_t, std::uint64_t>;
  static std::uint64_t PackedBlock(std::uint64_t id,
                                   IndexBlockLayout layout) noexcept {
    if constexpr (Primary) return layout.Encode(id);
    return id;
  }
  BasicRecordIndexPrefix(const RecordLocation& value, SizeLayout sizes,
                         IndexBlockLayout layout, unsigned extra) noexcept
      : sequence_low_(static_cast<SequenceWord>(value.mutation_sequence_)) {
    const auto packed = PackedBlock(value.block_id(), layout);
    offset_and_block_ = value.record_offset() / kRecordAlignment |
                        (std::uint32_t{value.key_indirect()} << 20) |
                        (static_cast<std::uint32_t>(packed) << 21);
    assert(value.logical_size_ <= kLogicalSizeMask);
    const auto units = value.total_disk_bytes() / kRecordAlignment;
    metadata_ =
        (sizes.extended ? kLengthMask : units) |
        (static_cast<std::uint32_t>(value.metadata_.bits_ >> kStateShift) &
         kStateMask);
    const auto middle = static_cast<std::uint8_t>(packed >> 11);
    if constexpr (Primary) {
      // Both the record header and the complete record are 8-byte aligned.
      const auto code =
          derived_string() ? ((0U - value.logical_size_) & 7U) : sizes.logical;
      metadata_ |= (code << kWidthShift) |
                   (std::uint32_t{middle & 0x7fU} << 24) |
                   (std::uint32_t{extra != 0} << 31);
    } else {
      auxiliary_block_ = middle;
    }
  }

  bool Bit(unsigned shift) const noexcept {
    return ((metadata_ >> shift) & 1) != 0;
  }
  void SetBit(unsigned shift, bool value) noexcept {
    const auto mask = 1U << shift;
    metadata_ = value ? metadata_ | mask : metadata_ & ~mask;
  }
  std::uint8_t type_code() const noexcept {
    return (metadata_ >> kTypeCodeShift) & 7;
  }
  // Block extensions and logical sizes may end next to a key or a slot
  // boundary. Access only their stored bytes. Returning a zero-extended
  // integer avoids a partial stack store followed by a full-width reload.
  [[gnu::always_inline]] static std::uint32_t LoadNarrow(
      const std::byte* from, unsigned width) noexcept {
    switch (width) {
      case 0:
        return 0;
      case 1:
        return std::to_integer<std::uint32_t>(*from);
      case 2:
      case 3: {
        std::uint16_t low;
        std::memcpy(&low, from, sizeof(low));
        if (width == 2) return low;
        return low | (std::to_integer<std::uint32_t>(from[2]) << 16);
      }
      case 4: {
        std::uint32_t word;
        std::memcpy(&word, from, sizeof(word));
        return word;
      }
      default:
        std::unreachable();
    }
  }
  static void StoreNarrow(std::byte* to, std::uint32_t word,
                          unsigned width) noexcept {
    switch (width) {
      case 0:
        return;
      case 1:
        *to = static_cast<std::byte>(word);
        return;
      case 2:
      case 3:
        std::memcpy(to, &word, 2);
        if (width == 3) to[2] = static_cast<std::byte>(word >> 16);
        return;
      case 4:
        std::memcpy(to, &word, sizeof(word));
        return;
      default:
        std::unreachable();
    }
  }
  IndexBlockLayout block_layout() const noexcept {
    if constexpr (Primary) {
      return IndexBlockLayout::FromPageTag(
          ScanHashMapEntryArena::PageTagOf(this));
    }
    return {kLocalBlockIdBits, 3};
  }

  static std::byte* StoreExtension(std::byte* tail, std::uint64_t id,
                                   IndexBlockLayout layout) noexcept {
    if (layout.extra_bytes_) {
      const auto high = PackedBlock(id, layout) >> kInlineBits;
      StoreNarrow(tail, static_cast<std::uint32_t>(high), layout.extra_bytes_);
    }
    return tail + layout.extra_bytes_;
  }
  std::byte* StoreSizes(std::byte* tail, const RecordLocation& value,
                        IndexBlockLayout layout) const noexcept {
    tail = StoreExtension(tail, value.block_id(), layout);
    if (extended_length()) [[unlikely]] {
      const auto units = value.total_disk_bytes() / kRecordAlignment;
      std::memcpy(tail, &units, kLengthExtensionBytes);
      tail += kLengthExtensionBytes;
    }
    return tail;
  }
  void StoreSequenceHigh(std::byte* logical,
                         std::uint64_t sequence) const noexcept {
    if (sequence_extra()) {
      const auto high = static_cast<std::uint32_t>(sequence >> 32);
      std::memcpy(logical + logical_bytes(), &high, sizeof(high));
    }
  }
  const std::byte* logical_data() const noexcept {
    return extension() + block_layout().extra_bytes_ + length_extension();
  }
  const std::byte* pin_data() const noexcept {
    return logical_data() + logical_bytes() + sequence_extra();
  }
  const std::byte* extension() const noexcept {
    return reinterpret_cast<const std::byte*>(this) + sizeof(*this) +
           static_cast<unsigned>(has_expiry()) * sizeof(RecordIndexExpiry);
  }
  SequenceWord sequence_low_ = 0;
  // Primary metadata, low to high: 11 length units, 10 state bits, 3 bits
  // for padding or logical width, 7 block bits and the high sequence flag.
  std::uint32_t metadata_ = 0;
  // 20 aligned offset bits, the indirect-key flag and 11 low block bits.
  std::uint32_t offset_and_block_ = 0;
  struct NoBlockByte {};
  [[no_unique_address]] std::conditional_t<Primary, NoBlockByte, std::uint8_t>
      auxiliary_block_{};
};
#pragma pack(pop)
static_assert(sizeof(RecordIndexPrefix) == 12);

// Fixed-stride storage for auxiliary arrays and coordinate overrides. These
// records have no independent expiry. Their four-byte logical size and
// three-byte block extension are owned by each 24-byte array element.
class alignas(4) RecordIndexValue final : public BasicRecordIndexPrefix<false> {
 public:
  RecordIndexValue() noexcept : RecordIndexValue(RecordLocation{}) {}
  explicit RecordIndexValue(const RecordLocation& value) noexcept
      : BasicRecordIndexPrefix(value, {4, false}, {kLocalBlockIdBits, 3}, 0) {
    assert(!value.has_expiry());
    auto* logical =
        StoreExtension(tail_.data(), value.block_id(), block_layout());
    std::memcpy(logical, &value.logical_size_, 4);
  }

 private:
  std::array<std::byte, 7> tail_{};
};
static_assert(sizeof(RecordIndexValue) == 24);
static_assert(std::is_trivially_copyable_v<RecordIndexValue>);

// Borrowed only while constructing or updating a primary index entry.
struct IndexUpdate {
  IndexUpdate(const RecordLocation& value, bool slot = false) noexcept
      : location_(value), pin_slot_(slot) {}
  operator const RecordLocation&() const noexcept { return location_; }
  const RecordLocation& location_;
  bool pin_slot_;
  // A verified lookup can supply the original key length for replacement.
  // Otherwise the map binds it from the key or the existing entry. Zero is
  // a valid length and the map caps logical key lengths at 31 bits.
  std::uint32_t key_bytes_ = UINT32_MAX;
};

struct RecordIndexEntryPolicy {
  static constexpr bool kEncodeKeys = true;
  using StoredValue = RecordIndexPrefix;
  using Extra = RecordIndexExpiry;
  // Match the record writer so a digest-only index entry can always resolve
  // its original bytes through the record's indirect key reference.
  static constexpr std::size_t kMaxInlineKeyBytes = kInlineKeyMaxBytes;
  static constexpr std::size_t kMaxTailBytes =
      4 + StoredValue::kLengthExtensionBytes + 4 + 4 + sizeof(PinSlot);

  // Validation must use the original key length, independent of the
  // selected page representation. An indirect header stores only its ID.
  static IndexUpdate BindKeySize(IndexUpdate update,
                                 std::size_t bytes) noexcept {
    assert(bytes < UINT32_MAX);
    update.key_bytes_ = static_cast<std::uint32_t>(bytes);
    return update;
  }
  // Only reuse a length verified against this entry by the caller.
  static std::optional<std::uint32_t> BoundKeySize(
      const IndexUpdate& update) noexcept {
    if (update.key_bytes_ == UINT32_MAX) return std::nullopt;
    return update.key_bytes_;
  }
  static StoredValue::SizeLayout SizesFor(const IndexUpdate& update) noexcept {
    const auto& loc = update.location_;
    const bool plain_string = loc.value_type() == ValueType::kString &&
                              !loc.grouped() && !loc.external();
    assert(!plain_string || loc.key_indirect() ||
           update.key_bytes_ != UINT32_MAX);
    return StoredValue::SizesFor(
        loc.total_disk_bytes(), loc.logical_size_, plain_string,
        loc.kind() == RecordKind::kTombstone,
        RecordHeaderBytes(update.key_bytes_, loc.key_indirect(),
                          loc.tx_tagged(), loc.has_expiry()));
  }

  static bool HasExtraValue(const RecordLocation& value) noexcept {
    return value.expire_at_ms_ != 0;
  }
  static bool HasExtraStored(const StoredValue& value) noexcept {
    return value.has_expiry();
  }
  // Bind to the target map's arena for the lifetime of an operation.
  // The same tag governs admission, key offsets and location decoding.
  explicit RecordIndexEntryPolicy(const ScanHashMapEntryArena& arena) noexcept
      : layout_(IndexBlockLayout::FromPageTag(arena.page_tag())) {}

  std::size_t TailBytesFor(std::uint64_t sequence, unsigned size_bytes,
                           bool pin_slot) const noexcept {
    return layout_.extra_bytes_ + StoredValue::SequenceExtraFor(sequence) +
           size_bytes + pin_slot * sizeof(PinSlot);
  }
  std::size_t TailBytesFor(const IndexUpdate& update) const noexcept {
    return TailBytesFor(update.location_.mutation_sequence_,
                        SizesFor(update).bytes(), update.pin_slot_);
  }
  // An entry may outlive its map. The page retains the same immutable tag.
  static RecordIndexEntryPolicy ForStored(const StoredValue& value) noexcept {
    return RecordIndexEntryPolicy(value.block_layout());
  }
  static std::size_t TailBytes(const StoredValue& value) noexcept {
    return ForStored(value).TailBytesFor(value);
  }
  // The retained tail may be wider than an equivalent new allocation after
  // an in-place shrink or rollback. Always follow the stored width flags.
  std::size_t TailBytesFor(const StoredValue& value) const noexcept {
    return layout_.extra_bytes_ + value.sequence_extra() + value.size_bytes() +
           value.has_pin_slot() * sizeof(PinSlot);
  }
  static bool CanAssign(const StoredValue& stored,
                        const IndexUpdate& update) noexcept {
    return (!update.pin_slot_ || stored.has_pin_slot()) &&
           StoredValue::SequenceExtraFor(update.location_.mutation_sequence_) <=
               stored.sequence_extra() &&
           stored.FitsSizes(SizesFor(update),
                            update.location_.kind() == RecordKind::kTombstone);
  }
  void InitializeTail(StoredValue* stored, const IndexUpdate& update,
                      std::byte* tail) const noexcept {
    static_assert(std::endian::native == std::endian::little);
    const auto& value = update.location_;
    tail = stored->StoreSizes(tail, value, layout_);
    StoredValue::StoreNarrow(tail, value.logical_size_,
                             stored->logical_bytes());
    stored->StoreSequenceHigh(tail, value.mutation_sequence_);
    if (update.pin_slot_) {
      stored->SetBit(StoredValue::kPinSlotShift, true);
      const PinSlot empty{};
      std::memcpy(tail + stored->logical_bytes() + stored->sequence_extra(),
                  &empty, sizeof(empty));
    }
  }
  static void Destroy(StoredValue& stored) noexcept { stored.DestroyPin(); }
  StoredValue Store(const IndexUpdate& update) const noexcept {
    return StoredValue(
        update.location_, SizesFor(update), layout_,
        StoredValue::SequenceExtraFor(update.location_.mutation_sequence_));
  }
  static Extra StoreExtra(const RecordLocation& value) noexcept {
    return value.expire_at_ms_;
  }
  // Reuse the same block number for the BlockState lookup and the
  // resulting location. The epoch and owner still come from the live block.
  struct Decoded {
    std::uint64_t block_id_;
    std::uint64_t sequence_;
    std::uint32_t logical_size_;
  };
  // Only use this on a live entry in the arena bound to this policy.
  // A caller that has matched the key can skip rereading its length varint.
  Decoded Decode(const StoredValue& value,
                 std::uint32_t key_bytes = UINT32_MAX) const noexcept {
    const auto* logical =
        value.extension() + layout_.extra_bytes_ + value.length_extension();
    return {value.BlockId(layout_),
            value.sequence_extra() ? value.SequenceWithHigh(logical)
                                   : value.sequence_low_,
            value.LogicalSize(logical, key_bytes)};
  }
  // Independent auxiliary values have a fixed-width layout and no page tag.
  template <bool Primary>
  static Decoded DecodeStored(
      const BasicRecordIndexPrefix<Primary>& value) noexcept {
    if constexpr (Primary) return ForStored(value).Decode(value);
    return {value.block_id(), value.mutation_sequence(), value.logical_size()};
  }
  template <bool Primary>
  static RecordLocation Load(const BasicRecordIndexPrefix<Primary>& value,
                             const Extra* extra, std::uint64_t epoch,
                             std::uint16_t owner) noexcept {
    return Load(value, extra, epoch, owner, DecodeStored(value));
  }
  // The caller must keep the same entry protected from Decode through Load.
  template <bool Primary>
  static RecordLocation Load(const BasicRecordIndexPrefix<Primary>& value,
                             const Extra* extra, std::uint64_t epoch,
                             std::uint16_t owner, Decoded decoded) noexcept {
    assert(value.has_expiry() == (extra != nullptr));
    return RecordLocation(
        RecordLocationCore(decoded.block_id_, decoded.sequence_, epoch,
                           decoded.logical_size_,
                           value.MaterializeMetadata(owner)),
        extra == nullptr ? 0 : static_cast<std::uint64_t>(*extra));
  }
  void Assign(StoredValue* stored, Extra* extra, const RecordLocation& value,
              std::byte* tail) const noexcept {
    stored->Assign(value, tail, layout_);
    assert(stored->has_expiry() == (extra != nullptr));
    if (extra != nullptr) *extra = value.expire_at_ms_;
  }

 private:
  explicit RecordIndexEntryPolicy(IndexBlockLayout layout) noexcept
      : layout_(layout) {}
  const IndexBlockLayout layout_;
};

// Only the primary key index reserves read stripes. Keeping every allocated
// table at least this large makes hash & 31 a stable stripe across resizing;
// auxiliary and grouped-object maps retain their owner-only layout.
using RecordIndex =
    ScanHashMap<IndexUpdate, std::numeric_limits<std::uint32_t>::digits,
                RecordIndexEntryPolicy, 32>;

template <bool Primary>
inline std::uint32_t BasicRecordIndexPrefix<Primary>::InlineKeyBytes(
    const std::byte* key) noexcept {
  return RecordIndex::Entry::LogicalKeySizeAt(key);
}

static_assert(static_cast<std::uint8_t>(ValueType::kStream) < (1U << 3));
static_assert(sizeof(RecordLocationCore) == 32);
static_assert(sizeof(RecordLocation) == 40);
static_assert(alignof(RecordLocation) == 8);
static_assert(sizeof(RecordIndex::Entry) == 12);
static_assert(sizeof(RecordIndex::ExtendedEntry) == 18);

}  // namespace lavik::storage
