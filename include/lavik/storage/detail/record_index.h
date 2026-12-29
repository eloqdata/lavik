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
#include <type_traits>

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
  std::uint8_t extra_bytes_ = 3;

  // A dense device id and the largest labeled capacity bound every record,
  // including a future relocation to a different device in this engine.
  static constexpr IndexBlockLayout For(
      std::uint64_t devices, std::uint64_t largest_capacity) noexcept {
    assert(devices && devices <= 65536 && largest_capacity &&
           largest_capacity <= kLocalBlockIdLimit);
    const unsigned local = std::bit_width(largest_capacity - 1);
    const unsigned bits = local + std::bit_width(devices - 1);
    return {static_cast<std::uint8_t>(local),
            static_cast<std::uint8_t>(bits <= 19 ? 0 : (bits - 19 + 7) / 8)};
  }
  // Bits 0..4 select the local width and bits 5..6 count extension bytes.
  // A zero tag is the full-width fallback for standalone indexes. Mark
  // explicit layouts so a single block on one device can use zero bits.
  constexpr std::uint8_t page_tag() const noexcept {
    return 0x80 | (extra_bytes_ << 5) | local_bits_;
  }
  static constexpr IndexBlockLayout FromPageTag(std::uint8_t tag) noexcept {
    if (tag == 0) return {};
    assert((tag & 0x80) && (tag & 31) <= kLocalBlockIdBits);
    return {static_cast<std::uint8_t>(tag & 31),
            static_cast<std::uint8_t>((tag >> 5) & 3)};
  }

  // Keep the 27-bit device-local numbering outside the primary index.
  std::uint64_t Encode(std::uint64_t id) const noexcept {
    const auto packed =
        (DeviceIdForBlock(id) << local_bits_) | LocalBlockId(id);
    assert(LocalBlockId(id) < (1ULL << local_bits_) &&
           packed >> (19 + 8 * extra_bytes_) == 0);
    return packed;
  }
  std::uint64_t Decode(std::uint64_t packed) const noexcept {
    return MakeBlockId(packed >> local_bits_,
                       packed & ((1ULL << local_bits_) - 1));
  }
};

// Block owner and allocation epoch stay in BlockState. Materialize a
// complete RecordLocation before carrying a location across suspension.
// Only arena-backed primary entries use the storage set's block layout.
// Independent auxiliary copies always use the full-width representation.
// The 17-byte prefix holds 19 block bits. Additional high bytes follow
// the optional expiry and precede the logical size. The arena still
// aligns the entry start to eight bytes. No change to durable headers.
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
  static constexpr unsigned kExternalShift = 20;
  // key_indirect lives alongside the physical offset. Its former bit
  // describes an optional Pin slot immediately after the logical size.
  static constexpr unsigned kPinSlotShift = 21;
  static constexpr unsigned kShieldingShift = 22;
  static constexpr unsigned kUnclaimedShift = 23;
  static constexpr unsigned kTxTaggedShift = 24;
  static constexpr unsigned kTypeCodeShift = 25;
  static constexpr unsigned kHasExpiryShift = 28;
  static constexpr unsigned kGroupedShift = 29;
  static constexpr unsigned kWidthShift = 30;
  // Copy the other flags with one mask and shift in either direction. A
  // pin slot never enters a location, even during in-place updates.
  static constexpr unsigned kStateShift =
      RecordLocation::PackedMetadata::kExternalShift - kExternalShift;
  static constexpr std::uint32_t kStateMask =
      ((1U << kWidthShift) - 1) & ~kPhysicalMask & ~(1U << kPinSlotShift);

  std::uint64_t mutation_sequence_ = 0;

  static unsigned LogicalBytesFor(std::uint32_t size) noexcept {
    return (std::bit_width(size | 1U) + 7) / 8;
  }
  unsigned logical_bytes() const noexcept {
    return (metadata_ >> kWidthShift) + 1;
  }
  std::uint64_t block_id() const noexcept {
    const auto layout = block_layout();
    std::uint64_t packed =
        (offset_and_block_ >> 21) | (std::uint64_t{block_middle_} << 11);
    if (layout.extra_bytes_ != 0) {
      std::uint32_t high = 0;
      std::memcpy(&high, extension(), layout.extra_bytes_);
      packed |= std::uint64_t{high} << 19;
    }
    return layout.Decode(packed);
  }
  std::uint32_t logical_size() const noexcept {
    std::uint32_t word;
    std::memcpy(&word, logical_data(), sizeof(word));
    return word & logical_mask();
  }
  std::uint32_t record_offset() const noexcept {
    return (offset_and_block_ & kPhysicalMask) * kRecordAlignment;
  }
  std::uint32_t total_disk_bytes() const noexcept {
    return (metadata_ & kPhysicalMask) * kRecordAlignment;
  }
  // Tomb Raider starts after recovery has cleared all fallback markers.
  // Its per-round scratch bit is always reset when loading checkpoints.
  bool checkpoint_winner() const noexcept { return unclaimed(); }
  bool has_pin_slot() const noexcept { return Bit(kPinSlotShift); }
  PinSlot pin() const noexcept {
    PinSlot slot;
    if (has_pin_slot())
      std::memcpy(&slot, logical_data() + logical_bytes(), sizeof(slot));
    return slot;
  }
  // Requires exclusive stripe ownership. Keep an empty slot on unpin so
  // releasing memory and undoing a deletion never need another allocation.
  void SetPin(PinnedString::Ref next) noexcept {
    assert(has_pin_slot());
    PinnedString::Ref old(pin());
    const auto slot = next.release();
    std::memcpy(const_cast<std::byte*>(logical_data()) + logical_bytes(), &slot,
                sizeof(slot));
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
        (std::uint64_t{metadata_ & kPhysicalMask} << 20) |
        (std::uint64_t{owner} << Runtime::kOwnerShift) |
        (std::uint64_t{metadata_ & kStateMask} << kStateShift) |
        (std::uint64_t{key_indirect()} << Runtime::kKeyIndirectShift));
  }
  void set_checkpoint_winner(bool value) noexcept { set_unclaimed(value); }
  void set_shielding(bool value) noexcept { SetBit(kShieldingShift, value); }
  void set_unclaimed(bool value) noexcept { SetBit(kUnclaimedShift, value); }
  void set_tx_tagged(bool value) noexcept { SetBit(kTxTaggedShift, value); }

  // Shrinking retains the allocated width: neither the key address nor the
  // entry identity changes. Growth and expiry changes require replacement and
  // must be admitted before the append becomes visible.
  void Assign(const RecordLocation& value, std::byte* logical_tail) noexcept {
    assert(value.has_expiry() == has_expiry());
    assert(LogicalBytesFor(value.logical_size_) <= logical_bytes());
    const auto layout = block_layout();
    logical_tail = StoreExtension(logical_tail, value.block_id(), layout);
    const std::uint32_t mask = logical_mask();
    std::uint32_t word;
    std::memcpy(&word, logical_tail, sizeof(word));
    word = (word & ~mask) | value.logical_size_;
    std::memcpy(logical_tail, &word, sizeof(word));
    const bool slot = has_pin_slot();
    *this = BasicRecordIndexPrefix(value, logical_bytes(), layout);
    SetBit(kPinSlotShift, slot);
  }

 private:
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

  BasicRecordIndexPrefix(const RecordLocation& value, unsigned logical_bytes,
                         IndexBlockLayout layout) noexcept
      : mutation_sequence_(value.mutation_sequence_) {
    const auto packed = layout.Encode(value.block_id());
    offset_and_block_ = value.record_offset() / kRecordAlignment |
                        (std::uint32_t{value.key_indirect()} << 20) |
                        (static_cast<std::uint32_t>(packed) << 21);
    block_middle_ = static_cast<std::uint8_t>(packed >> 11);
    assert(value.logical_size_ <= kLogicalSizeMask);
    assert(logical_bytes >= LogicalBytesFor(value.logical_size_) &&
           logical_bytes <= 4);
    metadata_ =
        value.total_disk_bytes() / kRecordAlignment |
        (static_cast<std::uint32_t>(value.metadata_.bits_ >> kStateShift) &
         kStateMask) |
        ((logical_bytes - 1) << kWidthShift);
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
  std::uint32_t logical_mask() const noexcept {
    return UINT32_MAX >> ((3 - (metadata_ >> kWidthShift)) * 8);
  }
  IndexBlockLayout block_layout() const noexcept {
    if constexpr (Primary) {
      return IndexBlockLayout::FromPageTag(
          ScanHashMapEntryArena::PageTagOf(this));
    }
    return {};
  }

  static std::byte* StoreExtension(std::byte* tail, std::uint64_t id,
                                   IndexBlockLayout layout) noexcept {
    if (layout.extra_bytes_) {
      const auto high = layout.Encode(id) >> 19;
      std::memcpy(tail, &high, layout.extra_bytes_);
    }
    return tail + layout.extra_bytes_;
  }
  const std::byte* logical_data() const noexcept {
    return extension() + block_layout().extra_bytes_;
  }
  const std::byte* extension() const noexcept {
    return reinterpret_cast<const std::byte*>(this) + sizeof(*this) +
           static_cast<unsigned>(has_expiry()) * sizeof(std::uint64_t);
  }
  std::uint32_t metadata_ = 0;
  // From low to high, 20 bits for the aligned offset, one indirect-key bit,
  // then the low 19 bits of the packed block id.
  std::uint32_t offset_and_block_ = 0;
  std::uint8_t block_middle_ = 0;
};
#pragma pack(pop)
static_assert(sizeof(RecordIndexPrefix) == 17);

// Fixed-stride storage for auxiliary arrays and coordinate overrides. These
// records have no independent expiry. The common prefix always advertises a
// four-byte logical tail, so ordinary copies include every retained field and
// array elements remain 24 bytes without a second metadata encoding.
class alignas(4) RecordIndexValue final : public BasicRecordIndexPrefix<false> {
 public:
  RecordIndexValue() noexcept : RecordIndexValue(RecordLocation{}) {}
  explicit RecordIndexValue(const RecordLocation& value) noexcept
      : BasicRecordIndexPrefix(value, 4, {}) {
    assert(!value.has_expiry());
    auto* logical = StoreExtension(tail_.data(), value.block_id(), {});
    std::memcpy(logical, &value.logical_size_, 4);
  }

 private:
  std::array<std::byte, 7> tail_{};
};
static_assert(sizeof(RecordIndexValue) == 24);
static_assert(std::is_trivially_copyable_v<RecordIndexValue>);

// The expiry begins at byte 17. A byte-backed word preserves its full range
// without padding the derived entry back up to an eight-byte boundary.
struct RecordIndexExpiry {
  RecordIndexExpiry() noexcept = default;
  RecordIndexExpiry(std::uint64_t value) noexcept { *this = value; }
  RecordIndexExpiry& operator=(std::uint64_t value) noexcept {
    std::memcpy(bytes_.data(), &value, sizeof(value));
    return *this;
  }
  operator std::uint64_t() const noexcept {
    std::uint64_t value;
    std::memcpy(&value, bytes_.data(), sizeof(value));
    return value;
  }
  std::array<std::byte, 8> bytes_{};
};
static_assert(sizeof(RecordIndexExpiry) == 8);

// Borrowed only while constructing or updating a primary index entry.
struct IndexUpdate {
  IndexUpdate(const RecordLocation& value, bool slot = false) noexcept
      : location_(value), pin_slot_(slot) {}
  operator const RecordLocation&() const noexcept { return location_; }
  const RecordLocation& location_;
  bool pin_slot_;
};

struct RecordIndexEntryPolicy {
  using StoredValue = RecordIndexPrefix;
  using Extra = RecordIndexExpiry;
  // Match the record writer so a digest-only index entry can always resolve
  // its original bytes through the record's indirect key reference.
  static constexpr std::size_t kMaxInlineKeyBytes = kInlineKeyMaxBytes;
  static constexpr std::size_t kMaxTailBytes = 3 + 4 + sizeof(PinSlot);

  static bool HasExtraValue(const RecordLocation& value) noexcept {
    return value.expire_at_ms_ != 0;
  }
  static bool HasExtraStored(const StoredValue& value) noexcept {
    return value.has_expiry();
  }
  // Admission and construction must use the same arena as the target map.
  explicit RecordIndexEntryPolicy(const ScanHashMapEntryArena& arena) noexcept
      : layout_(IndexBlockLayout::FromPageTag(arena.page_tag())) {}

  std::size_t TailBytesFor(unsigned logical_bytes,
                           bool pin_slot) const noexcept {
    return layout_.extra_bytes_ + logical_bytes + pin_slot * sizeof(PinSlot);
  }
  std::size_t TailBytesFor(const IndexUpdate& update) const noexcept {
    return TailBytesFor(
        StoredValue::LogicalBytesFor(update.location_.logical_size_),
        update.pin_slot_);
  }
  static std::size_t TailBytes(const StoredValue& value) noexcept {
    return value.block_layout().extra_bytes_ + value.logical_bytes() +
           value.has_pin_slot() * sizeof(PinSlot);
  }
  static bool CanAssign(const StoredValue& stored,
                        const IndexUpdate& update) noexcept {
    return (!update.pin_slot_ || stored.has_pin_slot()) &&
           StoredValue::LogicalBytesFor(update.location_.logical_size_) <=
               stored.logical_bytes();
  }
  // Must precede writing the key tail. A four-byte load at offset 17 through 28
  // stays within the arena's minimum 32-byte, eight-byte-rounded allocation.
  // Initialize all four bytes, including any bytes later used by key metadata,
  // so subsequent masked loads never read uninitialized padding.
  void InitializeTail(StoredValue* stored, const IndexUpdate& update,
                      std::byte* tail) const noexcept {
    static_assert(std::endian::native == std::endian::little);
    const auto& value = update.location_;
    tail = StoredValue::StoreExtension(tail, value.block_id(), layout_);
    std::memcpy(tail, &value.logical_size_, sizeof(value.logical_size_));
    if (update.pin_slot_) {
      stored->SetBit(StoredValue::kPinSlotShift, true);
      const PinSlot empty{};
      std::memcpy(tail + stored->logical_bytes(), &empty, sizeof(empty));
    }
  }
  static void Destroy(StoredValue& stored) noexcept { stored.DestroyPin(); }
  StoredValue Store(const RecordLocation& value) const noexcept {
    return StoredValue(value, StoredValue::LogicalBytesFor(value.logical_size_),
                       layout_);
  }
  static Extra StoreExtra(const RecordLocation& value) noexcept {
    return value.expire_at_ms_;
  }
  template <bool Primary>
  static RecordLocation Load(const BasicRecordIndexPrefix<Primary>& value,
                             const Extra* extra, std::uint64_t epoch,
                             std::uint16_t owner) noexcept {
    assert(value.has_expiry() == (extra != nullptr));
    return RecordLocation(
        RecordLocationCore(value.block_id(), value.mutation_sequence_, epoch,
                           value.logical_size(),
                           value.MaterializeMetadata(owner)),
        extra == nullptr ? 0 : static_cast<std::uint64_t>(*extra));
  }
  static void Assign(StoredValue* stored, Extra* extra,
                     const RecordLocation& value, std::byte* tail) noexcept {
    stored->Assign(value, tail);
    assert(stored->has_expiry() == (extra != nullptr));
    if (extra != nullptr) *extra = value.expire_at_ms_;
  }

 private:
  const IndexBlockLayout layout_;
};

// Only the primary key index reserves read stripes. Keeping every allocated
// table at least this large makes hash & 31 a stable stripe across resizing;
// auxiliary and grouped-object maps retain their owner-only layout.
using RecordIndex =
    ScanHashMap<IndexUpdate, std::numeric_limits<std::uint32_t>::digits,
                RecordIndexEntryPolicy, 32>;

static_assert(static_cast<std::uint8_t>(ValueType::kStream) < (1U << 3));
static_assert(sizeof(RecordLocationCore) == 32);
static_assert(sizeof(RecordLocation) == 40);
static_assert(alignof(RecordLocation) == 8);
static_assert(sizeof(RecordIndex::Entry) == 17);
static_assert(sizeof(RecordIndex::ExtendedEntry) == 25);

}  // namespace lavik::storage
