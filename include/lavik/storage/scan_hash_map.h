#pragma once

/*
 * ScanHashMap is derived from Valkey's src/hashtable.c at commit
 * 21c0d49a0 (Valkey 8.0.8-180-g21c0d49a0).
 *
 * Copyright (c) 2024-present, Valkey contributors
 * Copyright (c) 2006-2020, Redis Ltd.
 * Copyright (c) 2026, Lavik contributors
 *
 * SPDX-License-Identifier: BSD-3-Clause
 *
 * The complete license text is in third_party/valkey/COPYING. This C++
 * specialization retains Valkey's cache-line bucket layout, incremental
 * two-table resizing, and stateless reverse-bit scan algorithm. It replaces
 * Valkey runtime dependencies and generic callbacks with Lavik-owned entries.
 */

#include <mimalloc.h>

#if defined(__SSE2__)
#include <emmintrin.h>
#elif defined(__ARM_NEON)
#include <arm_neon.h>
#endif

#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <memory>
#include <new>
#include <optional>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>

#include "absl/container/inlined_vector.h"
#include "lavik/memory.h"
#include "lavik/retained_allocator.h"
#include "lavik/storage/detail/index_key_codec.h"
#include "lavik/storage/format.h"

namespace lavik::storage {

// Single-owner backing store for compact hash-table entry handles. Small pages
// are carved from 1 MiB spans. A smaller aligned request can supply the whole
// span from allocator slack; configurations that cannot expand it in place use
// a full-size request. Large entries still own dedicated 64 KiB-aligned
// allocations. Mimalloc remains responsible for OS memory, accounting, and
// purge behavior; only slots and span pages are managed here. A page belongs
// to one size class, and freed slots carry their own intrusive free-list link.
// Empty logical pages are reusable immediately, but their backing memory is
// returned only when all sixteen pages in the span are empty; this is the
// reclaim-granularity cost of sharing span storage.
//
// Handles are runtime-only. Zero is invalid; the high 21 bits select a page
// directory entry and the low 11 bits select a slot within that segment.
// The two smallest classes use two IDs for one physical page. Only the
// first ID participates in the available-page list. Both IDs share one
// free-slot list and live count, and need not be consecutive. Page IDs may
// be reused only after the last live slot is gone. Callers must therefore prove
// bucket membership before resolving an identity retained across suspension.
// PreallocateDirectory enables concurrent address resolution of protected live
// entries; allocation, reclamation, and all allocator bookkeeping stay local to
// the owner. Directory publication alone does not protect an entry's lifetime.
class ScanHashMapEntryArena {
 public:
  using Handle = std::uint32_t;

  struct Allocation {
    Handle handle_ = 0;
    void* pointer_ = nullptr;
  };

  static constexpr std::size_t kPageBytes = 64 * 1024;
  static constexpr std::size_t kPagesPerSpan = 16;
  static constexpr std::size_t kSpanBytes = kPagesPerSpan * kPageBytes;
  // Admission must cover the full-size fallback and its alignment allowance,
  // even when the smaller request normally supplies the entire span.
  // Externally admitted arenas deliberately skip their own reservation.
  static constexpr std::size_t kSmallSpanAdmissionBytes =
      kSpanBytes + kPageBytes;
  static constexpr std::size_t kMinSlotBytes = 16;
  // Strides such as 24 and 40 leave odd slots only 8-byte aligned, even
  // though the first slot starts on a 64-byte boundary.
  static constexpr std::size_t kSlotAlignment = 8;
  static constexpr unsigned kSlotBits = 11;
  static constexpr Handle kSlotMask = (Handle{1} << kSlotBits) - 1;
  static constexpr std::uint32_t kMaximumPageId =
      (std::uint32_t{1} << (32 - kSlotBits)) - 1;
  static_assert(std::has_single_bit(kPageBytes));

  explicit ScanHashMapEntryArena(
      std::uint32_t maximum_page_id = kMaximumPageId,
      bool externally_admitted = false, bool externally_accounted = false,
      unsigned owner_shard = CurrentMemoryAccountingShard(),
      std::uint8_t page_tag = 0);
  ScanHashMapEntryArena(const ScanHashMapEntryArena&) = delete;
  ScanHashMapEntryArena& operator=(const ScanHashMapEntryArena&) = delete;
  ~ScanHashMapEntryArena();

  // Allocate the complete page directory before publishing this arena to
  // readers. Success fixes its address until destruction (16 MiB at the default
  // handle limit); pages remain demand-allocated. Owner-only and idempotent.
  // Returns false on admission rejection, preserving the existing directory.
  // Private, owner-only arenas may omit this and retain incremental growth.
  bool PreallocateDirectory();

  // Owner-only capability check before publishing concurrent arena users.
  bool directory_preallocated() const noexcept {
    return directory_capacity_ ==
           static_cast<std::size_t>(maximum_page_id_) + 1;
  }

  // Check handle capacity only. A new physical page may need two IDs,
  // even if all of its initial allocations use the first segment.
  // A variant is an opaque, immutable three-bit layout ID. Admission and
  // allocation must use the same variant, even if the slot sizes coincide.
  bool CanAllocate(std::size_t bytes, std::uint8_t variant = 0) const noexcept;
  // Returns conservative allocator headroom when bytes cannot reuse a live
  // page. It includes the exact retained growth of the directory array plus
  // aligned page/span storage. Availability and recycled-ID metadata are
  // intrusive and require no separate capacity growth; map admission adds room
  // for its own bucket and mutation bookkeeping.
  std::size_t AllocationBytesIfNewPage(std::size_t bytes,
                                       std::uint8_t variant = 0) const noexcept;
  Allocation Allocate(std::size_t bytes, std::uint8_t variant = 0);
  // Return the small slot size or zero for a dedicated allocation.
  static std::size_t SlotBytes(std::size_t bytes) noexcept {
    return bytes > 4096 ? 0 : ClassBytes(ClassFor(bytes));
  }
  void Deallocate(Handle handle) noexcept;

  // Both resolvers require a handle from an occupied live bucket. After a
  // successful PreallocateDirectory, it may run concurrently with owner-side
  // allocation/reclamation of OTHER entries. The caller must publish the handle
  // safely and keep its entry and the arena alive throughout the call and use
  // of the returned pointer. This is not a stale-handle validation or pin API.
  struct Resolved {
    void* pointer_;
    std::uint8_t variant_;
  };
  // Read both the address and variant from one published descriptor.
  Resolved ResolveWithVariant(Handle handle) const noexcept;
  void* Resolve(Handle handle) const noexcept {
    return ResolveWithVariant(handle).pointer_;
  }
  // Callers with only a live entry pointer, including detached entries, can
  // recover the variant until the last slot on its page is reclaimed.
  static std::uint8_t VariantOf(const void* entry) noexcept {
    auto address = reinterpret_cast<std::uintptr_t>(entry);
    return reinterpret_cast<const PageHeader*>(address & ~(kPageBytes - 1))
        ->variant_;
  }
  // HandleOf accepts an address owned by this arena and returns zero when the
  // aligned page belongs to a different arena. The same concurrent-access and
  // lifetime requirements as Resolve apply; arbitrary freed pointers are
  // unsafe.
  Handle HandleOf(const void* pointer) const noexcept;

  // An optional, opaque tag for entry policies. All maps sharing an arena
  // see the same immutable tag, including after a map is detached.
  std::uint8_t page_tag() const noexcept { return page_tag_; }

  // Only for an entry protected by the same lifetime rules as HandleOf.
  // The owner copies the tag before publishing the page descriptor.
  static std::uint8_t PageTagOf(const void* entry) noexcept {
    const auto address = reinterpret_cast<std::uintptr_t>(entry);
    return reinterpret_cast<const PageHeader*>(address & ~(kPageBytes - 1))
        ->page_tag_;
  }

  std::size_t allocated_pages() const noexcept { return allocated_pages_; }
  std::size_t allocated_spans() const noexcept { return allocated_spans_; }
  std::uint32_t maximum_page_id() const noexcept { return maximum_page_id_; }
  bool externally_admitted() const noexcept { return externally_admitted_; }
  bool externally_accounted() const noexcept {
    return allocation_domain_.externally_accounted_;
  }
  const RetainedAllocationDomain& allocation_domain() const noexcept {
    return allocation_domain_;
  }

 private:
  static constexpr std::size_t kPageHeaderBytes = 64;
  static_assert(kPageHeaderBytes % kSlotAlignment == 0);
  static constexpr std::uint16_t kNoSlot =
      std::numeric_limits<std::uint16_t>::max();
  static constexpr std::uint8_t kLargeClassMarker = 0x3f;
  static constexpr std::uint8_t kFreePageMarker = 0x3e;
  static constexpr std::size_t kSmallClassCount = 55;
  static constexpr std::uint64_t kSecondSegment = 1;
  // The 16- and 24-byte classes exceed one segment's 2,048 slots.
  static constexpr unsigned PageIdsFor(std::size_t bytes) noexcept {
    return bytes <= 24 ? 2 : 1;
  }
  bool HasPageIds(unsigned count) const noexcept {
    return count <= free_id_count_ + (maximum_page_id_ + 1 - next_page_id_);
  }
  static constexpr std::size_t kInitialDirectoryCapacity = 4096;

  struct SmallSpan;

  struct alignas(64) PageHeader {
    std::uint32_t page_id_ = 0;
    std::uint32_t second_page_id_ = 0;
    std::uint32_t allocation_bytes_ = 0;
    std::uint32_t block_size_ = 0;
    std::uint32_t available_previous_ = 0;
    std::uint32_t available_next_ = 0;
    SmallSpan* small_span_ = nullptr;
    std::uint16_t capacity_ = 0;
    std::uint16_t next_unused_ = 0;
    std::uint16_t free_head_ = kNoSlot;
    std::uint16_t live_count_ = 0;
    std::uint8_t class_index_ = 0;
    std::uint8_t span_slot_ = 0;
    bool listed_available_ = false;
    std::uint8_t page_tag_ = 0;
    std::uint8_t variant_ = 0;
    std::array<std::byte, 19> padding_{};
  };

  static_assert(sizeof(PageHeader) == kPageHeaderBytes);

  static Handle MakeHandle(const PageHeader* page,
                           std::uint16_t slot) noexcept {
    const auto id = slot <= kSlotMask ? page->page_id_ : page->second_page_id_;
    assert(id != 0 && slot < page->capacity_);
    return (id << kSlotBits) | (slot & kSlotMask);
  }

  struct SmallSpan {
    void* storage_ = nullptr;
    SmallSpan* all_previous_ = nullptr;
    SmallSpan* all_next_ = nullptr;
    SmallSpan* available_previous_ = nullptr;
    SmallSpan* available_next_ = nullptr;
    std::uint16_t free_page_mask_ =
        static_cast<std::uint16_t>((std::uint32_t{1} << kPagesPerSpan) - 1);
    std::uint8_t live_pages_ = 0;
    bool listed_available_ = false;
  };

  static constexpr std::array<std::uint16_t, kSmallClassCount>
  BuildClassSizes() noexcept;
  static constexpr std::array<std::uint8_t, 513> BuildClassLookup() noexcept;

  static const std::array<std::uint16_t, kSmallClassCount> kClassSizes;
  static const std::array<std::uint8_t, 513> kClassLookup;

  static std::uint8_t ClassFor(std::size_t bytes) noexcept;
  static std::size_t ClassBytes(std::uint8_t class_index) noexcept;
  static std::byte* SlotAddress(PageHeader* page, std::uint16_t slot) noexcept;
  static const std::byte* SlotAddress(const PageHeader* page,
                                      std::uint16_t slot) noexcept;

  std::uint64_t DirectoryDescriptor(std::uint32_t page_id) const noexcept;
  void SetDirectoryDescriptor(std::uint32_t page_id,
                              std::uint64_t descriptor) noexcept;
  std::size_t NextDirectoryCapacity() const noexcept;
  bool EnsureDirectoryCapacity();
  bool ResizeDirectory(std::size_t capacity);
  std::size_t DirectoryGrowthBytesForNextPage(unsigned ids) const noexcept;
  std::uint32_t AllocatePageId();
  void ReleasePageId(std::uint32_t page_id) noexcept;
  SmallSpan* AllocateSmallSpan();
  void ReleaseSmallSpan(SmallSpan* span) noexcept;
  void AddAvailableSpan(SmallSpan* span);
  void RemoveAvailableSpan(SmallSpan* span) noexcept;
  PageHeader* AllocatePage(std::uint8_t class_index,
                           std::size_t requested_bytes, std::uint8_t variant);
  void ReleasePage(PageHeader* page) noexcept;
  void AddAvailable(PageHeader* page);
  void RemoveAvailable(PageHeader* page) noexcept;
  PageHeader* PageFor(Handle handle) const noexcept;

  std::uint32_t maximum_page_id_ = kMaximumPageId;
  const std::uint8_t page_tag_;
  bool externally_admitted_ = false;
  RetainedAllocationDomain allocation_domain_;
  std::size_t allocated_pages_ = 0;
  std::size_t allocated_spans_ = 0;
  // Directory slot zero stays empty so handle zero is the null reference.
  // A normal descriptor packs the 64 KiB-aligned page address with its small
  // block size in bits 3..12, segment bit in bit 0 and variant in bits
  // 13..15. Test special markers before clearing the segment bit. The large
  // marker reads its variable size from the page header. PreallocateDirectory
  // fixes this array before remote readers are admitted; private arenas can
  // instead grow on their owner. Descriptors use atomic_ref for release/acquire
  // publication of immutable page layout. Unused slots are zero so HandleOf can
  // reject foreign pages without reading the owner's mutable page-ID watermark.
  // Freed slots encode the next free ID in-band. A stable directory does not
  // pin pages.
  static_assert(std::atomic_ref<std::uint64_t>::is_always_lock_free);
  static_assert(std::atomic_ref<std::uint64_t>::required_alignment <=
                alignof(std::uint64_t));
  std::uint64_t* directory_ = nullptr;
  std::size_t directory_capacity_ = 0;
  std::uint32_t next_page_id_ = 1;
  std::uint32_t free_page_id_head_ = 0;
  std::uint32_t free_id_count_ = 0;
  static constexpr unsigned kVariantShift = 13;
  static constexpr unsigned kSizeMask = (1u << kVariantShift) - 1;
  static constexpr unsigned kVariantMask = (kPageBytes - 1) >> kVariantShift;
  // Only allocate free-list heads for the five active layouts.
  static constexpr unsigned kVariantCount = 5;
  static_assert(kVariantCount <= kVariantMask + 1);
  static_assert(kSizeMask >= 4096);
  // Only the owner touches these heads. Packing each 21-bit page ID into
  // three bytes keeps all five sets of free lists in a sub-KiB arena.
  // Readers still use the aligned, atomically published directory.
  struct [[gnu::packed]] AvailableHead {
    std::uint32_t page_id_ : 24 = 0;
  };
  static_assert(kMaximumPageId < (1u << 24));
  static_assert(sizeof(AvailableHead) == 3);
  std::array<std::array<AvailableHead, kSmallClassCount>, kVariantCount>
      available_page_heads_{};
  SmallSpan* small_spans_head_ = nullptr;
  SmallSpan* available_spans_head_ = nullptr;
};

constexpr std::array<std::uint16_t, ScanHashMapEntryArena::kSmallClassCount>
ScanHashMapEntryArena::BuildClassSizes() noexcept {
  std::array<std::uint16_t, kSmallClassCount> sizes{};
  std::size_t index = 0;
  for (std::uint16_t size = kMinSlotBytes; size <= 128; size += 8) {
    sizes[index++] = size;
  }
  for (std::uint16_t size = 144; size <= 256; size += 16) {
    sizes[index++] = size;
  }
  for (std::uint16_t size = 288; size <= 512; size += 32) {
    sizes[index++] = size;
  }
  for (std::uint16_t size = 576; size <= 1024; size += 64) {
    sizes[index++] = size;
  }
  for (std::uint16_t size = 1152; size <= 2048; size += 128) {
    sizes[index++] = size;
  }
  for (std::uint16_t size = 2304; size <= 4096; size += 256) {
    sizes[index++] = size;
  }
  assert(index == sizes.size());
  return sizes;
}

constexpr std::array<std::uint8_t, 513>
ScanHashMapEntryArena::BuildClassLookup() noexcept {
  constexpr auto sizes = BuildClassSizes();
  static_assert(std::all_of(sizes.begin(), sizes.end(), [](auto size) {
    return size % kSlotAlignment == 0;
  }));
  std::array<std::uint8_t, 513> lookup{};
  for (std::size_t units = 0; units < lookup.size(); ++units) {
    const std::size_t bytes = units * 8;
    std::size_t index = 0;
    while (index + 1 < sizes.size() && sizes[index] < bytes) {
      ++index;
    }
    lookup[units] = static_cast<std::uint8_t>(index);
  }
  return lookup;
}

inline constexpr std::array<std::uint16_t,
                            ScanHashMapEntryArena::kSmallClassCount>
    ScanHashMapEntryArena::kClassSizes =
        ScanHashMapEntryArena::BuildClassSizes();
inline constexpr std::array<std::uint8_t, 513>
    ScanHashMapEntryArena::kClassLookup =
        ScanHashMapEntryArena::BuildClassLookup();

inline ScanHashMapEntryArena::ScanHashMapEntryArena(
    std::uint32_t maximum_page_id, bool externally_admitted,
    bool externally_accounted, unsigned owner_shard, std::uint8_t page_tag)
    : maximum_page_id_(std::min(maximum_page_id, kMaximumPageId)),
      page_tag_(page_tag),
      externally_admitted_(externally_admitted),
      allocation_domain_{.owner_shard_ = owner_shard,
                         .externally_admitted_ = externally_admitted,
                         .externally_accounted_ = externally_accounted} {}

inline ScanHashMapEntryArena::~ScanHashMapEntryArena() {
  for (std::uint32_t page_id = 1; page_id < next_page_id_; ++page_id) {
    const std::uint64_t descriptor = DirectoryDescriptor(page_id);
    if (descriptor == 0 ||
        (descriptor & std::uint64_t{0xffff}) == kFreePageMarker) {
      continue;
    }
    auto* page =
        reinterpret_cast<PageHeader*>(descriptor & ~std::uint64_t{0xffff});
    assert(page->live_count_ == 0 &&
           "entry arena outlived a map that still owns entries");
    if (page->small_span_ == nullptr) {
      DeallocateRetainedBytes(allocation_domain_, page, kPageBytes);
    }
  }
  while (small_spans_head_ != nullptr) {
    SmallSpan* span = small_spans_head_;
    small_spans_head_ = span->all_next_;
    DeallocateRetainedBytes(allocation_domain_, span->storage_, kPageBytes);
    DestroyRetainedObject(allocation_domain_, span);
  }
  if (directory_ != nullptr) {
    DeallocateRetainedBytes(allocation_domain_, directory_,
                            alignof(std::uint64_t));
  }
}

inline bool ScanHashMapEntryArena::PreallocateDirectory() {
  const std::size_t capacity = static_cast<std::size_t>(maximum_page_id_) + 1;
  return directory_capacity_ == capacity || ResizeDirectory(capacity);
}

inline std::uint8_t ScanHashMapEntryArena::ClassFor(
    std::size_t bytes) noexcept {
  if (bytes > 4096) return kLargeClassMarker;
  const std::size_t units = (std::max<std::size_t>(bytes, 1) + 7) >> 3;
  return kClassLookup[units];
}

inline std::size_t ScanHashMapEntryArena::ClassBytes(
    std::uint8_t class_index) noexcept {
  assert(class_index < kClassSizes.size());
  return kClassSizes[class_index];
}

inline std::byte* ScanHashMapEntryArena::SlotAddress(
    PageHeader* page, std::uint16_t slot) noexcept {
  return reinterpret_cast<std::byte*>(page) + kPageHeaderBytes +
         static_cast<std::size_t>(slot) * page->block_size_;
}

inline const std::byte* ScanHashMapEntryArena::SlotAddress(
    const PageHeader* page, std::uint16_t slot) noexcept {
  return reinterpret_cast<const std::byte*>(page) + kPageHeaderBytes +
         static_cast<std::size_t>(slot) * page->block_size_;
}

inline std::uint64_t ScanHashMapEntryArena::DirectoryDescriptor(
    std::uint32_t page_id) const noexcept {
  // next_page_id_ is owner-only and can advance during a remote Resolve.
  // Validate against the fixed capacity, not that mutable high watermark.
  assert(page_id != 0 && page_id <= maximum_page_id_);
  assert(directory_ != nullptr && page_id < directory_capacity_);
  return std::atomic_ref(directory_[page_id]).load(std::memory_order_acquire);
}

inline void ScanHashMapEntryArena::SetDirectoryDescriptor(
    std::uint32_t page_id, std::uint64_t descriptor) noexcept {
  assert(page_id != 0 && page_id < next_page_id_);
  assert(directory_ != nullptr && page_id < directory_capacity_);
  std::atomic_ref(directory_[page_id])
      .store(descriptor, std::memory_order_release);
}

inline std::size_t ScanHashMapEntryArena::NextDirectoryCapacity()
    const noexcept {
  const std::size_t maximum_capacity =
      static_cast<std::size_t>(maximum_page_id_) + 1;
  if (directory_capacity_ >= maximum_capacity) return directory_capacity_;
  if (directory_capacity_ == 0) {
    return std::min(kInitialDirectoryCapacity, maximum_capacity);
  }
  return std::min(directory_capacity_ * 2, maximum_capacity);
}

inline bool ScanHashMapEntryArena::EnsureDirectoryCapacity() {
  if (next_page_id_ < directory_capacity_) return true;
  return ResizeDirectory(NextDirectoryCapacity());
}

inline bool ScanHashMapEntryArena::ResizeDirectory(std::size_t next_capacity) {
  if (next_capacity <= directory_capacity_ ||
      next_capacity >
          std::numeric_limits<std::size_t>::max() / sizeof(std::uint64_t)) {
    return false;
  }
  auto* next = static_cast<std::uint64_t*>(TryAllocateRetainedBytes(
      allocation_domain_, next_capacity * sizeof(std::uint64_t),
      alignof(std::uint64_t)));
  if (next == nullptr) return false;
  // Zero descriptors let HandleOf reject a live pointer owned by another arena
  // without consulting next_page_id_, which can change on the allocating owner.
  // This initialization precedes publication of the directory to any reader.
  std::uninitialized_value_construct_n(next, next_capacity);
  // Slot zero is permanently invalid; retain all published and recycled IDs.
  if (directory_ != nullptr && next_page_id_ > 1) {
    std::memcpy(next + 1, directory_ + 1,
                (next_page_id_ - 1) * sizeof(std::uint64_t));
  }
  if (directory_ != nullptr) {
    DeallocateRetainedBytes(allocation_domain_, directory_,
                            alignof(std::uint64_t));
  }
  directory_ = next;
  directory_capacity_ = next_capacity;
  return true;
}

inline std::size_t ScanHashMapEntryArena::DirectoryGrowthBytesForNextPage(
    unsigned ids) const noexcept {
  if (ids <= free_id_count_) return 0;
  const auto last = next_page_id_ + (ids - free_id_count_) - 1;
  if (last > maximum_page_id_ || last < directory_capacity_) return 0;
  const std::size_t next_capacity = NextDirectoryCapacity();
  if (next_capacity <= directory_capacity_ ||
      next_capacity >
          std::numeric_limits<std::size_t>::max() / sizeof(std::uint64_t)) {
    return std::numeric_limits<std::size_t>::max();
  }
  const std::size_t next_bytes =
      AllocatorUsableSizeForRequest(next_capacity * sizeof(std::uint64_t));
  const std::size_t current_bytes =
      directory_ == nullptr ? 0 : mi_usable_size(directory_);
  return next_bytes >= current_bytes ? next_bytes - current_bytes
                                     : std::numeric_limits<std::size_t>::max();
}

inline std::uint32_t ScanHashMapEntryArena::AllocatePageId() {
  if (free_page_id_head_ != 0) {
    const std::uint32_t page_id = free_page_id_head_;
    const std::uint64_t descriptor = DirectoryDescriptor(page_id);
    assert((descriptor & std::uint64_t{0xffff}) == kFreePageMarker);
    free_page_id_head_ = static_cast<std::uint32_t>(descriptor >> 16);
    --free_id_count_;
    SetDirectoryDescriptor(page_id, 0);
    return page_id;
  }
  if (next_page_id_ > maximum_page_id_) return 0;
  const std::uint32_t page_id = next_page_id_;
  if (!EnsureDirectoryCapacity()) return 0;
  ++next_page_id_;
  SetDirectoryDescriptor(page_id, 0);
  return page_id;
}

inline void ScanHashMapEntryArena::ReleasePageId(
    std::uint32_t page_id) noexcept {
  assert(page_id != 0 && page_id < next_page_id_ &&
         DirectoryDescriptor(page_id) == 0);
  SetDirectoryDescriptor(
      page_id,
      (static_cast<std::uint64_t>(free_page_id_head_) << 16) | kFreePageMarker);
  free_page_id_head_ = page_id;
  ++free_id_count_;
}

inline void ScanHashMapEntryArena::AddAvailable(PageHeader* page) {
  assert(page != nullptr && page->class_index_ < kSmallClassCount &&
         !page->listed_available_);
  auto& head = available_page_heads_[page->variant_][page->class_index_];
  page->available_previous_ = 0;
  page->available_next_ = head.page_id_;
  if (page->available_next_ != 0) {
    PageHeader* next = PageFor(page->available_next_ << kSlotBits);
    assert(next != nullptr);
    next->available_previous_ = page->page_id_;
  }
  head.page_id_ = page->page_id_;
  page->listed_available_ = true;
}

inline void ScanHashMapEntryArena::RemoveAvailable(PageHeader* page) noexcept {
  if (!page->listed_available_) return;
  if (page->available_previous_ == 0) {
    auto& head = available_page_heads_[page->variant_][page->class_index_];
    assert(head.page_id_ == page->page_id_);
    head.page_id_ = page->available_next_;
  } else {
    PageHeader* previous = PageFor(page->available_previous_ << kSlotBits);
    assert(previous != nullptr);
    previous->available_next_ = page->available_next_;
  }
  if (page->available_next_ != 0) {
    PageHeader* next = PageFor(page->available_next_ << kSlotBits);
    assert(next != nullptr);
    next->available_previous_ = page->available_previous_;
  }
  page->available_previous_ = 0;
  page->available_next_ = 0;
  page->listed_available_ = false;
}

inline void ScanHashMapEntryArena::AddAvailableSpan(SmallSpan* span) {
  assert(span != nullptr && span->free_page_mask_ != 0 &&
         !span->listed_available_);
  span->available_previous_ = nullptr;
  span->available_next_ = available_spans_head_;
  if (available_spans_head_ != nullptr) {
    available_spans_head_->available_previous_ = span;
  }
  available_spans_head_ = span;
  span->listed_available_ = true;
}

inline void ScanHashMapEntryArena::RemoveAvailableSpan(
    SmallSpan* span) noexcept {
  if (!span->listed_available_) return;
  if (span->available_previous_ == nullptr) {
    assert(available_spans_head_ == span);
    available_spans_head_ = span->available_next_;
  } else {
    span->available_previous_->available_next_ = span->available_next_;
  }
  if (span->available_next_ != nullptr) {
    span->available_next_->available_previous_ = span->available_previous_;
  }
  span->available_previous_ = nullptr;
  span->available_next_ = nullptr;
  span->listed_available_ = false;
}

inline ScanHashMapEntryArena::SmallSpan*
ScanHashMapEntryArena::AllocateSmallSpan() {
  auto span_owner = TryMakeRetainedUnique<SmallSpan>(allocation_domain_);
  if (span_owner == nullptr) return nullptr;
  auto* span = span_owner.get();
  // The pinned mimalloc's aligned path adds alignment - 1 before rounding.
  // Requesting 960 KiB normally yields a full 1 MiB instead of 1088 KiB.
  // mi_expand neither moves nor initializes storage; its result is the only
  // capacity check needed. Debug padding disables expansion, and direct OS
  // allocations can lose usable bytes to alignment, so neither may publish
  // the sixteenth page without a successful expansion or a full-size request.
  span->storage_ = TryAllocateRetainedBytes(
      allocation_domain_, kSpanBytes - kPageBytes, kPageBytes);
  if (span->storage_ == nullptr) return nullptr;
  if (mi_expand(span->storage_, kSpanBytes) == nullptr) [[unlikely]] {
    // Release the smaller allocation and its retained charge before admitting
    // the fallback. A rejected fallback leaves no partially published span.
    DeallocateRetainedBytes(allocation_domain_, span->storage_, kPageBytes);
    span->storage_ =
        TryAllocateRetainedBytes(allocation_domain_, kSpanBytes, kPageBytes);
  }
  if (span->storage_ == nullptr) return nullptr;
  span->all_previous_ = nullptr;
  span->all_next_ = small_spans_head_;
  if (small_spans_head_ != nullptr) small_spans_head_->all_previous_ = span;
  small_spans_head_ = span;
  ++allocated_spans_;
  AddAvailableSpan(span);
  return span_owner.release();
}

inline void ScanHashMapEntryArena::ReleaseSmallSpan(SmallSpan* span) noexcept {
  assert(span != nullptr && span->live_pages_ == 0);
  RemoveAvailableSpan(span);
  if (span->all_previous_ == nullptr) {
    assert(small_spans_head_ == span);
    small_spans_head_ = span->all_next_;
  } else {
    span->all_previous_->all_next_ = span->all_next_;
  }
  if (span->all_next_ != nullptr) {
    span->all_next_->all_previous_ = span->all_previous_;
  }
  assert(allocated_spans_ != 0);
  --allocated_spans_;
  DeallocateRetainedBytes(allocation_domain_, span->storage_, kPageBytes);
  DestroyRetainedObject(allocation_domain_, span);
}

inline ScanHashMapEntryArena::PageHeader* ScanHashMapEntryArena::AllocatePage(
    std::uint8_t class_index, std::size_t requested_bytes,
    std::uint8_t variant) {
  const auto ids = PageIdsFor(requested_bytes);
  if (!HasPageIds(ids)) return nullptr;
  const std::uint32_t page_id = AllocatePageId();
  if (page_id == 0) return nullptr;
  const std::uint32_t second_id = ids == 2 ? AllocatePageId() : 0;
  if (ids == 2 && !second_id) {
    ReleasePageId(page_id);
    return nullptr;
  }
  auto release_ids = [&] {
    if (second_id) ReleasePageId(second_id);
    ReleasePageId(page_id);
  };
  const bool large = class_index == kLargeClassMarker;
  const std::size_t block_size = large
                                     ? ((requested_bytes + 7) & ~std::size_t{7})
                                     : ClassBytes(class_index);
  if (block_size > std::numeric_limits<std::size_t>::max() - kPageHeaderBytes) {
    release_ids();
    return nullptr;
  }
  const std::size_t required = kPageHeaderBytes + block_size;
  const std::size_t allocation_bytes =
      large ? ((required + kPageBytes - 1) & ~(kPageBytes - 1)) : 0;
  void* storage = nullptr;
  SmallSpan* small_span = nullptr;
  unsigned span_slot = 0;
  if (large) {
    storage = TryAllocateRetainedBytes(allocation_domain_, allocation_bytes,
                                       kPageBytes);
    if (storage == nullptr) {
      release_ids();
      return nullptr;
    }
  } else {
    small_span = available_spans_head_ == nullptr ? AllocateSmallSpan()
                                                  : available_spans_head_;
    if (small_span == nullptr) {
      release_ids();
      return nullptr;
    }
    span_slot = std::countr_zero(small_span->free_page_mask_);
    assert(span_slot < kPagesPerSpan);
    small_span->free_page_mask_ &=
        static_cast<std::uint16_t>(~(std::uint32_t{1} << span_slot));
    ++small_span->live_pages_;
    if (small_span->free_page_mask_ == 0) RemoveAvailableSpan(small_span);
    storage =
        static_cast<std::byte*>(small_span->storage_) + span_slot * kPageBytes;
  }
  if (storage == nullptr) {
    release_ids();
    return nullptr;
  }
  auto* page = new (storage) PageHeader();
  page->page_tag_ = page_tag_;
  page->variant_ = variant;
  page->page_id_ = page_id;
  page->second_page_id_ = second_id;
  page->allocation_bytes_ = static_cast<std::uint32_t>(allocation_bytes);
  page->block_size_ = static_cast<std::uint32_t>(block_size);
  page->class_index_ = class_index;
  if (!large) {
    page->small_span_ = small_span;
    page->span_slot_ = static_cast<std::uint8_t>(span_slot);
  }
  page->capacity_ = large ? 1
                          : static_cast<std::uint16_t>(
                                (kPageBytes - kPageHeaderBytes) / block_size);
  assert(page->capacity_ != 0 && page->capacity_ <= (ids << kSlotBits));
  assert(large || block_size <= kSizeMask);
  const std::uint64_t descriptor =
      reinterpret_cast<std::uintptr_t>(page) |
      (std::uint64_t{variant} << kVariantShift) |
      static_cast<std::uint64_t>(large ? kLargeClassMarker : block_size);
  SetDirectoryDescriptor(page_id, descriptor);
  if (second_id) SetDirectoryDescriptor(second_id, descriptor | kSecondSegment);
  ++allocated_pages_;
  if (!large) AddAvailable(page);
  return page;
}

inline ScanHashMapEntryArena::PageHeader* ScanHashMapEntryArena::PageFor(
    Handle handle) const noexcept {
  const std::uint32_t page_id = handle >> kSlotBits;
  if (page_id == 0 || page_id >= next_page_id_) return nullptr;
  const std::uint64_t descriptor = DirectoryDescriptor(page_id);
  const std::uint64_t marker = descriptor & std::uint64_t{0xffff};
  if (descriptor == 0 || marker == kFreePageMarker) return nullptr;
  return reinterpret_cast<PageHeader*>(descriptor & ~std::uint64_t{0xffff});
}

inline bool ScanHashMapEntryArena::CanAllocate(
    std::size_t bytes, std::uint8_t variant) const noexcept {
  assert(variant < kVariantCount);
  const std::uint8_t class_index = ClassFor(bytes);
  if (class_index != kLargeClassMarker &&
      available_page_heads_[variant][class_index].page_id_ != 0) {
    return true;
  }
  return HasPageIds(PageIdsFor(bytes));
}

inline std::size_t ScanHashMapEntryArena::AllocationBytesIfNewPage(
    std::size_t bytes, std::uint8_t variant) const noexcept {
  assert(variant < kVariantCount);
  const std::uint8_t class_index = ClassFor(bytes);
  if (class_index != kLargeClassMarker &&
      available_page_heads_[variant][class_index].page_id_ != 0) {
    return 0;
  }
  const std::size_t directory_bytes =
      DirectoryGrowthBytesForNextPage(PageIdsFor(bytes));
  auto add = [](std::size_t left, std::size_t right) noexcept {
    return right > std::numeric_limits<std::size_t>::max() - left
               ? std::numeric_limits<std::size_t>::max()
               : left + right;
  };
  if (class_index != kLargeClassMarker) {
    // Existing spans and intrusive availability lists need no heap growth. Any
    // retained directory-array growth is charged exactly; a new span retains
    // the alignment allowance because mimalloc may round the 64 KiB-aligned
    // mapping upward.
    return available_spans_head_ == nullptr
               ? add(kSmallSpanAdmissionBytes, directory_bytes)
               : directory_bytes;
  }
  const std::size_t block_size =
      bytes > std::numeric_limits<std::size_t>::max() - 7
          ? std::numeric_limits<std::size_t>::max()
          : (bytes + 7) & ~std::size_t{7};
  if (block_size > std::numeric_limits<std::size_t>::max() - kPageHeaderBytes) {
    return std::numeric_limits<std::size_t>::max();
  }
  const std::size_t required = kPageHeaderBytes + block_size;
  if (required > std::numeric_limits<std::size_t>::max() - (kPageBytes - 1)) {
    return std::numeric_limits<std::size_t>::max();
  }
  const std::size_t allocation_bytes =
      (required + kPageBytes - 1) & ~(kPageBytes - 1);
  return add(add(allocation_bytes, kPageBytes), directory_bytes);
}

inline ScanHashMapEntryArena::Allocation ScanHashMapEntryArena::Allocate(
    std::size_t bytes, std::uint8_t variant) {
  assert(variant < kVariantCount);
  const std::uint8_t class_index = ClassFor(bytes);
  PageHeader* page = nullptr;
  const std::uint32_t head =
      class_index == kLargeClassMarker
          ? 0
          : available_page_heads_[variant][class_index].page_id_;
  if (head != 0) {
    page = PageFor(head << kSlotBits);
    assert(page != nullptr);
  } else {
    page = AllocatePage(class_index, bytes, variant);
  }
  if (page == nullptr) return {};

  std::uint16_t slot = 0;
  if (page->free_head_ != kNoSlot) {
    slot = page->free_head_;
    std::memcpy(&page->free_head_, SlotAddress(page, slot), sizeof(slot));
  } else {
    assert(page->next_unused_ < page->capacity_);
    slot = page->next_unused_++;
  }
  ++page->live_count_;
  if (page->live_count_ == page->capacity_ && page->listed_available_) {
    RemoveAvailable(page);
  }
  const Handle handle = MakeHandle(page, slot);
  assert(handle != 0);
  return {.handle_ = handle, .pointer_ = SlotAddress(page, slot)};
}

inline void ScanHashMapEntryArena::ReleasePage(PageHeader* page) noexcept {
  assert(page != nullptr && page->live_count_ == 0);
  RemoveAvailable(page);
  const std::uint32_t page_id = page->page_id_;
  SmallSpan* span = page->small_span_;
  const std::uint8_t span_slot = page->span_slot_;
  SetDirectoryDescriptor(page_id, 0);
  if (const auto second = page->second_page_id_) {
    SetDirectoryDescriptor(second, 0);
    ReleasePageId(second);
  }
  page->~PageHeader();
  if (span == nullptr) {
    DeallocateRetainedBytes(allocation_domain_, page, kPageBytes);
  } else {
    assert(span_slot < kPagesPerSpan && span->live_pages_ != 0);
    const std::uint16_t page_bit =
        static_cast<std::uint16_t>(std::uint32_t{1} << span_slot);
    assert((span->free_page_mask_ & page_bit) == 0);
    const bool was_full = span->free_page_mask_ == 0;
    span->free_page_mask_ |= page_bit;
    --span->live_pages_;
    if (span->live_pages_ == 0) {
      ReleaseSmallSpan(span);
    } else if (was_full) {
      AddAvailableSpan(span);
    }
  }
  ReleasePageId(page_id);
  assert(allocated_pages_ != 0);
  --allocated_pages_;
}

inline void ScanHashMapEntryArena::Deallocate(Handle handle) noexcept {
  PageHeader* page = PageFor(handle);
  assert(page != nullptr);
  const auto id = handle >> kSlotBits;
  assert(id == page->page_id_ || id == page->second_page_id_);
  const std::uint16_t slot =
      (handle & kSlotMask) |
      (static_cast<unsigned>(id != page->page_id_) << kSlotBits);
  assert(slot < page->capacity_ && page->live_count_ != 0);
  const bool was_full = page->live_count_ == page->capacity_;
  std::memcpy(SlotAddress(page, slot), &page->free_head_, sizeof(slot));
  page->free_head_ = slot;
  --page->live_count_;
  if (was_full && page->class_index_ != kLargeClassMarker) {
    AddAvailable(page);
  }
  if (page->live_count_ == 0) ReleasePage(page);
}

inline ScanHashMapEntryArena::Resolved
ScanHashMapEntryArena::ResolveWithVariant(Handle handle) const noexcept {
  const std::uint32_t page_id = handle >> kSlotBits;
  assert(page_id != 0 && page_id <= maximum_page_id_);
  const std::uint64_t descriptor = DirectoryDescriptor(page_id);
  const std::uint64_t marker = descriptor & kSizeMask;
  const auto variant =
      static_cast<std::uint8_t>((descriptor >> kVariantShift) & kVariantMask);
  assert(descriptor != 0 && marker != kFreePageMarker);

  const auto* page =
      reinterpret_cast<const PageHeader*>(descriptor & ~std::uint64_t{0xffff});
  if (marker == kLargeClassMarker) {
    assert((handle & kSlotMask) == 0);
    return {const_cast<std::byte*>(SlotAddress(page, 0)), variant};
  }

  // The descriptor publishes immutable layout together with the page
  // address. A live bucket handle is already known to select an allocated
  // slot, so release lookup needs neither a size-class table load nor a
  // capacity division before it can address the entry.
  const std::size_t block_size = marker & ~kSecondSegment;
  const auto slot =
      (handle & kSlotMask) | ((marker & kSecondSegment) << kSlotBits);
  assert(block_size >= kClassSizes.front() &&
         block_size <= kClassSizes.back() && block_size % kSlotAlignment == 0);
  assert(slot < (kPageBytes - kPageHeaderBytes) / block_size);
  return {const_cast<std::byte*>(reinterpret_cast<const std::byte*>(page) +
                                 kPageHeaderBytes + slot * block_size),
          variant};
}

inline ScanHashMapEntryArena::Handle ScanHashMapEntryArena::HandleOf(
    const void* pointer) const noexcept {
  if (pointer == nullptr) return 0;
  const auto address = reinterpret_cast<std::uintptr_t>(pointer);
  const auto page_address = address & ~(kPageBytes - 1);
  const auto* page = reinterpret_cast<const PageHeader*>(page_address);
  const std::uintptr_t data = page_address + kPageHeaderBytes;
  if (address < data || page->page_id_ == 0 || page->block_size_ == 0 ||
      (address - data) % page->block_size_ != 0) {
    return 0;
  }
  if (page->page_id_ >= directory_capacity_ ||
      (DirectoryDescriptor(page->page_id_) & ~std::uint64_t{0xffff}) !=
          page_address) {
    return 0;
  }
  const std::size_t slot = (address - data) / page->block_size_;
  if (slot >= page->capacity_) return 0;
  return MakeHandle(page, static_cast<std::uint16_t>(slot));
}

// The default policy stores every value directly in Entry. Specialized maps
// may split a value into a common hot-path prefix and an optional derived
// payload and a variable byte tail before the key metadata. A policy can
// bind immutable arena context for allocation, lookup and in-place updates.
// TailBytesFor on a stored value follows its retained widths. ForStored and
// TailBytes must also work on a live entry after its map has been detached.
// CanAssign must reject a value that needs a wider representation.
// InitializeTail runs before the key tail is populated.
// Maps that can verify digest candidates externally may bound the inline key
// payload. By default every key stays complete, including long snapshot keys.
template <typename Value, std::size_t MaxInlineKeyBytes =
                              std::numeric_limits<std::size_t>::max()>
struct ScanHashMapInlineEntryPolicy {
  ScanHashMapInlineEntryPolicy() = default;
  explicit ScanHashMapInlineEntryPolicy(const ScanHashMapEntryArena&) noexcept {
  }

  static constexpr std::size_t kMaxInlineKeyBytes = MaxInlineKeyBytes;
  using StoredValue = Value;
  struct Extra {};
  static constexpr std::size_t kMaxTailBytes = 0;
  static constexpr std::size_t TailBytesFor(const Value&) noexcept { return 0; }
  static constexpr std::size_t TailBytes(const StoredValue&) noexcept {
    return 0;
  }
  // Inline values have no layout state to recover from their arena.
  static ScanHashMapInlineEntryPolicy ForStored(const StoredValue&) noexcept {
    return {};
  }
  static constexpr bool CanAssign(const StoredValue&, const Value&) noexcept {
    return true;
  }
  static void InitializeTail(StoredValue*, const Value&, std::byte*) noexcept {}

  static constexpr bool HasExtraValue(const Value&) noexcept { return false; }
  static constexpr bool HasExtraStored(const StoredValue&) noexcept {
    return false;
  }
  static StoredValue Store(const Value& value) { return value; }
  static Extra StoreExtra(const Value&) noexcept { return {}; }
  static Value Load(const StoredValue& value, const Extra*) { return value; }
  static void Assign(StoredValue* stored, Extra*, const Value& value,
                     std::byte*) {
    *stored = value;
  }
};

// Reader registration and closure share one word, so a writer cannot miss a
// reader entering between its zero-count check and the first mutation.
struct alignas(64) ScanHashMapReadState {
  static constexpr std::uint32_t kClosed = std::uint32_t{1} << 31;
  static constexpr std::uint32_t kReadersMask = kClosed - 1;
  std::atomic<std::uint32_t> state_{kClosed};
  // Owner-only nesting includes suspended writer scopes. Releasing one scope
  // must not reopen a stripe still closed by another writer or a resize.
  std::uint32_t writers_ = 0;
  // Immutable after reader admission is published.
  void* notify_context_ = nullptr;
  void (*notify_)(void*) noexcept = nullptr;
};
static_assert(sizeof(ScanHashMapReadState) == 64);
static_assert(std::atomic<std::uint32_t>::is_always_lock_free);

class ScanHashMapReadGuard {
 public:
  ScanHashMapReadGuard() = default;
  explicit ScanHashMapReadGuard(ScanHashMapReadState* state) : state_(state) {}
  ScanHashMapReadGuard(const ScanHashMapReadGuard&) = delete;
  ScanHashMapReadGuard& operator=(const ScanHashMapReadGuard&) = delete;
  ScanHashMapReadGuard(ScanHashMapReadGuard&& other) noexcept
      : state_(std::exchange(other.state_, nullptr)) {}
  ScanHashMapReadGuard& operator=(ScanHashMapReadGuard&& other) noexcept {
    Reset();
    state_ = std::exchange(other.state_, nullptr);
    return *this;
  }
  ~ScanHashMapReadGuard() { Reset(); }
  explicit operator bool() const noexcept { return state_ != nullptr; }
  void Reset() noexcept {
    if (auto* state = std::exchange(state_, nullptr)) {
      const auto notify = state->notify_;
      void* context = state->notify_context_;
      const auto old = state->state_.fetch_sub(1, std::memory_order_acq_rel);
      assert((old & ScanHashMapReadState::kReadersMask) != 0);
      if (old == (ScanHashMapReadState::kClosed | 1) && notify) notify(context);
    }
  }

 private:
  ScanHashMapReadState* state_ = nullptr;
};

template <std::size_t Count>
struct ScanHashMapReadStates {
  static_assert(Count > 0 && Count <= 64 && std::has_single_bit(Count));
  static constexpr std::uint64_t kAll = ~std::uint64_t{0} >> (64 - Count);
  static constexpr auto kClosed = ScanHashMapReadState::kClosed;
  static constexpr auto kReadersMask = ScanHashMapReadState::kReadersMask;

  class WriteGuard {
   public:
    WriteGuard() = default;
    WriteGuard(ScanHashMapReadStates* states, std::uint64_t mask, bool all)
        : states_(states), mask_(mask), all_(all) {
      if (all_)
        states_->CloseStructural();
      else
        states_->Close(mask_);
    }
    WriteGuard(const WriteGuard&) = delete;
    WriteGuard& operator=(const WriteGuard&) = delete;
    WriteGuard(WriteGuard&& other) noexcept
        : states_(std::exchange(other.states_, nullptr)),
          mask_(other.mask_),
          all_(other.all_) {}
    WriteGuard& operator=(WriteGuard&& other) noexcept {
      Reset();
      states_ = std::exchange(other.states_, nullptr);
      mask_ = other.mask_;
      all_ = other.all_;
      return *this;
    }
    ~WriteGuard() { Reset(); }
    bool ready() const noexcept {
      return states_ == nullptr || states_->Drained(mask_);
    }
    void Reset() noexcept {
      if (auto* states = std::exchange(states_, nullptr)) {
        if (all_)
          states->OpenStructural();
        else
          states->Open(mask_);
      }
    }

   private:
    ScanHashMapReadStates* states_ = nullptr;
    std::uint64_t mask_ = 0;
    bool all_ = false;
  };

  std::array<ScanHashMapReadState, Count> stripes_{};

  void Prefetch() const noexcept { __builtin_prefetch(&disabled_, 0, 3); }

  ScanHashMapReadGuard TryRead(std::uint64_t hash) noexcept {
    if (disabled_.load(std::memory_order_acquire)) return {};
    auto& state = stripes_[hash & (Count - 1)].state_;
    auto old = state.load(std::memory_order_relaxed);
    if ((old & kClosed) != 0 || (old & kReadersMask) == kReadersMask) return {};
    // One attempt: reader contention falls back rather than spinning on a
    // connection worker. No table or entry may be touched before this CAS.
    if (!state.compare_exchange_strong(old, old + 1, std::memory_order_acquire,
                                       std::memory_order_relaxed))
      return {};
    return ScanHashMapReadGuard(&stripes_[hash & (Count - 1)]);
  }
  void CloseIntent(std::uint64_t hash) noexcept {
    Close(std::uint64_t{1} << (hash & (Count - 1)));
  }
  void OpenIntent(std::uint64_t hash) noexcept {
    Open(std::uint64_t{1} << (hash & (Count - 1)));
  }
  bool IntentReady(std::uint64_t hash) const noexcept {
    return Drained(std::uint64_t{1} << (hash & (Count - 1)));
  }
  void SetNotifier(void* context, void (*notify)(void*) noexcept) {
    assert(!enabled_);
    for (auto& stripe : stripes_) {
      stripe.notify_context_ = context;
      stripe.notify_ = notify;
    }
  }
  WriteGuard Write(std::uint64_t hash) noexcept {
    if (!enabled_) return {};
    return WriteGuard(this, std::uint64_t{1} << (hash & (Count - 1)), false);
  }
  WriteGuard WriteAll() noexcept {
    if (!enabled_) return {};
    return WriteGuard(this, kAll, true);
  }
  // Enable only on a published, lifetime-protected map and a fixed arena.
  // Initial recovery and detached populations remain owner-only.
  void Enable() noexcept {
    assert(!enabled_ && Drained(kAll));
    enabled_ = true;
    for (auto& stripe : stripes_) {
      if (stripe.writers_ == 0)
        stripe.state_.fetch_and(~kClosed, std::memory_order_release);
    }
    PublishDisabled();
  }
  void SetPopulated(bool populated) noexcept {
    populated_ = populated;
    PublishDisabled();
  }
  void BlockResize() noexcept {
    if (resize_blocked_) return;
    resize_blocked_ = true;
    CloseStructural();
  }
  void EndResize() noexcept {
    if (!resize_blocked_) return;
    resize_blocked_ = false;
    OpenStructural();
  }
  bool Drained(std::uint64_t mask = kAll) const noexcept {
    if (structural_drained_) return true;
    const bool all = mask == kAll;
    while (mask != 0) {
      const auto index = std::countr_zero(mask);
      if ((stripes_[index].state_.load(std::memory_order_acquire) &
           kReadersMask) != 0)
        return false;
      mask &= mask - 1;
    }
    // All stripes remain closed until the last structural scope exits. Once
    // drained, owner mutations and rehash steps can reuse that observation.
    if (all && structural_writers_ != 0) structural_drained_ = true;
    return true;
  }

 private:
  void CloseStructural() noexcept {
    if (structural_writers_++ != 0) return;
    PublishDisabled();
    Close(kAll);
  }
  void OpenStructural() noexcept {
    assert(structural_writers_ != 0);
    if (--structural_writers_ != 0) return;
    structural_drained_ = false;
    Open(kAll);
    PublishDisabled();
  }
  void PublishDisabled() noexcept {
    const bool disabled = !enabled_ || !populated_ || structural_writers_ != 0;
    // Ordinary single-stripe writes must not invalidate the global probe's
    // cache line. Only population/structural admission transitions publish it.
    if (disabled != published_disabled_) {
      disabled_.store(disabled, std::memory_order_release);
      published_disabled_ = disabled;
    }
  }
  void Close(std::uint64_t mask) noexcept {
    while (mask != 0) {
      auto& stripe = stripes_[std::countr_zero(mask)];
      if (stripe.writers_++ == 0)
        stripe.state_.fetch_or(kClosed, std::memory_order_acq_rel);
      mask &= mask - 1;
    }
  }
  void Open(std::uint64_t mask) noexcept {
    while (mask != 0) {
      auto& stripe = stripes_[std::countr_zero(mask)];
      assert(stripe.writers_ != 0);
      if (--stripe.writers_ == 0 && enabled_)
        stripe.state_.fetch_and(~kClosed, std::memory_order_release);
      mask &= mask - 1;
    }
  }
  // Keep the global probe off the per-stripe reader/writer counter lines.
  alignas(64) std::atomic<bool> disabled_{true};
  bool enabled_ = false;
  bool populated_ = false;
  bool resize_blocked_ = false;
  bool published_disabled_ = true;
  // Owner-only. Resize and enclosing mutations share one all-stripe closure;
  // finishing the last rehash step cannot reopen an enclosing writer's scope.
  mutable bool structural_drained_ = false;
  unsigned structural_writers_ = 0;
};

// Owner-only maps retain their original footprint and alignment. Their write
// guards compile to empty objects and perform no atomic operations.
template <>
struct ScanHashMapReadStates<0> {
  struct WriteGuard {
    bool ready() const noexcept { return true; }
    void Reset() noexcept {}
  };
  WriteGuard Write(std::uint64_t) noexcept { return {}; }
  WriteGuard WriteAll() noexcept { return {}; }
  void SetPopulated(bool) noexcept {}
  void BlockResize() noexcept {}
  void EndResize() noexcept {}
  bool Drained() const noexcept { return true; }
};

// Cached hashes retain the 32 address bits needed by the largest direct bucket
// table. MaxBucketExponent is configurable so tests can exercise saturation
// without allocating 2^32 buckets; production uses the full uint32_t range.
// ReadStripeCount reserves optional fixed admission state and sets the minimum
// nonempty table size so each bucket belongs to exactly one hash-selected
// stripe. Mutations remain owner-only; remote readers use TryRead and const
// lookup while holding the returned guard. Writers close and drain before
// calling synchronous mutations; missed integration fails closed.
// EntryPolicy's StoredValue and Extra must fit the arena's 8-byte alignment.
template <typename Value,
          unsigned MaxBucketExponent =
              std::numeric_limits<std::uint32_t>::digits,
          typename EntryPolicy = ScanHashMapInlineEntryPolicy<Value>,
          std::size_t ReadStripeCount = 0>
class ScanHashMap {
 public:
  using EntryHandle = ScanHashMapEntryArena::Handle;
  using WriteGuard =
      typename ScanHashMapReadStates<ReadStripeCount>::WriteGuard;
  // Digest arguments for inline keys must equal ComputeDigest(key). Entries do
  // not retain a bucket hash, so rehash and pointer-only mutation reconstruct
  // it from the live key. External entries retain the supplied digest tail.
  static_assert(MaxBucketExponent <=
                std::numeric_limits<std::uint32_t>::digits);
  static_assert(MaxBucketExponent < std::numeric_limits<std::size_t>::digits);
  static_assert(ReadStripeCount == 0 || std::has_single_bit(ReadStripeCount));
  static constexpr std::size_t kReadStripeCount = ReadStripeCount;
  static constexpr std::size_t kMinimumBucketCount =
      ReadStripeCount == 0 ? 1 : ReadStripeCount;
  static constexpr unsigned kMinimumBucketExponent =
      std::countr_zero(kMinimumBucketCount);
  static_assert(kMinimumBucketExponent <= MaxBucketExponent);

  using StoredValue = typename EntryPolicy::StoredValue;
  using EntryExtra = typename EntryPolicy::Extra;

  static constexpr bool kEncodeKeys = [] {
    if constexpr (requires { EntryPolicy::kEncodeKeys; })
      return EntryPolicy::kEncodeKeys;
    return false;
  }();
  using KeyScratch =
      std::conditional_t<kEncodeKeys, index_key::Scratch, std::array<char, 0>>;

 private:
  struct Layout {
    std::size_t bytes;
    std::uint8_t variant;
    std::uint16_t prefix = 0;
  };

 public:
  // A plan borrows immutable key bytes for one synchronous mutation. It
  // reserves neither capacity nor memory. Discard it on a retry or yield.
  class EntryPlan {
    friend class ScanHashMap;
    EntryPlan(std::string_view key, Layout layout, std::size_t value_bytes)
        : key_(key), layout_(layout), value_bytes_(value_bytes) {}
    std::string_view key_;
    Layout layout_;
    std::size_t value_bytes_;
  };

  struct ExtendedEntry;

  struct Entry {
    static constexpr std::uint32_t kMaxLogicalKeySize =
        (std::uint32_t{1} << 31) - 1;

    // The varint always stores the logical key length. The page variant fixes
    // the physical representation. Keeping the aligned value first lets common
    // entries use exactly the value's footprint instead of reserving another
    // aligned word for fixed-width key metadata and a cached bucket hash.
    StoredValue value_{};

    bool has_extra() const noexcept {
      return EntryPolicy::HasExtraStored(value_);
    }

    EntryExtra* optional_extra() noexcept {
      return has_extra() ? extra() : nullptr;
    }
    const EntryExtra* optional_extra() const noexcept {
      return has_extra() ? extra() : nullptr;
    }

    Value value() const { return EntryPolicy::Load(value_, optional_extra()); }

    bool can_assign(const Value& value) const noexcept {
      return CanAssignBound(
          BindExisting(value, EntryPolicy::ForStored(value_)));
    }

    // Standalone entries may outlive their map. Recover the policy from
    // the entry only when the owning map is unavailable.
    void assign(const Value& value) {
      const auto policy = EntryPolicy::ForStored(value_);
      AssignWith(BindExisting(value, policy), policy);
    }

    // A digest-only match requires the caller to verify the original bytes.
    static constexpr bool KeyCompleteFor(std::size_t length) noexcept {
      return length <= EntryPolicy::kMaxInlineKeyBytes;
    }

    // Uncompressed payload size, excluding the length varint and value tail.
    // PlanEntry accounts for the physical size on a packed page.
    static constexpr std::size_t KeyPayloadBytesFor(
        std::size_t length) noexcept {
      return KeyCompleteFor(length) ? length : sizeof(Digest);
    }

    bool key_complete() const noexcept {
      return KeyCompleteFor(logical_key_size());
    }

    std::uint32_t logical_key_size() const noexcept {
      return LogicalKeySizeAt(tail());
    }

    // Policies that reconstruct value metadata can read the same varint
    // from a known key-tail address without resolving the arena again.
    static std::uint32_t LogicalKeySizeAt(const std::byte* tail) noexcept {
      return DecodeKeyMetadata(tail).logical_size_;
    }

    // Returns bytes occupied by the tail key-metadata varint. Normal callers
    // should use key, key_complete and logical_key_size.
    std::uint8_t key_metadata_bytes() const noexcept {
      return DecodeKeyMetadata(tail()).encoded_bytes_;
    }

    // Returns the varint width without constructing an Entry.
    static std::uint8_t KeyMetadataBytesFor(
        std::uint32_t logical_size) noexcept;

    // A raw view borrows the entry. A decoded view borrows the caller's
    // buffer, which must survive all uses (including coroutine suspension).
    std::string_view key(KeyScratch& scratch) const noexcept {
      const auto* bytes = tail();
      const auto metadata = DecodeKeyMetadata(bytes);
      if (!KeyCompleteFor(metadata.logical_size_)) return {};
      const auto* payload = bytes + metadata.encoded_bytes_;
      if constexpr (kEncodeKeys)
        return index_key::Decode(payload, metadata.logical_size_, encoding(),
                                 scratch.data());
      return {reinterpret_cast<const char*>(payload), metadata.logical_size_};
    }
    // Reuse an existing string in coroutine frames instead of retaining a
    // maximum-sized scratch array across suspension. Raw keys still borrow
    // the entry. Indirect keys leave the caller's loaded string untouched.
    std::string_view key(std::string& storage) const
      requires(kEncodeKeys)
    {
      const auto* bytes = tail();
      const auto metadata = DecodeKeyMetadata(bytes);
      const auto n = metadata.logical_size_;
      if (!KeyCompleteFor(n)) return {};
      const auto* payload = bytes + metadata.encoded_bytes_;
      const auto enc = encoding();
      if (!enc) return {reinterpret_cast<const char*>(payload), n};
      storage.resize_and_overwrite(n, [&](char* out, std::size_t) noexcept {
        index_key::Decode(payload, n, enc, out);
        return n;
      });
      return storage;
    }

    // Keep inline bytes valid across entry replacement. Reuse the caller's
    // capacity for raw keys too. Indirect entries have no inline key to copy.
    void CopyKeyTo(std::string& storage) const
      requires(kEncodeKeys)
    {
      const auto view = key(storage);
      if (view.data() != storage.data()) storage.assign(view);
    }

    // Produce an owning copy when the key must outlive the entry.
    std::string CopyKey() const
      requires(kEncodeKeys)
    {
      std::string storage;
      CopyKeyTo(storage);
      return storage;
    }

    std::string_view key() const noexcept
      requires(!kEncodeKeys)
    {
      KeyScratch scratch;
      return key(scratch);
    }
    // Recover the variant from the page only for entry-only operations.
    std::uint8_t encoding() const noexcept {
      if constexpr (kEncodeKeys) return ScanHashMapEntryArena::VariantOf(this);
      return 0;
    }

    Digest external_key_digest() const noexcept {
      Digest digest;
      const KeyMetadata metadata = DecodeKeyMetadata(tail());
      if (!KeyCompleteFor(metadata.logical_size_)) {
        std::memcpy(&digest, tail() + metadata.encoded_bytes_, sizeof(digest));
      }
      return digest;
    }

    // Match using the entry alone, including when no map is available.
    bool MatchesKey(const Digest& digest, std::string_view key) const noexcept {
      return MatchesKeyAt(tail(), digest, key, encoding());
    }

   private:
    // A policy may reconstruct a value field from the immutable key
    // length. A verified update can already carry that length.
    static decltype(auto) Bind(const Value& value,
                               std::size_t key_bytes) noexcept {
      if constexpr (requires { EntryPolicy::BindKeySize(value, key_bytes); })
        return EntryPolicy::BindKeySize(value, key_bytes);
      else
        return (value);
    }
    decltype(auto) BindExisting(const Value& value,
                                const EntryPolicy& policy) const noexcept {
      if constexpr (requires { EntryPolicy::BindKeySize(value, 0); }) {
        if constexpr (requires { EntryPolicy::BoundKeySize(value); }) {
          if (auto bytes = EntryPolicy::BoundKeySize(value)) {
            assert(*bytes == logical_key_size());
            return Bind(value, *bytes);
          }
        }
        return Bind(value, LogicalKeySizeAt(value_tail() +
                                            policy.TailBytesFor(value_)));
      } else {
        return (value);
      }
    }
    bool CanAssignBound(const Value& value) const noexcept {
      return has_extra() == EntryPolicy::HasExtraValue(value) &&
             EntryPolicy::CanAssign(value_, value);
    }
    void AssignWith(const Value& value, const EntryPolicy& policy) {
      assert(CanAssignBound(value));
      policy.Assign(&value_, optional_extra(), value, value_tail());
    }

    static bool MatchesKeyAt(const std::byte* bytes, const Digest& digest,
                             std::string_view key,
                             std::uint8_t encoding) noexcept {
      // A one-byte varint covers almost all hits. Short queries can reject
      // a longer key immediately, without a variable-length decode.
      const auto first = std::to_integer<std::uint8_t>(*bytes);
      KeyMetadata metadata{first, 1};
      if (key.size() < 128) {
        if (first != key.size()) return false;
      } else {
        metadata = DecodeKeyMetadata(bytes);
        if (metadata.logical_size_ != key.size()) return false;
      }
      const std::byte* payload = bytes + metadata.encoded_bytes_;
      if (KeyCompleteFor(metadata.logical_size_)) {
        if constexpr (kEncodeKeys) {
          if (encoding) return index_key::Equal(payload, key, encoding);
        }
        // Decimal benchmark and application identifiers commonly occupy
        // 8--16 bytes. Two overlapping 8-byte comparisons cover that whole
        // range without reading beyond either object and avoid an out-of-line
        // memcmp in the random-lookup hot path. Other lengths retain libc's
        // tuned implementation.
        if (metadata.logical_size_ >= sizeof(std::uint64_t) &&
            metadata.logical_size_ <= 2 * sizeof(std::uint64_t)) {
          std::uint64_t stored_head;
          std::uint64_t sought_head;
          std::uint64_t stored_tail;
          std::uint64_t sought_tail;
          std::memcpy(&stored_head, payload, sizeof(stored_head));
          std::memcpy(&sought_head, key.data(), sizeof(sought_head));
          const std::size_t tail_offset =
              metadata.logical_size_ - sizeof(std::uint64_t);
          std::memcpy(&stored_tail, payload + tail_offset, sizeof(stored_tail));
          std::memcpy(&sought_tail, key.data() + tail_offset,
                      sizeof(sought_tail));
          return stored_head == sought_head && stored_tail == sought_tail;
        }
        return std::memcmp(payload, key.data(), metadata.logical_size_) == 0;
      }
      Digest stored;
      std::memcpy(&stored, payload, sizeof(stored));
      return stored == digest;
    }

   public:
    struct Allocation {
      Entry* entry_ = nullptr;
      EntryHandle handle_ = 0;
    };

    static Allocation Create(ScanHashMapEntryArena& arena, const Digest& digest,
                             std::string_view key, const Value& value) {
      return CreateImpl(arena, digest, key, value);
    }

    static Allocation CreateReplacement(ScanHashMapEntryArena& arena,
                                        const Entry& source,
                                        const Value& value);

   private:
    friend struct ExtendedEntry;
    friend class ScanHashMap;

    // Online inserts supply a view whose size is authoritative. Recovery
    // can supply just a length for an already verified indirect identity.
    template <typename Key>
    static Allocation CreateImpl(ScanHashMapEntryArena& arena,
                                 const Digest& digest, Key input,
                                 const Value& value);

    struct KeyMetadata {
      std::uint32_t logical_size_ = 0;
      std::uint8_t encoded_bytes_ = 0;
    };

    explicit Entry(const StoredValue& value) : value_(value) {}

    static std::uint8_t EncodeKeyMetadata(std::byte* output,
                                          std::uint32_t logical_size) noexcept;
    static KeyMetadata DecodeKeyMetadata(const std::byte* input) noexcept;
    std::size_t tail_bytes() const noexcept;

    EntryExtra* extra() noexcept;
    const EntryExtra* extra() const noexcept;
    std::byte* value_tail() noexcept;
    const std::byte* value_tail() const noexcept;
    std::byte* tail() noexcept;
    const std::byte* tail() const noexcept;
  };

  struct ExtendedEntry final : Entry {
    EntryExtra extra_{};

   private:
    friend struct Entry;

    ExtendedEntry(const StoredValue& value, const EntryExtra& extra)
        : Entry(value), extra_(extra) {}
  };
  static_assert(alignof(Entry) <= ScanHashMapEntryArena::kSlotAlignment);
  static_assert(alignof(ExtendedEntry) <=
                ScanHashMapEntryArena::kSlotAlignment);

  struct InsertResult {
    Entry* entry_ = nullptr;
    bool inserted_ = false;
    bool rejected_ = false;
  };

  // Resumable traversal for callers that can keep the map stable between
  // batches. Unlike Scan's stateless cursor, this cursor remembers an exact
  // entry position, so pausing never repeats a bucket chain. A cursor belongs
  // to one map and becomes invalid after any insertion, erase, or rehash.
  class StableScanCursor {
   public:
    bool finished() const noexcept { return table_ == 2; }

   private:
    friend class ScanHashMap;

    std::uint8_t table_ = 0;
    std::size_t bucket_ = 0;
    std::size_t chain_ = 0;
    std::size_t slot_ = 0;
  };

  ScanHashMap() = default;
  explicit ScanHashMap(std::shared_ptr<ScanHashMapEntryArena> arena)
      : arena_(std::move(arena)) {}
  ScanHashMap(const ScanHashMap&) = delete;
  ScanHashMap& operator=(const ScanHashMap&) = delete;

  ScanHashMap(ScanHashMap&& other) noexcept { MoveFrom(std::move(other)); }

  ScanHashMap& operator=(ScanHashMap&& other) noexcept {
    if (this != &other) {
      Clear();
      MoveFrom(std::move(other));
    }
    return *this;
  }

  ~ScanHashMap() { Clear(); }

  // Admission belongs to the map object, not a detached entry population.
  // The caller protects this object's lifetime before TryRead and through the
  // guard's destruction. Read guards must not cross a coroutine suspension.
  // Address-only hints on the lifetime-protected map. Do not follow bucket
  // or arena pointers before reader admission: a concurrent resize may own
  // those populations. Hashing the key can overlap these two metadata loads.
  void PrefetchRead() const noexcept
    requires(ReadStripeCount != 0)
  {
    __builtin_prefetch(&tables_[0], 0, 3);
    read_states_.Prefetch();
  }

  ScanHashMapReadGuard TryRead(const Digest& digest) noexcept
    requires(ReadStripeCount != 0)
  {
    return read_states_.TryRead(Hash(digest));
  }
  // Recovery/private maps stay disabled. Enable only after fixing the arena
  // directory and publishing a stable, externally protected map lifetime.
  void EnableConcurrentReads() noexcept
    requires(ReadStripeCount != 0)
  {
    assert(arena_ != nullptr && arena_->directory_preallocated());
    read_states_.Enable();
  }
  // Owner-only transaction intent admission; paired through cancellation and
  // final release, including time spent queued or suspended between hops.
  void CloseReadIntent(std::uint64_t hash)
    requires(ReadStripeCount != 0)
  {
    read_states_.CloseIntent(hash);
  }
  void ReleaseReadIntent(std::uint64_t hash)
    requires(ReadStripeCount != 0)
  {
    read_states_.OpenIntent(hash);
  }
  bool ReadIntentReady(std::uint64_t hash) const
    requires(ReadStripeCount != 0)
  {
    return read_states_.IntentReady(hash);
  }
  void SetReaderNotifier(void* context, void (*notify)(void*) noexcept)
    requires(ReadStripeCount != 0)
  {
    read_states_.SetNotifier(context, notify);
  }

  // Owner-only. The guard closes admission immediately; ready() is polled by
  // the caller's coroutine before it re-finds any entry or mutates the map.
  // Potential insertions that allocate shared directory state need all stripes.
  WriteGuard CloseForWrite(const Digest& digest) noexcept {
    return NeedsStructuralWrite(digest) ? read_states_.WriteAll()
                                        : read_states_.Write(Hash(digest));
  }
  // Owner-only lookup followed by replacement of an existing entry. Find may
  // advance maintenance, so retain a global closure across rehash completion.
  // A missing key must still pass NeedsStructuralWrite and drain all readers
  // when necessary before insertion. Deferring that capacity walk avoids
  // scanning bucket handles on every overwrite, including full bucket chains.
  WriteGuard CloseForLookupOrUpdate(const Digest& digest) noexcept {
    return Rehashing() || resize_pending_ || shrink_pending_
               ? read_states_.WriteAll()
               : read_states_.Write(Hash(digest));
  }
  WriteGuard CloseForValueUpdate(std::uint64_t hash) noexcept {
    return read_states_.Write(hash);
  }
  WriteGuard CloseAllReaders() noexcept { return read_states_.WriteAll(); }
  bool NeedsStructuralWrite(const Digest& digest) const noexcept {
    if constexpr (ReadStripeCount == 0) return false;
    // Keep an enclosing mutation globally closed if its Find finishes rehash.
    // Otherwise that final step could reopen unrelated readers before a later
    // insertion grows the shared overflow directory.
    if (Rehashing() || resize_pending_ || !tables_[0].buckets_) return true;
    if (tables_[0].used_ + 1 >
            BucketCount(tables_[0]) * kTargetEntriesPerBucket &&
        tables_[0].exponent_ < MaxBucketExponent)
      return true;
    const Table& table = tables_[0];
    const Bucket* bucket = &table.buckets_[Hash(digest) & BucketMask(table)];
    while (bucket != nullptr) {
      for (auto handle : bucket->entries_)
        if (handle == 0) return false;
      bucket = Chained(*bucket) ? Child(table, bucket) : nullptr;
    }
    return true;  // AllocateChild may change the shared overflow vector.
  }
  const auto& read_states() const noexcept
    requires(ReadStripeCount != 0)
  {
    return read_states_.stripes_;
  }

  // Binds an empty map to a worker-shared arena. Sharing keeps slab occupancy
  // independent of the 16,384 partition and 16 database boundaries. Detached
  // maps retain shared ownership so asynchronous FLUSHDB reclamation cannot
  // outlive the allocation domain.
  void SetEntryArena(std::shared_ptr<ScanHashMapEntryArena> arena) {
    assert(arena != nullptr && empty() && !has_allocated_storage());
    arena_ = std::move(arena);
  }

  // Check page capacity and retain the selected representation for admission
  // and publication. The value tail must describe the exact pending update.
  std::optional<EntryPlan> PrepareEntry(std::string_view key, bool has_extra,
                                        std::size_t tail) const noexcept {
    if (key.size() > Entry::kMaxLogicalKeySize) return std::nullopt;
    const auto layout = PlanEntry(key, has_extra, tail);
    if (arena_ && !arena_->CanAllocate(layout.bytes, layout.variant))
      return std::nullopt;
    return EntryPlan(key, layout, ValueBytes(has_extra, tail));
  }

  // After the caller validates key length, a false result is the explicit
  // page-ID capacity boundary. Pass the exact tail for variable-width
  // entries because it determines both the size class and the variant.
  // Callers that publish other state before insertion must check this
  // while mutation remains owner-serialized and
  // report ResourceExhausted instead of allowing the handle namespace to wrap.
  bool CanAllocateEntry(std::string_view key, bool has_extra,
                        std::size_t value_tail_bytes =
                            EntryPolicy::kMaxTailBytes) const noexcept {
    return PrepareEntry(key, has_extra, value_tail_bytes).has_value();
  }

  // Conservative physical allocation required before an entry replacement or
  // insertion can be published. A zero result also covers a new page from
  // an existing span. Check page ID capacity independently with
  // CanAllocateEntry. Callers hold the returned process-memory reservation
  // across the non-suspending mutation, closing the admission to
  // allocator-accounting race without adding work to ordinary page reuse.
  std::size_t RequiredAllocationBytes(
      const Digest& digest, std::string_view key, bool has_extra,
      bool inserting, std::size_t value_tail_bytes = EntryPolicy::kMaxTailBytes)
      const noexcept {
    return AllocationBytes(digest, PlanEntry(key, has_extra, value_tail_bytes),
                           inserting);
  }

  // Reuse the key layout, but check current page and bucket availability.
  std::size_t RequiredAllocationBytes(const Digest& digest,
                                      const EntryPlan& plan,
                                      bool inserting) const noexcept {
    return AllocationBytes(digest, plan.layout_, inserting);
  }

 private:
  std::size_t AllocationBytes(const Digest& digest, const Layout& plan,
                              bool inserting) const noexcept {
    auto add = [](std::size_t left, std::size_t right) noexcept {
      return right > std::numeric_limits<std::size_t>::max() - left
                 ? std::numeric_limits<std::size_t>::max()
                 : left + right;
    };

    std::size_t required = arena_ == nullptr ? ScanHashMapEntryArena::kPageBytes
                                             : arena_->AllocationBytesIfNewPage(
                                                   plan.bytes, plan.variant);
    if (required != 0) {
      required = add(required, kSlowPathBookkeepingAllowance);
    }
    if (!inserting) return required;

    if (!tables_[0].buckets_) {
      return add(required, kMinimumBucketCount * sizeof(Bucket) +
                               kSlowPathBookkeepingAllowance);
    }
    if (!Rehashing() &&
        tables_[0].used_ + 1 >
            BucketCount(tables_[0]) * kTargetEntriesPerBucket &&
        tables_[0].exponent_ < MaxBucketExponent) {
      const std::size_t next_buckets = std::size_t{1}
                                       << (tables_[0].exponent_ + 1);
      if (next_buckets >
          std::numeric_limits<std::size_t>::max() / sizeof(Bucket)) {
        return std::numeric_limits<std::size_t>::max();
      }
      return add(required, add(next_buckets * sizeof(Bucket),
                               kSlowPathBookkeepingAllowance));
    }

    const Table& target = Rehashing() ? tables_[1] : tables_[0];
    const std::uint64_t hash = Hash(digest);
    const Bucket* bucket = &target.buckets_[hash & BucketMask(target)];
    while (bucket != nullptr) {
      if (std::any_of(bucket->entries_.begin(), bucket->entries_.end(),
                      [](EntryHandle handle) { return handle == 0; })) {
        return required;
      }
      bucket = Chained(*bucket) ? Child(target, bucket) : nullptr;
    }
    return add(required, OverflowChildAllocationBytes(target, 1));
  }

 public:
  // Releases an old representation returned by ReplaceValue after its
  // external pointer-keyed state has been migrated.
  void DestroyDetached(Entry* entry) noexcept {
    if (entry == nullptr) return;
    assert(arena_ != nullptr);
    const EntryHandle handle = arena_->HandleOf(entry);
    assert(handle != 0);
    DestroyEntry(entry, handle);
  }

  std::size_t size() const noexcept {
    return tables_[0].used_ + tables_[1].used_;
  }

  bool empty() const noexcept { return size() == 0; }

  bool has_allocated_storage() const noexcept {
    return tables_[0].buckets_ || tables_[1].buckets_;
  }

  // Allocates the final direct-bucket table (respecting the configured minimum)
  // for an empty map whose population
  // is known exactly, such as an offline recovery checkpoint. Normal inserts
  // deliberately grow incrementally because their eventual population is not
  // known; recovery can avoid repeatedly allocating, walking, and retaining
  // both sides of those intermediate rehashes. The normal 75-percent target
  // remains unchanged, so the settled representation and lookup behavior are
  // identical to a map that reached the same size through ordinary growth.
  // Returns false without modifying the map if the requested population
  // cannot be represented or admitted. A physical allocation failure is
  // deliberately not converted into this validation result and remains fatal to
  // the process.
  bool PreallocateForExpectedSize(std::size_t expected_entries) {
    auto write = CloseAllReaders();
    RequireDrained(write);
    assert(empty() && !has_allocated_storage());
    if (expected_entries == 0) return true;

    const std::size_t required_buckets =
        expected_entries / kTargetEntriesPerBucket +
        (expected_entries % kTargetEntriesPerBucket != 0);
    const std::size_t exponent = std::max<std::size_t>(
        kMinimumBucketExponent,
        required_buckets <= 1 ? 0 : std::bit_width(required_buckets - 1));
    if (exponent > MaxBucketExponent ||
        exponent >= std::numeric_limits<std::size_t>::digits) {
      return false;
    }

    ScanHashMapEntryArena& arena = EnsureArena();
    Table prepared(arena.allocation_domain());
    prepared.exponent_ = static_cast<std::uint8_t>(exponent);
    if (!prepared.AllocateBuckets(std::size_t{1} << exponent)) return false;
    tables_[0] = std::move(prepared);
    read_states_.SetPopulated(true);
    return true;
  }

  // Includes both tables during incremental resizing. Primarily useful for
  // capacity diagnostics and saturation tests.
  std::size_t allocated_bucket_count() const noexcept {
    return BucketCount(tables_[0]) + BucketCount(tables_[1]);
  }
  // Exposes incremental-rehash state for capacity diagnostics and tests.
  bool rehashing() const noexcept { return Rehashing(); }

  // Returns the low bucket-address bits callers must retain with an Entry
  // address across suspension. It is computed while the Entry is known live;
  // FindAddress can then validate membership without dereferencing stale
  // storage.
  static std::uint32_t AddressHash(const Digest& digest) noexcept {
    return static_cast<std::uint32_t>(Hash(digest));
  }
  static std::uint32_t AddressHash(const Entry& entry) noexcept {
    return static_cast<std::uint32_t>(EntryHash(entry));
  }

  Entry* Find(const Digest& digest, std::string_view key) {
    AdvanceRehashIfNeeded();
    return FindWithoutStep(digest, key);
  }

  const Entry* Find(const Digest& digest, std::string_view key) const {
    return FindWithoutStep(digest, key);
  }

  std::vector<Entry*> FindCandidates(const Digest& digest,
                                     std::string_view key) {
    return CollectCandidates(digest, [&](const Entry& entry) {
      return KeyEquals(entry, digest, key);
    });
  }

  // Recovery knows the UUID and length before loading the original bytes.
  // These are only candidates. The owner must still verify exact identity.
  std::vector<Entry*> FindIndirectCandidates(const Digest& digest,
                                             std::size_t key_bytes) {
    return CollectCandidates(digest, [&](const Entry& entry) {
      return !entry.key_complete() && entry.logical_key_size() == key_bytes &&
             entry.external_key_digest() == digest;
    });
  }

  // Returns the first key candidate accepted by a synchronous predicate, in
  // the same old-table/new-table order as FindCandidates. External keys still
  // require the caller's identity check: digest/length equality is not exact
  // key equality. No candidate container is allocated, though the initial
  // rehash step retains its ordinary maintenance/allocation behavior.
  // The predicate receives a const Entry and must not suspend or structurally
  // mutate this map. Async verification must snapshot candidates instead;
  // returned pointers have the same owner/lifetime constraints as Find.
  template <typename Predicate>
  Entry* FindCandidateIf(const Digest& digest, std::string_view key,
                         Predicate&& accept) {
    AdvanceRehashIfNeeded();
    const std::uint64_t hash = Hash(digest);
    if (Entry* found =
            FindCandidateInTable(tables_[0], digest, key, hash, accept)) {
      return found;
    }
    return Rehashing()
               ? FindCandidateInTable(tables_[1], digest, key, hash, accept)
               : nullptr;
  }

  bool Contains(const Entry* entry, std::uint32_t hash) const noexcept {
    return FindAddress(reinterpret_cast<std::uintptr_t>(entry), hash) !=
           nullptr;
  }

  Entry* FindAddress(std::uintptr_t address, std::uint32_t hash) noexcept {
    return const_cast<Entry*>(std::as_const(*this).FindAddress(address, hash));
  }

  // Resolves an address cached by an asynchronous owner without interpreting
  // it as an Entry first. The object may have been erased while that owner was
  // suspended; comparing integer addresses with live bucket slots makes the
  // membership check safe before any object lifetime is assumed. Callers must
  // use the returned live pointer rather than reconstructing one from address.
  const Entry* FindAddress(std::uintptr_t address,
                           std::uint32_t hash) const noexcept {
    return FindAddressImpl<false>(address, hash, 0);
  }

  // Owner-only hints for batches of independent address lookups. These do not
  // resolve entries or establish membership; the eventual FindAddress must
  // still validate the current table population and exact live address.
  void PrefetchAddressMetadata() const noexcept {
    __builtin_prefetch(&tables_[0], 0, 3);
  }

  void PrefetchAddress(std::uint32_t hash) const noexcept {
    for (int t = 0, count = Rehashing() ? 2 : 1; t < count; ++t) {
      const Table& table = tables_[t];
      if (table.buckets_)
        __builtin_prefetch(&table.buckets_[hash & BucketMask(table)], 0, 3);
    }
  }

  // Optional bucket fingerprint for FindAddress. Capture it from the same
  // immutable key digest as AddressHash while the entry is still live.
  static std::uint8_t AddressTag(const Digest& digest) noexcept {
    return HashTag(Hash(digest));
  }

  Entry* FindAddress(std::uintptr_t address, std::uint32_t hash,
                     std::uint8_t tag) noexcept {
    return const_cast<Entry*>(
        std::as_const(*this).FindAddress(address, hash, tag));
  }

  // Like the address-only overload, but rejects unrelated bucket slots before
  // resolving arena handles. A matching tag is only a filter: address equality
  // and the caller's version checks are still required, including after reuse.
  const Entry* FindAddress(std::uintptr_t address, std::uint32_t hash,
                           std::uint8_t tag) const noexcept {
    return FindAddressImpl<true>(address, hash, tag);
  }

  // Updates an entry without changing its address when the policy-selected
  // representation can hold the new value. Otherwise, swaps a new object
  // into the existing bucket slot and returns the detached old object
  // through `replaced`. Before destroying it, the caller must migrate caches
  // that assume a live object; asynchronous address-only caches can instead
  // use FindAddress to validate membership before dereferencing.
  // A supplied plan must refer to the verified key of the existing entry.
  Entry* ReplaceValue(Entry* existing, const Value& input, const Digest& digest,
                      Entry** replaced, const EntryPlan* plan = nullptr) {
    assert(existing != nullptr);
    assert(replaced != nullptr);
    auto write = read_states_.Write(Hash(digest));
    RequireDrained(write);
    *replaced = nullptr;
    const EntryPolicy policy(*arena_);
    const auto& value = existing->BindExisting(input, policy);
    if (existing->CanAssignBound(value)) {
      existing->AssignWith(value, policy);
      return existing;
    }

    // Online writes already have the key. Recovery and rollback can still
    // reconstruct it from the old entry when no caller-owned key is handy.
    assert(!plan || existing->MatchesKey(digest, plan->key_));
    typename Entry::Allocation replacement =
        plan ? Entry::CreateImpl(EnsureArena(), digest, plan, value)
             : Entry::CreateReplacement(EnsureArena(), *existing, value);
    if (replacement.entry_ == nullptr) return nullptr;
    const std::uint64_t hash = Hash(digest);
    const int tables = Rehashing() ? 2 : 1;
    for (int t = 0; t < tables; ++t) {
      Table& table = tables_[t];
      if (!table.buckets_) {
        continue;
      }
      Bucket* bucket = &table.buckets_[hash & BucketMask(table)];
      while (bucket != nullptr) {
        for (std::size_t slot = 0; slot < kEntriesPerBucket; ++slot) {
          if (Occupied(*bucket, slot) &&
              Resolve(bucket->entries_[slot]) == existing) {
            bucket->entries_[slot] = replacement.handle_;
            *replaced = existing;
            return replacement.entry_;
          }
        }
        bucket = Chained(*bucket) ? Child(table, bucket) : nullptr;
      }
    }
    DestroyEntry(replacement.entry_, replacement.handle_);
    assert(false && "replacement target must belong to this map");
    return nullptr;
  }

  InsertResult InsertOrAssign(const Digest& digest, std::string_view key,
                              const Value& value) {
    auto write = CloseForWrite(digest);
    RequireDrained(write);
    if (Entry* existing = Find(digest, key); existing != nullptr) {
      // The inline policy never changes representation. Specialized policies
      // use ReplaceValue when a new value needs a different representation.
      existing->AssignWith(Entry::Bind(value, key.size()),
                           EntryPolicy(*arena_));
      return {existing, false, false};
    }

    EnsureArena();
    EnsureTable();
    MaybeStartExpansion();
    typename Entry::Allocation allocation =
        Entry::Create(EnsureArena(), digest, key, value);
    if (allocation.entry_ == nullptr) return {nullptr, false, true};
    try {
      if (!AddToTable(Rehashing() ? tables_[1] : tables_[0], allocation.handle_,
                      Hash(digest))) {
        DestroyEntry(allocation.entry_, allocation.handle_);
        return {nullptr, false, true};
      }
    } catch (...) {
      DestroyEntry(allocation.entry_, allocation.handle_);
      throw;
    }
    return {allocation.entry_, true, false};
  }

  Entry* InsertNew(const Digest& digest, std::string_view key,
                   const Value& value) {
    return InsertNewImpl(digest, key, value);
  }

  // Publish the exact key and representation selected during admission.
  Entry* InsertPlanned(const Digest& digest, const EntryPlan& plan,
                       const Value& value) {
    return InsertNewImpl(digest, &plan, value);
  }

  // Insert a previously verified indirect identity without materializing
  // key_bytes bytes just to populate the index's length field.
  Entry* InsertNewIndirect(const Digest& digest, std::size_t key_bytes,
                           const Value& value) {
    // Length alone cannot populate an inline payload.
    if (Entry::KeyCompleteFor(key_bytes)) return nullptr;
    return InsertNewImpl(digest, key_bytes, value);
  }

 private:
  template <typename Key>
  Entry* InsertNewImpl(const Digest& digest, Key key, const Value& value) {
    auto write = CloseForWrite(digest);
    RequireDrained(write);
    EnsureArena();
    EnsureTable();
    MaybeStartExpansion();
    typename Entry::Allocation allocation =
        Entry::CreateImpl(EnsureArena(), digest, key, value);
    if (allocation.entry_ == nullptr) return nullptr;
    try {
      if (!AddToTable(Rehashing() ? tables_[1] : tables_[0], allocation.handle_,
                      Hash(digest))) {
        DestroyEntry(allocation.entry_, allocation.handle_);
        return nullptr;
      }
    } catch (...) {
      DestroyEntry(allocation.entry_, allocation.handle_);
      throw;
    }
    return allocation.entry_;
  }

 public:
  // Deletes the matching entry, compacting its bucket chain the way Valkey's
  // hashtablePop does so chains stay dense and emptied child buckets are
  // freed. Compaction moves entries only within their own chain, and Scan
  // emits a whole chain per cursor position, so an owner-serialized cursor
  // scan does not miss an entry that exists throughout while erases occur
  // between Scan calls. Scan and mutation are not thread-safe concurrently.
  // Actual removal enables best-effort shrinking below 25% occupancy, down to
  // the configured bucket floor (or no buckets when empty); a
  // value replacement (including a tombstone) does not. Maintain() finishes
  // reclamation when foreground traffic stops. Entry addresses stay stable.
  bool Erase(const Digest& digest, std::string_view key) {
    auto write = read_states_.Write(Hash(digest));
    RequireDrained(write);
    AdvanceRehashIfNeeded();
    const std::uint64_t hash = Hash(digest);
    const std::uint8_t tag = HashTag(hash);
    const int tables = Rehashing() ? 2 : 1;
    for (int t = 0; t < tables; ++t) {
      Table& table = tables_[t];
      if (!table.buckets_) {
        continue;
      }
      Bucket* top = &table.buckets_[hash & BucketMask(table)];
      for (Bucket* bucket = top; bucket != nullptr;
           bucket = Chained(*bucket) ? Child(table, bucket) : nullptr) {
        for (std::size_t slot = 0; slot < kEntriesPerBucket; ++slot) {
          if (Occupied(*bucket, slot) && bucket->hashes_[slot] == tag) {
            Entry* entry = MatchHandle(bucket->entries_[slot], digest, key);
            if (!entry) continue;
            const EntryHandle handle = bucket->entries_[slot];
            ClearOccupied(bucket, slot);
            DestroyEntry(entry, handle);
            --table.used_;
            FillBucketHole(&table, top, bucket, slot);
            shrink_pending_ = true;
            MaybeStartShrink();
            return true;
          }
        }
      }
    }
    return false;
  }

  // Same reclamation and cursor guarantees as the key-based overload. The
  // supplied address must still belong to this map.
  bool Erase(Entry* entry) {
    if (entry == nullptr) {
      return false;
    }
    AdvanceRehashIfNeeded();
    const std::uint64_t hash = EntryHash(*entry);
    auto write = read_states_.Write(hash);
    RequireDrained(write);
    const int tables = Rehashing() ? 2 : 1;
    for (int t = 0; t < tables; ++t) {
      Table& table = tables_[t];
      if (!table.buckets_) {
        continue;
      }
      Bucket* top = &table.buckets_[hash & BucketMask(table)];
      for (Bucket* bucket = top; bucket != nullptr;
           bucket = Chained(*bucket) ? Child(table, bucket) : nullptr) {
        for (std::size_t slot = 0; slot < kEntriesPerBucket; ++slot) {
          if (Occupied(*bucket, slot) &&
              Resolve(bucket->entries_[slot]) == entry) {
            const EntryHandle handle = bucket->entries_[slot];
            ClearOccupied(bucket, slot);
            DestroyEntry(entry, handle);
            --table.used_;
            FillBucketHole(&table, top, bucket, slot);
            shrink_pending_ = true;
            MaybeStartShrink();
            return true;
          }
        }
      }
    }
    return false;
  }

  // Performs at most one source-chain migration, or starts a smaller table.
  // Owners may call this between Scan calls to reclaim buckets without new
  // requests. Returns false when settled or blocked by readers or memory
  // admission; a
  // blocked attempt leaves entries intact and can be retried later. Like a
  // mutation, this invalidates StableScanCursor but preserves Entry addresses.
  bool Maintain() {
    if (ReadStripeCount != 0 && resize_pending_ && !shrink_pending_ &&
        !Rehashing()) {
      if (!read_states_.Drained()) return false;
      MaybeStartExpansion();
    }
    if (Rehashing()) return RehashStep();
    return shrink_pending_ && MaybeStartShrink();
  }

  template <typename Fn>
  void ForEach(Fn&& fn) {
    ForEachTable(tables_[0], fn);
    ForEachTable(tables_[1], fn);
  }

  // Visits entries until the callback returns false. Returns true when both
  // tables were exhausted and false when the callback stopped traversal.
  template <typename Fn>
  bool ForEachWhile(Fn&& fn) {
    return ForEachTableWhile(tables_[0], fn) &&
           ForEachTableWhile(tables_[1], fn);
  }

  // Visits a stable map from cursor's exact position. Returning false from
  // the callback pauses after the current entry; a later call with the same
  // cursor resumes at the following entry. Returns true only after both
  // tables are exhausted. Mutation between calls is unsupported because it
  // can move entries between tables or compact a bucket chain.
  template <typename Fn>
  bool ScanStableWhile(StableScanCursor* cursor, Fn&& fn) const {
    assert(cursor != nullptr);
    while (cursor->table_ < 2) {
      const Table& table = tables_[cursor->table_];
      const std::size_t bucket_count = BucketCount(table);
      if (cursor->bucket_ >= bucket_count) {
        ++cursor->table_;
        cursor->bucket_ = 0;
        cursor->chain_ = 0;
        cursor->slot_ = 0;
        continue;
      }

      const Bucket* bucket = &table.buckets_[cursor->bucket_];
      for (std::size_t chain = 0; chain < cursor->chain_; ++chain) {
        assert(Chained(*bucket));
        bucket = Child(table, bucket);
      }
      while (cursor->slot_ < kEntriesPerBucket) {
        const std::size_t slot = cursor->slot_++;
        if (Occupied(*bucket, slot) &&
            !fn(*const_cast<Entry*>(Resolve(bucket->entries_[slot])))) {
          return false;
        }
      }

      cursor->slot_ = 0;
      if (Chained(*bucket)) {
        ++cursor->chain_;
      } else {
        ++cursor->bucket_;
        cursor->chain_ = 0;
      }
    }
    return true;
  }

  // Samples a short range of buckets and chooses uniformly from the sampled
  // entries, matching the bounded-work shape of Valkey's fair random lookup.
  // The caller may reject unsuitable records and retry with fresh entropy.
  Entry* FairRandomEntry(std::uint64_t entropy) {
    if (empty()) return nullptr;
    constexpr std::size_t kSampleEntries = 15;
    constexpr std::size_t kMaximumScanSteps = 32;
    std::array<Entry*, kSampleEntries> sampled{};
    std::size_t count = 0;
    std::uint64_t cursor = entropy;
    for (std::size_t step = 0;
         step < kMaximumScanSteps && count < sampled.size(); ++step) {
      cursor = Scan(cursor, [&](Entry& entry) {
        if (count < sampled.size()) sampled[count++] = &entry;
      });
      if (cursor == 0) break;
    }
    if (count == 0) return nullptr;
    // SplitMix64 finalizer keeps the sample choice independent from the bits
    // consumed by the scan cursor.
    entropy ^= entropy >> 30;
    entropy *= 0xbf58476d1ce4e5b9ULL;
    entropy ^= entropy >> 27;
    entropy *= 0x94d049bb133111ebULL;
    entropy ^= entropy >> 31;
    return sampled[entropy % count];
  }

  // A cursor of zero starts and completes a full scan. The owner may mutate,
  // rehash, or compact the map between Scan calls, and the callback may then
  // be invoked more than once for an entry, including across shrinking. Every
  // entry present throughout a complete scan is emitted at least once.
  // Mutation from another thread
  // during this call, or from inside the callback, is unsupported.
  template <typename Fn>
  std::uint64_t Scan(std::uint64_t cursor, Fn&& fn) const {
    if (empty()) {
      return 0;
    }

    if (!Rehashing()) {
      const std::uint64_t mask = BucketMask(tables_[0]);
      EmitBucket(tables_[0], cursor & mask, fn);
      return NextCursor(cursor, mask);
    }

    // The source is always table 0, but shrinking makes it the larger table.
    // Visit a complete equivalence class under the smaller mask before moving
    // the reverse-bit cursor; merged buckets can repeat, never disappear.
    const bool shrinking = tables_[0].exponent_ > tables_[1].exponent_;
    const Table& small = tables_[shrinking ? 1 : 0];
    const Table& large = tables_[shrinking ? 0 : 1];
    const std::uint64_t small_mask = BucketMask(small);
    const std::uint64_t large_mask = BucketMask(large);

    const std::uint64_t small_index = cursor & small_mask;
    if (shrinking || small_index >= rehash_index_) {
      EmitBucket(small, small_index, fn);
    }

    do {
      const std::uint64_t large_index = cursor & large_mask;
      if (!shrinking || large_index >= rehash_index_) {
        EmitBucket(large, large_index, fn);
      }
      cursor = NextCursor(cursor, large_mask);
    } while ((cursor & (small_mask ^ large_mask)) != 0);

    return cursor;
  }

  void Clear() noexcept {
    auto write = CloseAllReaders();
    RequireDrained(write);
    read_states_.SetPopulated(false);
    DestroyTable(tables_[0], true);
    DestroyTable(tables_[1], true);
    rehash_index_ = kNotRehashing;
    shrink_pending_ = false;
    resize_pending_ = false;
    read_states_.EndResize();
  }

  // Moves every entry out into the returned map and leaves *this empty and
  // immediately usable. Destroying the returned map is what actually frees the
  // entries, so a caller can hand it to a background task and keep serving
  // reads from *this. O(1) — no entry is touched here.
  //
  // Entry addresses are stable across resizing and ordinary assignment.
  // ReplaceValue deliberately returns the detached old object when a storage
  // policy changes concrete type, making the exceptional invalidation
  // explicit to its caller. A raw-pointer cache must likewise detect detach
  // before dereferencing; this class does not track that, since the useful
  // granularity is whatever set of maps the caller detaches together.
  ScanHashMap Detach() noexcept {
    auto write = CloseAllReaders();
    RequireDrained(write);
    ScanHashMap detached(arena_);
    detached.tables_ = std::exchange(tables_, {});
    detached.rehash_index_ = std::exchange(rehash_index_, kNotRehashing);
    detached.shrink_pending_ = std::exchange(shrink_pending_, false);
    detached.resize_pending_ = std::exchange(resize_pending_, false);
    if (detached.Rehashing() || detached.resize_pending_)
      detached.read_states_.BlockResize();
    detached.read_states_.SetPopulated(detached.has_allocated_storage());
    read_states_.SetPopulated(false);
    read_states_.EndResize();
    return detached;
  }

 private:
  static constexpr std::size_t kEntriesPerBucket = 12;
  static constexpr std::size_t kTargetEntriesPerBucket = 9;
  // Hysteresis leaves room for writes while a half-sized target is migrated.
  static constexpr std::size_t kShrinkEntriesPerBucket = 3;
  static constexpr std::size_t kSlowPathBookkeepingAllowance = 4096;
  static constexpr std::size_t kNotRehashing =
      std::numeric_limits<std::size_t>::max();

  struct alignas(64) Bucket {
    std::array<std::uint8_t, kEntriesPerBucket> hashes_{};
    std::array<EntryHandle, kEntriesPerBucket> entries_{};
    // One-based index into Table::overflow_. Keeping the child separate means
    // a chained bucket still carries all twelve entries.
    std::uint32_t child_ = 0;
  };

  static_assert(sizeof(Bucket) == 64);

  using BucketOwner = std::unique_ptr<Bucket, RetainedObjectDeleter<Bucket>>;
  using BucketOwnerVector =
      std::vector<BucketOwner, RetainedAllocator<BucketOwner>>;
  using OverflowFreeIds =
      std::vector<std::uint32_t, RetainedAllocator<std::uint32_t>>;
  struct BucketArrayDeleter {
    RetainedAllocationDomain domain_;
    void operator()(Bucket* buckets) const noexcept {
      static_assert(std::is_trivially_destructible_v<Bucket>);
      DeallocateRetainedBytes(domain_, buckets, alignof(Bucket));
    }
  };
  using DirectBuckets = std::unique_ptr<Bucket[], BucketArrayDeleter>;

  struct OverflowBuckets {
    explicit OverflowBuckets(RetainedAllocationDomain domain)
        : buckets_(RetainedAllocator<BucketOwner>(domain)),
          free_ids_(RetainedAllocator<std::uint32_t>(domain)) {}

    BucketOwnerVector buckets_;
    OverflowFreeIds free_ids_;
  };

  using OverflowOwner =
      std::unique_ptr<OverflowBuckets, RetainedObjectDeleter<OverflowBuckets>>;

  struct Table {
    Table() = default;
    explicit Table(RetainedAllocationDomain domain)
        : buckets_(nullptr, BucketArrayDeleter{domain}),
          overflow_(nullptr, RetainedObjectDeleter<OverflowBuckets>{
                                 RetainedAllocator<OverflowBuckets>(domain)}) {}

    // Direct tables never grow in place. An explicit array allocation gives
    // optional shrinking a rejection channel without changing vector's fatal
    // allocation contract or bypassing admission for later overflow growth.
    bool AllocateBuckets(std::size_t count,
                         bool independent_admission = false) {
      assert(!buckets_);
      auto domain = buckets_.get_deleter().domain_;
      if (independent_admission) domain.externally_admitted_ = false;
      auto* data = static_cast<Bucket*>(TryAllocateRetainedBytes(
          domain, count * sizeof(Bucket), alignof(Bucket)));
      if (data == nullptr) return false;
      std::uninitialized_value_construct_n(data, count);
      buckets_.reset(data);
      return true;
    }

    DirectBuckets buckets_{nullptr, BucketArrayDeleter{}};
    OverflowOwner overflow_;
    std::uint8_t exponent_ = 0;
    std::size_t used_ = 0;
  };

  // A rehash plan exists only within one owner-serialized RehashStep. The
  // common direct-bucket case stays inline; an adversarial overflow chain may
  // allocate temporary plan storage, but failure occurs before either table is
  // mutated and simply leaves this rehash step pending.
  struct RehashMove {
    EntryHandle handle_ = 0;
    Bucket* target_bucket_ = nullptr;
    std::uint8_t target_slot_ = 0;
    std::uint8_t tag_ = 0;
    std::uint8_t split_ = 0;
  };
  using RehashPlan = absl::InlinedVector<RehashMove, kEntriesPerBucket>;

  static bool Chained(const Bucket& bucket) noexcept {
    return bucket.child_ != 0;
  }

  static bool Occupied(const Bucket& bucket, std::size_t slot) noexcept {
    return bucket.entries_[slot] != 0;
  }

  static void ClearOccupied(Bucket* bucket, std::size_t slot) noexcept {
    bucket->entries_[slot] = 0;
  }

  static Bucket* Child(Table& table, Bucket* bucket) noexcept {
    assert(Chained(*bucket));
    assert(table.overflow_ != nullptr &&
           bucket->child_ <= table.overflow_->buckets_.size());
    return table.overflow_->buckets_[bucket->child_ - 1].get();
  }

  static const Bucket* Child(const Table& table,
                             const Bucket* bucket) noexcept {
    return Child(const_cast<Table&>(table), const_cast<Bucket*>(bucket));
  }

  struct ChildAllocation {
    Bucket* bucket_ = nullptr;
    std::uint32_t id_ = 0;
  };

  static std::size_t VectorCapacityFor(std::size_t current,
                                       std::size_t required) noexcept {
    if (required <= current) return current;
    const std::size_t doubled =
        current > std::numeric_limits<std::size_t>::max() / 2
            ? std::numeric_limits<std::size_t>::max()
            : std::max<std::size_t>(1, current * 2);
    return std::max(required, doubled);
  }

  static bool AddUsableAllocation(std::size_t requested,
                                  std::size_t* total) noexcept {
    const std::size_t usable = AllocatorUsableSizeForRequest(requested);
    if (usable == std::numeric_limits<std::size_t>::max() ||
        usable > std::numeric_limits<std::size_t>::max() - *total) {
      *total = std::numeric_limits<std::size_t>::max();
      return false;
    }
    *total += usable;
    return true;
  }

  static std::size_t OverflowChildAllocationBytes(const Table& table,
                                                  std::size_t count) noexcept {
    if (count == 0) return 0;
    std::size_t total = 0;
    const OverflowBuckets* pool = table.overflow_.get();
    if (pool == nullptr &&
        !AddUsableAllocation(sizeof(OverflowBuckets), &total)) {
      return total;
    }
    const std::size_t reusable =
        pool == nullptr ? 0 : std::min(count, pool->free_ids_.size());
    const std::size_t appended = count - reusable;
    const std::size_t current_size =
        pool == nullptr ? 0 : pool->buckets_.size();
    if (appended > std::numeric_limits<std::size_t>::max() - current_size) {
      return std::numeric_limits<std::size_t>::max();
    }
    const std::size_t final_size = current_size + appended;
    const std::size_t free_capacity =
        pool == nullptr ? 0 : pool->free_ids_.capacity();
    if (final_size > free_capacity) {
      const std::size_t capacity = VectorCapacityFor(free_capacity, final_size);
      if (capacity >
              std::numeric_limits<std::size_t>::max() / sizeof(std::uint32_t) ||
          !AddUsableAllocation(capacity * sizeof(std::uint32_t), &total)) {
        return std::numeric_limits<std::size_t>::max();
      }
    }
    const std::size_t bucket_capacity =
        pool == nullptr ? 0 : pool->buckets_.capacity();
    if (final_size > bucket_capacity) {
      const std::size_t capacity =
          VectorCapacityFor(bucket_capacity, final_size);
      if (capacity >
              std::numeric_limits<std::size_t>::max() / sizeof(BucketOwner) ||
          !AddUsableAllocation(capacity * sizeof(BucketOwner), &total)) {
        return std::numeric_limits<std::size_t>::max();
      }
    }
    // Aligned bucket allocation may consume one extra alignment unit.
    const std::size_t bucket_bytes =
        AllocatorUsableSizeForRequest(sizeof(Bucket)) + alignof(Bucket);
    if (bucket_bytes == std::numeric_limits<std::size_t>::max() ||
        count >
            (std::numeric_limits<std::size_t>::max() - total) / bucket_bytes) {
      return std::numeric_limits<std::size_t>::max();
    }
    total += count * bucket_bytes;
    return total;
  }

  template <typename T>
  static bool TryReserveOverflowVector(
      std::vector<T, RetainedAllocator<T>>* values, std::size_t capacity,
      RetainedAllocationDomain domain) {
    std::optional<MemoryReservation> reservation;
    if (!domain.externally_admitted_ && !domain.externally_accounted_) {
      if (capacity > std::numeric_limits<std::size_t>::max() / sizeof(T)) {
        return false;
      }
      reservation =
          TryReserveMemory(AllocatorUsableSizeForRequest(capacity * sizeof(T)));
      if (!reservation.has_value()) return false;
    }
    // Admission rejection must leave the source chain readable. vector's
    // allocator has no fallible reserve, so construct already-admitted storage
    // before moving its nonthrowing owners. Later growth uses the table's
    // original domain again, not this vector's one-allocation permit.
    domain.externally_admitted_ = true;
    std::vector<T, RetainedAllocator<T>> prepared{RetainedAllocator<T>(domain)};
    prepared.reserve(capacity);
    for (T& value : *values) prepared.push_back(std::move(value));
    *values = std::move(prepared);
    return true;
  }

  static bool PrepareChildCapacity(Table* table, std::size_t count) {
    if (count == 0) return true;
    const RetainedAllocationDomain domain =
        table->buckets_.get_deleter().domain_;
    if (table->overflow_ == nullptr) {
      table->overflow_ = TryMakeRetainedUnique<OverflowBuckets>(domain, domain);
      if (table->overflow_ == nullptr) return false;
    }
    auto& pool = *table->overflow_;
    const std::size_t reusable = std::min(count, pool.free_ids_.size());
    const std::size_t appended = count - reusable;
    if (appended >
        std::numeric_limits<std::size_t>::max() - pool.buckets_.size()) {
      return false;
    }
    const std::size_t final_size = pool.buckets_.size() + appended;
    if (final_size > std::numeric_limits<std::uint32_t>::max()) {
      return false;
    }
    if (final_size > pool.free_ids_.capacity()) {
      if (!TryReserveOverflowVector(
              &pool.free_ids_,
              VectorCapacityFor(pool.free_ids_.capacity(), final_size),
              domain)) {
        return false;
      }
    }
    if (final_size > pool.buckets_.capacity()) {
      if (!TryReserveOverflowVector(
              &pool.buckets_,
              VectorCapacityFor(pool.buckets_.capacity(), final_size),
              domain)) {
        return false;
      }
    }
    return true;
  }

  static ChildAllocation AllocateChild(Table* table) {
    if (!PrepareChildCapacity(table, 1)) return {};
    auto& pool = *table->overflow_;
    std::uint32_t index = 0;
    if (!pool.free_ids_.empty()) {
      auto bucket =
          TryMakeRetainedUnique<Bucket>(table->buckets_.get_deleter().domain_);
      if (bucket == nullptr) return {};
      index = pool.free_ids_.back();
      pool.free_ids_.pop_back();
      assert(index < pool.buckets_.size() && pool.buckets_[index] == nullptr);
      pool.buckets_[index] = std::move(bucket);
    } else {
      index = static_cast<std::uint32_t>(pool.buckets_.size());
      auto bucket =
          TryMakeRetainedUnique<Bucket>(table->buckets_.get_deleter().domain_);
      if (bucket == nullptr) return {};
      pool.buckets_.push_back(std::move(bucket));
    }
    return {.bucket_ = pool.buckets_[index].get(), .id_ = index + 1};
  }

  static void FreeChild(Table* table, std::uint32_t child_id) noexcept {
    assert(child_id != 0 && table->overflow_ != nullptr);
    const std::uint32_t index = child_id - 1;
    assert(index < table->overflow_->buckets_.size() &&
           table->overflow_->buckets_[index] != nullptr);
    table->overflow_->buckets_[index].reset();
    table->overflow_->free_ids_.push_back(index);
  }

  static std::size_t BucketCount(const Table& table) noexcept {
    return !table.buckets_ ? 0 : std::size_t{1} << table.exponent_;
  }

  static std::uint64_t BucketMask(const Table& table) noexcept {
    return static_cast<std::uint64_t>(BucketCount(table) - 1);
  }

  static std::uint64_t Hash(const Digest& digest) noexcept {
    return digest.value_;
  }

  ScanHashMapEntryArena& EnsureArena() {
    if (arena_ == nullptr) {
      arena_ = std::make_shared<ScanHashMapEntryArena>();
    }
    return *arena_;
  }

  Entry* Resolve(EntryHandle handle) noexcept {
    assert(arena_ != nullptr);
    return static_cast<Entry*>(arena_->Resolve(handle));
  }

  const Entry* Resolve(EntryHandle handle) const noexcept {
    assert(arena_ != nullptr);
    return static_cast<const Entry*>(arena_->Resolve(handle));
  }

  static std::size_t ValueBytes(bool has_extra, std::size_t tail) noexcept {
    return (has_extra ? sizeof(ExtendedEntry) : sizeof(Entry)) + tail;
  }

  // Choose the same page family for admission, creation and replacement.
  // A shorter payload only saves memory when the complete slot gets smaller.
  static Layout PlanEntry(std::string_view key, bool has_extra,
                          std::size_t tail) noexcept {
    const auto n = static_cast<std::uint32_t>(key.size());
    const auto fixed =
        ValueBytes(has_extra, tail) + Entry::KeyMetadataBytesFor(n);
    auto bytes = fixed + Entry::KeyPayloadBytesFor(n);
    if constexpr (kEncodeKeys) {
      static_assert(EntryPolicy::kMaxInlineKeyBytes == kInlineKeyMaxBytes);
      using Arena = ScanHashMapEntryArena;
      if (Entry::KeyCompleteFor(n) && bytes > Arena::kMinSlotBytes) {
        const auto raw = Arena::SlotBytes(bytes);
        const auto bcd = fixed + index_key::BcdBytes(n);
        // All other representations are at least as large as pure BCD.
        if (Arena::SlotBytes(bcd) >= raw) return {bytes, 0};
        const auto prefix =
            static_cast<std::uint16_t>(index_key::PrefixLength(key));
        if (!prefix) return {bcd, index_key::kBcd};
        const auto ascii = fixed + index_key::AsciiBytes(n);
        const auto ascii_slot = Arena::SlotBytes(ascii);
        // The suffix is known to be decimal. Compare slot costs first so
        // we only validate the remaining prefix when ASCII could win.
        Layout fallback{bytes, index_key::kRaw};
        auto fallback_slot = raw;
        if (prefix < n) {
          const auto mixed = fixed + Entry::KeyMetadataBytesFor(prefix) +
                             prefix + index_key::BcdBytes(n - prefix);
          const auto mixed_slot = Arena::SlotBytes(mixed);
          if (mixed_slot < raw) {
            fallback = {mixed, index_key::kPrefixBcd, prefix};
            fallback_slot = mixed_slot;
          }
          // Keep either simpler encoding on ties. The varint always
          // counts the original prefix, even when that prefix is packed.
          if (prefix >= 8 && fallback_slot > Arena::kMinSlotBytes) {
            const auto packed = mixed - prefix + index_key::AsciiBytes(prefix);
            const auto packed_slot = Arena::SlotBytes(packed);
            if (packed_slot < fallback_slot && packed_slot < ascii_slot) {
              if (!index_key::Ascii(key.substr(0, prefix))) return fallback;
              return {packed, index_key::kAsciiPrefixBcd, prefix};
            }
          }
        }
        if (ascii_slot < raw && ascii_slot <= fallback_slot &&
            index_key::Ascii(key.substr(0, prefix)))
          return {ascii, index_key::kAscii};
        return fallback;
      }
    }
    return {bytes, 0};
  }

  void DestroyEntry(Entry* entry, EntryHandle handle) noexcept {
    assert(entry != nullptr && handle != 0 && arena_ != nullptr);
    if constexpr (requires { EntryPolicy::Destroy(entry->value_); }) {
      EntryPolicy::Destroy(entry->value_);
    }
    if (entry->has_extra()) {
      static_cast<ExtendedEntry*>(entry)->~ExtendedEntry();
    } else {
      entry->~Entry();
    }
    arena_->Deallocate(handle);
  }

  static std::uint8_t HashTag(std::uint64_t hash) noexcept {
    return static_cast<std::uint8_t>(hash >> 56);
  }

  // Fingerprints only reject candidates. Erased slots retain their old tag,
  // and live keys can collide, so callers still check occupancy and key
  // equality. Low-to-high iteration preserves candidate/predicate ordering.
  // Keep the mask in a full integer register instead of narrowing and then
  // zero-extending it before each bit scan.
  static std::uint32_t MatchingTags(const Bucket& bucket,
                                    std::uint8_t tag) noexcept {
    static_assert(kEntriesPerBucket == 12);
    static_assert(offsetof(Bucket, hashes_) == 0);
    static_assert(alignof(Bucket) >= 16);
    [[maybe_unused]] constexpr unsigned kTagBits =
        (1U << kEntriesPerBucket) - 1;
#if defined(__SSE2__)
    // Load from the complete bucket object: the last four bytes belong to
    // the first handle, not the fingerprint array, and must be masked out.
    // This remains within the object even for the final allocated bucket.
    // Preserve the bucket alignment through memcpy so the compare can fold
    // the bucket read into its memory operand.
    __m128i bytes;
    std::memcpy(&bytes, std::assume_aligned<alignof(Bucket)>(&bucket),
                sizeof(bytes));
    return static_cast<std::uint32_t>(
        _mm_movemask_epi8(
            _mm_cmpeq_epi8(bytes, _mm_set1_epi8(static_cast<char>(tag)))) &
        kTagBits);
#elif defined(__ARM_NEON)
    const uint8x16_t bytes =
        vld1q_u8(reinterpret_cast<const std::uint8_t*>(&bucket));
    const uint8x16_t equal = vceqq_u8(bytes, vdupq_n_u8(tag));
    // Each half has distinct bit weights, so pairwise widening sums produce
    // two eight-bit masks without carries between fingerprint positions.
    constexpr std::uint8_t weights[16] = {1, 2, 4, 8, 16, 32, 64, 128,
                                          1, 2, 4, 8, 16, 32, 64, 128};
    const uint8x16_t bits = vandq_u8(equal, vld1q_u8(weights));
    const uint64x2_t masks = vpaddlq_u32(vpaddlq_u16(vpaddlq_u8(bits)));
    return static_cast<std::uint32_t>(
        (vgetq_lane_u64(masks, 0) | (vgetq_lane_u64(masks, 1) << 8)) &
        kTagBits);
#else
    std::uint32_t matches = 0;
    for (std::size_t slot = 0; slot < kEntriesPerBucket; ++slot) {
      matches |= static_cast<std::uint32_t>(
          static_cast<unsigned>(bucket.hashes_[slot] == tag) << slot);
    }
    return matches;
#endif
  }

  static std::uint64_t EntryHash(const Entry& entry) noexcept {
    KeyScratch scratch;
    return Hash(entry.key_complete() ? ComputeDigest(entry.key(scratch))
                                     : entry.external_key_digest());
  }

  static bool KeyEquals(const Entry& entry, const Digest& digest,
                        std::string_view key) noexcept {
    return entry.MatchesKey(digest, key);
  }

  static std::uint64_t ReverseBits(std::uint64_t value) noexcept {
    value = ((value >> 1) & 0x5555555555555555ULL) |
            ((value & 0x5555555555555555ULL) << 1);
    value = ((value >> 2) & 0x3333333333333333ULL) |
            ((value & 0x3333333333333333ULL) << 2);
    value = ((value >> 4) & 0x0f0f0f0f0f0f0f0fULL) |
            ((value & 0x0f0f0f0f0f0f0f0fULL) << 4);
    return std::byteswap(value);
  }

  // Pieter Noordhuis' stateless scan cursor algorithm, as used by Valkey.
  static std::uint64_t NextCursor(std::uint64_t cursor,
                                  std::uint64_t mask) noexcept {
    cursor |= ~mask;
    cursor = ReverseBits(cursor);
    ++cursor;
    return ReverseBits(cursor);
  }

  static void RequireDrained(const WriteGuard& guard) noexcept {
    // Synchronous map methods cannot suspend or spin. Storage must await its
    // outer guard before calling them; a missed mutation boundary fails closed.
    if (!guard.ready()) std::terminate();
  }
  bool BeginResize() noexcept {
    read_states_.BlockResize();
    resize_pending_ = !read_states_.Drained();
    return !resize_pending_;
  }
  void EndResize() noexcept {
    resize_pending_ = false;
    read_states_.EndResize();
  }

  bool Rehashing() const noexcept { return rehash_index_ != kNotRehashing; }

  // RehashStep is intentionally large and stays out of line. Keep its common
  // steady-state guard at the call site so every lookup does not pay a
  // call/return merely to discover that the recovered or settled table is not
  // resizing. Reads and mutations advance at most one source bucket; a
  // deferred shrink can also retry admission without another deletion.
  [[gnu::always_inline]] void AdvanceRehashIfNeeded() {
    if (Rehashing()) [[unlikely]] {
      RehashStep();
    } else if (ReadStripeCount != 0 && resize_pending_ && !shrink_pending_)
        [[unlikely]] {
      MaybeStartExpansion();
    } else if (shrink_pending_) [[unlikely]] {
      MaybeStartShrink();
    }
  }

  void EnsureTable() {
    if (!tables_[0].buckets_) {
      assert(arena_ != nullptr);
      tables_[0] = Table(arena_->allocation_domain());
      if (!tables_[0].AllocateBuckets(kMinimumBucketCount)) std::terminate();
      tables_[0].exponent_ = kMinimumBucketExponent;
      read_states_.SetPopulated(true);
    }
  }

  void MaybeStartExpansion() {
    if (Rehashing()) {
      return;
    }
    const std::size_t buckets = BucketCount(tables_[0]);
    if (tables_[0].used_ + 1 <= buckets * kTargetEntriesPerBucket) {
      return;
    }
    // Once every cached address bit is in use, retaining the current direct
    // table is safer than overflowing the entry hash. AddToTable continues to
    // accept entries through bucket chains, so saturation is a performance
    // boundary rather than a capacity or correctness failure.
    if (tables_[0].exponent_ >= MaxBucketExponent) {
      return;
    }
    if (!BeginResize()) return;
    assert(arena_ != nullptr);
    tables_[1] = Table(arena_->allocation_domain());
    tables_[1].exponent_ = tables_[0].exponent_ + 1;
    if (!tables_[1].AllocateBuckets(std::size_t{1} << tables_[1].exponent_)) {
      std::terminate();
    }
    tables_[1].used_ = 0;
    rehash_index_ = 0;
  }

  bool MaybeStartShrink() {
    if (Rehashing()) return false;
    if (empty()) {
      if (!BeginResize()) return false;
      const bool released = has_allocated_storage();
      tables_ = {};
      shrink_pending_ = false;
      read_states_.SetPopulated(false);
      EndResize();
      return released;
    }
    const std::size_t buckets = BucketCount(tables_[0]);
    if (buckets <= kMinimumBucketCount ||
        size() >= buckets * kShrinkEntriesPerBucket) {
      shrink_pending_ = false;
      EndResize();
      return false;
    }
    if (!BeginResize()) return false;
    Table prepared(arena_->allocation_domain());
    prepared.exponent_ = tables_[0].exponent_ - 1;
    // Deletion has no enclosing growth permit, even for a primary index.
    // Reserve the temporary old+new footprint before publishing the target;
    // rejection must never turn a successful Erase into a failed command.
    if (!prepared.AllocateBuckets(buckets / 2, true)) {
      EndResize();
      return false;
    }
    tables_[1] = std::move(prepared);
    rehash_index_ = 0;
    return true;
  }

  bool RehashStep() {
    if (!Rehashing()) return false;
    assert(read_states_.Drained());

    // A source chain can split into only two target chains when the direct
    // table doubles, or merge into one target chain when it halves. Prepare
    // every overflow bucket before clearing a source slot, so deterministic
    // admission failure merely delays maintenance and
    // never leaves a partially migrated map. Physical allocator exhaustion is
    // process-fatal. This also covers rehash work initiated by reads, which
    // have no enclosing write reservation.
    RehashPlan plan;
    if (!PrepareRehashPlan(&tables_[0].buckets_[rehash_index_], &tables_[1],
                           &plan)) {
      return false;
    }

    MoveBucket(&tables_[0].buckets_[rehash_index_], &tables_[1], plan);
    ++rehash_index_;
    if (rehash_index_ == BucketCount(tables_[0])) {
      assert(tables_[0].used_ == 0);
      tables_[0] = std::move(tables_[1]);
      tables_[1] = Table(arena_->allocation_domain());
      rehash_index_ = kNotRehashing;
      EndResize();
    }
    return true;
  }

  static std::size_t FreeSlots(const Table& table,
                               std::size_t bucket_index) noexcept {
    const Bucket* bucket = &table.buckets_[bucket_index];
    std::size_t free = 0;
    while (bucket != nullptr) {
      free += static_cast<std::size_t>(std::count(
          bucket->entries_.begin(), bucket->entries_.end(), EntryHandle{0}));
      bucket = Chained(*bucket) ? Child(table, bucket) : nullptr;
    }
    return free;
  }

  static std::size_t OverflowBucketsNeeded(const Table& table,
                                           std::size_t bucket_index,
                                           std::size_t entries) noexcept {
    const std::size_t free = FreeSlots(table, bucket_index);
    if (entries <= free) return 0;
    const std::size_t missing = entries - free;
    return (missing + kEntriesPerBucket - 1) / kEntriesPerBucket;
  }

  static bool AppendEmptyBuckets(Table* table, std::size_t bucket_index,
                                 std::size_t count) {
    Bucket* tail = &table->buckets_[bucket_index];
    while (Chained(*tail)) tail = Child(*table, tail);
    while (count-- != 0) {
      const ChildAllocation child = AllocateChild(table);
      if (child.bucket_ == nullptr) return false;
      tail->child_ = child.id_;
      tail = child.bucket_;
    }
    return true;
  }

  static bool AssignRehashDestinations(
      Table* target, const std::array<std::size_t, 2>& target_indexes,
      RehashPlan* plan) noexcept {
    struct Cursor {
      Bucket* bucket_ = nullptr;
      std::size_t slot_ = 0;
    };
    std::array<Cursor, 2> cursors = {
        Cursor{.bucket_ = &target->buckets_[target_indexes[0]]},
        Cursor{.bucket_ = &target->buckets_[target_indexes[1]]}};
    for (RehashMove& move : *plan) {
      Cursor& cursor = cursors[move.split_];
      while (cursor.bucket_ != nullptr) {
        while (cursor.slot_ < kEntriesPerBucket &&
               Occupied(*cursor.bucket_, cursor.slot_)) {
          ++cursor.slot_;
        }
        if (cursor.slot_ < kEntriesPerBucket) break;
        cursor.bucket_ =
            Chained(*cursor.bucket_) ? Child(*target, cursor.bucket_) : nullptr;
        cursor.slot_ = 0;
      }
      if (cursor.bucket_ == nullptr) return false;
      move.target_bucket_ = cursor.bucket_;
      move.target_slot_ = static_cast<std::uint8_t>(cursor.slot_++);
    }
    return true;
  }

  bool PrepareRehashPlan(Bucket* source, Table* target, RehashPlan* plan) {
    const std::size_t old_bucket_count = BucketCount(tables_[0]);
    const bool shrinking = target->exponent_ < tables_[0].exponent_;
    const std::array<std::size_t, 2> target_indexes =
        shrinking
            ? std::array<std::size_t, 2>{rehash_index_ & BucketMask(*target), 0}
            : std::array<std::size_t, 2>{rehash_index_,
                                         rehash_index_ + old_bucket_count};
    std::array<std::size_t, 2> demand{};
    for (Bucket* bucket = source; bucket != nullptr;
         bucket = Chained(*bucket) ? Child(tables_[0], bucket) : nullptr) {
      for (EntryHandle handle : bucket->entries_) {
        if (handle == 0) continue;
        const std::uint64_t hash = EntryHash(*Resolve(handle));
        const std::size_t index =
            static_cast<std::size_t>(hash & BucketMask(*target));
        assert(index == target_indexes[0] || index == target_indexes[1]);
        const std::uint8_t split =
            static_cast<std::uint8_t>(!shrinking && index == target_indexes[1]);
        plan->push_back(RehashMove{
            .handle_ = handle,
            .tag_ = HashTag(hash),
            .split_ = split,
        });
        ++demand[split];
      }
    }

    std::array<std::size_t, 2> needed{};
    for (std::size_t split = 0; split < needed.size(); ++split) {
      needed[split] =
          OverflowBucketsNeeded(*target, target_indexes[split], demand[split]);
    }
    if (needed[0] > std::numeric_limits<std::size_t>::max() - needed[1]) {
      return false;
    }
    const std::size_t total_needed = needed[0] + needed[1];
    const std::size_t allocation_bytes =
        OverflowChildAllocationBytes(*target, total_needed);
    if (allocation_bytes == std::numeric_limits<std::size_t>::max()) {
      return false;
    }

    std::optional<MemoryReservation> reservation;
    const RetainedAllocationDomain domain =
        target->buckets_.get_deleter().domain_;
    if (allocation_bytes != 0 && domain.externally_admitted_ &&
        !domain.externally_accounted_) {
      // Primary-index mutations admit composite growth at the storage layer,
      // but a later read may execute this maintenance step without such an
      // enclosing permit. Reserve the complete split before moving entries.
      reservation = TryReserveMemory(allocation_bytes);
      if (!reservation.has_value()) return false;
    }
    // Each retained allocator performs admission before it changes a vector
    // or publishes a bucket. Partial success leaves only empty capacity, so a
    // later read or write can retry without a partially moved source.
    if (!PrepareChildCapacity(target, total_needed)) {
      return false;
    }
    for (std::size_t split = 0; split < needed.size(); ++split) {
      if (!AppendEmptyBuckets(target, target_indexes[split], needed[split])) {
        // Any buckets attached before failure are empty and valid. A later
        // step counts them as free capacity and retries only the missing
        // allocation.
        return false;
      }
    }
    // All physical growth is complete. Assign exact empty slots now so plan
    // consumption performs only fixed stores and cannot discover a new
    // allocation failure after it starts clearing the source chain.
    return AssignRehashDestinations(target, target_indexes, plan);
  }

  // Both read-only and mutable lookup use the same directory load. Pull
  // policy context from the map, never from a second random page-header line.
  [[gnu::always_inline]] Entry* MatchHandle(EntryHandle handle,
                                            const Digest& digest,
                                            std::string_view key) const {
    auto [address, variant] = arena_->ResolveWithVariant(handle);
    auto* entry = static_cast<Entry*>(address);
    const EntryPolicy policy(*arena_);
    const auto* bytes =
        entry->value_tail() + policy.TailBytesFor(entry->value_);
    return Entry::MatchesKeyAt(bytes, digest, key, variant) ? entry : nullptr;
  }
  // Consume the primary bucket's fingerprint mask before considering the
  // overflow chain. Keeping that continuation out of line avoids preserving
  // a broadcast vector across key-comparison calls on the first-bucket path.
  // Collisions, empty slots and chain order keep their ordinary checks.
  [[gnu::always_inline]] Entry* FindInBucket(Bucket& bucket,
                                             const Digest& digest,
                                             std::string_view key,
                                             std::uint8_t tag) {
    for (std::uint32_t matches = MatchingTags(bucket, tag); matches != 0;
         matches &= matches - 1) {
      const std::size_t slot = std::countr_zero(matches);
      if (Occupied(bucket, slot)) {
        if (auto* entry = MatchHandle(bucket.entries_[slot], digest, key))
          return entry;
      }
    }
    return nullptr;
  }

  [[gnu::noinline]] Entry* FindInBucketChain(Table& table, Bucket* bucket,
                                             const Digest& digest,
                                             std::string_view key) {
    const std::uint8_t tag = HashTag(Hash(digest));
    do {
      if (Entry* found = FindInBucket(*bucket, digest, key, tag)) return found;
      bucket = Chained(*bucket) ? Child(table, bucket) : nullptr;
    } while (bucket != nullptr);
    return nullptr;
  }

  Entry* FindInTable(Table& table, const Digest& digest, std::string_view key,
                     std::uint64_t hash) {
    if (!table.buckets_) return nullptr;
    Bucket* bucket = &table.buckets_[hash & BucketMask(table)];
    const std::uint8_t tag = HashTag(hash);
    if (Entry* found = FindInBucket(*bucket, digest, key, tag)) return found;
    return Chained(*bucket)
               ? FindInBucketChain(table, Child(table, bucket), digest, key)
               : nullptr;
  }

  [[gnu::always_inline]] const Entry* FindInBucket(const Bucket& bucket,
                                                   const Digest& digest,
                                                   std::string_view key,
                                                   std::uint8_t tag) const {
    for (std::uint32_t matches = MatchingTags(bucket, tag); matches != 0;
         matches &= matches - 1) {
      const std::size_t slot = std::countr_zero(matches);
      if (Occupied(bucket, slot)) {
        if (auto* entry = MatchHandle(bucket.entries_[slot], digest, key))
          return entry;
      }
    }
    return nullptr;
  }

  [[gnu::noinline]] const Entry* FindInBucketChain(const Table& table,
                                                   const Bucket* bucket,
                                                   const Digest& digest,
                                                   std::string_view key) const {
    const std::uint8_t tag = HashTag(Hash(digest));
    do {
      if (const Entry* found = FindInBucket(*bucket, digest, key, tag))
        return found;
      bucket = Chained(*bucket) ? Child(table, bucket) : nullptr;
    } while (bucket != nullptr);
    return nullptr;
  }

  const Entry* FindInTable(const Table& table, const Digest& digest,
                           std::string_view key, std::uint64_t hash) const {
    if (!table.buckets_) return nullptr;
    const Bucket* bucket = &table.buckets_[hash & BucketMask(table)];
    const std::uint8_t tag = HashTag(hash);
    if (const Entry* found = FindInBucket(*bucket, digest, key, tag))
      return found;
    return Chained(*bucket)
               ? FindInBucketChain(table, Child(table, bucket), digest, key)
               : nullptr;
  }

  template <bool FilterTag>
  const Entry* FindAddressImpl(std::uintptr_t address, std::uint32_t hash,
                               std::uint8_t tag) const noexcept {
    if (address == 0) {
      return nullptr;
    }
    const int tables = Rehashing() ? 2 : 1;
    for (int t = 0; t < tables; ++t) {
      const Table& table = tables_[t];
      if (!table.buckets_) {
        continue;
      }
      const Bucket* bucket = &table.buckets_[hash & BucketMask(table)];
      while (bucket != nullptr) {
        if constexpr (FilterTag) {
          // Tags collide and holes retain stale fingerprint bytes. Validate
          // the live handle and exact address after the SIMD filter.
          for (std::uint32_t matches = MatchingTags(*bucket, tag); matches != 0;
               matches &= matches - 1) {
            const std::size_t slot = std::countr_zero(matches);
            if (!Occupied(*bucket, slot)) continue;
            const Entry* entry = Resolve(bucket->entries_[slot]);
            if (reinterpret_cast<std::uintptr_t>(entry) == address)
              return entry;
          }
        } else {
          for (std::size_t slot = 0; slot < kEntriesPerBucket; ++slot) {
            if (!Occupied(*bucket, slot)) continue;
            const Entry* entry = Resolve(bucket->entries_[slot]);
            if (reinterpret_cast<std::uintptr_t>(entry) == address)
              return entry;
          }
        }
        bucket = Chained(*bucket) ? Child(table, bucket) : nullptr;
      }
    }
    return nullptr;
  }

  template <typename Matches>
  std::vector<Entry*> CollectCandidates(const Digest& digest, Matches matches) {
    AdvanceRehashIfNeeded();
    std::vector<Entry*> result;
    const std::uint64_t hash = Hash(digest);
    AppendCandidates(tables_[0], hash, matches, &result);
    if (Rehashing()) AppendCandidates(tables_[1], hash, matches, &result);
    return result;
  }

  template <typename Matches>
  void AppendCandidates(Table& table, std::uint64_t hash, Matches& accept,
                        std::vector<Entry*>* result) {
    if (!table.buckets_) {
      return;
    }
    Bucket* bucket = &table.buckets_[hash & BucketMask(table)];
    const std::uint8_t tag = HashTag(hash);
    while (bucket != nullptr) {
      for (std::uint32_t matches = MatchingTags(*bucket, tag); matches != 0;
           matches &= matches - 1) {
        const std::size_t slot = std::countr_zero(matches);
        if (Occupied(*bucket, slot)) {
          Entry* entry = Resolve(bucket->entries_[slot]);
          if (accept(*entry)) result->push_back(entry);
        }
      }
      bucket = Chained(*bucket) ? Child(table, bucket) : nullptr;
    }
  }

  template <typename Predicate>
  [[gnu::always_inline]] Entry* FindCandidateInBucket(Bucket& bucket,
                                                      const Digest& digest,
                                                      std::string_view key,
                                                      std::uint8_t tag,
                                                      Predicate& accept) {
    for (std::uint32_t matches = MatchingTags(bucket, tag); matches != 0;
         matches &= matches - 1) {
      const std::size_t slot = std::countr_zero(matches);
      if (Occupied(bucket, slot)) {
        Entry* entry = MatchHandle(bucket.entries_[slot], digest, key);
        if (entry && accept(std::as_const(*entry))) return entry;
      }
    }
    return nullptr;
  }

  template <typename Predicate>
  [[gnu::noinline]] Entry* FindCandidateInBucketChain(Table& table,
                                                      Bucket* bucket,
                                                      const Digest& digest,
                                                      std::string_view key,
                                                      Predicate& accept) {
    const std::uint8_t tag = HashTag(Hash(digest));
    do {
      if (Entry* found =
              FindCandidateInBucket(*bucket, digest, key, tag, accept))
        return found;
      bucket = Chained(*bucket) ? Child(table, bucket) : nullptr;
    } while (bucket != nullptr);
    return nullptr;
  }

  template <typename Predicate>
  Entry* FindCandidateInTable(Table& table, const Digest& digest,
                              std::string_view key, std::uint64_t hash,
                              Predicate& accept) {
    if (!table.buckets_) return nullptr;
    Bucket* bucket = &table.buckets_[hash & BucketMask(table)];
    const std::uint8_t tag = HashTag(hash);
    if (Entry* found = FindCandidateInBucket(*bucket, digest, key, tag, accept))
      return found;
    return Chained(*bucket)
               ? FindCandidateInBucketChain(table, Child(table, bucket), digest,
                                            key, accept)
               : nullptr;
  }

  Entry* FindWithoutStep(const Digest& digest, std::string_view key) {
    const std::uint64_t hash = Hash(digest);
    if (Entry* found = FindInTable(tables_[0], digest, key, hash);
        found != nullptr) {
      return found;
    }
    if (Rehashing()) [[unlikely]] {
      return FindInRehashTable(digest, key, hash);
    }
    return nullptr;
  }

  const Entry* FindWithoutStep(const Digest& digest,
                               std::string_view key) const {
    const std::uint64_t hash = Hash(digest);
    if (const Entry* found = FindInTable(tables_[0], digest, key, hash);
        found != nullptr) {
      return found;
    }
    if (Rehashing()) [[unlikely]] {
      return FindInRehashTable(digest, key, hash);
    }
    return nullptr;
  }

  // Expansion is transient, while Find is the steady-state read hot path.
  // Keeping the second table's full lookup loop out of line avoids duplicating
  // key decoding and comparison code in the common function. The extra call is
  // paid only after the old table misses while an expansion is in progress.
  [[gnu::noinline]] Entry* FindInRehashTable(const Digest& digest,
                                             std::string_view key,
                                             std::uint64_t hash) {
    return FindInTable(tables_[1], digest, key, hash);
  }

  [[gnu::noinline]] const Entry* FindInRehashTable(const Digest& digest,
                                                   std::string_view key,
                                                   std::uint64_t hash) const {
    return FindInTable(tables_[1], digest, key, hash);
  }

  bool AddToTable(Table& table, EntryHandle entry, std::uint64_t hash) {
    const std::uint8_t tag = HashTag(hash);
    Bucket* bucket = &table.buckets_[hash & BucketMask(table)];
    while (true) {
      for (std::size_t slot = 0; slot < kEntriesPerBucket; ++slot) {
        if (!Occupied(*bucket, slot)) {
          bucket->entries_[slot] = entry;
          bucket->hashes_[slot] = tag;
          ++table.used_;
          return true;
        }
      }
      if (Chained(*bucket)) {
        bucket = Child(table, bucket);
        continue;
      }

      const ChildAllocation child = AllocateChild(&table);
      if (child.bucket_ == nullptr) return false;
      bucket->child_ = child.id_;
      bucket = child.bucket_;
    }
  }

  // Moves the last entry of the chain into the freed slot and unlinks the
  // tail bucket once it empties. Only meaningful for chained tops: holes in
  // an unchained bucket are reused by AddToTable's slot scan.
  static void FillBucketHole(Table* table, Bucket* top, Bucket* holed,
                             std::size_t hole_slot) {
    if (!Chained(*top)) {
      return;
    }
    Bucket* parent = nullptr;
    Bucket* tail = top;
    while (Chained(*tail)) {
      parent = tail;
      tail = Child(*table, tail);
    }
    std::size_t last = kEntriesPerBucket;
    for (std::size_t slot = kEntriesPerBucket; slot-- > 0;) {
      if (Occupied(*tail, slot)) {
        last = slot;
        break;
      }
    }
    if (last != kEntriesPerBucket && !(tail == holed && last == hole_slot)) {
      holed->entries_[hole_slot] = tail->entries_[last];
      holed->hashes_[hole_slot] = tail->hashes_[last];
      ClearOccupied(tail, last);
    }
    if (std::none_of(tail->entries_.begin(), tail->entries_.end(),
                     [](EntryHandle handle) { return handle != 0; })) {
      const std::uint32_t child_id = std::exchange(parent->child_, 0);
      FreeChild(table, child_id);
    }
  }

  void MoveBucketEntries(Table* source, Bucket* top, Table* target,
                         const RehashPlan& plan) {
    for (const RehashMove& move : plan) {
      assert(move.target_bucket_ != nullptr &&
             move.target_slot_ < kEntriesPerBucket &&
             !Occupied(*move.target_bucket_, move.target_slot_));
      move.target_bucket_->entries_[move.target_slot_] = move.handle_;
      move.target_bucket_->hashes_[move.target_slot_] = move.tag_;
      ++target->used_;
    }

    // Target capacity and exact slots were fixed before publication. Source
    // cleanup only walks child links to return overflow objects; it no longer
    // revisits entries, resolves inline keys, or recomputes SipHash.
    Bucket* bucket = top;
    std::uint32_t bucket_id = 0;
    while (bucket != nullptr) {
      const bool chained = Chained(*bucket);
      Bucket* next = chained ? Child(*source, bucket) : nullptr;
      const std::uint32_t next_id = std::exchange(bucket->child_, 0);
      if (bucket_id != 0) FreeChild(source, bucket_id);
      bucket_id = next_id;
      bucket = next;
    }
    top->entries_.fill(0);
    top->hashes_.fill(0);
  }

  void MoveBucket(Bucket* top, Table* target, const RehashPlan& plan) {
    MoveBucketEntries(&tables_[0], top, target, plan);
    const std::size_t moved = plan.size();
    assert(tables_[0].used_ >= moved);
    tables_[0].used_ -= moved;
  }

  template <typename Fn>
  void EmitBucket(const Table& table, std::uint64_t index, Fn& fn) const {
    if (!table.buckets_) {
      return;
    }
    const Bucket* bucket = &table.buckets_[index];
    while (bucket != nullptr) {
      for (std::size_t slot = 0; slot < kEntriesPerBucket; ++slot) {
        if (Occupied(*bucket, slot)) {
          fn(*const_cast<Entry*>(Resolve(bucket->entries_[slot])));
        }
      }
      bucket = Chained(*bucket) ? Child(table, bucket) : nullptr;
    }
  }

  template <typename Fn>
  void ForEachTable(Table& table, Fn& fn) {
    const std::size_t count = BucketCount(table);
    for (std::size_t index = 0; index < count; ++index) {
      EmitBucket(table, index, fn);
    }
  }

  template <typename Fn>
  bool EmitBucketWhile(const Table& table, std::uint64_t index, Fn& fn) const {
    if (!table.buckets_) return true;
    const Bucket* bucket = &table.buckets_[index];
    while (bucket != nullptr) {
      for (std::size_t slot = 0; slot < kEntriesPerBucket; ++slot) {
        if (Occupied(*bucket, slot) &&
            !fn(*const_cast<Entry*>(Resolve(bucket->entries_[slot])))) {
          return false;
        }
      }
      bucket = Chained(*bucket) ? Child(table, bucket) : nullptr;
    }
    return true;
  }

  template <typename Fn>
  bool ForEachTableWhile(Table& table, Fn& fn) {
    const std::size_t count = BucketCount(table);
    for (std::size_t index = 0; index < count; ++index) {
      if (!EmitBucketWhile(table, index, fn)) return false;
    }
    return true;
  }

  void DestroyTable(Table& table, bool destroy_entries) noexcept {
    const std::size_t count = BucketCount(table);
    for (std::size_t index = 0; index < count; ++index) {
      Bucket* top = &table.buckets_[index];
      Bucket* bucket = top;
      while (bucket != nullptr) {
        const bool chained = Chained(*bucket);
        Bucket* next = chained ? Child(table, bucket) : nullptr;
        if (destroy_entries) {
          for (std::size_t slot = 0; slot < kEntriesPerBucket; ++slot) {
            if (Occupied(*bucket, slot)) {
              const EntryHandle handle = bucket->entries_[slot];
              DestroyEntry(Resolve(handle), handle);
            }
          }
        }
        bucket = next;
      }
    }
    table = Table{};
  }

  void MoveFrom(ScanHashMap&& other) noexcept {
    auto write = CloseAllReaders();
    auto source_write = other.CloseAllReaders();
    RequireDrained(write);
    RequireDrained(source_write);
    arena_ = std::move(other.arena_);
    tables_ = std::move(other.tables_);
    rehash_index_ = std::exchange(other.rehash_index_, kNotRehashing);
    shrink_pending_ = std::exchange(other.shrink_pending_, false);
    resize_pending_ = std::exchange(other.resize_pending_, false);
    if (Rehashing() || resize_pending_) read_states_.BlockResize();
    read_states_.SetPopulated(has_allocated_storage());
    other.tables_ = {};
    other.read_states_.SetPopulated(false);
    other.read_states_.EndResize();
  }

  std::array<Table, 2> tables_{};
  std::size_t rehash_index_ = kNotRehashing;
  bool shrink_pending_ = false;
  bool resize_pending_ = false;
  std::shared_ptr<ScanHashMapEntryArena> arena_;
  [[no_unique_address]] ScanHashMapReadStates<ReadStripeCount> read_states_;
};

template <typename Value, unsigned MaxBucketExponent, typename EntryPolicy,
          std::size_t ReadStripeCount>
std::uint8_t
ScanHashMap<Value, MaxBucketExponent, EntryPolicy, ReadStripeCount>::Entry::
    KeyMetadataBytesFor(std::uint32_t encoded) noexcept {
  assert(encoded <= kMaxLogicalKeySize);
  std::uint8_t bytes = 1;
  while (encoded >= 0x80) {
    encoded >>= 7;
    ++bytes;
  }
  return bytes;
}

template <typename Value, unsigned MaxBucketExponent, typename EntryPolicy,
          std::size_t ReadStripeCount>
std::uint8_t
ScanHashMap<Value, MaxBucketExponent, EntryPolicy, ReadStripeCount>::Entry::
    EncodeKeyMetadata(std::byte* output, std::uint32_t logical_size) noexcept {
  assert(output != nullptr);
  assert(logical_size <= kMaxLogicalKeySize);
  std::uint32_t encoded = logical_size;
  // Create() already sized the allocation; count bytes as they are written.
  // Zero metadata still occupies one byte.
  std::uint8_t index = 0;
  do {
    std::uint8_t byte = static_cast<std::uint8_t>(encoded & 0x7f);
    encoded >>= 7;
    if (encoded != 0) {
      byte |= 0x80;
    }
    output[index++] = static_cast<std::byte>(byte);
  } while (encoded != 0);
  return index;
}

template <typename Value, unsigned MaxBucketExponent, typename EntryPolicy,
          std::size_t ReadStripeCount>
typename ScanHashMap<Value, MaxBucketExponent, EntryPolicy,
                     ReadStripeCount>::Entry::KeyMetadata
ScanHashMap<Value, MaxBucketExponent, EntryPolicy, ReadStripeCount>::Entry::
    DecodeKeyMetadata(const std::byte* input) noexcept {
  assert(input != nullptr);
  std::uint32_t encoded = 0;
  for (std::uint8_t index = 0; index < 5; ++index) {
    const std::uint8_t byte = std::to_integer<std::uint8_t>(input[index]);
    if (index == 4) {
      assert((byte & 0xf0) == 0);
    }
    encoded |= static_cast<std::uint32_t>(byte & 0x7f) << (index * 7);
    if ((byte & 0x80) == 0) {
      return KeyMetadata{
          .logical_size_ = encoded,
          .encoded_bytes_ = static_cast<std::uint8_t>(index + 1),
      };
    }
  }
  assert(false && "unterminated key metadata varint");
  return {};
}

template <typename Value, unsigned MaxBucketExponent, typename EntryPolicy,
          std::size_t ReadStripeCount>
std::size_t ScanHashMap<Value, MaxBucketExponent, EntryPolicy,
                        ReadStripeCount>::Entry::tail_bytes() const noexcept {
  const KeyMetadata metadata = DecodeKeyMetadata(tail());
  return metadata.encoded_bytes_ + KeyPayloadBytesFor(metadata.logical_size_);
}

template <typename Value, unsigned MaxBucketExponent, typename EntryPolicy,
          std::size_t ReadStripeCount>
template <typename Key>
typename ScanHashMap<Value, MaxBucketExponent, EntryPolicy,
                     ReadStripeCount>::Entry::Allocation
ScanHashMap<Value, MaxBucketExponent, EntryPolicy,
            ReadStripeCount>::Entry::CreateImpl(ScanHashMapEntryArena& arena,
                                                const Digest& digest, Key input,
                                                const Value& update) {
  std::string_view key;
  std::size_t key_bytes;
  if constexpr (std::is_same_v<Key, std::string_view>) {
    key = input;
    key_bytes = key.size();
  } else if constexpr (std::is_same_v<Key, const EntryPlan*>) {
    key = input->key_;
    key_bytes = key.size();
  } else {
    static_assert(std::is_same_v<Key, std::size_t>);
    key_bytes = input;
  }
  if (key_bytes > kMaxLogicalKeySize) return {};
  const std::uint32_t logical_size = static_cast<std::uint32_t>(key_bytes);
  const auto& value = Bind(update, key_bytes);
  const bool extended = EntryPolicy::HasExtraValue(value);
  const EntryPolicy policy(arena);
  const auto value_tail_bytes = policy.TailBytesFor(value);
  Layout plan;
  if constexpr (std::is_same_v<Key, std::string_view>) {
    plan = PlanEntry(key, extended, value_tail_bytes);
  } else if constexpr (std::is_same_v<Key, const EntryPlan*>) {
    // A changed value footprint could overrun the admitted slot or select
    // a different page family. Fail before allocating in release builds too.
    if (input->value_bytes_ != ValueBytes(extended, value_tail_bytes))
      return {};
    plan = input->layout_;
  } else {
    assert(!KeyCompleteFor(logical_size));
    plan = {(extended ? sizeof(ExtendedEntry) : sizeof(Entry)) +
                value_tail_bytes + KeyMetadataBytesFor(logical_size) +
                sizeof(Digest),
            0};
  }
  const ScanHashMapEntryArena::Allocation allocation =
      arena.Allocate(plan.bytes, plan.variant);
  if (allocation.pointer_ == nullptr) return {};
  void* storage = allocation.pointer_;
  Entry* entry = nullptr;
  try {
    if (extended) {
      entry = new (storage)
          ExtendedEntry(policy.Store(value), EntryPolicy::StoreExtra(value));
    } else {
      entry = new (storage) Entry(policy.Store(value));
    }
  } catch (...) {
    arena.Deallocate(allocation.handle_);
    throw;
  }
  policy.InitializeTail(&entry->value_, value, entry->value_tail());
  // Admission and allocation have already established the value width.
  // Reading it back would reload the page layout and the new prefix.
  auto* key_tail = entry->value_tail() + value_tail_bytes;
  assert(key_tail == entry->tail());
  const std::uint8_t written_metadata =
      EncodeKeyMetadata(key_tail, logical_size);
  assert(written_metadata == KeyMetadataBytesFor(logical_size));
  std::byte* payload = key_tail + written_metadata;
  if (!KeyCompleteFor(logical_size)) {
    std::memcpy(payload, &digest, sizeof(digest));
  } else if constexpr (kEncodeKeys) {
    if (plan.prefix) payload += EncodeKeyMetadata(payload, plan.prefix);
    index_key::Write(payload, key, plan.variant, plan.prefix);
  } else if (!key.empty()) {
    std::memcpy(payload, key.data(), key.size());
  }
  return {.entry_ = entry, .handle_ = allocation.handle_};
}

template <typename Value, unsigned MaxBucketExponent, typename EntryPolicy,
          std::size_t ReadStripeCount>
typename ScanHashMap<Value, MaxBucketExponent, EntryPolicy,
                     ReadStripeCount>::Entry::Allocation
ScanHashMap<Value, MaxBucketExponent, EntryPolicy, ReadStripeCount>::Entry::
    CreateReplacement(ScanHashMapEntryArena& arena, const Entry& source,
                      const Value& value) {
  // A changed expiry or sequence width can move an otherwise identical key
  // to another slot class. Reapply the same admission rule as on insertion.
  if constexpr (kEncodeKeys) {
    if (source.key_complete()) {
      KeyScratch scratch;
      return CreateImpl(arena, Digest{}, source.key(scratch), value);
    }
  }
  // Only raw entries and digest-only keys may copy the tail verbatim.
  assert(source.encoding() == index_key::kRaw);
  const std::size_t tail_bytes = source.tail_bytes();
  const bool extended = EntryPolicy::HasExtraValue(value);
  const EntryPolicy policy(arena);
  const std::size_t header_bytes =
      (extended ? sizeof(ExtendedEntry) : sizeof(Entry)) +
      policy.TailBytesFor(value);
  if (tail_bytes > std::numeric_limits<std::size_t>::max() - header_bytes) {
    return {};
  }
  const ScanHashMapEntryArena::Allocation allocation =
      arena.Allocate(header_bytes + tail_bytes);
  if (allocation.pointer_ == nullptr) return {};
  void* storage = allocation.pointer_;
  Entry* entry = nullptr;
  try {
    if (extended) {
      entry = new (storage)
          ExtendedEntry(policy.Store(value), EntryPolicy::StoreExtra(value));
    } else {
      entry = new (storage) Entry(policy.Store(value));
    }
  } catch (...) {
    arena.Deallocate(allocation.handle_);
    throw;
  }
  policy.InitializeTail(&entry->value_, value, entry->value_tail());
  if (tail_bytes != 0) {
    std::memcpy(entry->tail(), source.tail(), tail_bytes);
  }
  return {.entry_ = entry, .handle_ = allocation.handle_};
}

template <typename Value, unsigned MaxBucketExponent, typename EntryPolicy,
          std::size_t ReadStripeCount>
typename ScanHashMap<Value, MaxBucketExponent, EntryPolicy,
                     ReadStripeCount>::EntryExtra*
ScanHashMap<Value, MaxBucketExponent, EntryPolicy,
            ReadStripeCount>::Entry::extra() noexcept {
  return &static_cast<ExtendedEntry*>(this)->extra_;
}

template <typename Value, unsigned MaxBucketExponent, typename EntryPolicy,
          std::size_t ReadStripeCount>
const typename ScanHashMap<Value, MaxBucketExponent, EntryPolicy,
                           ReadStripeCount>::EntryExtra*
ScanHashMap<Value, MaxBucketExponent, EntryPolicy,
            ReadStripeCount>::Entry::extra() const noexcept {
  return &static_cast<const ExtendedEntry*>(this)->extra_;
}

// Start from the complete arena entry, not its fixed value subobject. This
// preserves the allocation's bounds for fortified stores into the variable
// tail, which belongs to the arena allocation rather than to StoredValue.
template <typename Value, unsigned MaxBucketExponent, typename EntryPolicy,
          std::size_t ReadStripeCount>
std::byte* ScanHashMap<Value, MaxBucketExponent, EntryPolicy,
                       ReadStripeCount>::Entry::value_tail() noexcept {
  return reinterpret_cast<std::byte*>(this) +
         (has_extra() ? sizeof(ExtendedEntry) : sizeof(Entry));
}

template <typename Value, unsigned MaxBucketExponent, typename EntryPolicy,
          std::size_t ReadStripeCount>
const std::byte* ScanHashMap<Value, MaxBucketExponent, EntryPolicy,
                             ReadStripeCount>::Entry::value_tail()
    const noexcept {
  return reinterpret_cast<const std::byte*>(this) +
         (has_extra() ? sizeof(ExtendedEntry) : sizeof(Entry));
}

template <typename Value, unsigned MaxBucketExponent, typename EntryPolicy,
          std::size_t ReadStripeCount>
std::byte* ScanHashMap<Value, MaxBucketExponent, EntryPolicy,
                       ReadStripeCount>::Entry::tail() noexcept {
  return value_tail() + EntryPolicy::TailBytes(value_);
}

template <typename Value, unsigned MaxBucketExponent, typename EntryPolicy,
          std::size_t ReadStripeCount>
const std::byte* ScanHashMap<Value, MaxBucketExponent, EntryPolicy,
                             ReadStripeCount>::Entry::tail() const noexcept {
  return value_tail() + EntryPolicy::TailBytes(value_);
}

}  // namespace lavik::storage
