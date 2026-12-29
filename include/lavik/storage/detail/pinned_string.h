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

#include <atomic>
#include <bit>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <new>
#include <string_view>
#include <type_traits>
#include <utility>

#include "lavik/memory.h"
#include "lavik/storage/format.h"

namespace lavik::storage {
struct GroupedCommitDecision;
class PinnedString;

// A copy of the unaligned index word. Zero is detached, an aligned pointer
// borrows a heap version, and an odd first byte encodes an inline length.
// Keep the length with the bytes: undo and index replacement can hold a
// previous version after the entry's logical size has already changed.
class PinSlot {
 public:
  static constexpr std::size_t kInlineMax = sizeof(std::uintptr_t) - 1;
  PinSlot() = default;
  explicit PinSlot(PinnedString* ptr) noexcept
      : word_(reinterpret_cast<std::uintptr_t>(ptr)) {
    assert(ptr && !is_inline());
  }
  static PinSlot Inline(std::size_t size) noexcept {
    static_assert(std::endian::native == std::endian::little);
    assert(size <= kInlineMax);
    PinSlot slot;
    slot.word_ = (size << 1) | 1;
    return slot;
  }
  explicit operator bool() const noexcept { return word_ != 0; }
  bool is_inline() const noexcept { return (word_ & 1) != 0; }
  PinnedString* heap() const noexcept {
    return !word_ || is_inline() ? nullptr
                                 : reinterpret_cast<PinnedString*>(word_);
  }
  // Inline views borrow this copy of the slot. Heap views require index
  // protection or an owned reference for their entire lifetime.
  std::string_view view() const& noexcept;
  std::string_view view() const&& = delete;
  char* inline_data() noexcept {
    assert(is_inline());
    return reinterpret_cast<char*>(&word_) + 1;
  }

 private:
  std::uintptr_t word_ = 0;
};
static_assert(sizeof(PinSlot) == sizeof(PinnedString*));
static_assert(std::is_trivially_copyable_v<PinSlot>);

// A published string is immutable while any reader or undo record holds it.
// Acquire a reference under index protection before escaping the guard. The
// last release can run on the worker that sent the response.
class PinnedString final {
  // Only grouped allocations have a Decision immediately before the header.
  // Both layouts keep the header adjacent to the payload so a reply can
  // recover it after the index entry has gone away.
  using Decision = std::shared_ptr<GroupedCommitDecision>;

 public:
  struct Release {
    void operator()(PinnedString* pin) const noexcept {
      if (pin->refs_.fetch_sub(1, std::memory_order_acq_rel) == 1) {
        bytes_.fetch_sub(pin->charge_.bytes(), std::memory_order_relaxed);
        void* storage = pin;
        if (pin->grouped()) {
          auto* prefix = &pin->decision();
          storage = prefix;
          std::destroy_at(prefix);
        }
        pin->~PinnedString();
        ::operator delete(storage);
      }
    }
  };
  // Restore can temporarily retain the same version in two undo journals.
  class Ref {
   public:
    Ref() = default;
    Ref(Ref&& other) noexcept : slot_(other.release()) {}
    Ref(const Ref& other) noexcept : Ref(Retain(other.slot_)) {}
    Ref& operator=(Ref other) noexcept {
      std::swap(slot_, other.slot_);
      return *this;
    }
    ~Ref() { reset(); }
    // Snapshot a borrowed slot while its index guard is still held.
    static Ref Retain(PinSlot slot) noexcept {
      if (auto* ptr = slot.heap())
        ptr->refs_.fetch_add(1, std::memory_order_relaxed);
      return Ref(slot);
    }
    explicit operator bool() const noexcept { return bool(slot_); }
    PinSlot get() const noexcept { return slot_; }
    PinnedString* heap() const noexcept { return slot_.heap(); }
    std::string_view view() const& noexcept { return slot_.view(); }
    std::string_view view() const&& = delete;
    char* data() noexcept {
      return slot_.is_inline() ? slot_.inline_data() : heap()->data();
    }
    void reset() noexcept {
      if (auto* ptr = release().heap()) Release{}(ptr);
    }

   private:
    friend class PinnedString;
    template <bool>
    friend class BasicRecordIndexPrefix;
    friend class ReadResultBuffer;
    explicit Ref(PinSlot slot) noexcept : slot_(slot) {}
    PinSlot release() noexcept { return std::exchange(slot_, {}); }
    PinSlot slot_;
  };

  // Grouped roots also carry a publication decision, even for a short value.
  static bool CanInline(std::uint32_t size, bool grouped) noexcept {
    return !grouped && size <= PinSlot::kInlineMax;
  }
  // Inline bytes are already charged to the index arena. Charge a heap
  // version as one allocation including any decision prefix and rounding.
  // The caller initializes the complete byte range before publishing it.
  static Ref Allocate(std::uint32_t size, bool grouped = false) noexcept {
    if (CanInline(size, grouped)) return Ref(PinSlot::Inline(size));
    if (size > kMaxBitmapBytes) return {};
    static_assert(sizeof(Decision) % alignof(PinnedString) == 0);
    const auto prefix = grouped ? sizeof(Decision) : 0;
    const auto request = prefix + sizeof(PinnedString) + size;
    const auto bytes = AllocatorUsableSizeForRequest(request);
    auto reservation = TryReserveMemory(bytes);
    if (!reservation) return {};
    void* storage = ::operator new(bytes, std::nothrow);
    if (!storage) return {};
    if (grouped) new (storage) Decision;
    auto* pin = new (static_cast<std::byte*>(storage) + prefix)
        PinnedString(size, grouped);
    pin->charge_.Adopt(&*reservation, bytes);
    bytes_.fetch_add(bytes, std::memory_order_relaxed);
    return Ref(PinSlot(pin));
  }
  bool unique() const noexcept {
    return refs_.load(std::memory_order_acquire) == 1;
  }
  // The layout is fixed even when the grouped root has no pending decision.
  bool grouped() const noexcept { return grouped_; }
  std::size_t capacity() const noexcept {
    return charge_.bytes() - sizeof(*this) - (grouped() ? sizeof(Decision) : 0);
  }
  // Requires drained readers and sole ownership, including undo records.
  void Resize(std::uint32_t size) noexcept {
    assert(unique() && size <= capacity() && size <= kMaxBitmapBytes);
    size_ = size;
  }
  // Only grouped pins have this slot. After publication, access it under
  // the index stripe so foreign readers can bypass the owner-local directory.
  Decision& decision() noexcept {
    assert(grouped());
    return *reinterpret_cast<Decision*>(reinterpret_cast<std::byte*>(this) -
                                        sizeof(Decision));
  }
  char* data() noexcept { return reinterpret_cast<char*>(this + 1); }
  std::string_view view() noexcept { return {data(), size_}; }
  static PinnedString* FromPayload(const std::byte* data) noexcept {
    return reinterpret_cast<PinnedString*>(const_cast<std::byte*>(data)) - 1;
  }
  static std::uint64_t Keys() noexcept {
    return keys_.load(std::memory_order_relaxed);
  }
  static std::uint64_t Bytes() noexcept {
    return bytes_.load(std::memory_order_relaxed);
  }

 private:
  template <bool>
  friend class BasicRecordIndexPrefix;
  PinnedString(std::uint32_t size, bool grouped) noexcept
      : size_(size), grouped_(grouped) {}
  ~PinnedString() = default;
  // Closed-over replies keep bytes charged even after the key is detached.
  static inline std::atomic<std::uint64_t> keys_{0}, bytes_{0};
  std::atomic<std::uint32_t> refs_{1};
  static_assert(kMaxBitmapBytes < (1U << 31));
  std::uint32_t size_ : 31;
  const std::uint32_t grouped_ : 1;
  RetainedMemoryCharge charge_;
};

static_assert(alignof(PinnedString) >= 2);

inline std::string_view PinSlot::view() const& noexcept {
  assert(word_);
  if (!is_inline()) return heap()->view();
  return {reinterpret_cast<const char*>(&word_) + 1, (word_ & 0xff) >> 1};
}

}  // namespace lavik::storage
