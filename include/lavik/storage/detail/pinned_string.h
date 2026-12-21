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
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <new>
#include <string_view>

#include "lavik/memory.h"

namespace lavik::storage {
struct GroupedCommitDecision;

// A published string is immutable while any reader or undo record holds it.
// Acquire a reference under index protection before escaping the guard. The
// last release can run on the worker that sent the response.
class PinnedString final {
 public:
  struct Release {
    void operator()(PinnedString* pin) const noexcept {
      if (pin->refs_.fetch_sub(1, std::memory_order_acq_rel) == 1) {
        bytes_.fetch_sub(pin->charge_.bytes(), std::memory_order_relaxed);
        pin->~PinnedString();
        ::operator delete(pin);
      }
    }
  };
  // Restore can temporarily retain the same version in two undo journals.
  class Ref {
   public:
    Ref() = default;
    Ref(Ref&&) noexcept = default;
    Ref& operator=(Ref&&) noexcept = default;
    Ref(const Ref& other) noexcept {
      if (other) *this = other->Retain();
    }
    Ref& operator=(const Ref& other) noexcept { return *this = Ref(other); }
    explicit operator bool() const noexcept { return bool(ptr_); }
    PinnedString* operator->() const noexcept { return get(); }
    PinnedString* get() const noexcept { return ptr_.get(); }
    void reset() noexcept { ptr_.reset(); }

   private:
    friend class PinnedString;
    friend class RecordIndexPrefix;
    friend class ReadResultBuffer;
    explicit Ref(PinnedString* pin) noexcept : ptr_(pin) {}
    PinnedString* release() noexcept { return ptr_.release(); }
    std::unique_ptr<PinnedString, Release> ptr_;
  };

  // Reserve one allocation for the header and the allocator-rounded payload.
  // The caller initializes the complete byte range before publishing it.
  static Ref Allocate(std::uint32_t size) noexcept {
    const auto request = sizeof(PinnedString) + size;
    const auto bytes = AllocatorUsableSizeForRequest(request);
    auto reservation = TryReserveMemory(bytes);
    if (!reservation) return {};
    void* storage = ::operator new(bytes, std::nothrow);
    if (!storage) return {};
    Ref pin(new (storage) PinnedString);
    pin->size_ = size;
    pin->charge_.Adopt(&*reservation, bytes);
    bytes_.fetch_add(bytes, std::memory_order_relaxed);
    return pin;
  }

  Ref Retain() noexcept {
    refs_.fetch_add(1, std::memory_order_relaxed);
    return Ref(this);
  }
  bool unique() const noexcept {
    return refs_.load(std::memory_order_acquire) == 1;
  }
  std::size_t capacity() const noexcept {
    return charge_.bytes() - sizeof(*this);
  }
  // Requires drained readers and sole ownership, including undo records.
  void Resize(std::uint32_t size) noexcept {
    assert(unique() && size <= capacity());
    size_ = size;
  }
  // Access only under the index stripe. Foreign readers can check a grouped
  // root decision without touching the owner-local directory.
  std::shared_ptr<GroupedCommitDecision> decision_;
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
  friend class RecordIndexPrefix;
  PinnedString() = default;
  ~PinnedString() = default;
  // Closed-over replies keep bytes charged even after the key is detached.
  static inline std::atomic<std::uint64_t> keys_{0}, bytes_{0};
  std::atomic<std::uint32_t> refs_{1};
  std::uint32_t size_ = 0;
  RetainedMemoryCharge charge_;
};

}  // namespace lavik::storage
