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
#ifndef LAVIK_STORAGE_DEVICE_WRITES_H_
#define LAVIK_STORAGE_DEVICE_WRITES_H_

#include <atomic>
#include <cstdint>

namespace lavik::storage {

// A pending device write of this age is reported as a stall. Healthy devices
// can pause for about a second under load.
inline constexpr std::uint64_t kDeviceStallMs = 2000;

// The writes and syncs that one worker has handed to its devices and not got
// back. A device that stops answering without an error fails nothing; only the
// age of a request shows it.
class PendingDeviceWrites {
 public:
  // One request, from submission to completion. A request that a busy device
  // refuses and that is repeated (see storage_io.h) stays one request. The
  // awaiting coroutine or I/O completion state owns the scope on the
  // submitting worker.
  class Scope {
   public:
    explicit Scope(PendingDeviceWrites& pending) noexcept;
    ~Scope();
    Scope(const Scope&) = delete;
    Scope& operator=(const Scope&) = delete;

   private:
    friend class PendingDeviceWrites;
    PendingDeviceWrites& pending_;
    std::uint64_t start_ns_;
    Scope* previous_;
    Scope* next_ = nullptr;
  };

  // The calling worker's instance. It is never destroyed, because suspended
  // frames can outlive their worker thread.
  static PendingDeviceWrites& Local();

  // Steady start time of the oldest request, or zero. Any thread.
  std::uint64_t oldest_start_ns() const noexcept {
    return oldest_start_ns_.load(std::memory_order_relaxed);
  }

 private:
  // In start order, so the head is the oldest.
  Scope* head_ = nullptr;
  Scope* tail_ = nullptr;
  std::atomic<std::uint64_t> oldest_start_ns_{0};
};

// Age of the oldest pending device write or sync of all workers, zero if there
// is none. Any thread.
std::uint64_t OldestDeviceWriteMs();

}  // namespace lavik::storage

#endif  // LAVIK_STORAGE_DEVICE_WRITES_H_
