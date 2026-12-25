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

#include <linux/time_types.h>

#include <algorithm>
#include <array>
#include <cerrno>
#include <coroutine>
#include <cstddef>
#include <cstdint>

#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "bycorf/io/storage.h"
#include "lavik/fault_injection.h"
#include "lavik/storage/device_writes.h"

namespace lavik::storage {

enum class StorageIoKind : std::uint8_t { kRead, kWrite };

// io_uring first issues a request without waiting. If the request needs
// several block requests and one of them finds the device queue full while the
// others are in flight, the kernel does not issue it again and completes it
// with -EAGAIN. Neither the data nor the device is at fault, and the same
// request succeeds when the queue has room.
//
// These are the pauses before each repeat. They start at 1 ms, enough for many
// requests of a fast device, double up to 64 ms, and last 959 ms together.
// Healthy devices can pause for about a second under load, so a shorter time
// would give up too early. The sum stays below half of kDeviceStallMs, so the
// pauses alone never make a write look like one that a device does not answer.
inline constexpr auto kRefusedIoPauses = [] {
  std::array<__kernel_timespec, 20> pauses{};
  long long milliseconds = 1;
  for (auto& pause : pauses) {
    pause.tv_nsec = milliseconds * 1'000'000;
    milliseconds = std::min(milliseconds * 2, 64LL);
  }
  return pauses;
}();
static_assert([] {
  std::uint64_t total_ns = 0;
  for (const auto& pause : kRefusedIoPauses)
    total_ns += static_cast<std::uint64_t>(pause.tv_nsec);
  return total_ns < kDeviceStallMs * 1'000'000 / 2;
}());

// Repeats one refused request inside its completion object, which serves as
// the tag of the timer too. The owner of the request sees a single longer
// request: it keeps buffer, pin and frame under the same rules, and nothing is
// allocated. At shutdown the ring closes before frames are destroyed, so a
// pending timer, like a pending request, never completes into a freed owner.
class RefusedIoRetry {
 public:
  // Complete() passes each result through here first and returns at once when
  // this returns true: the request goes on. Otherwise `result` is final, and is
  // -EAGAIN if the device refused every attempt. `submit` issues the identical
  // request again with the same tag. Results above zero cost one branch.
  template <typename Submit>
  [[gnu::always_inline]] bool Handle(bycorf::Worker& worker, int& result,
                                     [[maybe_unused]] StorageIoKind kind,
                                     bycorf::IoCompletion* tag,
                                     const Submit& submit) {
    LAVIK_FAULT_INJECT({
      if (!paused_ &&
          fault_injection::TakeStorageRefusal(kind == StorageIoKind::kWrite))
        result = -EAGAIN;
    });
    if (result > 0) [[likely]]
      return false;
    if (paused_) {
      // This is the timer's completion, not the request's.
      paused_ = false;
      const bool elapsed = result == -ETIME || result == 0;
      if (elapsed && submit().ok()) return true;
      result = -EAGAIN;
      return false;
    }
    return result == -EAGAIN && Pause(worker, tag);
  }

 private:
  bool Pause(bycorf::Worker& worker, bycorf::IoCompletion* tag);

  std::uint8_t pauses_ = 0;
  bool paused_ = false;
};

// Submits one read. The caller keeps the buffer until `tag` completes.
absl::Status SubmitStorageRead(bycorf::Worker& worker, bycorf::FixedFile file,
                               const bycorf::FixedBuffer& buffer,
                               bool registered, std::uint64_t offset,
                               bycorf::IoCompletion* tag);

// One read or write of a data file, like bycorf::SizeIoAwaitable, but a request
// that a busy device refuses is repeated.
class StorageIoAwaitable final : public bycorf::OneShotIoAwaitable {
 public:
  StorageIoAwaitable(bycorf::Worker& worker, bycorf::FixedFile file,
                     bycorf::FixedBuffer buffer, bool registered,
                     std::uint64_t offset, StorageIoKind kind) noexcept
      : worker_(worker),
        buffer_(buffer),
        offset_(offset),
        file_(file),
        registered_(registered),
        kind_(kind) {}

  bool await_ready() const noexcept { return false; }
  bool await_suspend(std::coroutine_handle<> awaiting) {
    return Suspend(awaiting, Submit());
  }
  absl::StatusOr<std::size_t> await_resume();
  void Complete(bycorf::Worker& worker, int result, unsigned flags) override;

 private:
  absl::Status Submit();

  bycorf::Worker& worker_;
  bycorf::FixedBuffer buffer_;
  std::uint64_t offset_;
  bycorf::FixedFile file_;
  bool registered_;
  StorageIoKind kind_;
  RefusedIoRetry retry_;
};

}  // namespace lavik::storage
