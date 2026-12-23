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
#include <chrono>
#include <deque>
#include <unordered_map>

#include "lavik/memory.h"
#include "lavik/storage/slot_capture.h"

namespace lavik::storage {

// Shared across the owners of this one cut. Publication is all or nothing.
// A writer on a slow flow can revoke the whole attempt without waiting for
// a consumer or taking a cross-worker lock.
struct SlotCaptureState {
  enum class Failure { kNone, kCancelled, kOverflow, kUnsupported, kGap };
  SlotCapturePlan plan_;
  SlotCaptureView view_;
  SlotCaptureCut cut_;
  std::bitset<16384> slots_;
  std::atomic<Failure> failure_{Failure::kNone};
  std::atomic<std::uint64_t> log_bytes_{0};

  std::atomic<std::uint64_t> staging_bytes_{0};

  bool Reserve(std::atomic<std::uint64_t>& used, std::uint64_t limit,
               std::uint64_t bytes);
  std::uint64_t Baseline(std::uint16_t slot) const;
  absl::Status Status() const;
  void Fail(Failure reason) noexcept;
};

struct SlotCaptureFlow {
  using Failure = SlotCaptureState::Failure;
  struct Buffered : SlotCaptureFrame {
    RetainedMemoryCharge charge_;
  };

  std::shared_ptr<SlotCaptureState> state_;
  unsigned worker_ = 0;
  RdbSnapshotCursor cursor_;
  SlotCaptureProgress progress_;
  bool reading_ = false;
  std::shared_ptr<Buffered> outstanding_;
  std::deque<std::shared_ptr<Buffered>> ready_;
  std::unordered_map<std::uint64_t, std::shared_ptr<Buffered>> pending_;
  std::chrono::steady_clock::time_point next_send_{};

  // Dirty-map entries and block lists are held until their partition
  // finishes. Reclaim this quota even while the next slot is still copying.
  std::unordered_map<std::uint16_t, std::size_t> shadow_bytes_;
  bool ReserveShadow(std::uint16_t slot, std::size_t bytes);
  void FinishShadow(std::uint16_t slot);

  bool Includes(std::uint16_t slot) const { return state_->slots_.test(slot); }

  // Called at publication with borrowed, fully encoded logical bytes. A
  // failed admission cancels migration only. No key/value enters the flow
  // for a slot outside the approval.
  void Record(std::uint16_t slot, std::string_view key, std::string_view value,
              ValueType type, std::uint64_t logical_size,
              std::uint64_t expire_at, std::uint64_t sequence,
              std::uint64_t txid, bool deleted, bool grouped);
  void Commit(const TxShardWrites& tx);
  void Rollback(std::uint64_t txid);
  void Release(std::size_t bytes);
  void Publish(std::shared_ptr<Buffered> frame);
  absl::Status Check(const SlotCaptureToken& token, unsigned owner) const;
};

}  // namespace lavik::storage
