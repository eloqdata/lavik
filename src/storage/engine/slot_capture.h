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
#include <list>
#include <map>
#include <unordered_map>

#include "bycorf/runtime/sync.h"
#include "lavik/memory.h"
#include "lavik/storage/slot_capture.h"
#include "slot_transfer.h"

namespace lavik::storage {

// AsyncMutex's ready path acquires without enqueuing a coroutine. An
// unbounded waiter cannot be withdrawn when the command pause expires.
inline bool TrySlotCutLock(bycorf::AsyncMutex& mutex) noexcept {
  return mutex.Lock().await_ready();
}

// Shared across the owners of this one cut. Publication is all or nothing.
// A writer on a slow flow can revoke the whole attempt without waiting for
// a consumer or taking a cross-worker lock.
struct SlotCaptureState {
  // Use one saturating, monotonic deadline across every part of a cut.
  static std::chrono::steady_clock::time_point Deadline(std::uint64_t ms);
  enum class Failure { kNone, kCancelled, kOverflow, kUnsupported, kGap };
  SlotCapturePlan plan_;
  SlotCaptureView view_;
  SlotCaptureCut cut_;
  std::bitset<16384> slots_;
  std::atomic<Failure> failure_{Failure::kNone};
  // Final stop and a blocked writer timing out must be mutually exclusive.
  // Once stop wins, a waiter proceeds to the normal DB/authority recheck
  // and cannot invalidate the already frozen source.
  std::atomic<bool> admission_open_{true};
  // Once selected writers drain, unrelated commits still advance native
  // replication but must no longer advance the migration's Skip position.
  std::atomic<bool> cut_frozen_{false};
  std::atomic<std::uint64_t> log_bytes_{0};
  std::atomic<std::uint64_t> admitted_bytes_{0};
  std::atomic<std::uint64_t> backpressure_waits_{0};
  // Owned by worker zero. The active flag remains set until all owners
  // have detached, even though the system lock is free during that drain.
  bool draining_ = false;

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
    // A grouped root is process-local. Its logical image is resolved at
    // the participant decision, once per key after all intermediate writes.
    bool needs_images_ = false;
    std::size_t effects_ = 0;
  };

  std::shared_ptr<SlotCaptureState> state_;
  unsigned worker_ = 0;
  // Non-owning, valid only on the flow worker while the flow is installed.
  StorageEngine* engine_ = nullptr;
  std::size_t next_slot_ = 0;
  std::uint64_t scan_cursor_ = 0;
  bool scan_done_ = false;
  bool read_replacement_ = false;
  // A page may mark several keys baseline-inflight. Keep it charged and
  // ahead of their ordered effects until its last record is acknowledged.
  std::deque<std::unique_ptr<Buffered>> baseline_page_;
  // A pinned version survives through the Commit ACK. Only the current
  // chunk is materialized, and Peek retries borrow that immutable chunk.
  std::unique_ptr<Buffered> value_stream_;
  std::uint64_t stream_step_ = 0;
  bool scanning_ = false;
  // Standalone Hash and Set updates borrow the validated operation only
  // through publication. Outer transactions still carry full after-images.
  void ProjectHash(std::uint64_t txid, const HashOperation& operation);
  bool Folding(std::uint16_t slot) const;
  bool Fold(std::uint16_t slot, std::span<const SnapshotRecord> records);
  bycorf::Task<absl::StatusOr<std::unique_ptr<Buffered>>> ReadBaseline();
  void EndScan();
  RdbSnapshotCursor cursor_;
  SlotCaptureProgress progress_;
  bool reading_ = false;
  bool sending_ = false;
  bool pacing_ = false;
  std::optional<std::uint64_t> final_position_;
  SlotDigest session_{};
  SlotTransferProgress sent_;
  // The front is the only acknowledgeable frame. A failed connection
  // leaves every unconfirmed item in this same immutable delivery order.
  std::deque<std::unique_ptr<Buffered>> outstanding_;
  std::optional<SlotTransferSession> offer_;
  bycorf::TcpStream* channel_ = nullptr;
  bool watching_ = false;
  // Local pacing is exempt only when no fragment already awaits an ACK.
  bool waiting_ack_ = false;
  bool timed_out_ = false;
  std::optional<transfer::StallWatchdog> watchdog_;
  std::pair<std::uint64_t, std::uint64_t> last_ack_{};
  std::uint64_t ack_generation_ = 0;
  std::chrono::steady_clock::time_point pause_deadline_ =
      std::chrono::steady_clock::time_point::max();
  absl::Status Acknowledge(StorageEngine& engine, const SlotCaptureToken& token,
                           std::uint64_t number);
  // Each published selected event reserves one position, including while
  // its partition is still scanning. Assign the payload at delivery so an
  // unfinished slot cannot block a handed-off slot or turn into a Skip.
  std::deque<std::uint64_t> positions_;
  using Events = std::list<std::unique_ptr<Buffered>>;
  Events ready_;
  std::map<std::uint16_t, Events> deferred_;
  std::uint16_t snapshot_limit_ = 0;
  static constexpr unsigned kMaxDeltaBurst = 8;
  unsigned delta_burst_ = 0;

  std::unordered_map<std::uint64_t, std::unique_ptr<Buffered>> pending_;
  std::chrono::steady_clock::time_point next_send_{};

  // Dirty-map entries and block lists are held until their partition
  // finishes. Reclaim this quota even while the next slot is still copying.
  std::unordered_map<std::uint16_t, std::size_t> shadow_bytes_;
  bool ReserveShadow(std::uint16_t slot, std::size_t bytes);
  // Signal the reader to yield before entering the next partition if
  // completing this one makes queued changes eligible.
  bool FinishShadow(std::uint16_t slot);
  void AdvanceSnapshot(RdbSnapshotCursor cursor);

  bool Includes(std::uint16_t slot) const { return state_->slots_.test(slot); }

  // Called at publication with borrowed, fully encoded logical bytes. A
  // failed admission cancels migration only. No key/value enters the flow
  // for a slot outside the approval.
  void Record(std::uint16_t slot, std::string_view key, std::string_view value,
              ValueType type, std::uint64_t logical_size,
              std::uint64_t expire_at, std::uint64_t sequence,
              std::uint64_t txid, bool deleted, bool grouped);
  void Commit(const TxShardWrites& tx);
  // Compensating appends can move a previously staged grouped image to a
  // different physical version while preserving the same logical value.
  void Rebase(std::uint64_t txid, std::string_view key, std::uint64_t sequence);
  std::size_t PendingCount(std::uint64_t txid) const;
  void SquashRestore(std::uint64_t txid, std::size_t prefix,
                     std::string_view key);
  void Rollback(std::uint64_t txid, std::size_t keep = 0);
  void Release(std::size_t bytes);
  void Publish(std::unique_ptr<Buffered> frame);
  absl::Status Check(const SlotCaptureToken& token, unsigned owner) const;
};

}  // namespace lavik::storage
