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

#include <functional>

#include "lavik/storage/engine.h"
#include "lavik/storage/slot_capture_plan.h"

namespace lavik::storage {

struct SlotCaptureState;

// The caller takes these anchors from one installed source view. It must
// cancel the capture if the grant, boot or replication history changes.
struct SlotCaptureView {
  std::array<std::uint8_t, 16> local_assignment_{};
  std::array<std::uint8_t, 16> boot_{};
  std::array<std::uint8_t, 16> history_{};
  std::bitset<16384> owned_;
  std::bitset<16384> manifest_;
  bool operator==(const SlotCaptureView&) const = default;
};

// Generation distinguishes successive cuts within one process. The caller
// supplies a fresh boot identity on restart, including for a replayed Claim.
struct SlotCaptureToken {
  SlotImportId id_;
  std::array<std::uint8_t, 16> source_assignment_{};
  std::array<std::uint8_t, 16> boot_{};
  std::array<std::uint8_t, 16> history_{};
  std::uint64_t generation_ = 0;
  bool operator==(const SlotCaptureToken&) const = default;
};

struct SlotCaptureCut {
  SlotCaptureToken token_;
  unsigned flows_ = 0;
  std::uint64_t db_epoch_ = 0;
  std::uint64_t time_ms_ = 0;
  // Per-slot mutation sequence at admission. A fixed snapshot ends there.
  // A rolling scan can also cover newer writes before its first key read.
  std::vector<std::uint64_t> baseline_;
  bool operator==(const SlotCaptureCut&) const = default;
};

enum class SlotCaptureKind {
  kSnapshot,
  kSnapshotEnd,
  kDelta,
  kSkip,
  kEndCut,
  kReplacement,
  // Deterministic Hash or Set field edit on a covered predecessor.
  kHashEdit
};

// One source worker owns each flow. Frame numbers start at one.
// The half-open interval [first, next) counts post-cut events in delivery
// order, independently of normal replication. Each slot preserves commit
// order. Transactions on different slots can become eligible in a different
// order. A Skip covers only filtered events and carries no business data.
struct SlotCaptureFrame {
  SlotCaptureKind kind_ = SlotCaptureKind::kSnapshot;
  unsigned flow_ = 0;
  std::uint64_t number_ = 0;
  // This flow has finished all selected partitions below this slot.
  // Only a rolling scan may also publish covered keys at this boundary.
  std::uint16_t snapshot_limit_ = 0;
  std::uint64_t first_ = 0;
  std::uint64_t next_ = 0;
  std::uint64_t txid_ = 0;
  std::vector<SnapshotRecord> records_;
};

struct SlotCaptureProgress {
  // Acknowledged deltas may precede SnapshotEnd. The source cannot stop
  // until every flow has also acknowledged that marker.
  bool snapshot_complete_ = false;
  std::uint64_t acknowledged_frame_ = 0;
  std::uint64_t acknowledged_position_ = 0;
  std::uint64_t produced_position_ = 0;
  std::uint64_t retained_bytes_ = 0;
  // In-flight deltas are included in retained_bytes_, not additional
  // backlog. Transmission counters include all retry attempts.
  std::uint64_t inflight_frames_ = 0;
  std::uint64_t inflight_bytes_ = 0;
  std::uint64_t sent_bytes_ = 0;
  std::size_t pending_transactions_ = 0;
  // Session-wide publisher credits and cumulative waits. These never
  // contribute to the native replication backlog or WAIT.
  std::uint64_t admitted_bytes_ = 0;
  std::uint64_t backpressure_waits_ = 0;
};

// Internal pull interface used by SlotTransfer. A failed session has no
// persisted resume point and requires cancellation and a fresh baseline.
// Acknowledgements never count toward Redis WAIT.
class SlotCaptureSource {
 public:
  // Reserve once per top-level command, EXEC, or blocking attempt before
  // any replication credit, database gate or key lock. No credit is needed
  // for unrelated slots. Destruction releases the estimate on every exit.
  class WriteAdmission {
   public:
    WriteAdmission() = default;
    WriteAdmission(const WriteAdmission&) = delete;
    WriteAdmission& operator=(const WriteAdmission&) = delete;
    ~WriteAdmission();
    // Register the actual key slots and the command's logical byte estimate.
    bool Select(StorageEngine& engine, std::uint16_t slot);
    // Wait only within the approved pause budget. An unsustainable queue
    // invalidates migration, leaving the original write free to proceed.
    // On contention, check the optional client cancellation predicate on
    // the calling worker before charging a migration timeout to the capture.
    bycorf::Task<absl::Status> Acquire(std::size_t bytes, std::size_t keys,
                                       std::function<bool()> cancelled = {});

   private:
    std::shared_ptr<SlotCaptureState> state_;
    std::uint64_t bytes_ = 0;
  };
  // Cheap dispatch hint. Selection on the current worker rechecks the cut.
  static bool Active(StorageEngine& engine) noexcept;

  // Worker zero installs all owner-local captures before reopening command
  // admission. A retry of the identical request returns the existing cut.
  static bycorf::Task<absl::StatusOr<SlotCaptureCut>> Begin(
      StorageEngine& engine, const SlotCapturePlan& plan,
      const SlotCaptureView& view);

  // Call on the flow owner. An empty pointer means temporarily caught up.
  // Retries before Ack return the same immutable frame, including its number.
  // The owner lends the current frame until Ack or Cancel. Copy any
  // metadata needed beyond that point. Only one consumer may drive a
  // flow, including its transport, and no borrow may cross workers.
  using Frame = const SlotCaptureFrame*;
  static bycorf::Task<absl::StatusOr<Frame>> Peek(StorageEngine& engine,
                                                  const SlotCaptureToken& token,
                                                  unsigned flow);

  // Only the current whole frame or a duplicate of the latest Ack is valid.
  static absl::Status Ack(StorageEngine& engine, const SlotCaptureToken& token,
                          unsigned flow, std::uint64_t number);

  // A failure on any owner invalidates progress on all flows.
  static absl::StatusOr<SlotCaptureProgress> Progress(
      StorageEngine& engine, const SlotCaptureToken& token, unsigned flow);

  // Worker zero revokes the token before draining readers and releasing
  // pins and queues on their owners. Late callbacks cannot affect a retry.
  static bycorf::Task<absl::Status> Cancel(StorageEngine& engine,
                                           const SlotCaptureToken& token);

 private:
  static bycorf::Task<absl::Status> Drain(StorageEngine& engine);
};

}  // namespace lavik::storage
