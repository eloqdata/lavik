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

#include "lavik/storage/engine.h"
#include "lavik/storage/slot_capture_plan.h"

namespace lavik::storage {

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
  // Parallel to the approved slots. Each value is the last mutation
  // sequence covered by the snapshot, including on an empty slot.
  std::vector<std::uint64_t> baseline_;
  bool operator==(const SlotCaptureCut&) const = default;
};

enum class SlotCaptureKind { kSnapshot, kSnapshotEnd, kDelta, kSkip };

// One source worker owns each flow. Frame numbers start at one. The
// half-open interval [first, next) counts logical events after this cut,
// independently of normal replication. A transaction is one indivisible
// event. A Skip proves a run of filtered events, carrying no business data.
struct SlotCaptureFrame {
  SlotCaptureKind kind_ = SlotCaptureKind::kSnapshot;
  unsigned flow_ = 0;
  std::uint64_t number_ = 0;
  std::uint64_t first_ = 0;
  std::uint64_t next_ = 0;
  std::uint64_t txid_ = 0;
  std::vector<SnapshotRecord> records_;
};

struct SlotCaptureProgress {
  bool snapshot_complete_ = false;
  std::uint64_t acknowledged_frame_ = 0;
  std::uint64_t acknowledged_position_ = 0;
  std::uint64_t produced_position_ = 0;
  std::uint64_t retained_bytes_ = 0;
  std::size_t pending_transactions_ = 0;
};

// Internal pull interface. This version has no network transport, persisted
// resume point or authority to seal. A failed session requires cancellation
// and a fresh baseline. Acknowledgements never count toward Redis WAIT.
class SlotCaptureSource {
 public:
  // Worker zero installs all owner-local captures before reopening command
  // admission. A retry of the identical request returns the existing cut.
  static bycorf::Task<absl::StatusOr<SlotCaptureCut>> Begin(
      StorageEngine& engine, const SlotCapturePlan& plan,
      const SlotCaptureView& view);

  // Call on the flow owner. An empty pointer means temporarily caught up.
  // Retries before Ack return the same immutable frame, including its number.
  // The caller releases the frame after consumption and before requesting
  // more data. Only one read may be in flight per flow.
  using Frame = std::shared_ptr<const SlotCaptureFrame>;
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
