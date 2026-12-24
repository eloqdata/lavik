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

// MetaOperationStore is the metadata control plane's committed operation
// journal and generic lifecycle state machine.
//
// Identity and idempotency:
//   - operation_id is the CLIENT-PROVIDED stable UUID and the operation's
//     idempotency key while its live record or archive tombstone is retained.
//     SubmitOperation resolves by id across both sets: same id + same
//     intent_hash returns the existing record (or archived summary) unchanged;
//     same id + different intent_hash is payload reuse and rejects. Explicit
//     archive pruning ends that retry window and permits later id reuse.
//   - operation_seq is the raft log index of the SubmitOperation command,
//     handed in by the apply caller. This requires no separate counter and is
//     naturally unique, monotonic, and consistent across nodes. It is a pure
//     reference for ordering and archival. A seq collision between two
//     different ids means the caller lost the index correspondence — an
//     apply-layer bug, so the
//     store FAILS STOP (spdlog::critical + abort, the system_exit policy).
//
// Generic lifecycle machine (typed slot moves use dedicated apply commands):
//   Submitted -> Running -> Completed | Aborted (terminal states are
//   irreversible; Completed/Aborted are also reachable directly from
//   Submitted). kind and intent_hash are immutable after submit (the
//   transition commands do not even carry them). Phase/terminal mutation
//   commands carry expected_revision as the CAS token; on accept the revision
//   becomes expected_revision + 1 — the command schema has no new_revision
//   field, so the CAS pins the post-value deterministically. A first
//   CommitDirectiveResult has no client CAS: after validating the exact live
//   directive identity it appends the durable receipt and increments the
//   operation revision internally, preventing an older reconciler decision
//   from committing over newly authoritative workflow input.
//
// Replay idempotency: re-applying a command at the same log index
// reproduces the same verdict and state. Each mutation first checks whether
// its post-effect is already present with identical content and accepts as a
// no-op; only genuinely conflicting content rejects (kDomainReject).
//
// Non-contiguous archival: ArchiveOperations moves a SET
// of terminal operations to archive summaries, so a long-Running operation
// never blocks archival. The command is atomic: every seq must resolve to a
// live terminal record or an already-archived summary (idempotent no-op), or
// the whole command rejects. Tombstone summaries keep
// (operation_id, operation_seq, intent_hash, actor, terminal state,
// data_loss_possible, terminal receipts) so a late duplicate submit or
// directive-result replay deterministically resolves during the retention
// window. Non-terminal operations are never archivable. References to unknown
// ids/seqs reject.
//
// Bounded state: live non-terminal operations are capped by
// max_active (SubmitOperation creating beyond it rejects; terminal records
// stay live-but-inactive until archived), the whole live set — including
// terminal records awaiting archival — is capped by max_active + max_archived
// (SubmitOperation rejects at the joint bound; ArchiveOperations is the
// escape valve, keeping every collection bounded), archive summaries
// by max_archived (ArchiveOperations rejects at the cap; the operator exports
// a read-only versioned snapshot via ctl and then explicitly prunes the
// externally retained summaries). Live records and archive summaries each
// retain at most max_terminal_receipts_per_operation exact result receipts.
//
// Apply is a pure in-memory function: no IO, no locks, NO CLOCK (the stored
// actor context is command-carried text), and no observation access. Domain
// rejections return absl::Status of MetaFailureClass::kDomainReject. Snapshot
// serialization is the versioned strict encoding of encoding.h; decode
// failures (unknown version, cap violation, broken identity invariants) are
// MetaFailureClass::kFailStop.

#include <cstdint>
#include <map>
#include <optional>
#include <ranges>
#include <string>
#include <string_view>
#include <vector>

#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "lavik/meta/commands.h"
#include "lavik/meta/encoding.h"

namespace lavik::meta {

inline constexpr std::uint16_t kMetaOperationStoreFormatVersion = 1;

enum class MetaOperationLifecycle : std::uint8_t {
  kSubmitted = 1,
  kRunning = 2,
  kCompleted = 3,  // terminal
  kAborted = 4,    // terminal
};

// Terminal operations retain their record until archival but cannot become
// active again.
constexpr bool IsTerminal(MetaOperationLifecycle lifecycle) noexcept {
  return lifecycle == MetaOperationLifecycle::kCompleted ||
         lifecycle == MetaOperationLifecycle::kAborted;
}

struct MetaCurrentDirective {
  MetaDirectiveSpec spec_;
  std::uint64_t directive_revision_ = 0;  // transition Raft apply index
  bool operator==(const MetaCurrentDirective&) const = default;
};

// Durable proof that Meta committed one exact data-node result. It is kept
// with the operation across live and archive state so a data node can replay
// after losing ResultCommitted and receive the original committed index.
struct MetaTerminalReceipt {
  MetaTerminalReceiptKey key_;
  std::string recipient_node_id_;
  MetaBootIncarnation recipient_boot_id_{};
  MetaAssignmentId assignment_id_{};
  MetaDirectiveResultStatus status_ = MetaDirectiveResultStatus::kSucceeded;
  std::string result_;
  std::uint64_t committed_index_ = 0;
  bool operator==(const MetaTerminalReceipt&) const = default;
};

// A single target owner may have accepted the Claim even when its reply
// never arrived. Retain the decision indexes through archival for retries.
struct SlotMoveClaimState {
  MetaAssignmentId target_assignment_{};
  std::uint64_t storage_set_id_ = 0;
  std::uint64_t claim_index_ = 0;
  std::uint64_t abort_index_ = 0;
  std::uint64_t abort_revision_ = 0;  // CAS consumed by AbortMove
  storage::SlotBarrier barrier_{};
  std::uint64_t prepared_index_ = 0;
  bool operator==(const SlotMoveClaimState&) const = default;
};

// The canonical intent survives Raft compaction so a new leader can
// reconstruct the operation without consulting old log entries.
struct MetaOperationRecord {
  MetaOperationId operation_id_{};
  std::uint64_t operation_seq_ = 0;  // raft log index of the submit
  std::string kind_;
  std::string intent_;
  MetaHash256 intent_hash_{};
  MetaReplicationHistoryId replication_history_id_{};
  MetaOperationLifecycle lifecycle_ = MetaOperationLifecycle::kSubmitted;
  // Generic workflows own the schema. Slot moves use typed phase transitions.
  std::string kind_phase_blob_;
  std::vector<MetaCurrentDirective> current_directives_;
  std::vector<MetaTerminalReceipt> terminal_receipts_;
  // Phase CAS token; bumps on every accepted mutation, including the first
  // commit of each authoritative directive result (exact receipt replay does
  // not bump it again).
  std::uint64_t revision_ = 0;
  std::string terminal_result_;  // Completed: result; Aborted: reason
  bool data_loss_possible_ = false;
  ActorContext actor_;  // submitter, copied from the command
  // Durable type discriminator in v2. Zero (including every v1 record)
  // denotes an ordinary operation even if its user-supplied kind matches.
  std::uint64_t resize_seq_ = 0;
  SlotMoveClaimState claim_{};
  bool operator==(const MetaOperationRecord&) const = default;
};

// Owned live-journal identity needed by proposal ownership checks. Includes
// terminal records until archival, but never copies their retained payloads.
struct MetaOperationHeader {
  std::string kind_;
  bool operator==(const MetaOperationHeader&) const = default;
};

// Tombstone of an archived terminal operation. Kept for the retention window
// so late duplicate submissions resolve deterministically and lost result
// acknowledgements can replay their original TerminalReceipt.
struct MetaOperationArchiveSummary {
  MetaOperationId operation_id_{};
  std::uint64_t operation_seq_ = 0;
  MetaHash256 intent_hash_{};
  ActorContext actor_;
  MetaOperationLifecycle terminal_lifecycle_ =
      MetaOperationLifecycle::kCompleted;  // kCompleted or kAborted only
  std::string terminal_result_;
  bool data_loss_possible_ = false;
  std::vector<MetaTerminalReceipt> terminal_receipts_;
  // Zero for ordinary operations. A delayed AbortMove must identify the
  // original resize even after its full intent has been archived.
  std::uint64_t resize_seq_ = 0;
  SlotMoveClaimState claim_{};
  bool operator==(const MetaOperationArchiveSummary&) const = default;
};

// Derived from the live operation. A committed Abort releases the source
// immediately even when the target still owes durable cleanup.
struct SlotMoveReservation {
  MetaOperationId operation_id_{};
  SlotMoveTask task_;
  bool source_released_ = false;
  bool operator==(const SlotMoveReservation&) const = default;
};

// SubmitOperation outcome: whether a record was created, and whether an
// idempotent duplicate resolved via the archive tombstone index.
struct MetaSubmitResult {
  bool created_ = false;
  bool archived_ = false;
  bool operator==(const MetaSubmitResult&) const = default;
};

struct MetaOperationArchiveExport;

class MetaOperationStore {
 public:
  explicit MetaOperationStore(
      std::uint32_t max_active = kMaxMetaActiveOperations,
      std::uint32_t max_archived = kMaxMetaArchivedOperationSummaries,
      std::uint32_t max_terminal_receipts_per_operation =
          kMaxMetaTerminalReceiptsPerOperation)
      : max_active_(max_active),
        max_archived_(max_archived),
        max_terminal_receipts_per_operation_(
            max_terminal_receipts_per_operation) {}

  // operation_seq is the raft log index of this very command, supplied by the
  // apply caller. See the file header for the idempotency and fail-stop
  // semantics.
  absl::StatusOr<MetaSubmitResult> SubmitOperation(
      const SubmitOperation& command, std::uint64_t operation_seq);
  // The aggregate validates new approvals against Topology before admission.
  // Exact retries resolve from retained intent even after the Group changes.
  absl::Status ReserveMove(const BeginMove& command, const ActorContext& actor,
                           std::uint64_t operation_seq);
  // Begin the target claim or acknowledge its installation or retirement.
  absl::Status AdvanceClaim(const AdvanceMoveClaim& command,
                            std::uint64_t log_index);
  // Cancel before dispatch or retain a durable target cleanup obligation.
  absl::Status CancelMove(const AbortMove& command, std::uint64_t log_index);
  // Survives both archival and pruning. Only first admission advances it.
  std::uint64_t ResizeHighWater() const { return resize_high_water_; }
  const std::optional<SlotMoveReservation>& ActiveMove() const {
    return active_move_;
  }
  bool GroupReserved(std::string_view group_id) const {
    return active_move_ &&
           ((!active_move_->source_released_ &&
             active_move_->task_.source_.group_id_ == group_id) ||
            active_move_->task_.target_.group_id_ == group_id);
  }
  // The last reservation released by this Group, or zero before its first
  // release. Together with GroupReserved this distinguishes a full move
  // between polls, even after the operation has been archived and pruned.
  std::uint64_t LastReleasedMoveSeq(std::string_view group_id) const {
    if (active_move_ && active_move_->source_released_ &&
        active_move_->task_.source_.group_id_ == group_id)
      return active_move_->task_.resize_seq_;
    const auto it = released_moves_.find(group_id);
    return it == released_moves_.end() ? 0 : it->second;
  }
  // Aggregate restore checks this bounded index against permanent Group ids.
  const auto& ReleasedMoves() const { return released_moves_; }
  // committed_index becomes each newly installed directive's
  // directive_revision; exact phase-transition replay preserves it.
  absl::Status TransitionOperationPhase(const TransitionOperationPhase& command,
                                        std::uint64_t committed_index = 1);
  absl::Status CompleteOperation(const CompleteOperation& command);
  absl::Status AbortOperation(const AbortOperation& command);
  // committed_index is retained in the first exact terminal receipt. Exact
  // result replay returns that receipt unchanged and does not bump revision.
  absl::Status CommitDirectiveResult(const CommitDirectiveResult& command,
                                     std::uint64_t committed_index);
  absl::Status ArchiveOperations(const ArchiveOperations& command);
  absl::Status PruneArchive(const PruneOperationArchive& command);
  absl::Status PruneTerminalReceipts(
      const lavik::meta::PruneTerminalReceipts& command);

  // Removes exact live directive attempts whose committed cross-store anchor
  // is no longer valid. The caller supplies full receipt keys so a later
  // attempt reusing a directive id cannot be removed accidentally. Every
  // affected operation advances its phase CAS revision once, regardless of
  // how many of its directives are cleared; replay with already-absent keys
  // is a deterministic no-op. Revision saturation never wraps.
  void InvalidateCurrentDirectives(
      const std::vector<MetaTerminalReceiptKey>& directive_keys);

  // Fact queries. Archived ids/seqs resolve to their terminal summary —
  // "already done" — while unknown ones return nullopt.
  std::optional<MetaOperationRecord> FindOperation(
      const MetaOperationId& id) const;
  // Missing and archived-only ids return nullopt, just as FindOperation does.
  std::optional<MetaOperationHeader> FindOperationHeader(
      const MetaOperationId& id) const;
  std::optional<MetaOperationRecord> FindOperationBySeq(
      std::uint64_t seq) const;
  std::optional<MetaOperationArchiveSummary> FindArchived(
      const MetaOperationId& id) const;
  std::optional<MetaOperationArchiveSummary> FindArchivedBySeq(
      std::uint64_t seq) const;
  // Absence has the wire-level meaning ResultNoLongerTracked. A tracked
  // receipt always returns its first commit index, including after archival.
  std::optional<MetaTerminalReceipt> FindTerminalReceipt(
      const MetaTerminalReceiptKey& key) const;
  std::vector<MetaOperationRecord> LiveOperations() const;
  // Borrowed records for synchronous apply/projection under the caller's
  // immutable-view or state-machine lock. The store must outlive the range.
  auto LiveOperationsView() const { return std::views::values(live_); }

  // True only for a non-terminal live record of the requested durable kind.
  // Status callers use this bounded fact instead of copying the operation
  // journal and its directive payloads.
  bool HasActiveKind(std::string_view kind) const;
  bool OperationKnown(const MetaOperationId& id) const {
    return live_.contains(id) || archived_.contains(id);
  }
  // True when the command's exact post-effect is already the record's current
  // state. Apply preserves exact replay after committed anchors advance.
  bool TransitionAlreadyApplied(
      const lavik::meta::TransitionOperationPhase& command) const;
  // Active directives retain manifest documents needed to
  // validate or resume their current phase.
  bool PopulationManifestInUse(const MetaHash256& digest) const;
  std::size_t ActiveCount() const { return active_count_; }  // non-terminal
  std::size_t LiveCount() const { return live_.size(); }
  std::size_t ArchivedCount() const { return archived_.size(); }

  // Read-only versioned encoding of all archive summaries for ctl export. At
  // the cap, retain this result externally and then submit a replicated
  // PruneOperationArchive command; export alone does not remove summaries.
  absl::StatusOr<std::string> ExportArchive() const;
  // Owned archive-only cut in the existing operation-id wire order.
  MetaOperationArchiveExport CaptureArchiveExport() const;
  bool ArchivedSequenceExists(std::uint64_t seq) const {
    return archived_by_seq_.contains(seq);
  }

  // Snapshot serialization: versioned strict encoding; decode enforces caps
  // and identity invariants (unique ids/seqs, terminal-only archive) with
  // MetaFailureClass::kFailStop on violation.
  absl::StatusOr<std::string> Serialize() const;
  // Exact durable size without allocating or copying snapshot bytes.
  std::uint64_t SerializedSize() const;
  static absl::StatusOr<MetaOperationStore> Deserialize(
      std::string_view bytes,
      std::uint32_t max_active = kMaxMetaActiveOperations,
      std::uint32_t max_archived = kMaxMetaArchivedOperationSummaries,
      std::uint32_t max_terminal_receipts_per_operation =
          kMaxMetaTerminalReceiptsPerOperation);

 private:
  absl::StatusOr<MetaSubmitResult> SubmitImpl(
      const lavik::meta::SubmitOperation& command, std::uint64_t operation_seq);
  void WriteSnapshot(MetaWriter& writer) const;
  friend class MetaApplyRollback;

  std::uint32_t max_active_;
  std::uint32_t max_archived_;
  std::uint32_t max_terminal_receipts_per_operation_;
  std::map<MetaOperationId, MetaOperationRecord> live_;
  std::map<std::uint64_t, MetaOperationId> live_by_seq_;
  std::map<MetaOperationId, MetaOperationArchiveSummary> archived_;
  std::map<std::uint64_t, MetaOperationId> archived_by_seq_;
  std::uint32_t active_count_ = 0;  // live_ entries in Submitted/Running
  void ReleaseMove(MetaOperationRecord& op, std::uint64_t decision_index);
  std::uint64_t resize_high_water_ = 0;
  std::optional<SlotMoveReservation> active_move_;
  std::map<std::string, std::uint64_t, std::less<>> released_moves_;
};

// Decoded archive export blob (see MetaOperationStore::ExportArchive).
struct MetaOperationArchiveExport {
  std::vector<MetaOperationArchiveSummary> summaries_;
  bool operator==(const MetaOperationArchiveExport&) const = default;
  // Encodes this retained cut, never consulting the current journal.
  absl::StatusOr<std::string> Encode() const;
};

absl::StatusOr<MetaOperationArchiveExport> DecodeMetaOperationArchiveExport(
    std::string_view bytes);

}  // namespace lavik::meta
