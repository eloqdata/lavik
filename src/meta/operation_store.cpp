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

#include "lavik/meta/operation_store.h"

#include <algorithm>
#include <cstdlib>
#include <limits>
#include <ranges>
#include <set>
#include <tuple>

#include "absl/strings/numbers.h"
#include "absl/strings/str_cat.h"
#include "lavik/cluster/control_protocol.h"
#include "lavik/meta/slot_move.h"
#include "lavik/meta/value_codec.h"
#include "slot_barrier_codec.h"
#include "spdlog/spdlog.h"

namespace lavik::meta {
namespace {

// Before the first reservation, snapshots and exports retain the original
// layout. V2 snapshots require the high-water mark even after the last move
// tombstone is pruned. Both v2 envelopes include resize_seq on summaries.
constexpr std::uint16_t kResizeFormatVersion = 2;
constexpr std::string_view kAbortPrefix = "slot-move-aborted@";
// BeginMove reserves this budget for cancellation. The result adds at most
// 20 decimal digits after the prefix. Release can insert two length-prefixed
// Group ids and their sequences, while the phase string shrinks.
static_assert(kAbortPrefix.size() + 20 + 2 * (4 + kMaxMetaGroupIdBytes + 8) <=
              kMaxMetaAbortReasonBytes);

bool ValidMoveAbort(std::string_view result, std::uint64_t operation_seq) {
  if (!result.starts_with(kAbortPrefix)) return false;
  std::uint64_t index = 0;
  return absl::SimpleAtoi(result.substr(kAbortPrefix.size()), &index) &&
         index > operation_seq && result == absl::StrCat(kAbortPrefix, index);
}

// The apply caller lost the log index <-> operation correspondence (seq = the
// submit command's own raft log index must be nonzero and unique). Same
// fail-stop policy as the audit store (spdlog::critical + abort).
[[noreturn]] void FatalOperationContractViolation(std::string_view what,
                                                  std::uint64_t seq) {
  spdlog::critical(
      "meta operation store: {} (operation_seq {}); the apply layer violated "
      "the log-index/operation correspondence — aborting per fail-stop "
      "policy",
      what, seq);
  std::abort();
}

template <std::size_t N>
bool IsZero(const std::array<std::uint8_t, N>& value) {
  return std::all_of(value.begin(), value.end(),
                     [](std::uint8_t byte) { return byte == 0; });
}

bool DirectiveSpecsMatch(const std::vector<MetaCurrentDirective>& installed,
                         const std::vector<MetaDirectiveSpec>& desired) {
  if (installed.size() != desired.size()) return false;
  for (std::size_t i = 0; i < installed.size(); ++i) {
    if (installed[i].spec_ != desired[i]) return false;
  }
  return true;
}

bool RecipientMatchesKind(const MetaDirectiveSpec& directive) {
  if (IsMetaPopulationDirective(directive.kind_)) {
    return directive.recipient_node_id_ == directive.target_node_id_;
  }
  if (IsMetaSourceDirective(directive.kind_)) {
    return directive.recipient_node_id_ == directive.source_node_id_;
  }
  return false;
}

const MetaBootIncarnation* RecipientBoot(const MetaDirectiveSpec& directive) {
  if (IsMetaPopulationDirective(directive.kind_) &&
      directive.recipient_node_id_ == directive.target_node_id_) {
    return &directive.target_boot_id_;
  }
  if (IsMetaSourceDirective(directive.kind_) &&
      directive.recipient_node_id_ == directive.source_node_id_) {
    return &directive.source_boot_id_;
  }
  return nullptr;
}

bool DirectiveWellFormed(const MetaDirectiveSpec& directive) {
  const bool zero_manifest = IsZero(directive.population_manifest_digest_);
  const bool initializes_empty =
      directive.kind_ == kMetaDirectiveInitializeEmptyPopulation;
  const bool rebuild = directive.kind_ == kMetaDirectiveRebuild ||
                       directive.kind_ == kMetaDirectiveAuthorizeSource;
  const bool absent_source =
      directive.source_node_id_ == std::string(kMetaNodeIdBytes, '0') &&
      IsZero(directive.source_assignment_id_) &&
      IsZero(directive.source_boot_id_) &&
      IsZero(directive.source_replication_history_id_);
  const bool source_valid =
      initializes_empty ? absent_source
                        : cluster::control::IsCanonicalIdentity160(
                              directive.source_node_id_) &&
                              !IsZero(directive.source_assignment_id_) &&
                              !IsZero(directive.source_boot_id_) &&
                              !IsZero(directive.source_replication_history_id_);
  const bool payload_valid =
      initializes_empty
          ? directive.payload_.size() == 2 * kMetaReplicationHistoryIdBytes &&
                std::all_of(directive.payload_.begin(),
                            directive.payload_.end(),
                            [](unsigned char value) {
                              return (value >= '0' && value <= '9') ||
                                     (value >= 'a' && value <= 'f');
                            })
      : rebuild
          ? cluster::control::DecodeRebuildRequest(directive.payload_).ok()
          : directive.payload_.empty();
  return IsKnownMetaDirective(directive.kind_) &&
         !IsZero(directive.directive_id_) && !IsZero(directive.attempt_id_) &&
         cluster::control::IsCanonicalIdentity160(
             directive.recipient_node_id_) &&
         cluster::control::IsCanonicalIdentity160(directive.target_node_id_) &&
         !IsZero(directive.target_boot_id_) &&
         !IsZero(directive.assignment_id_) && source_valid &&
         !directive.group_id_.empty() &&
         directive.group_id_.size() <= kMaxMetaGroupIdBytes &&
         directive.group_term_ != 0 &&
         ((directive.population_manifest_revision_ == 0) == zero_manifest) &&
         !directive.kind_.empty() &&
         directive.kind_.size() <= kMaxMetaDirectiveKindBytes &&
         directive.payload_.size() <= kMaxMetaPayloadBytes && payload_valid &&
         RecipientMatchesKind(directive);
}

bool ValidResultStatus(MetaDirectiveResultStatus status) {
  const auto tag = static_cast<std::uint8_t>(status);
  return tag >=
             static_cast<std::uint8_t>(MetaDirectiveResultStatus::kSucceeded) &&
         tag <= static_cast<std::uint8_t>(MetaDirectiveResultStatus::kRejected);
}

bool TerminalReceiptWellFormed(const MetaTerminalReceipt& receipt) {
  return !IsZero(receipt.key_.operation_id_) &&
         !IsZero(receipt.key_.directive_id_) &&
         !IsZero(receipt.key_.attempt_id_) &&
         receipt.key_.directive_revision_ != 0 &&
         receipt.recipient_node_id_.size() == kMetaNodeIdBytes &&
         !IsZero(receipt.recipient_boot_id_) &&
         !IsZero(receipt.assignment_id_) &&
         ValidResultStatus(receipt.status_) &&
         receipt.result_.size() <= kMaxMetaPayloadBytes &&
         receipt.committed_index_ != 0;
}

const MetaTerminalReceipt* FindReceipt(
    const std::vector<MetaTerminalReceipt>& receipts,
    const MetaTerminalReceiptKey& key) {
  const auto it = std::find_if(receipts.begin(), receipts.end(),
                               [&key](const MetaTerminalReceipt& receipt) {
                                 return receipt.key_ == key;
                               });
  return it == receipts.end() ? nullptr : &*it;
}

bool ReceiptMatches(const MetaTerminalReceipt& receipt,
                    const CommitDirectiveResult& command) {
  return receipt.recipient_node_id_ == command.recipient_node_id_ &&
         receipt.recipient_boot_id_ == command.recipient_boot_id_ &&
         receipt.assignment_id_ == command.assignment_id_ &&
         receipt.status_ == command.status_ &&
         receipt.result_ == command.result_;
}

}  // namespace

absl::StatusOr<MetaSubmitResult> MetaOperationStore::SubmitOperation(
    const lavik::meta::SubmitOperation& command, std::uint64_t operation_seq) {
  if (command.kind_ == kSlotMoveOperationKind && !command.legacy_move_name_)
    return MetaDomainRejectError("slot moves require BeginMove");
  return SubmitImpl(command, operation_seq);
}

absl::StatusOr<MetaSubmitResult> MetaOperationStore::SubmitImpl(
    const lavik::meta::SubmitOperation& command, std::uint64_t operation_seq) {
  if (command.kind_.empty() ||
      command.kind_.size() > kMaxMetaOperationKindBytes) {
    return MetaDomainRejectError("operation kind is empty or exceeds its cap");
  }
  if (command.intent_.size() > kMaxMetaPayloadBytes) {
    return MetaDomainRejectError("operation intent exceeds its cap");
  }
  // Retention-window idempotency on the client-provided id, across live
  // records and archive tombstones.
  if (const auto it = live_.find(command.operation_id_); it != live_.end()) {
    if (it->second.resize_seq_ ||
        it->second.intent_hash_ != command.intent_hash_ ||
        it->second.intent_ != command.intent_) {
      return MetaDomainRejectError(
          "operation id reused with a different intent");
    }
    return MetaSubmitResult{/*.created_=*/false, /*.archived_=*/false};
  }
  if (const auto it = archived_.find(command.operation_id_);
      it != archived_.end()) {
    if (it->second.resize_seq_ ||
        it->second.intent_hash_ != command.intent_hash_) {
      return MetaDomainRejectError(
          "operation id reused with a different intent");
    }
    return MetaSubmitResult{/*.created_=*/false, /*.archived_=*/true};
  }
  // New operation: the seq must be the unique log index of this submit.
  if (operation_seq == 0 || live_by_seq_.contains(operation_seq) ||
      archived_by_seq_.contains(operation_seq)) {
    FatalOperationContractViolation(
        "operation_seq is zero or already bound to another operation",
        operation_seq);
  }
  if (active_count_ >= max_active_) {
    return MetaDomainRejectError("max_active_operations reached");
  }
  // Terminal records stay live until archived, so the live set alone could
  // grow without bound; the joint bound keeps every collection bounded
  // and ArchiveOperations is the escape valve.
  if (live_.size() >= static_cast<std::uint64_t>(max_active_) + max_archived_) {
    return MetaDomainRejectError(
        "live operation record bound reached; archive terminal operations");
  }
  MetaOperationRecord record;
  record.operation_id_ = command.operation_id_;
  record.operation_seq_ = operation_seq;
  record.kind_ = command.kind_;
  record.intent_ = command.intent_;
  record.intent_hash_ = command.intent_hash_;
  record.replication_history_id_ = command.replication_history_id_;
  record.actor_ = command.actor_;
  live_.emplace(command.operation_id_, std::move(record));
  live_by_seq_.emplace(operation_seq, command.operation_id_);
  ++active_count_;
  return MetaSubmitResult{/*.created_=*/true, /*.archived_=*/false};
}

absl::Status MetaOperationStore::ReserveMove(const BeginMove& cmd,
                                             const ActorContext& actor,
                                             std::uint64_t operation_seq) {
  const auto& task = cmd.task_;
  auto bytes = EncodeSlotMoveTask(task);
  if (!bytes.ok()) return bytes.status();
  if (cmd.operation_id_ == MetaOperationId{} ||
      cmd.operation_id_ == task.cluster_root_ || !IsCanonicalSlotMoveTask(task))
    return MetaDomainRejectError("invalid slot move identity or intent");
  const auto hash = SlotMoveIntentHash(cmd.operation_id_, *bytes);
  // Resolve retries before checking any mutable preconditions. The caller
  // validates only new approvals against the current Group state.
  if (auto it = live_.find(cmd.operation_id_); it != live_.end()) {
    const auto& op = it->second;
    if (op.resize_seq_ != task.resize_seq_ || op.intent_hash_ != hash ||
        op.intent_ != *bytes)
      return MetaDomainRejectError("slot move id reused with another intent");
    return absl::OkStatus();
  }
  if (auto it = archived_.find(cmd.operation_id_); it != archived_.end()) {
    if (it->second.resize_seq_ != task.resize_seq_ ||
        it->second.intent_hash_ != hash)
      return MetaDomainRejectError(
          "slot move id conflicts with archived intent");
    return absl::OkStatus();
  }
  if (active_move_ && task.resize_seq_ == active_move_->task_.resize_seq_)
    return MetaDomainRejectError("BUSY another request reserved this batch");
  if (task.resize_seq_ <= resize_high_water_)
    return MetaDomainRejectError("RESULT_PRUNED");
  if (operation_seq <= task.genesis_commit_index_)
    return MetaDomainRejectError("slot move must follow Genesis");
  if (active_move_ || task.resize_seq_ != resize_high_water_ + 1)
    return MetaDomainRejectError("slot move already active or sequence stale");

  lavik::meta::SubmitOperation submit;
  submit.operation_id_ = cmd.operation_id_;
  submit.actor_ = actor;
  submit.kind_ = kSlotMoveOperationKind;
  submit.intent_ = std::move(*bytes);
  submit.intent_hash_ = hash;
  auto result = SubmitImpl(submit, operation_seq);
  if (!result.ok()) return result.status();
  auto& op = live_.at(cmd.operation_id_);
  op.lifecycle_ = MetaOperationLifecycle::kRunning;
  op.resize_seq_ = task.resize_seq_;
  op.kind_phase_blob_ = "Reserved";
  op.revision_ = 1;
  resize_high_water_ = task.resize_seq_;
  active_move_ = SlotMoveReservation{cmd.operation_id_, task};
  return absl::OkStatus();
}

absl::Status MetaOperationStore::AdvanceClaim(const AdvanceMoveClaim& cmd,
                                              std::uint64_t log_index) {
  using Step = MoveClaimStep;
  if (!cmd.resize_seq_ || cmd.attempt_ != 1 || !cmd.storage_set_id_ ||
      IsZero(cmd.target_assignment_) ||
      (cmd.step_ < Step::kRetired && cmd.barrier_ != storage::SlotBarrier{}))
    return MetaDomainRejectError("invalid slot claim identity");
  auto matches = [&](const SlotMoveClaimState& claim) {
    return claim.storage_set_id_ == cmd.storage_set_id_ &&
           claim.target_assignment_ == cmd.target_assignment_;
  };
  auto retired = [&](const auto& record) {
    const auto& claim = record.claim_;
    return cmd.step_ == MoveClaimStep::kRetired && matches(claim) &&
           cmd.barrier_ == claim.barrier_ &&
           record.resize_seq_ == cmd.resize_seq_ &&
           claim.claim_index_ == cmd.claim_index_ && claim.abort_index_ &&
           claim.abort_index_ == cmd.abort_index_ &&
           cmd.expected_revision_ == claim.abort_revision_ + 1;
  };
  if (auto old = archived_.find(cmd.operation_id_); old != archived_.end())
    return retired(old->second)
               ? absl::OkStatus()
               : MetaDomainRejectError("wrong archived slot claim");
  auto it = live_.find(cmd.operation_id_);
  if (it == live_.end())
    return MetaDomainRejectError(cmd.resize_seq_ <= resize_high_water_
                                     ? "RESULT_PRUNED"
                                     : "unknown slot move");
  auto& op = it->second;
  if (op.lifecycle_ == MetaOperationLifecycle::kAborted && retired(op))
    return absl::OkStatus();
  if (!active_move_ || active_move_->operation_id_ != cmd.operation_id_ ||
      op.resize_seq_ != cmd.resize_seq_ || log_index <= op.operation_seq_ ||
      cmd.target_assignment_ != active_move_->task_.target_.owner_assignment_)
    return MetaDomainRejectError("slot claim reservation mismatch");

  auto& claim = op.claim_;
  if (cmd.step_ == MoveClaimStep::kClaiming && cmd.expected_revision_ == 1 &&
      !cmd.claim_index_ && !cmd.abort_index_) {
    if (op.kind_phase_blob_ == "Claiming" && matches(claim))
      return absl::OkStatus();
    if (op.kind_phase_blob_ == "Reserved" && op.revision_ == 1) {
      claim.target_assignment_ = cmd.target_assignment_;
      claim.storage_set_id_ = cmd.storage_set_id_;
      claim.claim_index_ = log_index;
      op.kind_phase_blob_ = "Claiming";
      ++op.revision_;
      return absl::OkStatus();
    }
  }
  if (!matches(claim) || cmd.claim_index_ != claim.claim_index_ ||
      log_index <= claim.claim_index_)
    return MetaDomainRejectError("stale slot claim evidence");
  if (cmd.step_ == MoveClaimStep::kClaimed && cmd.expected_revision_ == 2 &&
      !cmd.abort_index_) {
    if (op.kind_phase_blob_ == "Claimed") return absl::OkStatus();
    if (op.kind_phase_blob_ == "Claiming" && op.revision_ == 2) {
      op.kind_phase_blob_ = "Claimed";
      ++op.revision_;
      return absl::OkStatus();
    }
  }
  if (cmd.step_ >= Step::kStoppingA && cmd.step_ <= Step::kPrepared) {
    // This receiver has one independently journaled storage set per side.
    // Until member receipts are collected, never silently reduce the
    // operator's approved copy count to the two owners.
    const auto& task = active_move_->task_;
    if (task.source_.copies_ != 1 || task.target_.copies_ != 1)
      return MetaDomainRejectError("slot barrier requires per-member proofs");
    const auto& b = cmd.barrier_;
    if (cmd.abort_index_ || claim.abort_index_ || !b.source_storage_ ||
        b.source_storage_ == claim.storage_set_id_ || IsZero(b.session_))
      return MetaDomainRejectError("invalid slot barrier identity");
    const auto& prev = claim.barrier_;
    // Strip the one new piece of evidence and compare the entire prior
    // journal. A retry reuses the original decision index, even at a new
    // log position. It must reproduce the exact same committed barrier.
    auto predecessor = b;
    auto next = b;
    std::string_view from, to;
    std::uint64_t revision;
    if (cmd.step_ == Step::kStoppingA) {
      if (b.source_stop_index_ || b.target_stop_index_ ||
          !IsZero(b.source_receipt_) || !IsZero(b.target_receipt_))
        return MetaDomainRejectError("premature slot proof");
      from = "Claimed";
      to = "StoppingA";
      revision = 3;
      predecessor = {};
      next.source_stop_index_ =
          prev.source_stop_index_ ? prev.source_stop_index_ : log_index;
    } else if (cmd.step_ == Step::kStoppingB) {
      if (!b.source_stop_index_ || log_index <= b.source_stop_index_ ||
          IsZero(b.source_receipt_) || b.target_stop_index_ ||
          !IsZero(b.target_receipt_))
        return MetaDomainRejectError("invalid source seal");
      from = "StoppingA";
      to = "StoppingB";
      revision = 4;
      predecessor.source_receipt_ = {};
      next.target_stop_index_ =
          prev.target_stop_index_ ? prev.target_stop_index_ : log_index;
    } else {
      if (!b.target_stop_index_ || log_index <= b.target_stop_index_ ||
          IsZero(b.target_receipt_) || b.target_receipt_ == b.source_receipt_)
        return MetaDomainRejectError("invalid target seal");
      from = "StoppingB";
      to = "Prepared";
      revision = 5;
      predecessor.target_receipt_ = {};
    }
    if (cmd.expected_revision_ == revision && op.kind_phase_blob_ == to &&
        next == prev)
      return absl::OkStatus();
    if (cmd.expected_revision_ != revision || op.revision_ != revision ||
        op.kind_phase_blob_ != from || predecessor != prev)
      return MetaDomainRejectError("stale slot barrier transition");
    claim.barrier_ = next;
    if (cmd.step_ == Step::kPrepared) claim.prepared_index_ = log_index;
    op.kind_phase_blob_ = to;
    ++op.revision_;
    return absl::OkStatus();
  }
  if (op.kind_phase_blob_ == "Aborting" && retired(op) &&
      log_index > claim.abort_index_) {
    ReleaseMove(op, claim.abort_index_);
    return absl::OkStatus();
  }
  return MetaDomainRejectError("invalid slot claim phase or revision");
}

absl::Status MetaOperationStore::CancelMove(const AbortMove& cmd,
                                            std::uint64_t log_index) {
  if (cmd.attempt_ != 1 || !cmd.resize_seq_ || !cmd.expected_revision_ ||
      cmd.expected_revision_ > 6)
    return MetaDomainRejectError("invalid slot move CAS");
  if (active_move_ && cmd.resize_seq_ == active_move_->task_.resize_seq_ &&
      active_move_->operation_id_ != cmd.operation_id_)
    return MetaDomainRejectError("slot move reservation mismatch");
  auto replay = [&](const auto& record) {
    const auto rev = record.claim_.abort_revision_;
    return record.resize_seq_ == cmd.resize_seq_ &&
           cmd.expected_revision_ == (rev ? rev : 1);
  };
  if (auto it = archived_.find(cmd.operation_id_); it != archived_.end()) {
    if (replay(it->second) &&
        it->second.terminal_lifecycle_ == MetaOperationLifecycle::kAborted)
      return absl::OkStatus();
    return MetaDomainRejectError("wrong archived slot move");
  }
  auto it = live_.find(cmd.operation_id_);
  if (it == live_.end())
    return MetaDomainRejectError(cmd.resize_seq_ <= resize_high_water_
                                     ? "RESULT_PRUNED"
                                     : "unknown slot move");
  auto& op = it->second;
  if (!op.resize_seq_)
    return MetaDomainRejectError("operation is not a slot move");
  if (op.lifecycle_ == MetaOperationLifecycle::kAborted ||
      op.kind_phase_blob_ == "Aborting")
    return replay(op) ? absl::OkStatus()
                      : MetaDomainRejectError("wrong aborted slot move");
  if (!active_move_ || active_move_->operation_id_ != cmd.operation_id_ ||
      active_move_->task_.resize_seq_ != cmd.resize_seq_ ||
      active_move_->task_.attempt_ != cmd.attempt_ ||
      op.lifecycle_ != MetaOperationLifecycle::kRunning ||
      op.revision_ != cmd.expected_revision_ || log_index <= op.operation_seq_)
    return MetaDomainRejectError("slot move reservation mismatch");
  if (op.kind_phase_blob_ == "Reserved") {
    ReleaseMove(op, log_index);
  } else {
    const auto& c = op.claim_;
    if (!c.claim_index_ ||
        log_index <=
            std::max({c.claim_index_, c.barrier_.source_stop_index_,
                      c.barrier_.target_stop_index_, c.prepared_index_}))
      return MetaDomainRejectError("invalid slot abort phase");
    // The target may have received Claim even with no ACK. Never wait for
    // its disk to recover before allowing the original source to fail over.
    op.claim_.abort_index_ = log_index;
    op.claim_.abort_revision_ = op.revision_;
    op.kind_phase_blob_ = "Aborting";
    ++op.revision_;
    active_move_->source_released_ = true;
  }
  return absl::OkStatus();
}

void MetaOperationStore::ReleaseMove(MetaOperationRecord& op,
                                     std::uint64_t log_index) {
  op.lifecycle_ = MetaOperationLifecycle::kAborted;
  op.kind_phase_blob_ = "Aborted";
  op.terminal_result_ = absl::StrCat(kAbortPrefix, log_index);
  ++op.revision_;
  --active_count_;
  // The resize sequence is monotonic across pruning. Only the first
  // committed release reaches this point, so retries cannot restart an
  // unrelated or later suspicion interval.
  const auto& task = active_move_->task_;
  released_moves_[task.source_.group_id_] = task.resize_seq_;
  released_moves_[task.target_.group_id_] = task.resize_seq_;
  active_move_.reset();
}

std::optional<MetaOperationRecord> MetaOperationStore::FindOperation(
    const MetaOperationId& id) const {
  const auto it = live_.find(id);
  if (it == live_.end()) return std::nullopt;
  return it->second;
}

std::optional<MetaOperationRecord> MetaOperationStore::FindOperationBySeq(
    std::uint64_t seq) const {
  const auto it = live_by_seq_.find(seq);
  if (it == live_by_seq_.end()) return std::nullopt;
  return FindOperation(it->second);
}

std::optional<MetaOperationHeader> MetaOperationStore::FindOperationHeader(
    const MetaOperationId& id) const {
  const auto it = live_.find(id);
  if (it == live_.end()) return std::nullopt;
  return MetaOperationHeader{it->second.kind_};
}

std::optional<MetaOperationArchiveSummary> MetaOperationStore::FindArchived(
    const MetaOperationId& id) const {
  const auto it = archived_.find(id);
  if (it == archived_.end()) return std::nullopt;
  return it->second;
}

std::optional<MetaOperationArchiveSummary>
MetaOperationStore::FindArchivedBySeq(std::uint64_t seq) const {
  const auto it = archived_by_seq_.find(seq);
  if (it == archived_by_seq_.end()) return std::nullopt;
  return FindArchived(it->second);
}

std::vector<MetaOperationRecord> MetaOperationStore::LiveOperations() const {
  std::vector<MetaOperationRecord> result;
  result.reserve(live_.size());
  for (const auto& [id, record] : live_) {
    (void)id;
    result.push_back(record);
  }
  return result;
}

bool MetaOperationStore::HasActiveKind(std::string_view kind) const {
  return std::any_of(live_.begin(), live_.end(), [&](const auto& entry) {
    return entry.second.kind_ == kind && !IsTerminal(entry.second.lifecycle_);
  });
}

std::optional<MetaTerminalReceipt> MetaOperationStore::FindTerminalReceipt(
    const MetaTerminalReceiptKey& key) const {
  if (const auto live = live_.find(key.operation_id_); live != live_.end()) {
    if (const MetaTerminalReceipt* receipt =
            FindReceipt(live->second.terminal_receipts_, key);
        receipt != nullptr) {
      return *receipt;
    }
  }
  if (const auto archived = archived_.find(key.operation_id_);
      archived != archived_.end()) {
    if (const MetaTerminalReceipt* receipt =
            FindReceipt(archived->second.terminal_receipts_, key);
        receipt != nullptr) {
      return *receipt;
    }
  }
  return std::nullopt;
}

bool MetaOperationStore::TransitionAlreadyApplied(
    const lavik::meta::TransitionOperationPhase& command) const {
  if (command.expected_revision_ == std::numeric_limits<std::uint64_t>::max()) {
    return false;
  }
  const auto it = live_.find(command.operation_id_);
  if (it == live_.end()) return false;
  const MetaOperationRecord& record = it->second;
  return record.lifecycle_ == MetaOperationLifecycle::kRunning &&
         record.revision_ == command.expected_revision_ + 1 &&
         record.kind_phase_blob_ == command.kind_phase_blob_ &&
         DirectiveSpecsMatch(record.current_directives_,
                             command.current_directives_);
}

bool MetaOperationStore::PopulationManifestInUse(
    const MetaHash256& digest) const {
  if (active_move_ &&
      (active_move_->task_.source_.next_manifest_digest_ == digest ||
       active_move_->task_.target_.next_manifest_digest_ == digest))
    return true;
  for (const auto& [id, record] : live_) {
    (void)id;
    if (IsTerminal(record.lifecycle_)) continue;
    if (std::any_of(
            record.current_directives_.begin(),
            record.current_directives_.end(),
            [&digest](const MetaCurrentDirective& directive) {
              return directive.spec_.population_manifest_revision_ != 0 &&
                     directive.spec_.population_manifest_digest_ == digest;
            })) {
      return true;
    }
  }
  return false;
}

absl::Status MetaOperationStore::TransitionOperationPhase(
    const lavik::meta::TransitionOperationPhase& command,
    std::uint64_t committed_index) {
  const auto it = live_.find(command.operation_id_);
  if (it == live_.end()) {
    if (archived_.contains(command.operation_id_)) {
      return MetaDomainRejectError("operation is archived (already terminal)");
    }
    return MetaDomainRejectError("unknown operation id");
  }
  MetaOperationRecord& record = it->second;
  if (record.resize_seq_)
    return MetaDomainRejectError("slot moves require typed commands");
  if (command.expected_revision_ == std::numeric_limits<std::uint64_t>::max()) {
    return MetaDomainRejectError("expected_revision overflow");
  }
  // Replay: the post-effect is already present with identical content.
  if (record.lifecycle_ == MetaOperationLifecycle::kRunning &&
      record.revision_ == command.expected_revision_ + 1 &&
      record.kind_phase_blob_ == command.kind_phase_blob_ &&
      DirectiveSpecsMatch(record.current_directives_,
                          command.current_directives_)) {
    return absl::OkStatus();
  }
  if (IsTerminal(record.lifecycle_)) {
    return MetaDomainRejectError("operation is terminal");
  }
  if (record.revision_ != command.expected_revision_) {
    return MetaDomainRejectError("expected_revision mismatch");
  }
  if (command.kind_phase_blob_.size() > kMaxMetaPayloadBytes) {
    return MetaDomainRejectError("kind_phase_blob exceeds its cap");
  }
  if (committed_index == 0 ||
      command.current_directives_.size() > kMaxMetaDirectivesPerOperation) {
    return MetaDomainRejectError("invalid directive transition index/count");
  }
  std::set<MetaDirectiveId> directive_ids;
  std::set<MetaAttemptId> attempt_ids;
  std::set<std::pair<std::string, MetaAssignmentId>> mutating_targets;
  for (const MetaDirectiveSpec& directive : command.current_directives_) {
    if (!DirectiveWellFormed(directive) ||
        !directive_ids.insert(directive.directive_id_).second ||
        !attempt_ids.insert(directive.attempt_id_).second) {
      return MetaDomainRejectError("invalid or duplicate current directive");
    }
    if (IsMetaPopulationDirective(directive.kind_) &&
        !mutating_targets
             .emplace(directive.target_node_id_, directive.assignment_id_)
             .second) {
      return MetaDomainRejectError(
          "multiple storage-mutating directives for one assignment");
    }
  }
  for (const auto& [other_id, other] : live_) {
    if (other_id == command.operation_id_ || IsTerminal(other.lifecycle_)) {
      continue;
    }
    for (const MetaCurrentDirective& installed : other.current_directives_) {
      const MetaDirectiveSpec& directive = installed.spec_;
      if (IsMetaPopulationDirective(directive.kind_) &&
          mutating_targets.contains(
              {directive.target_node_id_, directive.assignment_id_})) {
        return MetaDomainRejectError(
            "storage-mutating directive conflicts with another operation");
      }
    }
  }
  record.lifecycle_ = MetaOperationLifecycle::kRunning;
  record.kind_phase_blob_ = command.kind_phase_blob_;
  std::vector<MetaCurrentDirective> next_directives;
  next_directives.reserve(command.current_directives_.size());
  for (const MetaDirectiveSpec& desired : command.current_directives_) {
    const auto old = std::find_if(
        record.current_directives_.begin(), record.current_directives_.end(),
        [&desired](const MetaCurrentDirective& installed) {
          return installed.spec_.directive_id_ == desired.directive_id_;
        });
    const std::uint64_t revision =
        old != record.current_directives_.end() && old->spec_ == desired
            ? old->directive_revision_
            : committed_index;
    next_directives.push_back(MetaCurrentDirective{desired, revision});
  }
  record.current_directives_ = std::move(next_directives);
  record.revision_ = command.expected_revision_ + 1;
  return absl::OkStatus();
}

absl::Status MetaOperationStore::CompleteOperation(
    const lavik::meta::CompleteOperation& command) {
  const auto it = live_.find(command.operation_id_);
  if (it == live_.end()) {
    if (archived_.contains(command.operation_id_)) {
      return MetaDomainRejectError("operation is archived (already terminal)");
    }
    return MetaDomainRejectError("unknown operation id");
  }
  MetaOperationRecord& record = it->second;
  if (record.resize_seq_)
    return MetaDomainRejectError("slot moves require typed commands");
  if (command.expected_revision_ == std::numeric_limits<std::uint64_t>::max()) {
    return MetaDomainRejectError("expected_revision overflow");
  }
  if (record.lifecycle_ == MetaOperationLifecycle::kCompleted &&
      record.revision_ == command.expected_revision_ + 1 &&
      record.terminal_result_ == command.result_ &&
      record.data_loss_possible_ == command.data_loss_possible_) {
    return absl::OkStatus();  // replay no-op
  }
  if (IsTerminal(record.lifecycle_)) {
    return MetaDomainRejectError("operation is terminal");
  }
  if (record.revision_ != command.expected_revision_) {
    return MetaDomainRejectError("expected_revision mismatch");
  }
  if (command.result_.size() > kMaxMetaPayloadBytes) {
    return MetaDomainRejectError("terminal result exceeds its cap");
  }
  record.lifecycle_ = MetaOperationLifecycle::kCompleted;
  record.current_directives_.clear();
  record.terminal_result_ = command.result_;
  record.data_loss_possible_ = command.data_loss_possible_;
  record.revision_ = command.expected_revision_ + 1;
  --active_count_;
  return absl::OkStatus();
}

absl::Status MetaOperationStore::AbortOperation(
    const lavik::meta::AbortOperation& command) {
  const auto it = live_.find(command.operation_id_);
  if (it == live_.end()) {
    if (archived_.contains(command.operation_id_)) {
      return MetaDomainRejectError("operation is archived (already terminal)");
    }
    return MetaDomainRejectError("unknown operation id");
  }
  MetaOperationRecord& record = it->second;
  if (record.resize_seq_)
    return MetaDomainRejectError("slot moves require typed commands");
  if (command.expected_revision_ == std::numeric_limits<std::uint64_t>::max()) {
    return MetaDomainRejectError("expected_revision overflow");
  }
  if (record.lifecycle_ == MetaOperationLifecycle::kAborted &&
      record.revision_ == command.expected_revision_ + 1 &&
      record.terminal_result_ == command.reason_) {
    return absl::OkStatus();  // replay no-op
  }
  if (IsTerminal(record.lifecycle_)) {
    return MetaDomainRejectError("operation is terminal");
  }
  if (record.revision_ != command.expected_revision_) {
    return MetaDomainRejectError("expected_revision mismatch");
  }
  if (command.reason_.size() > kMaxMetaAbortReasonBytes) {
    return MetaDomainRejectError("abort reason exceeds its cap");
  }
  record.lifecycle_ = MetaOperationLifecycle::kAborted;
  record.current_directives_.clear();
  record.terminal_result_ = command.reason_;
  record.data_loss_possible_ = false;
  record.revision_ = command.expected_revision_ + 1;
  --active_count_;
  return absl::OkStatus();
}

absl::Status MetaOperationStore::CommitDirectiveResult(
    const lavik::meta::CommitDirectiveResult& command,
    std::uint64_t committed_index) {
  const MetaTerminalReceiptKey key{command.operation_id_, command.directive_id_,
                                   command.attempt_id_,
                                   command.directive_revision_};
  if (const auto existing = FindTerminalReceipt(key); existing.has_value()) {
    if (ReceiptMatches(*existing, command)) {
      return absl::OkStatus();
    }
    return MetaDomainRejectError(
        "directive result conflicts with committed terminal receipt");
  }

  if (committed_index == 0 || IsZero(command.operation_id_) ||
      IsZero(command.directive_id_) || IsZero(command.attempt_id_) ||
      command.directive_revision_ == 0 ||
      command.recipient_node_id_.size() != kMetaNodeIdBytes ||
      IsZero(command.recipient_boot_id_) || IsZero(command.assignment_id_) ||
      !ValidResultStatus(command.status_) ||
      command.result_.size() > kMaxMetaPayloadBytes) {
    return MetaDomainRejectError("invalid directive result");
  }

  const auto operation = live_.find(command.operation_id_);
  if (operation == live_.end() || IsTerminal(operation->second.lifecycle_)) {
    // This is deliberately one semantic for an unknown, terminal-without-a-
    // receipt, archived-without-a-receipt, or explicitly pruned attempt. The
    // control adapter maps it to ResultNoLongerTracked and the data node may
    // discard its local replay record.
    return MetaDomainRejectError("directive result is no longer tracked");
  }
  MetaOperationRecord& record = operation->second;
  const auto directive = std::find_if(
      record.current_directives_.begin(), record.current_directives_.end(),
      [&command](const MetaCurrentDirective& current) {
        return current.spec_.directive_id_ == command.directive_id_ &&
               current.spec_.attempt_id_ == command.attempt_id_ &&
               current.directive_revision_ == command.directive_revision_;
      });
  if (directive == record.current_directives_.end()) {
    return MetaDomainRejectError("directive result is no longer tracked");
  }
  const MetaBootIncarnation* expected_boot = RecipientBoot(directive->spec_);
  if (expected_boot == nullptr ||
      directive->spec_.recipient_node_id_ != command.recipient_node_id_ ||
      *expected_boot != command.recipient_boot_id_ ||
      directive->spec_.assignment_id_ != command.assignment_id_) {
    return MetaDomainRejectError("directive result recipient anchor mismatch");
  }
  if (record.terminal_receipts_.size() >=
      max_terminal_receipts_per_operation_) {
    return MetaDomainRejectError("terminal receipt cap reached");
  }
  if (record.revision_ == std::numeric_limits<std::uint64_t>::max()) {
    return MetaDomainRejectError("operation revision exhausted");
  }

  MetaTerminalReceipt receipt;
  receipt.key_ = key;
  receipt.recipient_node_id_ = command.recipient_node_id_;
  receipt.recipient_boot_id_ = command.recipient_boot_id_;
  receipt.assignment_id_ = command.assignment_id_;
  receipt.status_ = command.status_;
  receipt.result_ = command.result_;
  receipt.committed_index_ = committed_index;
  record.terminal_receipts_.push_back(std::move(receipt));
  // The receipt is authoritative workflow input. Advancing the phase CAS
  // prevents a reconciler that read the operation before this result commit
  // from overwriting it with a stale transition or terminal decision. The
  // exact replay returned above preserves both the first index and revision.
  ++record.revision_;
  return absl::OkStatus();
}

void MetaOperationStore::InvalidateCurrentDirectives(
    const std::vector<MetaTerminalReceiptKey>& directive_keys) {
  std::map<MetaOperationId, std::vector<const MetaTerminalReceiptKey*>>
      keys_by_operation;
  for (const MetaTerminalReceiptKey& key : directive_keys) {
    keys_by_operation[key.operation_id_].push_back(&key);
  }

  for (const auto& [operation_id, keys] : keys_by_operation) {
    const auto operation = live_.find(operation_id);
    if (operation == live_.end() || IsTerminal(operation->second.lifecycle_)) {
      continue;
    }
    MetaOperationRecord& record = operation->second;
    const std::size_t prior_size = record.current_directives_.size();
    std::erase_if(record.current_directives_, [&keys](const auto& current) {
      return std::any_of(keys.begin(), keys.end(), [&current](const auto* key) {
        return current.spec_.directive_id_ == key->directive_id_ &&
               current.spec_.attempt_id_ == key->attempt_id_ &&
               current.directive_revision_ == key->directive_revision_;
      });
    });
    if (record.current_directives_.size() == prior_size) continue;

    // Never wrap the CAS token. A record at the terminal uint64 value cannot
    // accept another phase transition anyway, but its stale directive must
    // still be removed to fail closed.
    if (record.revision_ != std::numeric_limits<std::uint64_t>::max()) {
      ++record.revision_;
    }
  }
}

absl::Status MetaOperationStore::ArchiveOperations(
    const lavik::meta::ArchiveOperations& command) {
  // Set semantics: duplicates inside the command collapse.
  std::vector<std::uint64_t> seqs = command.operation_seqs_;
  std::sort(seqs.begin(), seqs.end());
  seqs.erase(std::unique(seqs.begin(), seqs.end()), seqs.end());

  // Validate the whole set before mutating anything (atomic command).
  std::vector<MetaOperationId> to_archive;
  for (const std::uint64_t seq : seqs) {
    if (archived_by_seq_.contains(seq)) {
      continue;  // replay/already archived: idempotent no-op
    }
    const auto live_it = live_by_seq_.find(seq);
    if (live_it == live_by_seq_.end()) {
      return MetaDomainRejectError(
          "archive references an unknown operation_seq");
    }
    const MetaOperationRecord& record = live_.at(live_it->second);
    if (!IsTerminal(record.lifecycle_)) {
      return MetaDomainRejectError(
          "non-terminal operations are not archivable");
    }
    to_archive.push_back(live_it->second);
  }
  if (archived_.size() + to_archive.size() > max_archived_) {
    // The operator must export (ctl) before more summaries fit.
    return MetaDomainRejectError("archive summary cap reached");
  }
  for (const MetaOperationId& id : to_archive) {
    const auto node = live_.extract(id);
    const MetaOperationRecord& record = node.mapped();
    MetaOperationArchiveSummary summary;
    summary.operation_id_ = record.operation_id_;
    summary.operation_seq_ = record.operation_seq_;
    summary.intent_hash_ = record.intent_hash_;
    // Move records enter the journal only after strict admission or restore.
    summary.resize_seq_ = record.resize_seq_;
    summary.claim_ = record.claim_;
    summary.actor_ = record.actor_;
    summary.terminal_lifecycle_ = record.lifecycle_;
    summary.terminal_result_ = record.terminal_result_;
    summary.data_loss_possible_ = record.data_loss_possible_;
    summary.terminal_receipts_ = record.terminal_receipts_;
    live_by_seq_.erase(record.operation_seq_);
    archived_by_seq_.emplace(record.operation_seq_, id);
    archived_.emplace(id, std::move(summary));
  }
  return absl::OkStatus();
}

absl::Status MetaOperationStore::PruneArchive(
    const PruneOperationArchive& command) {
  std::vector<std::uint64_t> seqs = command.operation_seqs_;
  std::sort(seqs.begin(), seqs.end());
  seqs.erase(std::unique(seqs.begin(), seqs.end()), seqs.end());
  if (seqs.size() > kMaxMetaArchivedOperationSummaries) {
    return MetaDomainRejectError("too many archive seqs to prune");
  }
  // Missing seqs are deliberate idempotent no-ops: after a snapshot/replay
  // the exported tombstone may already have been removed.
  for (const std::uint64_t seq : seqs) {
    const auto by_seq = archived_by_seq_.find(seq);
    if (by_seq == archived_by_seq_.end()) continue;
    archived_.erase(by_seq->second);
    archived_by_seq_.erase(by_seq);
  }
  return absl::OkStatus();
}

absl::Status MetaOperationStore::PruneTerminalReceipts(
    const lavik::meta::PruneTerminalReceipts& command) {
  if (command.receipts_.size() > kMaxMetaTerminalReceiptPrunesPerCommand) {
    return MetaDomainRejectError("too many terminal receipts to prune");
  }
  for (const MetaTerminalReceiptKey& key : command.receipts_) {
    if (IsZero(key.operation_id_) || IsZero(key.directive_id_) ||
        IsZero(key.attempt_id_) || key.directive_revision_ == 0) {
      return MetaDomainRejectError("invalid terminal receipt key");
    }
    const auto live = live_.find(key.operation_id_);
    if (live != live_.end() &&
        FindReceipt(live->second.terminal_receipts_, key) != nullptr &&
        !IsTerminal(live->second.lifecycle_)) {
      return MetaDomainRejectError(
          "active operation terminal receipts cannot be pruned");
    }
  }

  const auto erase_key = [](std::vector<MetaTerminalReceipt>& receipts,
                            const MetaTerminalReceiptKey& key) {
    std::erase_if(receipts, [&key](const MetaTerminalReceipt& receipt) {
      return receipt.key_ == key;
    });
  };
  for (const MetaTerminalReceiptKey& key : command.receipts_) {
    if (auto live = live_.find(key.operation_id_); live != live_.end()) {
      erase_key(live->second.terminal_receipts_, key);
    }
    if (auto archived = archived_.find(key.operation_id_);
        archived != archived_.end()) {
      erase_key(archived->second.terminal_receipts_, key);
    }
  }
  return absl::OkStatus();
}

namespace {

// Wire codecs for the snapshot and archive-export blobs (versioned strict
// encoding; every decode failure is MetaFailureClass::kFailStop).

absl::StatusOr<bool> ReadResizeFormat(MetaReader& r) {
  auto version = r.ReadU16();
  if (!version.ok()) return version.status();
  if (*version == kMetaOperationStoreFormatVersion) return false;
  if (*version == kResizeFormatVersion) return true;
  return MetaFailStopError("unsupported operation store schema version");
}

absl::Status ReadLifecycle(MetaReader& r, MetaOperationLifecycle& out) {
  auto tag = r.ReadU8();
  if (!tag.ok()) return tag.status();
  if (*tag < static_cast<std::uint8_t>(MetaOperationLifecycle::kSubmitted) ||
      *tag > static_cast<std::uint8_t>(MetaOperationLifecycle::kAborted)) {
    return MetaFailStopError("unknown operation lifecycle tag");
  }
  out = static_cast<MetaOperationLifecycle>(*tag);
  return absl::OkStatus();
}

void WriteTerminalReceipt(MetaWriter& w, const MetaTerminalReceipt& receipt) {
  WriteFixedArray(w, receipt.key_.operation_id_);
  WriteFixedArray(w, receipt.key_.directive_id_);
  WriteFixedArray(w, receipt.key_.attempt_id_);
  w.WriteU64(receipt.key_.directive_revision_);
  w.WriteString(receipt.recipient_node_id_);
  WriteFixedArray(w, receipt.recipient_boot_id_);
  WriteFixedArray(w, receipt.assignment_id_);
  w.WriteU8(static_cast<std::uint8_t>(receipt.status_));
  w.WriteString(receipt.result_);
  w.WriteU64(receipt.committed_index_);
}

absl::StatusOr<MetaTerminalReceipt> ReadTerminalReceipt(MetaReader& r) {
  MetaTerminalReceipt receipt;
  auto operation_id = ReadFixedArray<16>(r);
  if (!operation_id.ok()) return operation_id.status();
  receipt.key_.operation_id_ = *operation_id;
  auto directive_id = ReadFixedArray<16>(r);
  if (!directive_id.ok()) return directive_id.status();
  receipt.key_.directive_id_ = *directive_id;
  auto attempt_id = ReadFixedArray<16>(r);
  if (!attempt_id.ok()) return attempt_id.status();
  receipt.key_.attempt_id_ = *attempt_id;
  auto directive_revision = r.ReadU64();
  if (!directive_revision.ok()) return directive_revision.status();
  receipt.key_.directive_revision_ = *directive_revision;
  auto recipient_node = r.ReadString(kMetaNodeIdBytes);
  if (!recipient_node.ok()) return recipient_node.status();
  receipt.recipient_node_id_ = std::string(*recipient_node);
  auto recipient_boot = ReadFixedArray<kMetaBootIncarnationBytes>(r);
  if (!recipient_boot.ok()) return recipient_boot.status();
  receipt.recipient_boot_id_ = *recipient_boot;
  auto assignment_id = ReadFixedArray<16>(r);
  if (!assignment_id.ok()) return assignment_id.status();
  receipt.assignment_id_ = *assignment_id;
  auto status = r.ReadU8();
  if (!status.ok()) return status.status();
  receipt.status_ = static_cast<MetaDirectiveResultStatus>(*status);
  if (!ValidResultStatus(receipt.status_)) {
    return MetaFailStopError("unknown terminal receipt status");
  }
  auto result = r.ReadString(kMaxMetaPayloadBytes);
  if (!result.ok()) return result.status();
  receipt.result_ = std::string(*result);
  auto committed_index = r.ReadU64();
  if (!committed_index.ok()) return committed_index.status();
  receipt.committed_index_ = *committed_index;
  return receipt;
}

// Only typed records use the claim fields. A fixed allocation makes every
// transition after dispatch independent of the remaining snapshot budget.
void WriteMoveClaim(MetaWriter& w, const SlotMoveClaimState& c) {
  WriteFixedArray(w, c.target_assignment_);
  w.WriteU64(c.storage_set_id_);
  w.WriteU64(c.claim_index_);
  w.WriteU64(c.abort_index_);
  w.WriteU64(c.abort_revision_);
  WriteSlotBarrier(w, c.barrier_);
  w.WriteU64(c.prepared_index_);
}

absl::Status ReadMoveClaim(MetaReader& r, SlotMoveClaimState& c,
                           std::uint64_t seq) {
  auto id = ReadFixedArray<16>(r);
  if (!id.ok()) return id.status();
  c.target_assignment_ = *id;
  for (auto* field : {&c.storage_set_id_, &c.claim_index_, &c.abort_index_,
                      &c.abort_revision_}) {
    auto v = r.ReadU64();
    if (!v.ok()) return v.status();
    *field = *v;
  }
  if (auto st = ReadSlotBarrier(r, c.barrier_); !st.ok()) return st;
  auto prepared = r.ReadU64();
  if (!prepared.ok()) return prepared.status();
  c.prepared_index_ = *prepared;
  if (c == SlotMoveClaimState{}) return absl::OkStatus();
  const auto& b = c.barrier_;
  if (b.source_stop_index_ == 0) {
    if (b != storage::SlotBarrier{} || c.prepared_index_)
      return MetaFailStopError("unexpected slot proof before source stop");
  } else if (!b.source_storage_ || b.source_storage_ == c.storage_set_id_ ||
             IsZero(b.session_) || b.source_stop_index_ <= c.claim_index_ ||
             (b.target_stop_index_ &&
              b.target_stop_index_ <= b.source_stop_index_) ||
             bool(b.target_stop_index_) == IsZero(b.source_receipt_) ||
             (c.prepared_index_ && (!b.target_stop_index_ ||
                                    c.prepared_index_ <= b.target_stop_index_ ||
                                    b.target_receipt_ == b.source_receipt_)) ||
             bool(c.prepared_index_) == IsZero(b.target_receipt_))
    return MetaFailStopError("invalid slot stop or seal proof");
  if (IsZero(c.target_assignment_) || !c.storage_set_id_ ||
      c.claim_index_ <= seq ||
      (c.abort_index_
           ? c.abort_index_ <=
                     std::max({c.claim_index_, b.source_stop_index_,
                               b.target_stop_index_, c.prepared_index_}) ||
                 (b.source_stop_index_
                      ? c.abort_revision_ != (c.prepared_index_      ? 6u
                                              : b.target_stop_index_ ? 5u
                                                                     : 4u)
                      : (c.abort_revision_ != 2 && c.abort_revision_ != 3))
           : c.abort_revision_ != 0))
    return MetaFailStopError("invalid slot claim journal");
  return absl::OkStatus();
}

bool ValidRunningMove(const MetaOperationRecord& op) {
  const auto& c = op.claim_;
  if (!c.claim_index_)
    return op.revision_ == 1 && op.kind_phase_blob_ == "Reserved";
  if (c.abort_index_)
    return op.revision_ == c.abort_revision_ + 1 &&
           op.kind_phase_blob_ == "Aborting";
  if (c.prepared_index_)
    return op.revision_ == 6 && op.kind_phase_blob_ == "Prepared";
  if (c.barrier_.target_stop_index_)
    return op.revision_ == 5 && op.kind_phase_blob_ == "StoppingB";
  if (c.barrier_.source_stop_index_)
    return op.revision_ == 4 && op.kind_phase_blob_ == "StoppingA";
  return (op.revision_ == 2 && op.kind_phase_blob_ == "Claiming") ||
         (op.revision_ == 3 && op.kind_phase_blob_ == "Claimed");
}

bool ValidMoveResult(const SlotMoveClaimState& c, std::string_view result,
                     std::uint64_t seq) {
  if (!c.claim_index_) return ValidMoveAbort(result, seq);
  return c.abort_index_ && result == absl::StrCat(kAbortPrefix, c.abort_index_);
}

void WriteRecord(MetaWriter& w, const MetaOperationRecord& record,
                 bool resize_format) {
  WriteFixedArray(w, record.operation_id_);
  w.WriteU64(record.operation_seq_);
  w.WriteString(record.kind_);
  w.WriteString(record.intent_);
  WriteFixedArray(w, record.intent_hash_);
  WriteFixedArray(w, record.replication_history_id_);
  w.WriteU8(static_cast<std::uint8_t>(record.lifecycle_));
  w.WriteString(record.kind_phase_blob_);
  w.WriteList(record.current_directives_,
              [](MetaWriter& writer, const MetaCurrentDirective& directive) {
                WriteMetaDirectiveSpec(writer, directive.spec_);
                writer.WriteU64(directive.directive_revision_);
              });
  w.WriteList(record.terminal_receipts_, WriteTerminalReceipt);
  w.WriteU64(record.revision_);
  w.WriteString(record.terminal_result_);
  w.WriteBool(record.data_loss_possible_);
  WriteActorContext(w, record.actor_);
  if (resize_format) {
    w.WriteU64(record.resize_seq_);
    if (record.resize_seq_) WriteMoveClaim(w, record.claim_);
  }
}

absl::StatusOr<MetaOperationRecord> ReadRecord(MetaReader& r,
                                               bool resize_format) {
  MetaOperationRecord record;
  auto id = ReadFixedArray<16>(r);
  if (!id.ok()) return id.status();
  record.operation_id_ = *id;
  auto seq = r.ReadU64();
  if (!seq.ok()) return seq.status();
  record.operation_seq_ = *seq;
  auto kind = r.ReadString(kMaxMetaOperationKindBytes);
  if (!kind.ok()) return kind.status();
  record.kind_ = std::string(*kind);
  auto intent = r.ReadString(kMaxMetaPayloadBytes);
  if (!intent.ok()) return intent.status();
  record.intent_ = std::string(*intent);
  auto intent_hash = ReadFixedArray<32>(r);
  if (!intent_hash.ok()) return intent_hash.status();
  record.intent_hash_ = *intent_hash;
  auto replication_history = ReadFixedArray<kMetaReplicationHistoryIdBytes>(r);
  if (!replication_history.ok()) return replication_history.status();
  record.replication_history_id_ = *replication_history;
  if (absl::Status status = ReadLifecycle(r, record.lifecycle_); !status.ok()) {
    return status;
  }
  auto blob = r.ReadString(kMaxMetaPayloadBytes);
  if (!blob.ok()) return blob.status();
  record.kind_phase_blob_ = std::string(*blob);
  auto directives = r.ReadList<MetaCurrentDirective>(
      kMaxMetaDirectivesPerOperation,
      [](MetaReader& reader) -> absl::StatusOr<MetaCurrentDirective> {
        auto spec = ReadMetaDirectiveSpec(reader);
        if (!spec.ok()) return spec.status();
        auto revision = reader.ReadU64();
        if (!revision.ok()) return revision.status();
        return MetaCurrentDirective{std::move(*spec), *revision};
      });
  if (!directives.ok()) return directives.status();
  record.current_directives_ = std::move(*directives);
  auto receipts = r.ReadList<MetaTerminalReceipt>(
      kMaxMetaTerminalReceiptsPerOperation,
      [](MetaReader& reader) { return ReadTerminalReceipt(reader); });
  if (!receipts.ok()) return receipts.status();
  record.terminal_receipts_ = std::move(*receipts);
  auto revision = r.ReadU64();
  if (!revision.ok()) return revision.status();
  record.revision_ = *revision;
  auto result = r.ReadString(kMaxMetaPayloadBytes);
  if (!result.ok()) return result.status();
  record.terminal_result_ = std::string(*result);
  auto data_loss_possible = r.ReadBool("bool tag must be 0 or 1");
  if (!data_loss_possible.ok()) return data_loss_possible.status();
  record.data_loss_possible_ = *data_loss_possible;
  auto actor = ReadActorContext(r);
  if (!actor.ok()) return actor.status();
  record.actor_ = std::move(*actor);
  if (resize_format) {
    auto seq = r.ReadU64();
    if (!seq.ok()) return seq.status();
    record.resize_seq_ = *seq;
    if (*seq) {
      auto st = ReadMoveClaim(r, record.claim_, record.operation_seq_);
      if (!st.ok()) return st;
    }
  }
  return record;
}

void WriteSummary(MetaWriter& w, const MetaOperationArchiveSummary& summary,
                  bool resize_format) {
  WriteFixedArray(w, summary.operation_id_);
  w.WriteU64(summary.operation_seq_);
  WriteFixedArray(w, summary.intent_hash_);
  WriteActorContext(w, summary.actor_);
  w.WriteU8(static_cast<std::uint8_t>(summary.terminal_lifecycle_));
  w.WriteString(summary.terminal_result_);
  w.WriteBool(summary.data_loss_possible_);
  w.WriteList(summary.terminal_receipts_, WriteTerminalReceipt);
  if (resize_format) {
    w.WriteU64(summary.resize_seq_);
    if (summary.resize_seq_) WriteMoveClaim(w, summary.claim_);
  }
}

absl::StatusOr<MetaOperationArchiveSummary> ReadSummary(MetaReader& r,
                                                        bool resize_format) {
  MetaOperationArchiveSummary summary;
  auto id = ReadFixedArray<16>(r);
  if (!id.ok()) return id.status();
  summary.operation_id_ = *id;
  auto seq = r.ReadU64();
  if (!seq.ok()) return seq.status();
  summary.operation_seq_ = *seq;
  auto intent_hash = ReadFixedArray<32>(r);
  if (!intent_hash.ok()) return intent_hash.status();
  summary.intent_hash_ = *intent_hash;
  auto actor = ReadActorContext(r);
  if (!actor.ok()) return actor.status();
  summary.actor_ = std::move(*actor);
  if (absl::Status status = ReadLifecycle(r, summary.terminal_lifecycle_);
      !status.ok()) {
    return status;
  }
  // Tombstones are terminal by construction.
  if (!IsTerminal(summary.terminal_lifecycle_)) {
    return MetaFailStopError("archive summary is not terminal");
  }
  auto result = r.ReadString(kMaxMetaPayloadBytes);
  if (!result.ok()) return result.status();
  summary.terminal_result_ = std::string(*result);
  auto data_loss_possible = r.ReadBool("bool tag must be 0 or 1");
  if (!data_loss_possible.ok()) return data_loss_possible.status();
  summary.data_loss_possible_ = *data_loss_possible;
  auto receipts = r.ReadList<MetaTerminalReceipt>(
      kMaxMetaTerminalReceiptsPerOperation,
      [](MetaReader& reader) { return ReadTerminalReceipt(reader); });
  if (!receipts.ok()) return receipts.status();
  summary.terminal_receipts_ = std::move(*receipts);
  if (resize_format) {
    auto seq = r.ReadU64();
    if (!seq.ok()) return seq.status();
    summary.resize_seq_ = *seq;
    if (*seq) {
      auto st = ReadMoveClaim(r, summary.claim_, summary.operation_seq_);
      if (!st.ok()) return st;
    }
    if (*seq &&
        (summary.operation_id_ == MetaOperationId{} ||
         summary.terminal_lifecycle_ != MetaOperationLifecycle::kAborted ||
         !ValidMoveResult(summary.claim_, summary.terminal_result_,
                          summary.operation_seq_) ||
         summary.data_loss_possible_ || !summary.terminal_receipts_.empty()))
      return MetaFailStopError("invalid archived slot move");
  }
  std::set<std::tuple<MetaDirectiveId, MetaAttemptId, std::uint64_t>>
      receipt_keys;
  for (const MetaTerminalReceipt& receipt : summary.terminal_receipts_) {
    if (!TerminalReceiptWellFormed(receipt) ||
        receipt.key_.operation_id_ != summary.operation_id_ ||
        !receipt_keys
             .emplace(receipt.key_.directive_id_, receipt.key_.attempt_id_,
                      receipt.key_.directive_revision_)
             .second) {
      return MetaFailStopError("invalid archived terminal receipt");
    }
  }
  return summary;
}

template <typename Summaries>
absl::StatusOr<std::string> EncodeArchive(const Summaries& summaries) {
  MetaWriter writer;
  const bool resize_format = std::ranges::any_of(
      summaries, [](const auto& summary) { return summary.resize_seq_ != 0; });
  writer.WriteU16(resize_format ? kResizeFormatVersion : kMetaFormatVersion);
  writer.WriteCount(static_cast<std::uint32_t>(summaries.size()));
  for (const auto& summary : summaries)
    WriteSummary(writer, summary, resize_format);
  return writer.TakeBuffer();
}

}  // namespace

MetaOperationArchiveExport MetaOperationStore::CaptureArchiveExport() const {
  MetaOperationArchiveExport result;
  result.summaries_.reserve(archived_.size());
  for (const auto& [id, summary] : archived_)
    result.summaries_.push_back(summary);
  return result;
}

absl::StatusOr<std::string> MetaOperationArchiveExport::Encode() const {
  return EncodeArchive(summaries_);
}

absl::StatusOr<std::string> MetaOperationStore::ExportArchive() const {
  return EncodeArchive(std::views::values(archived_));
}

void MetaOperationStore::WriteSnapshot(MetaWriter& w) const {
  w.WriteU16(resize_high_water_ ? kResizeFormatVersion
                                : kMetaOperationStoreFormatVersion);
  if (resize_high_water_) {
    w.WriteU64(resize_high_water_);
    // A missing or damaged type marker must never silently unlock the
    // Groups on restore. Only the id is redundant, not the plan or phase.
    w.WriteOptional(active_move_,
                    [](MetaWriter& out, const SlotMoveReservation& move) {
                      WriteFixedArray(out, move.operation_id_);
                    });
    w.WriteCount(static_cast<std::uint32_t>(released_moves_.size()));
    for (const auto& [group, seq] : released_moves_) {
      w.WriteString(group);
      w.WriteU64(seq);
    }
  }
  w.WriteCount(static_cast<std::uint32_t>(live_.size()));
  for (const auto& [id, record] : live_) {
    WriteRecord(w, record, resize_high_water_ != 0);
  }
  w.WriteCount(static_cast<std::uint32_t>(archived_.size()));
  for (const auto& [id, summary] : archived_) {
    WriteSummary(w, summary, resize_high_water_ != 0);
  }
}

absl::StatusOr<std::string> MetaOperationStore::Serialize() const {
  MetaWriter writer;
  WriteSnapshot(writer);
  return writer.TakeBuffer();
}

std::uint64_t MetaOperationStore::SerializedSize() const {
  MetaWriter counter(false);
  WriteSnapshot(counter);
  return counter.size();
}

absl::StatusOr<MetaOperationStore> MetaOperationStore::Deserialize(
    std::string_view bytes, std::uint32_t max_active,
    std::uint32_t max_archived,
    std::uint32_t max_terminal_receipts_per_operation) {
  MetaReader r(bytes);
  auto resize_format = ReadResizeFormat(r);
  if (!resize_format.ok()) return resize_format.status();
  MetaOperationStore store(max_active, max_archived,
                           max_terminal_receipts_per_operation);
  std::optional<MetaOperationId> reserved_id;
  if (*resize_format) {
    auto high_water = r.ReadU64();
    if (!high_water.ok()) return high_water.status();
    if (!*high_water) return MetaFailStopError("zero resize high-water mark");
    store.resize_high_water_ = *high_water;
    auto id = r.ReadOptional<MetaOperationId>(
        [](MetaReader& reader) { return ReadFixedArray<16>(reader); });
    if (!id.ok()) return id.status();
    reserved_id = *id;
    const auto last_release = *high_water - reserved_id.has_value();
    auto count = r.ReadCount(kMaxMetaGroups);
    if (!count.ok()) return count.status();
    // Only the latest released pair must still be present together. Later
    // moves can supersede either participant of an older pair independently.
    std::map<std::uint64_t, unsigned> participants;
    for (std::uint32_t i = 0; i < *count; ++i) {
      auto group = r.ReadString(kMaxMetaGroupIdBytes);
      if (!group.ok()) return group.status();
      auto seq = r.ReadU64();
      if (!seq.ok()) return seq.status();
      if (group->empty() || !*seq || *seq > last_release ||
          ++participants[*seq] > 2 ||
          !store.released_moves_.emplace(*group, *seq).second)
        return MetaFailStopError("invalid Group slot release sequence");
    }
    if (last_release && participants[last_release] != 2)
      return MetaFailStopError("missing latest slot release pair");
  }
  // The live set (terminal records included) never exceeds the joint bound
  // enforced at submit; the decode cap doubles as the allocation guard.
  const std::uint64_t max_live =
      static_cast<std::uint64_t>(max_active) + max_archived;
  auto live_records = r.ReadList<MetaOperationRecord>(
      static_cast<std::uint32_t>(max_live),
      [&](MetaReader& rr) { return ReadRecord(rr, *resize_format); });
  if (!live_records.ok()) return live_records.status();
  auto summaries = r.ReadList<MetaOperationArchiveSummary>(
      max_archived,
      [&](MetaReader& rr) { return ReadSummary(rr, *resize_format); });
  if (!summaries.ok()) return summaries.status();
  if (absl::Status status = r.Finish(); !status.ok()) return status;

  std::set<std::uint64_t> resize_sequences;
  std::set<std::pair<std::string, MetaAssignmentId>> mutating_targets;
  for (auto& record : *live_records) {
    // Identity invariants are part of the durable format: ids and seqs are
    // unique across the whole journal; a violation is corruption.
    if (store.live_by_seq_.contains(record.operation_seq_) ||
        store.archived_by_seq_.contains(record.operation_seq_)) {
      return MetaFailStopError("duplicate operation_seq in snapshot");
    }
    std::set<MetaDirectiveId> directive_ids;
    std::set<MetaAttemptId> attempt_ids;
    for (const MetaCurrentDirective& installed : record.current_directives_) {
      const MetaDirectiveSpec& directive = installed.spec_;
      if (installed.directive_revision_ == 0 ||
          !DirectiveWellFormed(directive) ||
          !directive_ids.insert(directive.directive_id_).second ||
          !attempt_ids.insert(directive.attempt_id_).second ||
          (IsMetaPopulationDirective(directive.kind_) &&
           !mutating_targets
                .emplace(directive.target_node_id_, directive.assignment_id_)
                .second)) {
        return MetaFailStopError("invalid current directive in snapshot");
      }
    }
    if (record.terminal_receipts_.size() >
        max_terminal_receipts_per_operation) {
      return MetaFailStopError("terminal receipt cap exceeded in snapshot");
    }
    std::set<std::tuple<MetaDirectiveId, MetaAttemptId, std::uint64_t>>
        receipt_keys;
    for (const MetaTerminalReceipt& receipt : record.terminal_receipts_) {
      if (!TerminalReceiptWellFormed(receipt) ||
          receipt.key_.operation_id_ != record.operation_id_ ||
          !receipt_keys
               .emplace(receipt.key_.directive_id_, receipt.key_.attempt_id_,
                        receipt.key_.directive_revision_)
               .second) {
        return MetaFailStopError("invalid terminal receipt in snapshot");
      }
    }
    if (IsTerminal(record.lifecycle_) && !record.current_directives_.empty()) {
      return MetaFailStopError("terminal operation retains current directives");
    }
    if (record.resize_seq_) {
      auto task = DecodeSlotMoveTask(record.intent_);
      if (record.kind_ != kSlotMoveOperationKind || !task.ok() ||
          task->resize_seq_ != record.resize_seq_ ||
          (record.claim_.claim_index_ && record.claim_.target_assignment_ !=
                                             task->target_.owner_assignment_) ||
          !IsCanonicalSlotMoveTask(*task) ||
          record.operation_seq_ <= task->genesis_commit_index_ ||
          task->resize_seq_ > store.resize_high_water_ ||
          !resize_sequences.insert(task->resize_seq_).second ||
          record.operation_id_ == MetaOperationId{} ||
          record.operation_id_ == task->cluster_root_ ||
          record.intent_hash_ !=
              SlotMoveIntentHash(record.operation_id_, record.intent_) ||
          !IsZero(record.replication_history_id_) ||
          !record.current_directives_.empty() ||
          !record.terminal_receipts_.empty() || record.data_loss_possible_)
        return MetaFailStopError("invalid slot move intent in snapshot");
      if (record.lifecycle_ == MetaOperationLifecycle::kRunning) {
        if (reserved_id != record.operation_id_ || store.active_move_ ||
            task->resize_seq_ != store.resize_high_water_ ||
            !ValidRunningMove(record) || !record.terminal_result_.empty())
          return MetaFailStopError(
              "invalid or duplicate slot move reservation");
        store.active_move_ =
            SlotMoveReservation{record.operation_id_, std::move(*task),
                                record.claim_.abort_index_ != 0};
      } else if (record.lifecycle_ != MetaOperationLifecycle::kAborted ||
                 store.LastReleasedMoveSeq(task->source_.group_id_) <
                     task->resize_seq_ ||
                 store.LastReleasedMoveSeq(task->target_.group_id_) <
                     task->resize_seq_ ||
                 record.revision_ != record.claim_.abort_revision_ + 2 ||
                 record.kind_phase_blob_ != "Aborted" ||
                 !ValidMoveResult(record.claim_, record.terminal_result_,
                                  record.operation_seq_)) {
        return MetaFailStopError("invalid slot move terminal decision");
      }
    }
    if (!IsTerminal(record.lifecycle_)) ++store.active_count_;
    store.live_by_seq_.emplace(record.operation_seq_, record.operation_id_);
    if (!store.live_.emplace(record.operation_id_, std::move(record)).second) {
      return MetaFailStopError("duplicate operation_id in snapshot");
    }
  }
  for (auto& summary : *summaries) {
    if (summary.resize_seq_ &&
        (summary.resize_seq_ > store.resize_high_water_ ||
         !resize_sequences.insert(summary.resize_seq_).second))
      return MetaFailStopError("invalid archived resize sequence");
    if (store.live_.contains(summary.operation_id_) ||
        store.archived_by_seq_.contains(summary.operation_seq_) ||
        store.live_by_seq_.contains(summary.operation_seq_)) {
      return MetaFailStopError("archive identity collides with live records");
    }
    if (summary.terminal_receipts_.size() >
        max_terminal_receipts_per_operation) {
      return MetaFailStopError(
          "archived terminal receipt cap exceeded in snapshot");
    }
    std::set<std::tuple<MetaDirectiveId, MetaAttemptId, std::uint64_t>>
        receipt_keys;
    for (const MetaTerminalReceipt& receipt : summary.terminal_receipts_) {
      if (!TerminalReceiptWellFormed(receipt) ||
          receipt.key_.operation_id_ != summary.operation_id_ ||
          !receipt_keys
               .emplace(receipt.key_.directive_id_, receipt.key_.attempt_id_,
                        receipt.key_.directive_revision_)
               .second) {
        return MetaFailStopError(
            "invalid archived terminal receipt in snapshot");
      }
    }
    store.archived_by_seq_.emplace(summary.operation_seq_,
                                   summary.operation_id_);
    if (!store.archived_.emplace(summary.operation_id_, std::move(summary))
             .second) {
      return MetaFailStopError("duplicate archived operation_id in snapshot");
    }
  }
  if (reserved_id && !store.active_move_)
    return MetaFailStopError("missing reserved slot move in snapshot");
  if (store.active_count_ > max_active) {
    return MetaFailStopError("snapshot exceeds max_active_operations");
  }
  return store;
}

absl::StatusOr<MetaOperationArchiveExport> DecodeMetaOperationArchiveExport(
    std::string_view bytes) {
  MetaReader r(bytes);
  auto resize_format = ReadResizeFormat(r);
  if (!resize_format.ok()) return resize_format.status();
  auto summaries = r.ReadList<MetaOperationArchiveSummary>(
      kMaxMetaArchivedOperationSummaries,
      [&](MetaReader& rr) { return ReadSummary(rr, *resize_format); });
  if (!summaries.ok()) return summaries.status();
  if (absl::Status status = r.Finish(); !status.ok()) return status;
  MetaOperationArchiveExport out;
  out.summaries_ = std::move(*summaries);
  return out;
}

}  // namespace lavik::meta
