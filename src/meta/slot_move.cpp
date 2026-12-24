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

#include "lavik/meta/slot_move.h"

#include <algorithm>
#include <bitset>
#include <utility>

#include "lavik/meta/failover.h"
#include "lavik/meta/hash.h"
#include "lavik/meta/state_apply.h"

namespace lavik::meta {
namespace {

constexpr std::uint16_t kTaskVersion = 1;

void WriteGroup(MetaWriter& w, const SlotMoveGroup& g) {
  w.WriteString(g.group_id_);
  w.WriteU32(g.copies_);
  w.WriteU64(g.membership_revision_);
  WriteFixedArray(w, g.owner_assignment_);
  w.WriteString(g.before_.owner_);
  w.WriteU64(g.before_.group_term_);
  w.WriteU64(g.before_.population_manifest_revision_);
  WriteFixedArray(w, g.before_.population_manifest_digest_);
  w.WriteU64(g.before_.partition_replication_epoch_);
  WriteFixedArray(w, g.next_manifest_digest_);
}

absl::StatusOr<SlotMoveGroup> ReadGroup(MetaReader& r) {
  auto id = r.ReadString(kMaxMetaGroupIdBytes);
  if (!id.ok()) return id.status();
  auto copies = r.ReadU32();
  if (!copies.ok()) return copies.status();
  auto revision = r.ReadU64();
  if (!revision.ok()) return revision.status();
  auto assignment = ReadFixedArray<16>(r);
  if (!assignment.ok()) return assignment.status();
  auto owner = r.ReadString(kMetaNodeIdBytes);
  if (!owner.ok()) return owner.status();
  auto term = r.ReadU64();
  if (!term.ok()) return term.status();
  auto manifest_revision = r.ReadU64();
  if (!manifest_revision.ok()) return manifest_revision.status();
  auto digest = ReadFixedArray<32>(r);
  if (!digest.ok()) return digest.status();
  auto epoch = r.ReadU64();
  if (!epoch.ok()) return epoch.status();
  auto next = ReadFixedArray<32>(r);
  if (!next.ok()) return next.status();
  return SlotMoveGroup{
      std::string(*id),
      *copies,
      *revision,
      *assignment,
      {std::string(*owner), *term, *manifest_revision, *digest, *epoch},
      *next};
}

void WritePlan(MetaWriter& w, const SlotMoveTask& task) {
  w.WriteU16(kTaskVersion);
  WriteFixedArray(w, task.cluster_root_);
  w.WriteU64(task.genesis_commit_index_);
  w.WriteU64(task.resize_seq_);
  w.WriteU64(task.topology_epoch_);
  w.WriteU64(task.lease_policy_version_);
  w.WriteU64(task.batch_id_);
  w.WriteU64(task.attempt_);
  WriteGroup(w, task.source_);
  WriteGroup(w, task.target_);
  w.WriteList(task.ranges_, [](MetaWriter& writer, const SlotMoveRange& range) {
    writer.WriteU32(range.first_slot_);
    writer.WriteU32(range.last_slot_);
  });
  w.WriteU64(task.limits_.max_batch_bytes_);
  w.WriteU64(task.limits_.staging_bytes_);
  w.WriteU64(task.limits_.log_bytes_);
  w.WriteU64(task.limits_.bytes_per_second_);
  w.WriteU64(task.limits_.max_clock_skew_ms_);
  w.WriteU64(task.limits_.max_write_pause_ms_);
  w.WriteU32(task.limits_.max_retries_);
}

bool ValidLimits(const SlotMoveLimits& limits) {
  return limits.max_batch_bytes_ && limits.staging_bytes_ &&
         limits.log_bytes_ && limits.bytes_per_second_ &&
         limits.max_clock_skew_ms_ && limits.max_write_pause_ms_;
}

MetaHash256 PlanDigest(const SlotMoveTask& task) {
  MetaWriter w;
  w.WriteString("lavik.slot-move.plan");
  WritePlan(w, task);
  return MetaSha256(w.buffer());
}

absl::StatusOr<std::vector<SlotMoveRange>> Normalize(
    const std::vector<SlotMoveRange>& ranges) {
  if (ranges.empty() || ranges.size() > kMaxMetaSlotRangeCount)
    return MetaDomainRejectError("invalid slot move range count");
  auto sorted = ranges;
  std::ranges::sort(sorted, {}, &SlotMoveRange::first_slot_);
  std::vector<SlotMoveRange> result;
  for (const auto& range : sorted) {
    if (range.first_slot_ > range.last_slot_ ||
        range.last_slot_ >= kMetaSlotCount)
      return MetaDomainRejectError("slot move range out of bounds");
    if (!result.empty()) {
      if (range.first_slot_ <= result.back().last_slot_)
        return MetaDomainRejectError("overlapping slot move ranges");
      if (range.first_slot_ == result.back().last_slot_ + 1) {
        result.back().last_slot_ = range.last_slot_;
        continue;
      }
    }
    result.push_back(range);
  }
  return result;
}

using SlotSet = std::bitset<kMetaSlotCount>;

absl::StatusOr<SlotMoveGroup> CheckGroup(const SlotMoveGroupView& view,
                                         const std::string& id,
                                         std::uint32_t copies,
                                         const SlotSet& owned,
                                         const SlotMoveGroup* restoring) {
  if (!view.group_ || !view.authority_ || !view.manifest_ ||
      view.group_->group_id_ != id || view.group_->failover_transition_ ||
      owned.none())
    return MetaDomainRejectError(
        "slot move requires two established idle groups");
  const auto& group = *view.group_;
  const auto& authority = *view.authority_;
  auto before = group.record_;
  if (authority.group_term_ != before.group_term_ || group.revision_ == 0 ||
      copies == 0 || copies > group.members_.size())
    return MetaDomainRejectError("invalid group term, revision or copy count");
  if (authority.grant_) {
    if (authority.grant_->owner_ != before.owner_)
      return MetaDomainRejectError("slot move grant owner mismatch");
  } else {
    // FenceGroup can revoke authority at any time. Recovery verifies the
    // original approval without restoring the grant or changing the live term.
    if (!restoring || before.group_term_ <= restoring->before_.group_term_)
      return MetaDomainRejectError("slot move requires active grants");
    before.group_term_ = restoring->before_.group_term_;
  }
  const auto owner = std::ranges::find(group.members_, before.owner_,
                                       &MetaGroupMember::node_id_);
  if (owner == group.members_.end() ||
      owner->assignment_id_ == MetaAssignmentId{} || before.group_term_ == 0 ||
      before.group_term_ == UINT64_MAX ||
      before.population_manifest_revision_ == 0 ||
      before.population_manifest_revision_ == UINT64_MAX ||
      before.partition_replication_epoch_ == 0 ||
      before.partition_replication_epoch_ == UINT64_MAX)
    return MetaDomainRejectError("invalid or exhausted slot move group anchor");

  const auto& doc = *view.manifest_;
  if (doc.entries_.size() != owned.count() ||
      doc.manifest_digest_ != before.population_manifest_digest_ ||
      doc.manifest_digest_ !=
          MetaPopulationManifestStore::CanonicalDigest(doc.entries_))
    return MetaDomainRejectError(
        "slot ownership and population manifest disagree");
  std::uint32_t next = 0;
  for (const auto& entry : doc.entries_) {
    if (entry.partition_id_ < next || entry.partition_id_ >= kMetaSlotCount ||
        !owned.test(entry.partition_id_) || !entry.logical_epoch_)
      return MetaDomainRejectError("invalid slot move manifest entry");
    next = entry.partition_id_ + 1;
  }
  return SlotMoveGroup{id,     copies, group.revision_, owner->assignment_id_,
                       before, {}};
}

absl::StatusOr<SlotMovePlan> BuildPlan(const SlotMoveView& view,
                                       const SlotMoveRequest& request,
                                       const SlotMoveTask* restoring) {
  if (view.lifecycle_.state_ != MetaClusterLifecycle::kCreated ||
      view.lifecycle_.client_mode_ != ClientMode::kCluster ||
      view.lifecycle_.root_operation_id_ == MetaOperationId{} ||
      !view.topology_epoch_ || !view.lifecycle_.genesis_commit_index_ ||
      !view.lease_policy_version_ || request.source_group_.empty() ||
      request.target_group_.empty() ||
      request.source_group_ == request.target_group_)
    return MetaDomainRejectError(
        "slot move requires a Created Cluster and distinct groups");
  if (!ValidLimits(request.limits_))
    return MetaDomainRejectError(
        "slot move resource and time limits must be positive");
  if (view.conflicting_work_ || (view.active_move_ && !restoring))
    return MetaDomainRejectError(
        "slot move conflicts with an active operation");
  for (const auto& bytes : view.failover_intents_) {
    const auto intent = DecodeFailoverOperationIntent(bytes);
    if (!intent.ok() || intent->group_id_ == request.source_group_ ||
        intent->group_id_ == request.target_group_)
      return MetaDomainRejectError("slot move conflicts with pending failover");
  }
  if (restoring) {
    if (restoring->resize_seq_ != view.resize_high_water_ ||
        restoring->topology_epoch_ > view.topology_epoch_)
      return MetaDomainRejectError("invalid reserved slot move generation");
  } else if (view.resize_high_water_ == UINT64_MAX ||
             view.topology_epoch_ == UINT64_MAX) {
    return MetaDomainRejectError(
        "slot move sequence or topology epoch exhausted");
  }

  auto ranges = Normalize(request.ranges_);
  if (!ranges.ok()) return ranges.status();
  SlotSet source, target, moving;
  std::uint32_t next = 0;
  for (const auto& range : view.slots_) {
    if (range.first_slot_ != next || range.first_slot_ > range.last_slot_ ||
        range.last_slot_ >= kMetaSlotCount || range.group_id_.empty())
      return MetaDomainRejectError(
          "slot map has a gap, overlap or invalid range");
    next = range.last_slot_ + 1;
    if (range.group_id_ != request.source_group_ &&
        range.group_id_ != request.target_group_)
      continue;
    auto& set = range.group_id_ == request.source_group_ ? source : target;
    for (std::uint32_t slot = range.first_slot_; slot < next; ++slot)
      set.set(slot);
  }
  if (next != kMetaSlotCount)
    return MetaDomainRejectError("incomplete slot map");
  for (const auto& range : *ranges)
    for (auto slot = range.first_slot_; slot <= range.last_slot_; ++slot)
      moving.set(slot);
  if ((moving & source) != moving || source == moving)
    return MetaDomainRejectError(
        "move must be a nonempty proper subset of the source");

  auto a =
      CheckGroup(view.source_, request.source_group_, request.source_copies_,
                 source, restoring ? &restoring->source_ : nullptr);
  if (!a.ok()) return a.status();
  auto b =
      CheckGroup(view.target_, request.target_group_, request.target_copies_,
                 target, restoring ? &restoring->target_ : nullptr);
  if (!b.ok()) return b.status();

  SlotMovePlan plan;
  auto& remaining = plan.source_next_.entries_;
  auto& combined = plan.target_next_.entries_;
  remaining.reserve(source.count() - moving.count());
  combined.reserve(target.count() + moving.count());
  // Both documents are sorted. Merge in slot order, preserving every target
  // entry, including slots whose data may be changing throughout the copy.
  const auto& existing = view.target_.manifest_->entries_;
  auto it = existing.begin();
  for (auto entry : view.source_.manifest_->entries_) {
    if (!moving.test(entry.partition_id_)) {
      remaining.push_back(entry);
      continue;
    }
    if (entry.logical_epoch_ == UINT64_MAX)
      return MetaDomainRejectError("moved slot logical epoch exhausted");
    while (it != existing.end() && it->partition_id_ < entry.partition_id_)
      combined.push_back(*it++);
    ++entry.logical_epoch_;
    combined.push_back(entry);
  }
  combined.insert(combined.end(), it, existing.end());
  plan.source_next_.manifest_digest_ = a->next_manifest_digest_ =
      MetaPopulationManifestStore::CanonicalDigest(remaining);
  plan.target_next_.manifest_digest_ = b->next_manifest_digest_ =
      MetaPopulationManifestStore::CanonicalDigest(combined);

  auto& task = plan.task_;
  task.cluster_root_ = view.lifecycle_.root_operation_id_;
  task.genesis_commit_index_ = view.lifecycle_.genesis_commit_index_;
  task.resize_seq_ =
      restoring ? restoring->resize_seq_ : view.resize_high_water_ + 1;
  task.topology_epoch_ =
      restoring ? restoring->topology_epoch_ : view.topology_epoch_;
  task.lease_policy_version_ = view.lease_policy_version_;
  task.source_ = std::move(*a);
  task.target_ = std::move(*b);
  task.ranges_ = std::move(*ranges);
  task.limits_ = request.limits_;
  task.plan_digest_ = PlanDigest(task);
  return plan;
}

SlotMoveRequest RequestFor(const SlotMoveTask& task) {
  return {task.source_.group_id_, task.target_.group_id_, task.ranges_,
          task.source_.copies_,   task.target_.copies_,   task.limits_};
}

}  // namespace

SlotMoveView ExtractSlotMoveView(const MetaStores& stores,
                                 const SlotMoveRequest& request,
                                 std::uint64_t applied_index) {
  SlotMoveView view;
  view.applied_index_ = applied_index;
  view.lifecycle_ = stores.topology_.ClusterLifecycle();
  view.topology_epoch_ = stores.topology_.TopologyEpoch();
  view.resize_high_water_ = stores.operation_.ResizeHighWater();
  view.lease_policy_version_ =
      stores.policy_.LatestVersion(std::string(kAuthorityLeasePolicyId))
          .value_or(0);
  view.slots_ = stores.topology_.SlotRanges();
  if (const auto& active = stores.operation_.ActiveMove())
    view.active_move_ = active->operation_id_;
  const auto capture = [&](const std::string& id, SlotMoveGroupView& group) {
    group.group_ = stores.topology_.FindGroup(id);
    group.authority_ = stores.topology_.AuthorityFor(id);
    if (!group.group_) return;
    group.manifest_ = stores.population_manifest_.Find(
        group.group_->record_.population_manifest_digest_);
    for (const auto& member : group.group_->members_) {
      if (!stores.identity_.IsActiveNode(member.node_id_))
        view.conflicting_work_ = true;
    }
  };
  capture(request.source_group_, view.source_);
  capture(request.target_group_, view.target_);
  for (const auto& op : stores.operation_.LiveOperationsView()) {
    if (IsTerminal(op.lifecycle_)) continue;
    if (op.kind_ == kFailoverOperationKind)
      view.failover_intents_.push_back(op.intent_);
    for (const auto& directive : op.current_directives_) {
      const auto& id = directive.spec_.group_id_;
      if (id == request.source_group_ || id == request.target_group_)
        view.conflicting_work_ = true;
    }
  }
  return view;
}

absl::StatusOr<SlotMovePlan> BuildMovePlan(const SlotMoveView& view,
                                           const SlotMoveRequest& request) {
  return BuildPlan(view, request, nullptr);
}

absl::Status ValidateMoveApproval(const MetaStores& stores,
                                  const SlotMoveTask& task) {
  const auto request = RequestFor(task);
  auto plan = BuildMovePlan(ExtractSlotMoveView(stores, request, 0), request);
  if (!plan.ok()) return plan.status();
  if (plan->task_ != task)
    return MetaDomainRejectError("stale or noncanonical slot move approval");
  return absl::OkStatus();
}

bool SlotMoveGrantsActive(const MetaStores& stores, const SlotMoveTask& task) {
  for (const auto* side : {&task.source_, &task.target_}) {
    const auto authority = stores.topology_.AuthorityFor(side->group_id_);
    if (!authority || !authority->grant_ ||
        authority->grant_->owner_ != side->before_.owner_ ||
        authority->group_term_ != side->before_.group_term_)
      return false;
  }
  return true;
}

absl::StatusOr<SlotImportWork> ProjectSlotImport(
    const MetaStores& stores, const MetaAssignmentId& local_assignment) {
  const auto& move = stores.operation_.ActiveMove();
  if (!move) return MetaDomainRejectError("no active slot move");
  const auto& task = move->task_;
  auto op = stores.operation_.FindOperation(move->operation_id_);
  if (!op || !op->claim_.claim_index_ ||
      (op->claim_.target_assignment_ != local_assignment &&
       !(op->claim_.abort_index_ &&
         task.source_.owner_assignment_ == local_assignment)))
    return MetaDomainRejectError("no committed Claim for this assignment");

  SlotImportWork work;
  work.claim_.id_ = {.cluster_root_ = task.cluster_root_,
                     .genesis_commit_index_ = task.genesis_commit_index_,
                     .operation_id_ = move->operation_id_,
                     .resize_seq_ = task.resize_seq_,
                     .batch_id_ = task.batch_id_,
                     .attempt_ = task.attempt_,
                     .source_group_ = task.source_.group_id_,
                     .target_group_ = task.target_.group_id_,
                     .target_assignment_ = op->claim_.target_assignment_,
                     .plan_digest_ = task.plan_digest_,
                     .storage_set_id_ = op->claim_.storage_set_id_,
                     .claim_index_ = op->claim_.claim_index_};
  for (const auto& range : task.ranges_)
    for (auto slot = range.first_slot_; slot <= range.last_slot_; ++slot)
      work.claim_.slots_.push_back(static_cast<std::uint16_t>(slot));
  work.abort_index_ = op->claim_.abort_index_;
  if (work.abort_index_) {
    work.barrier_ = op->claim_.barrier_;
    return work;
  }

  if (!SlotMoveGrantsActive(stores, task))
    return MetaDomainRejectError("slot claim requires both original grants");
  const auto target = stores.population_manifest_.Find(
      task.target_.before_.population_manifest_digest_);
  if (!target) return MetaFailStopError("missing target manifest for Claim");
  auto& view = work.view_.emplace();
  view.local_assignment_ = local_assignment;
  view.staging_bytes_ = task.limits_.staging_bytes_;
  for (const auto& range : stores.topology_.SlotRanges()) {
    if (range.group_id_ != task.source_.group_id_) continue;
    for (unsigned slot = range.first_slot_; slot <= range.last_slot_; ++slot)
      view.source_owned_.set(slot);
  }
  for (const auto& entry : target->entries_)
    view.target_manifest_.set(entry.partition_id_);
  return work;
}

absl::StatusOr<storage::SlotBarrier> ProjectSlotBarrier(
    const MetaStores& stores, const MetaAssignmentId& assignment) {
  const auto& move = stores.operation_.ActiveMove();
  if (!move || !SlotMoveGrantsActive(stores, move->task_))
    return MetaDomainRejectError("slot stop requires both original grants");
  const auto op = stores.operation_.FindOperation(move->operation_id_);
  if (!op || op->claim_.abort_index_ || !op->claim_.barrier_.source_stop_index_)
    return MetaDomainRejectError("no committed slot stop");
  const auto& task = move->task_;
  const auto& b = op->claim_.barrier_;
  if (assignment != task.source_.owner_assignment_ &&
      (assignment != task.target_.owner_assignment_ || !b.target_stop_index_))
    return MetaDomainRejectError("assignment cannot stop at this phase");
  return b;
}

absl::StatusOr<storage::SlotCapturePlan> ProjectSlotCapture(
    const MetaStores& stores, const MetaAssignmentId& local_assignment) {
  const auto& move = stores.operation_.ActiveMove();
  if (!move || move->task_.source_.owner_assignment_ != local_assignment)
    return MetaDomainRejectError("no slot move for this source");
  const auto op = stores.operation_.FindOperation(move->operation_id_);
  if (!op || op->kind_phase_blob_ != "Claimed")
    return MetaDomainRejectError(
        "slot capture requires a committed Claim receipt");
  const auto& task = move->task_;
  auto target = ProjectSlotImport(stores, task.target_.owner_assignment_);
  if (!target.ok()) return target.status();
  if (!target->view_)
    return MetaDomainRejectError("slot capture cannot follow Abort");
  return storage::SlotCapturePlan{
      .claim_ = std::move(target->claim_),
      .source_assignment_ = local_assignment,
      .source_owned_ = target->view_->source_owned_,
      .log_bytes_ = task.limits_.log_bytes_,
      .staging_bytes_ = task.limits_.staging_bytes_,
      .bytes_per_second_ = task.limits_.bytes_per_second_,
      .max_write_pause_ms_ = task.limits_.max_write_pause_ms_,
      .max_batch_bytes_ = task.limits_.max_batch_bytes_,
      .max_clock_skew_ms_ = task.limits_.max_clock_skew_ms_};
}

absl::Status ValidateRestoredMove(const MetaStores& stores) {
  if (stores.operation_.ResizeHighWater() &&
      (stores.topology_.ClusterLifecycle().state_ !=
           MetaClusterLifecycle::kCreated ||
       stores.topology_.ClusterLifecycle().client_mode_ !=
           ClientMode::kCluster))
    return MetaFailStopError("resize history outside a Created Cluster");
  for (const auto& [id, seq] : stores.operation_.ReleasedMoves()) {
    if (!stores.topology_.GroupExists(id))
      return MetaFailStopError("slot release references a missing Group");
  }
  const auto& active = stores.operation_.ActiveMove();
  if (!active) return absl::OkStatus();
  const auto& task = active->task_;
  const auto request = RequestFor(task);
  const auto view = ExtractSlotMoveView(stores, request, 0);
  if (active->source_released_) {
    // Abort permanently rules out installing this plan. The source can
    // already have a different Owner or a failover in progress. Only the
    // target is still pinned to the claim until its retirement receipt.
    SlotSet target;
    for (const auto& range : view.slots_) {
      if (range.group_id_ != request.target_group_) continue;
      for (unsigned slot = range.first_slot_; slot <= range.last_slot_; ++slot)
        target.set(slot);
    }
    auto b = CheckGroup(view.target_, request.target_group_,
                        request.target_copies_, target, &task.target_);
    if (b.ok()) b->next_manifest_digest_ = task.target_.next_manifest_digest_;
    if (!b.ok() || *b != task.target_ ||
        task.cluster_root_ != view.lifecycle_.root_operation_id_ ||
        task.genesis_commit_index_ != view.lifecycle_.genesis_commit_index_ ||
        task.topology_epoch_ > view.topology_epoch_ ||
        task.lease_policy_version_ != view.lease_policy_version_)
      return MetaFailStopError("aborting slot claim lost its target");
    for (const auto& range : task.ranges_)
      for (auto slot = range.first_slot_; slot <= range.last_slot_; ++slot)
        if (stores.topology_.SlotOwner(slot) != request.source_group_)
          return MetaFailStopError("aborted slot no longer belongs to source");
    return absl::OkStatus();
  }
  auto plan = BuildPlan(view, request, &task);
  if (!plan.ok() || plan->task_ != task)
    return MetaFailStopError(
        "reserved slot move disagrees with committed state");
  return absl::OkStatus();
}

absl::StatusOr<std::string> EncodeSlotMoveTask(const SlotMoveTask& task) {
  if (task.ranges_.size() > kMaxMetaSlotRangeCount ||
      task.source_.group_id_.size() > kMaxMetaGroupIdBytes ||
      task.target_.group_id_.size() > kMaxMetaGroupIdBytes ||
      task.source_.before_.owner_.size() > kMetaNodeIdBytes ||
      task.target_.before_.owner_.size() > kMetaNodeIdBytes)
    return MetaDomainRejectError("slot move task exceeds field caps");
  MetaWriter w;
  WritePlan(w, task);
  WriteFixedArray(w, task.plan_digest_);
  if (w.size() > kMaxMetaPayloadBytes)
    return MetaDomainRejectError("slot move intent exceeds payload cap");
  return w.TakeBuffer();
}

absl::StatusOr<SlotMoveTask> DecodeSlotMoveTask(std::string_view bytes) {
  MetaReader r(bytes);
  auto version = r.ReadU16();
  if (!version.ok()) return version.status();
  if (*version != kTaskVersion)
    return MetaFailStopError("unknown slot move task version");
  auto root = ReadFixedArray<16>(r);
  if (!root.ok()) return root.status();
  auto genesis = r.ReadU64();
  if (!genesis.ok()) return genesis.status();
  auto seq = r.ReadU64();
  if (!seq.ok()) return seq.status();
  auto epoch = r.ReadU64();
  if (!epoch.ok()) return epoch.status();
  auto policy = r.ReadU64();
  if (!policy.ok()) return policy.status();
  auto batch = r.ReadU64();
  if (!batch.ok()) return batch.status();
  auto attempt = r.ReadU64();
  if (!attempt.ok()) return attempt.status();
  auto a = ReadGroup(r);
  if (!a.ok()) return a.status();
  auto b = ReadGroup(r);
  if (!b.ok()) return b.status();
  auto ranges = r.ReadList<SlotMoveRange>(
      kMaxMetaSlotRangeCount,
      [](MetaReader& rr) -> absl::StatusOr<SlotMoveRange> {
        auto first = rr.ReadU32();
        if (!first.ok()) return first.status();
        auto last = rr.ReadU32();
        if (!last.ok()) return last.status();
        return SlotMoveRange{*first, *last};
      });
  if (!ranges.ok()) return ranges.status();
  SlotMoveLimits limits;
  for (auto* field :
       {&limits.max_batch_bytes_, &limits.staging_bytes_, &limits.log_bytes_,
        &limits.bytes_per_second_, &limits.max_clock_skew_ms_,
        &limits.max_write_pause_ms_}) {
    auto value = r.ReadU64();
    if (!value.ok()) return value.status();
    *field = *value;
  }
  auto retries = r.ReadU32();
  if (!retries.ok()) return retries.status();
  limits.max_retries_ = *retries;
  auto digest = ReadFixedArray<32>(r);
  if (!digest.ok()) return digest.status();
  if (auto st = r.Finish(); !st.ok()) return st;
  return SlotMoveTask{
      *root,  *genesis, *seq,          *epoch,        *policy,
      *batch, *attempt, std::move(*a), std::move(*b), std::move(*ranges),
      limits, *digest};
}

bool IsCanonicalSlotMoveTask(const SlotMoveTask& task) {
  const auto ranges = Normalize(task.ranges_);
  return ranges.ok() && *ranges == task.ranges_ && task.batch_id_ == 1 &&
         task.cluster_root_ != MetaOperationId{} && task.attempt_ == 1 &&
         task.resize_seq_ && task.genesis_commit_index_ &&
         task.topology_epoch_ && task.topology_epoch_ != UINT64_MAX &&
         task.lease_policy_version_ && ValidLimits(task.limits_) &&
         task.source_.group_id_ != task.target_.group_id_ &&
         PlanDigest(task) == task.plan_digest_;
}

MetaHash256 SlotMoveIntentHash(const MetaOperationId& id,
                               std::string_view encoded_task) {
  MetaWriter w;
  w.WriteString("lavik.slot-move.intent");
  WriteFixedArray(w, id);
  w.WriteString(encoded_task);
  return MetaSha256(w.buffer());
}

}  // namespace lavik::meta
