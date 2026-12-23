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

#include <cstdint>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "gtest/gtest.h"
#include "lavik/meta/failover.h"
#include "lavik/meta/hash.h"
#include "lavik/meta/slot_move.h"
#include "lavik/meta/state_apply.h"
#include "support/meta_slot_move.h"

namespace lavik::meta {
namespace {

const std::string kOwnerA(40, 'a');
const std::string kOwnerB(40, 'b');
const MetaOperationId kMoveId{42};
const SlotMoveRequest kRequest = lavik::test::SlotMoveExample();

class SlotMoveTest : public ::testing::Test {
 protected:
  MetaStores stores_;
  std::uint64_t index_ = 0;

  std::string BusinessState() const {
    return stores_.identity_.Serialize() + stores_.topology_.Serialize() +
           stores_.operation_.Serialize().value() +
           stores_.policy_.Serialize() +
           stores_.population_manifest_.Serialize();
  }

  MetaApplyResult Apply(const MetaCommand& cmd) {
    return ApplyCommitted(stores_, ++index_, cmd, "operator", "now");
  }

  void Accept(const MetaCommand& cmd) {
    const auto result = Apply(cmd);
    ASSERT_EQ(result.verdict_, MetaAuditVerdict::kAccepted) << result.detail_;
  }

  void Reject(const MetaCommand& cmd, std::string_view detail = {}) {
    const auto before = BusinessState();
    const auto result = Apply(cmd);
    EXPECT_EQ(result.verdict_, MetaAuditVerdict::kRejected)
        << "command tag " << static_cast<int>(result.command_tag_);
    EXPECT_NE(result.detail_.find(detail), std::string::npos) << result.detail_;
    EXPECT_EQ(BusinessState(), before);
  }

  std::uint64_t NextEpoch() const {
    return stores_.topology_.TopologyEpoch() + 1;
  }

  void SetUp() override {
    for (const auto& command : lavik::test::SlotMoveClusterCommands()) {
      ASSERT_NO_FATAL_FAILURE(Accept(command));
    }
  }

  SlotMoveView View() const {
    return ExtractSlotMoveView(stores_, kRequest, index_);
  }

  BeginMove Begin() const {
    auto plan = BuildMovePlan(View(), kRequest);
    EXPECT_TRUE(plan.ok()) << plan.status();
    return BeginMove{{}, {}, kMoveId, plan.value_or(SlotMovePlan{}).task_};
  }

  AbortMove Abort() const {
    return AbortMove{{}, {}, kMoveId, stores_.operation_.ResizeHighWater(),
                     1,  1};
  }

  void Restore() {
    const auto serialized = stores_.Serialize();
    ASSERT_TRUE(serialized.ok()) << serialized.status();
    auto loaded = MetaStores::Deserialize(*serialized);
    ASSERT_TRUE(loaded.ok()) << loaded.status();
    EXPECT_EQ(loaded->Serialize(), serialized);
    stores_ = std::move(*loaded);
  }
};

TEST_F(SlotMoveTest, PreviewIsCanonicalAndPreservesExistingTargetSlots) {
  auto view = View();
  const auto before = BusinessState();
  auto plan = BuildMovePlan(view, kRequest);
  ASSERT_TRUE(plan.ok()) << plan.status();
  auto split = kRequest;
  split.ranges_ = {{8064, 8191}, {8000, 8063}};
  const auto same = BuildMovePlan(view, split);
  ASSERT_TRUE(same.ok()) << same.status();
  EXPECT_EQ(same->task_, plan->task_);
  EXPECT_EQ(plan->task_.resize_seq_, 1);
  EXPECT_EQ(plan->task_.genesis_commit_index_, 1);
  EXPECT_EQ(plan->task_.ranges_, kRequest.ranges_);
  const auto& a = plan->source_next_.entries_;
  const auto& b = plan->target_next_.entries_;
  ASSERT_EQ(a.size(), 8000);
  ASSERT_EQ(b.size(), 8384);
  for (std::uint32_t slot = 0; slot < kMetaSlotCount; ++slot) {
    const auto entry = slot < 8000 ? a[slot] : b[slot - 8000];
    EXPECT_EQ(entry.partition_id_, slot);
    EXPECT_EQ(entry.logical_epoch_, slot >= 8000 && slot <= 8191 ? 2 : 1);
  }
  EXPECT_EQ(b[9000 - 8000], view.target_.manifest_->entries_[9000 - 8192]);
  EXPECT_EQ(view.source_.manifest_->entries_[8000].logical_epoch_, 1);
  EXPECT_EQ(plan->task_.source_.next_manifest_digest_,
            MetaPopulationManifestStore::CanonicalDigest(a));
  EXPECT_EQ(plan->task_.target_.next_manifest_digest_,
            MetaPopulationManifestStore::CanonicalDigest(b));
  EXPECT_EQ(BusinessState(), before);
}

TEST_F(SlotMoveTest, RejectsInvalidSelectionsAndStaleOrExhaustedAnchors) {
  const auto view = View();
  for (const auto& ranges :
       std::vector<std::vector<SlotMoveRange>>{{},
                                               {{1, 0}},
                                               {{0, 8191}},
                                               {{8191, 8192}},
                                               {{1, 2}, {2, 3}},
                                               {{3, 3}, {3, 3}},
                                               {{16384, 16384}},
                                               {{65536, 65536}},
                                               {{0, UINT32_MAX}}}) {
    auto request = kRequest;
    request.ranges_ = ranges;
    EXPECT_FALSE(BuildMovePlan(view, request).ok());
  }
  auto request = kRequest;
  request.target_group_ = "a";
  EXPECT_FALSE(BuildMovePlan(view, request).ok());
  request = kRequest;
  request.source_copies_ = 0;
  EXPECT_FALSE(BuildMovePlan(view, request).ok());
  request.source_copies_ = 1;
  request.target_copies_ = 2;
  EXPECT_FALSE(BuildMovePlan(view, request).ok());

  request = kRequest;
  request.limits_.max_write_pause_ms_ = 0;
  EXPECT_FALSE(BuildMovePlan(view, request).ok());

  const auto invalid = [&](auto mutate) {
    auto broken = view;
    mutate(broken);
    EXPECT_FALSE(BuildMovePlan(broken, kRequest).ok());
  };
  invalid([](auto& v) { v.lifecycle_.client_mode_ = ClientMode::kSingle; });
  invalid(
      [](auto& v) { v.lifecycle_.state_ = MetaClusterLifecycle::kCreating; });
  invalid([](auto& v) { ++v.slots_.back().first_slot_; });
  invalid([](auto& v) { --v.slots_.back().first_slot_; });
  invalid([](auto& v) { v.source_.authority_->grant_.reset(); });
  invalid([](auto& v) { v.target_.group_->failover_transition_.emplace(); });
  invalid([](auto& v) { v.target_.manifest_->entries_.pop_back(); });
  invalid([](auto& v) { v.resize_high_water_ = UINT64_MAX; });
  invalid([](auto& v) { v.topology_epoch_ = UINT64_MAX; });
  invalid([](auto& v) {
    v.source_.group_->record_.partition_replication_epoch_ = UINT64_MAX;
  });
  invalid([](auto& v) {
    auto& doc = *v.source_.manifest_;
    doc.entries_[8000].logical_epoch_ = UINT64_MAX;
    v.source_.group_->record_.population_manifest_digest_ =
        doc.manifest_digest_ =
            MetaPopulationManifestStore::CanonicalDigest(doc.entries_);
  });
}

TEST_F(SlotMoveTest, SparseReverseMoveAllowsDifferentCopyCountsAndBindsLimits) {
  const std::string replica(40, 'd');
  Accept(RegisterNode{{},
                      {},
                      replica,
                      "lavik://node/" + replica,
                      {"tcp://127.0.0.1:6390"},
                      MetaNodeRole::kReplica});
  Accept(AssignNodeToGroup{
      {}, {}, "a", replica, {8}, MetaNodeRole::kReplica, 2, NextEpoch()});
  auto request = kRequest;
  std::swap(request.source_group_, request.target_group_);
  request.ranges_ = {{16383, 16383}, {8192, 8192}, {9000, 9001}};
  request.target_copies_ = 2;
  const auto view = ExtractSlotMoveView(stores_, request, index_);
  auto plan = BuildMovePlan(view, request);
  ASSERT_TRUE(plan.ok()) << plan.status();
  EXPECT_EQ(plan->source_next_.entries_.size(), 8188);
  ASSERT_EQ(plan->target_next_.entries_.size(), 8196);
  EXPECT_EQ(plan->target_next_.entries_[8191],
            (MetaPopulationManifestEntry{8191, 1}));
  EXPECT_EQ(plan->target_next_.entries_[8192],
            (MetaPopulationManifestEntry{8192, 2}));
  EXPECT_EQ(plan->target_next_.entries_.back(),
            (MetaPopulationManifestEntry{16383, 2}));
  ++request.limits_.max_retries_;
  const auto changed = BuildMovePlan(view, request);
  ASSERT_TRUE(changed.ok());
  EXPECT_NE(plan->task_.plan_digest_, changed->task_.plan_digest_);
  Accept(BeginMove{{}, {}, kMoveId, plan->task_});
  Reject(BeginMove{{}, {}, kMoveId, changed->task_}, "another intent");
  Restore();
}

TEST_F(SlotMoveTest, RevalidatesFullApprovalBeforeConsumingSequence) {
  auto begin = Begin();
  auto changed = begin;
  changed.task_.target_.next_manifest_digest_[0] ^= 1;
  Reject(changed);
  changed = begin;
  changed.task_.source_.owner_assignment_[0] ^= 1;
  Reject(changed);
  changed = begin;
  changed.task_.plan_digest_[0] ^= 1;
  Reject(changed);
  changed = begin;
  changed.operation_id_ = {};
  Reject(changed);
  changed.operation_id_ = begin.task_.cluster_root_;
  Reject(changed);
  Accept(CreateGroup{{}, {}, "unrelated", NextEpoch()});
  Reject(begin, "stale");
  EXPECT_EQ(stores_.operation_.ResizeHighWater(), 0);
  EXPECT_FALSE(stores_.operation_.ActiveMove());
  Accept(Begin());
}

TEST_F(SlotMoveTest, ReservationAndAbortAreAtomicIdempotentAndTyped) {
  const auto before = stores_.topology_.Serialize();
  const auto manifests = stores_.population_manifest_.Serialize();
  const auto begin = Begin();
  Accept(begin);
  const auto submit_index = index_;
  auto& ops = stores_.operation_;
  EXPECT_TRUE(ops.GroupReserved("a"));
  EXPECT_TRUE(ops.GroupReserved("b"));
  EXPECT_FALSE(ops.GroupReserved("c"));
  const auto record = ops.FindOperation(kMoveId);
  ASSERT_TRUE(record);
  EXPECT_EQ(record->actor_.principal_, "operator");
  EXPECT_EQ(record->operation_seq_, submit_index);
  EXPECT_EQ(record->revision_, 1);
  EXPECT_EQ(record->kind_phase_blob_, "Reserved");
  EXPECT_EQ(DecodeSlotMoveTask(record->intent_).value(), begin.task_);
  EXPECT_EQ(ops.ResizeHighWater(), 1);
  EXPECT_EQ(stores_.topology_.Serialize(), before);
  EXPECT_EQ(stores_.population_manifest_.Serialize(), manifests);
  EXPECT_EQ(
      ApplyCommitted(stores_, submit_index, begin, "operator", "now").verdict_,
      MetaAuditVerdict::kAccepted);
  Accept(begin);
  auto other = begin;
  other.operation_id_ = {43};
  Reject(other, "BUSY");
  auto wrong_id = Abort();
  wrong_id.operation_id_ = other.operation_id_;
  Reject(wrong_id, "mismatch");
  other = begin;
  ++other.task_.ranges_[0].first_slot_;
  Reject(other);
  EXPECT_FALSE(BuildMovePlan(View(), kRequest).ok());
  SubmitOperation spoof;
  spoof.kind_ = kSlotMoveOperationKind;
  spoof.operation_id_ = {44};
  spoof.intent_ = record->intent_;
  spoof.intent_hash_ = record->intent_hash_;
  Reject(spoof);
  spoof.operation_id_ = kMoveId;
  spoof.kind_ = "generic";
  Reject(spoof);
  Reject(TransitionOperationPhase{{}, {}, kMoveId, 0, "Reserved", {}});
  Reject(TransitionOperationPhase{{}, {}, kMoveId, 1, "Copying", {}});
  Reject(CompleteOperation{{}, {}, kMoveId, 1, "done"});
  Reject(AbortOperation{{}, {}, kMoveId, 1, "cancel"});
  Reject(ArchiveOperations{{}, {}, {submit_index}});
  auto cancel = Abort();
  ++cancel.expected_revision_;
  Reject(cancel);
  cancel = Abort();
  ++cancel.attempt_;
  Reject(cancel);
  EXPECT_EQ(ops.FindOperation(kMoveId), record);
  Accept(Abort());
  EXPECT_EQ(
      ApplyCommitted(stores_, index_, Abort(), "operator", "now").verdict_,
      MetaAuditVerdict::kAccepted);
  const auto terminal = ops.FindOperation(kMoveId);
  ASSERT_TRUE(terminal);
  EXPECT_EQ(terminal->lifecycle_, MetaOperationLifecycle::kAborted);
  EXPECT_EQ(terminal->revision_, 2);
  EXPECT_FALSE(ops.GroupReserved("a"));
  EXPECT_FALSE(ops.GroupReserved("b"));
  Accept(Abort());
  Accept(begin);
  EXPECT_EQ(ops.FindOperation(kMoveId), terminal);
  EXPECT_FALSE(ops.ActiveMove());
  EXPECT_EQ(ops.ResizeHighWater(), 1);
  EXPECT_EQ(stores_.topology_.Serialize(), before);
  EXPECT_EQ(stores_.population_manifest_.Serialize(), manifests);
}

SubmitOperation FailoverFor(const std::string& group) {
  SubmitOperation cmd;
  cmd.operation_id_ = {71};
  cmd.kind_ = kFailoverOperationKind;
  cmd.intent_ = EncodeFailoverOperationIntent({group, 1000}).value();
  cmd.intent_hash_ = MetaSha256(cmd.intent_);
  return cmd;
}

TEST_F(SlotMoveTest, BothGroupsAreProtectedUntilAbortEvenAfterEmergencyFence) {
  const auto begin = Begin();
  Accept(begin);
  const std::string spare(40, 'c');
  Accept(RegisterNode{
      {}, {}, spare, "lavik://node/" + spare, {"tcp://127.0.0.1:6381"}});
  for (const auto& group : {begin.task_.source_, begin.task_.target_}) {
    const auto& id = group.group_id_;
    const auto& owner = group.before_.owner_;
    SCOPED_TRACE(id);
    Reject(UpdateNode{{}, {}, owner, 1, {"tcp://127.0.0.1:6388"}, NextEpoch()},
           "slot move");
    Reject(AssignNodeToGroup{{},
                             {},
                             id,
                             spare,
                             {88},
                             MetaNodeRole::kReplica,
                             group.membership_revision_,
                             NextEpoch()},
           "slot move");
    const auto& digest = group.before_.population_manifest_digest_;
    Reject(
        SetGroupReplicationState{
            {}, {}, id, 1, digest, 1, digest, 1, 2, NextEpoch()},
        "slot move");
    Reject(PrunePopulationManifest{{}, {}, digest});
    Reject(BeginGroupTerm{{}, {}, id, 1, 2}, "slot move");
    Reject(FailoverFor(id), "slot move");
    BeginControlledFailover manual;
    manual.group_id_ = id;
    Reject(manual, "slot move");
    BeginUncontrolledFailover automatic;
    automatic.group_id_ = id;
    automatic.trigger_reason_ = MetaAutomaticFailoverReason::kSessionMissing;
    Reject(automatic, "slot move");

    Accept(FenceGroup{{}, {}, id, 1, 2});
    Reject(ActivateAuthority{{}, {}, id, 2, owner, NextEpoch()}, "slot move");
    Reject(
        RemoveNodeFromGroup{
            {}, {}, id, owner, group.membership_revision_, NextEpoch()},
        "slot move");
  }

  const auto lease =
      PutPolicy{{},
                {},
                std::string(kAuthorityLeasePolicyId),
                2,
                R"({"kind":"authority-lease-v1","duration_ms":6000})"};
  Reject(lease, "slot move");
  // Replay of the current map is harmless. Moving a single slot with a raw
  // replacement must still fail when both authorities have been revoked.
  Accept(SetSlotMap{{}, {}, stores_.topology_.SlotRanges(), NextEpoch() - 1});
  Reject(SetSlotMap{{}, {}, {{0, 7999, "a"}, {8000, 16383, "b"}}, NextEpoch()});
  Accept(CreateGroup{{}, {}, "c", NextEpoch()});
  Accept(AssignNodeToGroup{
      {}, {}, "c", spare, {88}, MetaNodeRole::kPrimary, 1, NextEpoch()});
  Restore();
  Accept(begin);
  EXPECT_TRUE(stores_.operation_.GroupReserved("a"));
  EXPECT_TRUE(stores_.operation_.GroupReserved("b"));
  Accept(Abort());
  EXPECT_FALSE(stores_.topology_.AuthorityFor("a")->grant_);
  EXPECT_FALSE(stores_.topology_.AuthorityFor("b")->grant_);
  Reject(SetSlotMap{{}, {}, {{0, 7999, "a"}, {8000, 16383, "b"}}, NextEpoch()});
  Accept(lease);
  Accept(ActivateAuthority{{}, {}, "a", 2, kOwnerA, NextEpoch()});
  Accept(ActivateAuthority{{}, {}, "b", 2, kOwnerB, NextEpoch()});
  EXPECT_TRUE(BuildMovePlan(View(), kRequest).ok());
}

TEST_F(SlotMoveTest, ExistingFailoverOrPopulationWorkPreventsReservation) {
  const auto begin = Begin();
  for (const auto& id : {"a", "b"}) {
    auto candidate = stores_;
    const auto result = ApplyCommitted(candidate, index_ + 1, FailoverFor(id),
                                       "operator", "now");
    ASSERT_EQ(result.verdict_, MetaAuditVerdict::kAccepted) << result.detail_;
    const auto blocked =
        ApplyCommitted(candidate, index_ + 2, begin, "operator", "now");
    EXPECT_EQ(blocked.verdict_, MetaAuditVerdict::kRejected);
    EXPECT_FALSE(candidate.operation_.ActiveMove());
  }
  SubmitOperation op;
  op.operation_id_ = {77};
  op.kind_ = "population";
  op.replication_history_id_.fill(0x11);
  Accept(op);
  MetaDirectiveSpec directive;
  directive.kind_ = kMetaDirectiveInitializeEmptyPopulation;
  directive.directive_id_ = {9};
  directive.attempt_id_ = {10};
  directive.recipient_node_id_ = directive.target_node_id_ = kOwnerB;
  directive.target_boot_id_ = {11};
  directive.assignment_id_ = begin.task_.target_.owner_assignment_;
  directive.source_node_id_ = std::string(40, '0');
  directive.group_id_ = "b";
  directive.group_term_ = 1;
  directive.population_manifest_revision_ = 1;
  directive.population_manifest_digest_ =
      begin.task_.target_.before_.population_manifest_digest_;
  directive.partition_replication_epoch_ = 1;
  directive.payload_ = std::string(40, '1');
  TransitionOperationPhase phase{{}, {},        op.operation_id_,
                                 0,  "running", {directive}};
  Accept(phase);
  Reject(begin, "conflicts");
  Accept(TransitionOperationPhase{{}, {}, op.operation_id_, 1, "idle", {}});
  Accept(begin);
  phase.expected_revision_ = 2;
  Reject(phase, "slot move");
  Accept(Abort());
  Accept(phase);
}

TEST_F(SlotMoveTest, ManifestReferencesAreProtectedWhileReserved) {
  auto plan = BuildMovePlan(View(), kRequest);
  ASSERT_TRUE(plan.ok());
  Accept(Begin());
  for (const auto& doc : {plan->source_next_, plan->target_next_}) {
    Accept(PutPopulationManifest{{}, {}, doc.manifest_digest_, doc.entries_});
    Reject(PrunePopulationManifest{{}, {}, doc.manifest_digest_});
  }
  Restore();
  Accept(Abort());
  Accept(PrunePopulationManifest{{}, {}, plan->source_next_.manifest_digest_});
  Accept(PrunePopulationManifest{{}, {}, plan->target_next_.manifest_digest_});
  Restore();
}

TEST_F(SlotMoveTest, ArchivedRetriesAndPruningNeverReopenAnOldSequence) {
  const auto begin = Begin();
  Accept(begin);
  const auto submit_index = index_;
  const auto abort = Abort();
  Accept(abort);
  Restore();
  Accept(ArchiveOperations{{}, {}, {submit_index}});
  Restore();
  const auto archive = stores_.operation_.ExportArchive();
  ASSERT_TRUE(archive.ok());
  const auto decoded = DecodeMetaOperationArchiveExport(*archive);
  ASSERT_TRUE(decoded.ok());
  ASSERT_EQ(decoded->summaries_.size(), 1);
  EXPECT_EQ(decoded->summaries_[0].resize_seq_, 1);
  EXPECT_EQ(decoded->Encode(), archive);
  Accept(begin);
  Accept(abort);
  auto different = Begin();
  Reject(different, "archived");
  EXPECT_FALSE(stores_.operation_.ActiveMove());
  Accept(PruneOperationArchive{{}, {}, {submit_index}});
  Restore();
  Reject(begin, "RESULT_PRUNED");
  Reject(abort, "RESULT_PRUNED");
  EXPECT_EQ(different.task_.resize_seq_, 2);
  Accept(different);
  Restore();
  Reject(abort, "mismatch");
  Reject(begin);
  EXPECT_EQ(stores_.operation_.ResizeHighWater(), 2);
  EXPECT_TRUE(stores_.operation_.GroupReserved("a"));
  EXPECT_TRUE(stores_.operation_.GroupReserved("b"));
  Accept(Abort());
}

TEST_F(SlotMoveTest, SnapshotRejectsBrokenReservationAndMissingOldManifest) {
  auto begin = Begin();
  Accept(begin);
  Restore();
  const auto bytes = stores_.operation_.Serialize().value();
  EXPECT_EQ(bytes.size(), stores_.operation_.SerializedSize());
  const auto encoded = EncodeSlotMoveTask(begin.task_).value();
  const auto offset = bytes.find(encoded);
  ASSERT_NE(offset, std::string::npos);
  const auto phase = bytes.find("Reserved");
  const auto kind = bytes.find(kSlotMoveOperationKind);
  ASSERT_NE(kind, std::string::npos);
  ASSERT_NE(phase, std::string::npos);
  for (auto pos : {std::size_t{0}, std::size_t{2}, kind, offset,
                   offset + encoded.size() - 1, phase}) {
    auto corrupt = bytes;
    corrupt[pos] ^= 1;
    const auto result = MetaOperationStore::Deserialize(corrupt);
    ASSERT_FALSE(result.ok()) << pos;
    EXPECT_EQ(MetaFailureClassOf(result.status()), MetaFailureClass::kFailStop);
  }
  // Damage a cross-store anchor while keeping each individual store valid.
  const auto& digest = begin.task_.source_.before_.population_manifest_digest_;
  auto broken = stores_;
  ASSERT_TRUE(broken.topology_
                  .Apply(SetGroupReplicationState{
                      {}, {}, "a", 1, digest, 1, digest, 1, 2, NextEpoch()})
                  .ok());
  EXPECT_FALSE(MetaStores::Deserialize(broken.Serialize().value()).ok());
  ASSERT_TRUE(stores_.population_manifest_
                  .Prune(PrunePopulationManifest{{}, {}, digest})
                  .ok());
  EXPECT_FALSE(MetaStores::Deserialize(stores_.Serialize().value()).ok());
}

TEST_F(SlotMoveTest, JournalCapacityFailureLeavesNoPartialReservation) {
  const auto begin = Begin();
  stores_.operation_ = MetaOperationStore(0);
  Reject(begin, "max_active");
  EXPECT_FALSE(stores_.operation_.ActiveMove());
  EXPECT_EQ(stores_.operation_.ResizeHighWater(), 0);
}

TEST_F(SlotMoveTest, BothCommandAndResultTagsRoundTripStrictly) {
  const auto begin = Begin();
  Accept(begin);
  for (const auto& command : {MetaCommand(begin), MetaCommand(Abort())}) {
    const auto bytes = EncodeMetaCommand(command);
    ASSERT_TRUE(bytes.ok()) << bytes.status();
    EXPECT_EQ(DecodeMetaCommand(*bytes).value(), command);
    EXPECT_FALSE(DecodeMetaCommand(*bytes + "x").ok());
    EXPECT_FALSE(DecodeMetaCommand(bytes->substr(0, bytes->size() - 1)).ok());
    for (const auto verdict :
         {MetaAuditVerdict::kAccepted, MetaAuditVerdict::kRejected}) {
      const MetaApplyResult result{
          verdict, verdict == MetaAuditVerdict::kAccepted ? "" : "blocked",
          index_, MetaCommandTagOf(command)};
      EXPECT_EQ(DecodeMetaApplyResult(EncodeMetaApplyResult(result)).value(),
                result);
    }
  }
  auto task = begin.task_;
  task.ranges_.resize(kMaxMetaSlotRangeCount + 1);
  EXPECT_FALSE(EncodeSlotMoveTask(task).ok());
  std::string bad = EncodeSlotMoveTask(begin.task_).value();
  bad[0] = 9;
  EXPECT_FALSE(DecodeSlotMoveTask(bad).ok());
}

}  // namespace
}  // namespace lavik::meta
