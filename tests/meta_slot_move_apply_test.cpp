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

#include <algorithm>
#include <cstdint>
#include <cstring>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "gtest/gtest.h"
#include "lavik/meta/control_projector.h"
#include "lavik/meta/data_publication_view.h"
#include "lavik/meta/failover.h"
#include "lavik/meta/hash.h"
#include "lavik/meta/slot_move.h"
#include "lavik/meta/state_apply.h"
#include "lavik/meta/value_codec.h"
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

  void FillSnapshotBudget(std::uint64_t remaining, const BeginMove* begin) {
    stores_.audit_ = MetaAuditStore(1);
    MetaAuditRecord large;
    large.log_index_ = index_;
    large.command_summary_.assign(kMaxMetaAuditSummaryBytes, 's');
    large.verdict_ = MetaAuditVerdict::kRejected;
    large.verdict_detail_.assign(kMaxMetaAuditDetailBytes, 'd');
    ASSERT_TRUE(stores_.audit_.Append(large).ok());

    // Measure the v2 overhead on the small cut, then fill the actual
    // journal once. Rejection rotates the large audit out, so the same
    // proposal at the next log index will fit.
    auto preview = stores_;
    if (begin) {
      ASSERT_TRUE(preview.operation_
                      .ReserveMove(*begin, {"operator", "now"}, index_ + 1)
                      .ok());
    }
    auto free = kMaxMetaSnapshotBytes - preview.Serialize().value().size();
    SubmitOperation filler;
    filler.kind_ = "filler";
    filler.operation_id_[0] = 99;
    auto before = preview.operation_.SerializedSize();
    ASSERT_TRUE(preview.operation_.SubmitOperation(filler, index_ + 2).ok());
    const auto overhead = preview.operation_.SerializedSize() - before;
    while (free > remaining + overhead) {
      ++index_;
      std::memcpy(&filler.operation_id_[1], &index_, sizeof(index_));
      const auto length = std::min<std::uint64_t>(kMaxMetaPayloadBytes,
                                                  free - remaining - overhead);
      filler.intent_.resize(length, 'x');
      auto inserted = stores_.operation_.SubmitOperation(filler, index_);
      ASSERT_TRUE(inserted.ok() && inserted->created_);
      free -= length + overhead;
    }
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

// Construct the v0.8.0 envelope independently of the current proposal codec.
// Snapshot digests below were generated by 3a94af755 with this fixture,
// including the audit records and the original, unrestricted operation kinds.
void WriteLegacyHeader(MetaWriter& w, std::uint16_t tag) {
  w.WriteU16(1);
  w.WriteU16(tag);
  WriteFixedArray(w, MetaRequestId{});
  WriteActorContext(w, {});
}

TEST_F(SlotMoveTest, LegacyWalMatchesSnapshotAfterFencedMapReplacement) {
  Restore();
  ASSERT_EQ(stores_.topology_.TopologyEpoch(), 9);
  Accept(FenceGroup{{}, {}, "a", 1, 2});
  Accept(FenceGroup{{}, {}, "b", 1, 2});
  MetaWriter w;
  WriteLegacyHeader(w, 7);
  w.WriteCount(1);
  w.WriteU16(0);
  w.WriteU16(16383);
  w.WriteString("b");
  w.WriteU64(10);
  const auto legacy = DecodeMetaCommand(w.buffer());
  ASSERT_TRUE(legacy.ok()) << legacy.status();
  EXPECT_EQ(MetaCommandTagOf(*legacy), MetaCommandTag::kSetSlotMap);
  EXPECT_FALSE(EncodeMetaCommand(*legacy).ok());

  // Identical body, new tag. A fresh proposal cannot use the replay path.
  const SetSlotMap current{{}, {}, {{0, 16383, "b"}}, 10};
  const auto bytes = EncodeMetaCommand(current);
  ASSERT_TRUE(bytes.ok()) << bytes.status();
  const auto decoded = DecodeMetaCommand(*bytes);
  ASSERT_TRUE(decoded.ok()) << decoded.status();
  auto fork = stores_;
  const auto result =
      ApplyCommitted(fork, index_ + 1, *decoded, "operator", "now");
  EXPECT_EQ(result.command_tag_, MetaCommandTag::kSetSlotMapV2);
  EXPECT_EQ(result.verdict_, MetaAuditVerdict::kRejected);
  EXPECT_EQ(DecodeMetaApplyResult(EncodeMetaApplyResult(result)).value(),
            result);
  EXPECT_EQ(fork.topology_.SlotOwner(0), "a");

  Accept(*legacy);
  Accept(ActivateAuthority{{}, {}, "b", 2, kOwnerB, 11});
  constexpr auto kAfterActivation = MetaHash256{
      0x9c, 0x9b, 0x9f, 0xd0, 0xaa, 0x21, 0x36, 0x3e, 0x68, 0x9f, 0x1a,
      0x51, 0xaf, 0x67, 0x56, 0x51, 0x23, 0xc4, 0xd8, 0x90, 0x70, 0xe8,
      0xd9, 0x60, 0x10, 0xe7, 0x6e, 0xae, 0xae, 0x93, 0x7d, 0x87};
  EXPECT_EQ(MetaSha256(stores_.Serialize().value()), kAfterActivation);
  Restore();
  EXPECT_EQ(stores_.topology_.TopologyEpoch(), 11);
  EXPECT_EQ(stores_.topology_.SlotOwner(0), "b");
  ASSERT_TRUE(stores_.topology_.AuthorityFor("b")->grant_.has_value());
  EXPECT_EQ(stores_.topology_.AuthorityFor("b")->grant_->owner_, kOwnerB);
}

TEST_F(SlotMoveTest,
       LegacyGenericMoveNameStaysGenericAcrossWalSnapshotAndArchive) {
  const MetaOperationId ordinary{43};
  MetaWriter w;
  WriteLegacyHeader(w, 15);
  WriteFixedArray(w, ordinary);
  w.WriteString("slot-move-v1");
  w.WriteString("opaque");
  WriteFixedArray(w, MetaHash256{});
  WriteFixedArray(w, MetaReplicationHistoryId{});
  const auto legacy = DecodeMetaCommand(w.buffer());
  ASSERT_TRUE(legacy.ok()) << legacy.status();
  EXPECT_FALSE(EncodeMetaCommand(*legacy).ok());
  SubmitOperation spoof;
  spoof.operation_id_ = ordinary;
  spoof.kind_ = kSlotMoveOperationKind;
  EXPECT_FALSE(EncodeMetaCommand(spoof).ok());
  Accept(*legacy);
  const auto seq = index_;
  constexpr auto kGenericV1 = MetaHash256{
      0x78, 0x4f, 0x4d, 0x7a, 0x1d, 0xde, 0x0b, 0xd1, 0x8b, 0x51, 0xfd,
      0xd8, 0xa9, 0x67, 0x37, 0xb9, 0xd4, 0x1a, 0x18, 0xda, 0x5c, 0x0f,
      0x7d, 0xf7, 0x7b, 0xc5, 0x23, 0xac, 0x56, 0x2a, 0x9c, 0x32};
  ASSERT_EQ(MetaSha256(stores_.Serialize().value()), kGenericV1);
  Restore();
  EXPECT_FALSE(stores_.operation_.ActiveMove());
  EXPECT_EQ(stores_.operation_.ResizeHighWater(), 0);
  Accept(*legacy);
  Accept(TransitionOperationPhase{{}, {}, ordinary, 0, "Reserved", {}});
  auto move = Begin();
  auto collision = move;
  collision.operation_id_ = ordinary;
  Reject(collision, "another intent");
  Accept(move);
  Restore();
  EXPECT_EQ(stores_.operation_.FindOperation(ordinary)->resize_seq_, 0);
  EXPECT_EQ(stores_.operation_.FindOperation(kMoveId)->resize_seq_, 1);
  Accept(CompleteOperation{{}, {}, ordinary, 1, "done"});
  Accept(ArchiveOperations{{}, {}, {seq}});
  Restore();
  EXPECT_EQ(stores_.operation_.FindArchived(ordinary)->resize_seq_, 0);
  ASSERT_TRUE(stores_.operation_.ActiveMove());
  EXPECT_EQ(stores_.operation_.ActiveMove()->operation_id_, kMoveId);
  Accept(Abort());
}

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

TEST_F(SlotMoveTest, AbortWithLostClaimAckPinsOnlyTargetAcrossRestore) {
  const auto begin = Begin();
  Accept(begin);
  const auto submit_index = index_;
  AdvanceMoveClaim start{{},
                         {},
                         kMoveId,
                         1,
                         1,
                         1,
                         MoveClaimStep::kClaiming,
                         begin.task_.target_.owner_assignment_,
                         701};
  const auto assignment = start.target_assignment_;
  EXPECT_FALSE(ProjectSlotImport(stores_, assignment).ok());
  const auto bytes = EncodeMetaCommand(start);
  ASSERT_TRUE(bytes.ok());
  auto decoded = DecodeMetaCommand(*bytes);
  ASSERT_TRUE(decoded.ok());
  EXPECT_EQ(std::get<AdvanceMoveClaim>(*decoded), start);
  EXPECT_EQ(MetaCommandTagOf(*decoded), MetaCommandTag::kAdvanceMoveClaim);
  EXPECT_FALSE(DecodeMetaCommand(*bytes + "x").ok());
  auto bad = start;
  bad.step_ = static_cast<MoveClaimStep>(99);
  EXPECT_FALSE(EncodeMetaCommand(bad).ok());
  bad = start;
  bad.target_assignment_[0] ^= 1;
  Reject(bad);
  Accept(start);
  const auto claim_index = index_;
  Accept(start);
  Restore();
  auto& ops = stores_.operation_;
  ASSERT_EQ(ops.FindOperation(kMoveId)->claim_.claim_index_, claim_index);
  EXPECT_EQ(ops.FindOperation(kMoveId)->kind_phase_blob_, "Claiming");
  EXPECT_FALSE(ProjectSlotImport(stores_, bad.target_assignment_).ok());
  auto work = ProjectSlotImport(stores_, assignment);
  ASSERT_TRUE(work.ok()) << work.status();
  ASSERT_TRUE(work->view_);
  EXPECT_EQ(work->claim_.id_.claim_index_, claim_index);
  EXPECT_EQ(work->claim_.id_.storage_set_id_, 701);
  EXPECT_EQ(work->claim_.id_.plan_digest_, begin.task_.plan_digest_);
  ASSERT_EQ(work->claim_.slots_.size(), 192);
  EXPECT_EQ(work->claim_.slots_.front(), 8000);
  EXPECT_EQ(work->claim_.slots_.back(), 8191);
  EXPECT_EQ(work->view_->staging_bytes_, kRequest.limits_.staging_bytes_);
  EXPECT_TRUE(work->view_->source_owned_.test(8000));
  EXPECT_FALSE(work->view_->target_manifest_.test(8000));
  EXPECT_TRUE(work->view_->target_manifest_.test(9000));
  Reject(Abort());
  auto abort = Abort();
  abort.expected_revision_ = 2;
  Accept(abort);
  const auto abort_index = index_;
  Accept(abort);
  Restore();
  ASSERT_TRUE(ops.ActiveMove());
  EXPECT_EQ(ops.FindOperation(kMoveId)->kind_phase_blob_, "Aborting");
  EXPECT_FALSE(ops.GroupReserved("a"));
  EXPECT_TRUE(ops.GroupReserved("b"));
  EXPECT_EQ(ops.LastReleasedMoveSeq("a"), 1);
  EXPECT_EQ(ops.LastReleasedMoveSeq("b"), 0);
  EXPECT_EQ(stores_.topology_.SlotOwner(8000), "a");
  Reject(start);
  auto late = start;
  late.step_ = MoveClaimStep::kClaimed;
  late.expected_revision_ = 2;
  late.claim_index_ = claim_index;
  Reject(late);
  Reject(ArchiveOperations{{}, {}, {submit_index}});
  Accept(FenceGroup{{}, {}, "a", 1, 2});
  Accept(ActivateAuthority{{}, {}, "a", 2, kOwnerA, NextEpoch()});
  Accept(FenceGroup{{}, {}, "b", 1, 2});
  Reject(ActivateAuthority{{}, {}, "b", 2, kOwnerB, NextEpoch()});
  Restore();

  auto cleanup = ProjectSlotImport(stores_, assignment);
  ASSERT_TRUE(cleanup.ok()) << cleanup.status();
  EXPECT_EQ(cleanup->claim_, work->claim_);
  EXPECT_EQ(cleanup->abort_index_, abort_index);
  EXPECT_FALSE(cleanup->view_);
  auto receipt = late;
  receipt.step_ = MoveClaimStep::kRetired;
  receipt.expected_revision_ = 3;
  receipt.abort_index_ = abort_index;
  bad = receipt;
  ++bad.abort_index_;
  Reject(bad);
  bad = receipt;
  ++bad.storage_set_id_;
  Reject(bad);
  bad = receipt;
  ++bad.claim_index_;
  Reject(bad);
  const auto result = Apply(receipt);
  ASSERT_EQ(result.verdict_, MetaAuditVerdict::kAccepted) << result.detail_;
  EXPECT_EQ(ApplyCommitted(stores_, index_, receipt, "operator", "now"),
            result);
  EXPECT_EQ(DecodeMetaApplyResult(EncodeMetaApplyResult(result)).value(),
            result);
  EXPECT_FALSE(ops.ActiveMove());
  EXPECT_FALSE(ops.GroupReserved("b"));
  EXPECT_EQ(ops.LastReleasedMoveSeq("b"), 1);
  Restore();
  Accept(ArchiveOperations{{}, {}, {submit_index}});
  Restore();
  Accept(receipt);
  EXPECT_FALSE(ProjectSlotImport(stores_, assignment).ok());
  Accept(abort);
  Reject(bad);
  Accept(PruneOperationArchive{{}, {}, {submit_index}});
  Reject(receipt, "RESULT_PRUNED");
}

TEST_F(SlotMoveTest, EmergencyFenceStopsClaimWhileAllowingRetirement) {
  const auto begin = Begin();
  Accept(begin);
  AdvanceMoveClaim start{{},
                         {},
                         kMoveId,
                         1,
                         1,
                         1,
                         MoveClaimStep::kClaiming,
                         begin.task_.target_.owner_assignment_,
                         702};
  Accept(start);
  auto ack = start;
  ack.expected_revision_ = 2;
  ack.claim_index_ = index_;
  ack.step_ = MoveClaimStep::kClaimed;
  Accept(FenceGroup{{}, {}, "a", 1, 2});
  Restore();
  EXPECT_FALSE(ProjectSlotImport(stores_, start.target_assignment_).ok());
  Reject(ack, "original grants");
  auto abort = Abort();
  abort.expected_revision_ = 2;
  Accept(abort);
  ack.abort_index_ = index_;
  ack.expected_revision_ = 3;
  ack.step_ = MoveClaimStep::kRetired;
  Accept(ack);
  Restore();
  EXPECT_FALSE(stores_.operation_.ActiveMove());
}

TEST_F(SlotMoveTest, SourceCaptureRequiresClaimedTargetAndOriginalGrants) {
  const auto begin = Begin();
  const auto source = begin.task_.source_.owner_assignment_;
  const auto target = begin.task_.target_.owner_assignment_;
  Accept(begin);
  EXPECT_FALSE(ProjectSlotCapture(stores_, source).ok());
  AdvanceMoveClaim command{
      {}, {}, kMoveId, 1, 1, 1, MoveClaimStep::kClaiming, target, 701};
  Accept(command);
  EXPECT_FALSE(ProjectSlotCapture(stores_, source).ok());
  command.claim_index_ = index_;
  command.expected_revision_ = 2;
  command.step_ = MoveClaimStep::kClaimed;
  Accept(command);
  Restore();
  EXPECT_FALSE(ProjectSlotCapture(stores_, target).ok());
  const auto capture = ProjectSlotCapture(stores_, source);
  ASSERT_TRUE(capture.ok()) << capture.status();
  const auto receiver = ProjectSlotImport(stores_, target);
  ASSERT_TRUE(receiver.ok());
  EXPECT_EQ(capture->claim_, receiver->claim_);
  ASSERT_TRUE(receiver->view_);
  EXPECT_EQ(capture->source_owned_, receiver->view_->source_owned_);
  EXPECT_EQ(capture->max_write_pause_ms_, kRequest.limits_.max_write_pause_ms_);
  EXPECT_EQ(capture->log_bytes_, kRequest.limits_.log_bytes_);
  EXPECT_EQ(capture->staging_bytes_, kRequest.limits_.staging_bytes_);
  EXPECT_EQ(capture->bytes_per_second_, kRequest.limits_.bytes_per_second_);
  auto saved = stores_;
  Accept(FenceGroup{{}, {}, "b", 1, 2});
  EXPECT_FALSE(ProjectSlotCapture(stores_, source).ok());
  stores_ = std::move(saved);
  auto abort = Abort();
  abort.expected_revision_ = 3;
  Accept(abort);
  EXPECT_FALSE(ProjectSlotCapture(stores_, source).ok());
}

TEST_F(SlotMoveTest, StopRequiresExactPredecessorReceiptsAcrossSnapshots) {
  const auto begin = Begin();
  const auto a = begin.task_.source_.owner_assignment_;
  const auto b = begin.task_.target_.owner_assignment_;
  Accept(begin);
  const auto submit_index = index_;
  AdvanceMoveClaim cmd{{}, {}, kMoveId, 1, 1, 1, MoveClaimStep::kClaiming,
                       b,  701};
  Accept(cmd);
  cmd.claim_index_ = index_;
  cmd.expected_revision_ = 2;
  cmd.step_ = MoveClaimStep::kClaimed;
  Accept(cmd);
  const auto before = stores_.topology_.Serialize();
  EXPECT_FALSE(ProjectSlotBarrier(stores_, a).ok());
  cmd.step_ = MoveClaimStep::kStoppingA;
  cmd.expected_revision_ = 3;
  Reject(cmd);
  cmd.barrier_.session_[0] = 17;
  cmd.barrier_.source_storage_ = 702;
  auto advance = [&](const AdvanceMoveClaim& c) {
    auto bytes = EncodeMetaCommand(c);
    ASSERT_TRUE(bytes.ok());
    auto decoded = DecodeMetaCommand(*bytes);
    ASSERT_TRUE(decoded.ok());
    EXPECT_EQ(std::get<AdvanceMoveClaim>(*decoded), c);
    auto accepted = Apply(*decoded);
    ASSERT_EQ(accepted.verdict_, MetaAuditVerdict::kAccepted)
        << accepted.detail_;
    const auto state = BusinessState();
    EXPECT_EQ(ApplyCommitted(stores_, index_, *decoded, "operator", "now"),
              accepted);
    Restore();
    Accept(c);
    EXPECT_EQ(state, BusinessState());
  };
  const auto bootstrap = [&] {
    return MetaDataPublicationView::FromStores(stores_, {index_, index_});
  };
  EXPECT_FALSE(bootstrap().SlotAbortForBootstrap(kOwnerA));
  const auto stop_a = index_ + 1;
  ASSERT_NO_FATAL_FAILURE(advance(cmd));
  EXPECT_FALSE(ProjectSlotCapture(stores_, a).ok());
  EXPECT_FALSE(ProjectSlotBarrier(stores_, b).ok());
  auto interrupted = bootstrap().SlotAbortForBootstrap(kOwnerA);
  ASSERT_TRUE(interrupted);
  EXPECT_EQ(interrupted->expected_revision_, 4u);
  EXPECT_FALSE(bootstrap().SlotAbortForBootstrap(std::string(40, 'c')));
  auto first = ProjectSlotBarrier(stores_, a);
  ASSERT_TRUE(first.ok()) << first.status();
  EXPECT_EQ(first->source_stop_index_, stop_a);
  cmd.barrier_ = *first;
  cmd.expected_revision_ = 4;
  cmd.step_ = MoveClaimStep::kStoppingB;
  Reject(cmd);
  cmd.barrier_.source_receipt_[0] = 23;
  auto wrong = cmd;
  ++wrong.barrier_.source_stop_index_;
  Reject(wrong);
  wrong = cmd;
  ++wrong.barrier_.session_[0];
  Reject(wrong);
  const auto stop_b = index_ + 1;
  ASSERT_NO_FATAL_FAILURE(advance(cmd));
  Reject(*interrupted);
  auto second = ProjectSlotBarrier(stores_, b);
  ASSERT_TRUE(second.ok());
  EXPECT_EQ(second->target_stop_index_, stop_b);
  cmd.barrier_ = *second;
  cmd.step_ = MoveClaimStep::kPrepared;
  cmd.expected_revision_ = 5;
  Reject(cmd);
  cmd.barrier_.target_receipt_[0] = 24;
  wrong = cmd;
  ++wrong.barrier_.source_receipt_[0];
  Reject(wrong);
  auto saved = stores_;
  Accept(FenceGroup{{}, {}, "a", 1, 2});
  Reject(cmd);
  EXPECT_FALSE(ProjectSlotBarrier(stores_, b).ok());
  stores_ = std::move(saved);
  ASSERT_NO_FATAL_FAILURE(advance(cmd));
  const auto op = stores_.operation_.FindOperation(kMoveId);
  ASSERT_TRUE(op);
  EXPECT_EQ(op->kind_phase_blob_, "Prepared");
  EXPECT_EQ(op->claim_.barrier_, cmd.barrier_);
  EXPECT_EQ(stores_.topology_.Serialize(), before);
  auto abort = Abort();
  abort.expected_revision_ = 6;
  EXPECT_EQ(bootstrap().SlotAbortForBootstrap(kOwnerA), abort);
  EXPECT_EQ(bootstrap().SlotAbortForBootstrap(kOwnerB), abort);
  EXPECT_EQ(bootstrap().LastReleasedMoveSeq("a"), 0u);
  Accept(abort);
  EXPECT_EQ(bootstrap().LastReleasedMoveSeq("a"), 1u);
  EXPECT_EQ(bootstrap().LastReleasedMoveSeq("b"), 0u);
  EXPECT_FALSE(bootstrap().SlotAbortForBootstrap(kOwnerA));
  EXPECT_FALSE(bootstrap().SlotAbortForBootstrap(kOwnerB));
  const auto aborted = index_;
  Restore();
  EXPECT_FALSE(ProjectSlotBarrier(stores_, a).ok());
  Reject(cmd);
  cmd.abort_index_ = aborted;
  cmd.expected_revision_ = 7;
  cmd.step_ = MoveClaimStep::kRetired;
  wrong = cmd;
  wrong.barrier_ = {};
  Reject(wrong);
  for (auto assignment : {a, b}) {
    auto work = ProjectSlotImport(stores_, assignment);
    ASSERT_TRUE(work.ok()) << work.status();
    EXPECT_FALSE(work->view_);
    EXPECT_EQ(work->abort_index_, aborted);
    EXPECT_EQ(work->barrier_, cmd.barrier_);
  }
  Accept(cmd);
  Restore();
  EXPECT_FALSE(stores_.operation_.ActiveMove());
  // Target retirement can precede delivery to the source. A rebooted
  // source has no cancellation to replay and retains its original slots.
  EXPECT_FALSE(ProjectSlotImport(stores_, a).ok());
  EXPECT_FALSE(bootstrap().SlotAbortForBootstrap(kOwnerA));
  EXPECT_EQ(stores_.topology_.Serialize(), before);
  // A missed Abort and reconnects after B retired and Meta pruned the move.
  Accept(ArchiveOperations{{}, {}, {submit_index}});
  Accept(PruneOperationArchive{{}, {}, {submit_index}});
  Restore();
  EXPECT_FALSE(ProjectSlotImport(stores_, a).ok());
  auto batch = MetaControlProjector::ProjectNode(bootstrap(), kOwnerA);
  ASSERT_TRUE(batch.ok()) << batch.status();
  auto decoded =
      cluster::control::DecodeFullDesiredState(batch->encoded_full_state);
  ASSERT_TRUE(decoded.ok()) << decoded.status();
  ASSERT_EQ(decoded->groups.size(), 2u);
  for (const auto& group : decoded->groups)
    EXPECT_EQ(group.last_released_move_seq, group.group_id == "a" ? 1u : 0u);
  auto local = cluster::control::SelectNodeControlState(*decoded, kOwnerA);
  ASSERT_EQ(local.local.groups.size(), 1u);
  EXPECT_EQ(local.local.groups.front().last_released_move_seq, 1u);
}

TEST_F(SlotMoveTest, ClaimedBatchRequiresMatchingRetirement) {
  const auto begin = Begin();
  Accept(begin);
  AdvanceMoveClaim start{{},
                         {},
                         kMoveId,
                         1,
                         1,
                         1,
                         MoveClaimStep::kClaiming,
                         begin.task_.target_.owner_assignment_,
                         702};
  Accept(start);
  auto ack = start;
  ack.expected_revision_ = 2;
  ack.claim_index_ = index_;
  ack.step_ = MoveClaimStep::kClaimed;
  Accept(ack);
  Accept(ack);
  Restore();
  EXPECT_EQ(stores_.operation_.FindOperation(kMoveId)->kind_phase_blob_,
            "Claimed");
  auto abort = Abort();
  abort.expected_revision_ = 2;
  Reject(abort);
  abort.expected_revision_ = 3;
  Accept(abort);
  ack.abort_index_ = index_;
  Restore();
  ack.step_ = MoveClaimStep::kRetired;
  ack.expected_revision_ = 4;
  Accept(ack);
  Restore();
  Accept(abort);
  EXPECT_FALSE(stores_.operation_.ActiveMove());
  EXPECT_EQ(stores_.topology_.SlotOwner(8000), "a");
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

TEST_F(SlotMoveTest, SnapshotRejectsInvalidGroupReleaseSequences) {
  Accept(Begin());
  Accept(Abort());
  const auto image = stores_.operation_.Serialize().value();
  MetaReader reader(image);
  ASSERT_EQ(reader.ReadU16().value(), 2);
  ASSERT_EQ(reader.ReadU64().value(), 1);
  ASSERT_FALSE(reader.ReadBool("active move").value());
  ASSERT_EQ(reader.ReadCount(kMaxMetaGroups).value(), 2);
  ASSERT_EQ(reader.ReadString(kMaxMetaGroupIdBytes).value(), "a");
  const auto seq_offset = image.size() - reader.remaining();
  for (const auto seq : {0, 2}) {
    auto damaged = image;
    damaged[seq_offset] = static_cast<char>(seq);
    EXPECT_FALSE(MetaOperationStore::Deserialize(damaged).ok());
  }
}

TEST_F(SlotMoveTest, QueuedAutomaticBeginCannotCrossAReleaseEvenAfterPruning) {
  const auto first = Begin();
  const auto& group = first.task_.source_;
  BeginUncontrolledFailover automatic;
  automatic.group_id_ = group.group_id_;
  automatic.transition_id_ = {70};
  automatic.trigger_reason_ = MetaAutomaticFailoverReason::kSessionMissing;
  automatic.suspect_duration_ms_ = 5000;
  automatic.expected_owner_node_id_ = group.before_.owner_;
  automatic.expected_owner_assignment_id_ = group.owner_assignment_;
  automatic.expected_membership_revision_ = group.membership_revision_;
  automatic.expected_group_term_ = group.before_.group_term_;
  automatic.target_term_ = group.before_.group_term_ + 1;
  automatic.expected_population_manifest_revision_ =
      group.before_.population_manifest_revision_;
  automatic.expected_population_manifest_digest_ =
      group.before_.population_manifest_digest_;
  automatic.expected_partition_replication_epoch_ =
      group.before_.partition_replication_epoch_;

  // Admit an automatic Begin before a move but delay its Raft append.
  // The first iteration carries tag 31, subsequent evidence uses tag 42.
  auto begin = first;
  for (std::uint64_t seq : {1u, 2u}) {
    const auto queued = EncodeMetaCommand(automatic);
    ASSERT_TRUE(queued.ok()) << queued.status();
    const auto old = DecodeMetaCommand(*queued);
    ASSERT_TRUE(old.ok()) << old.status();
    EXPECT_EQ(MetaCommandTagOf(*old),
              seq == 1 ? MetaCommandTag::kBeginUncontrolledFailover
                       : MetaCommandTag::kBeginUncontrolledFailoverV2);
    Accept(begin);
    const auto submit_index = index_;
    const auto abort = AbortMove{{}, {}, begin.operation_id_, seq, 1, 1};
    Accept(abort);
    Accept(abort);
    Accept(ArchiveOperations{{}, {}, {submit_index}});
    Accept(PruneOperationArchive{{}, {}, {submit_index}});
    Restore();
    EXPECT_EQ(stores_.operation_.LastReleasedMoveSeq("a"), seq);
    EXPECT_EQ(stores_.operation_.LastReleasedMoveSeq("b"), seq);
    Reject(*old, "predates a slot move release");
    EXPECT_TRUE(stores_.topology_.AuthorityFor("a")->grant_.has_value());
    EXPECT_EQ(stores_.topology_.AuthorityFor("a")->group_term_, 1);
    automatic.expected_last_released_move_seq_ = seq;
    if (seq == 1) {
      begin = Begin();
      begin.operation_id_ = {43};
    }
  }
  const auto current =
      DecodeMetaCommand(EncodeMetaCommand(automatic).value()).value();
  const auto applied = Apply(current);
  ASSERT_EQ(applied.verdict_, MetaAuditVerdict::kAccepted) << applied.detail_;
  EXPECT_EQ(DecodeMetaApplyResult(EncodeMetaApplyResult(applied)).value(),
            applied);
  EXPECT_EQ(ApplyCommitted(stores_, index_, current, "operator", "now"),
            applied);
  EXPECT_EQ(stores_.topology_.AuthorityFor("a")->group_term_, 2);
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
  // The last move includes the Claim, barrier and Prepared index before
  // the empty archive count. None may be populated while still Reserved.
  constexpr std::size_t claim_bytes = 16 + 8 * sizeof(std::uint64_t) + 3 * 32;
  const auto claim = bytes.size() - sizeof(std::uint32_t) - claim_bytes;
  const auto marker = claim - sizeof(std::uint64_t);
  ASSERT_EQ(bytes[marker], 1);
  for (auto pos :
       {std::size_t{0}, std::size_t{2}, kind, offset,
        offset + encoded.size() - 1, phase, marker, claim, claim + 16,
        claim + 24, claim + 32, claim + 40, claim + 48, claim + 56, claim + 64,
        claim + 72, claim + 104, claim + 136, claim + 168}) {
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

TEST_F(SlotMoveTest, BudgetRejectionReplaysAfterBoundedAuditRotation) {
  const auto begin = Begin();
  ASSERT_NO_FATAL_FAILURE(FillSnapshotBudget(9000, &begin));
  const auto size = stores_.operation_.SerializedSize();
  const auto first = Apply(begin);
  ASSERT_EQ(first.verdict_, MetaAuditVerdict::kRejected);
  ASSERT_EQ(first.detail_, "slot move exceeds remaining snapshot budget");
  ASSERT_EQ(stores_.audit_.dropped_total(), 1);
  EXPECT_EQ(ApplyCommitted(stores_, index_, begin, "operator", "now"), first);
  EXPECT_EQ(stores_.audit_.dropped_total(), 1);
  EXPECT_EQ(stores_.operation_.SerializedSize(), size);
  EXPECT_FALSE(stores_.operation_.OperationKnown(kMoveId));
  EXPECT_FALSE(stores_.operation_.ActiveMove());
  EXPECT_EQ(stores_.operation_.ResizeHighWater(), 0);
  Accept(begin);
  EXPECT_EQ(stores_.operation_.ResizeHighWater(), 1);
  Accept(Abort());
}

TEST_F(SlotMoveTest, ClaimBudgetRejectionReplaysAfterBoundedAuditRotation) {
  const auto begin = Begin();
  Accept(begin);
  const AdvanceMoveClaim claim{{},
                               {},
                               kMoveId,
                               1,
                               1,
                               1,
                               MoveClaimStep::kClaiming,
                               begin.task_.target_.owner_assignment_,
                               704};
  ASSERT_NO_FATAL_FAILURE(FillSnapshotBudget(31600, nullptr));
  const auto first = Apply(claim);
  ASSERT_EQ(first.verdict_, MetaAuditVerdict::kRejected);
  ASSERT_EQ(first.detail_, "slot claim exceeds remaining snapshot budget");
  EXPECT_EQ(ApplyCommitted(stores_, index_, claim, "operator", "now"), first);
  EXPECT_EQ(stores_.audit_.dropped_total(), 1);
  EXPECT_EQ(stores_.operation_.FindOperation(kMoveId)->revision_, 1);
  Accept(claim);
  EXPECT_EQ(stores_.operation_.FindOperation(kMoveId)->claim_.claim_index_,
            index_);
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
