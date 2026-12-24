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

#include <gtest/gtest.h>

#include <memory>
#include <string>
#include <vector>

#include "lavik/meta/hash.h"
#include "lavik/meta/replica_absence.h"
#include "lavik/meta/state_machine.h"
#include "support/meta_stores.h"

namespace lavik::meta {
namespace {

template <std::size_t N>
std::array<std::uint8_t, N> Bytes(std::uint8_t value) {
  std::array<std::uint8_t, N> result{};
  result.fill(value);
  return result;
}

// Owner "1.." with replicas "2.." and "3.." in one granted Group.
class MetaReplicaAbsenceTest : public ::testing::Test {
 protected:
  void SetUp() override {
    for (int index = 0; index < 3; ++index) {
      RegisterNode node;
      node.node_id_ = Node(index);
      node.principal_ = "lavik://node/" + node.node_id_;
      node.endpoints_ = {"tcp://127.0.0.1:" + std::to_string(6379 + index)};
      node.role_ = index == 0 ? MetaNodeRole::kPrimary : MetaNodeRole::kReplica;
      Accept(node);
    }
    CreateGroup group;
    group.group_id_ = "g1";
    group.new_topology_epoch_ = 1;
    Accept(group);
    for (int index = 0; index < 3; ++index) {
      AssignNodeToGroup assign;
      assign.group_id_ = "g1";
      assign.node_id_ = Node(index);
      assign.assignment_id_ = Assignment(index);
      assign.role_ =
          index == 0 ? MetaNodeRole::kPrimary : MetaNodeRole::kReplica;
      assign.expected_revision_ = index + 1;
      assign.new_topology_epoch_ = index + 2;
      Accept(assign);
    }
    PutPolicy lease;
    lease.policy_id_ = std::string(kAuthorityLeasePolicyId);
    lease.version_ = 1;
    lease.content_ = R"({"kind":"authority-lease-v1","duration_ms":5000})";
    Accept(lease);
    BeginGroupTerm term;
    term.group_id_ = "g1";
    term.new_term_ = 1;
    Accept(term);
    ActivateAuthority activate;
    activate.group_id_ = "g1";
    activate.expected_term_ = 1;
    activate.new_owner_ = Node(0);
    activate.new_topology_epoch_ = 5;
    Accept(activate);
    ASSERT_TRUE(
        observations_.AdoptSession({Node(0), Boot(0), 1}, 0, Bytes<20>(0x41))
            .ok());
  }

  static std::string Node(int index) {
    return std::string(40, static_cast<char>('1' + index));
  }
  static MetaAssignmentId Assignment(int index) {
    return Bytes<16>(static_cast<std::uint8_t>(0x21 + index));
  }
  static MetaBootIncarnation Boot(int index) {
    return Bytes<20>(static_cast<std::uint8_t>(0x31 + index));
  }

  template <typename Command>
  void Accept(Command command) {
    command.request_id_ = Bytes<16>(static_cast<std::uint8_t>(next_index_));
    const auto applied = ApplyCommitted(stores_, next_index_++, command,
                                        "lavik://test/replica-absence", "");
    ASSERT_EQ(applied.verdict_, MetaAuditVerdict::kAccepted) << applied.detail_;
  }

  void Report(int index, std::int64_t now, bool recovered = false,
              std::uint8_t history = 0x41) {
    const MetaObservationIdentity identity{Node(index), Boot(index), 1};
    if (!observations_.CurrentGeneration(Node(index))) {
      ASSERT_TRUE(
          observations_.AdoptSession(identity, now, Bytes<20>(0x43)).ok());
    }
    MetaCandidateProgressObs progress;
    progress.node_id_ = Node(index);
    progress.boot_incarnation_ = Boot(index);
    progress.session_generation_ = 1;
    progress.group_id_ = "g1";
    progress.assignment_id_ = Assignment(index);
    progress.group_term_ = 1;
    progress.replication_history_id_ = Bytes<20>(0x43);
    progress.source_group_term_ = 1;
    progress.source_node_id_ = Node(0);
    progress.source_assignment_id_ = Assignment(0);
    progress.source_boot_incarnation_ = Boot(0);
    progress.source_replication_history_id_ = Bytes<20>(history);
    progress.applied_next_lsns_ = {10};
    progress.storage_ready_ = true;
    progress.population_ready_ = true;
    progress.recovered_ = recovered;
    const auto status = observations_.Ingest(
        {identity, progress}, StoredFactsTestAdapter(stores_), now);
    ASSERT_TRUE(status.ok()) << status;
  }

  // The committed facts of a leader that restored this state from a snapshot.
  MetaObservationFactsView Facts() {
    auto machine = MetaStateMachine::Open("");
    EXPECT_TRUE(machine.ok());
    auto image = stores_.Serialize();
    EXPECT_TRUE(image.ok());
    EXPECT_TRUE((*machine)->Install(next_index_ - 1, *image).ok());
    return (*machine)->CapturePromote("g1").facts_;
  }

  std::optional<std::vector<MetaAssignmentId>> Update(
      std::int64_t now, const std::vector<MetaAssignmentId>& committed = {}) {
    return tracker_.Update("g1", Facts(), committed, observations_, now,
                           static_cast<std::uint64_t>(now));
  }

  MetaStores stores_;
  MetaObservationStore observations_;
  MetaReplicaAbsenceTracker tracker_;
  std::uint64_t next_index_ = 1;
};

TEST_F(MetaReplicaAbsenceTest, FollowersLeaveNoRecord) {
  for (std::int64_t now = 1000; now <= 5000; now += 500) {
    Report(1, now);
    Report(2, now);
    EXPECT_FALSE(Update(now).has_value());
  }
}

TEST_F(MetaReplicaAbsenceTest, RecordsAMemberOnceItIsAwayLongEnough) {
  Report(1, 1000);
  EXPECT_FALSE(Update(1000).has_value());
  Report(1, 1999);
  EXPECT_FALSE(Update(1999).has_value());
  EXPECT_EQ(Update(2000), std::vector{Assignment(2)});
  EXPECT_FALSE(Update(2100, {Assignment(2)}).has_value());

  // It is back online, and at once no longer listed.
  Report(2, 2200);
  EXPECT_EQ(Update(2200, {Assignment(2)}), std::vector<MetaAssignmentId>{});
}

TEST_F(MetaReplicaAbsenceTest, RecoveredOrForeignProgressIsNotFollowing) {
  Report(1, 1000, /*recovered=*/true);
  Report(2, 1000, /*recovered=*/false, /*history=*/0x42);
  EXPECT_FALSE(Update(1000).has_value());
  EXPECT_EQ(Update(2000), (std::vector{Assignment(1), Assignment(2)}));
}

TEST_F(MetaReplicaAbsenceTest, DisconnectEndsFollowingAtOnce) {
  Report(1, 1000);
  Report(2, 1000);
  EXPECT_FALSE(Update(1000).has_value());
  observations_.InvalidateCandidateOnDisconnect({Node(1), Boot(1), 1}, 1001);
  EXPECT_FALSE(Update(1001).has_value());
  EXPECT_EQ(Update(2001), std::vector{Assignment(1)});
}

TEST_F(MetaReplicaAbsenceTest, OwnerThatDoesNotServeStopsTheClock) {
  EXPECT_FALSE(Update(1000).has_value());
  tracker_.Reset("g1");
  EXPECT_FALSE(Update(1999).has_value());
  EXPECT_FALSE(Update(2998).has_value());
  EXPECT_TRUE(Update(2999).has_value());
}

TEST_F(MetaReplicaAbsenceTest, CommittedRecordReachesTheCandidateFacts) {
  EXPECT_FALSE(Facts().MissedOwnerWrites("g1", Node(2), Assignment(2)));

  SubmitOperation submit;
  submit.operation_id_ = ReplicaAbsenceOperationId("g1");
  submit.kind_ = std::string(kReplicaAbsenceOperationKind);
  submit.intent_ = "g1";
  submit.intent_hash_ = MetaSha256("g1");
  Accept(submit);
  EXPECT_FALSE(Facts().MissedOwnerWrites("g1", Node(2), Assignment(2)));

  TransitionOperationPhase phase;
  phase.operation_id_ = submit.operation_id_;
  // The Owner is never behind itself, even if an old record names it.
  phase.kind_phase_blob_ = EncodeReplicaAbsence({Assignment(0), Assignment(2)});
  Accept(phase);
  EXPECT_TRUE(Facts().MissedOwnerWrites("g1", Node(2), Assignment(2)));
  EXPECT_FALSE(Facts().MissedOwnerWrites("g1", Node(1), Assignment(1)));
  EXPECT_FALSE(Facts().MissedOwnerWrites("g1", Node(0), Assignment(0)));
  EXPECT_FALSE(Facts().MissedOwnerWrites("g2", Node(2), Assignment(2)));

  // An operator of a previous version can still abort it like any operation.
  AbortOperation abort;
  abort.operation_id_ = submit.operation_id_;
  abort.expected_revision_ = 1;
  Accept(abort);
  EXPECT_FALSE(Facts().MissedOwnerWrites("g1", Node(2), Assignment(2)));
}

TEST_F(MetaReplicaAbsenceTest, ForeignContentIsNotARecord) {
  MetaOperationRecord record;
  record.kind_ = std::string(kReplicaAbsenceOperationKind);
  record.intent_ = "g1";
  record.kind_phase_blob_ = EncodeReplicaAbsence({Assignment(1)});
  EXPECT_EQ(DecodeReplicaAbsence(record, "g1"), std::vector{Assignment(1)});
  EXPECT_TRUE(DecodeReplicaAbsence(record, "g2").empty());
  EXPECT_TRUE(DecodeReplicaAbsence(std::nullopt, "g1").empty());
  record.kind_phase_blob_.pop_back();
  EXPECT_TRUE(DecodeReplicaAbsence(record, "g1").empty());
}

}  // namespace
}  // namespace lavik::meta
