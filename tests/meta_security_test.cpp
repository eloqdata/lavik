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

#include <sys/types.h>

#include <cstdint>
#include <limits>
#include <string>
#include <utility>
#include <vector>

#include "gtest/gtest.h"
#include "lavik/client_endpoint.h"
#include "lavik/meta/automatic_failover_detector.h"
#include "lavik/meta/commands.h"
#include "lavik/meta/ctl_server.h"
#include "lavik/meta/identity_store.h"
#include "lavik/meta/identity_verifier.h"

namespace {

constexpr std::string_view kNodeId = "0123456789abcdef0123456789abcdef01234567";

TEST(MetaClusterCreateStatus, DistinguishesUnobservedFromMissingSession) {
  using lavik::meta::detail::ClusterCreateMissingSessionBlocker;
  EXPECT_EQ(ClusterCreateMissingSessionBlocker(false, false),
            "data_unobserved");
  EXPECT_EQ(ClusterCreateMissingSessionBlocker(true, false),
            "data_session_missing");
  EXPECT_EQ(ClusterCreateMissingSessionBlocker(false, true),
            "data_session_missing");
}

TEST(MetaIdentitySecurity, ParsesCanonicalRoles) {
  auto node = lavik::meta::ParseMetaPrincipal(std::string("lavik://node/") +
                                              std::string(kNodeId));
  ASSERT_TRUE(node.ok()) << node.status();
  EXPECT_EQ(node->role_, lavik::meta::MetaPrincipalRole::kDataNode);
  EXPECT_EQ(node->subject_id_, kNodeId);

  auto member = lavik::meta::ParseMetaPrincipal("lavik://meta/17");
  ASSERT_TRUE(member.ok()) << member.status();
  EXPECT_EQ(member->role_, lavik::meta::MetaPrincipalRole::kMetaMember);
  EXPECT_EQ(member->subject_id_, "17");

  auto op = lavik::meta::ParseMetaPrincipal("lavik://operator/alice");
  ASSERT_TRUE(op.ok()) << op.status();
  EXPECT_EQ(op->role_, lavik::meta::MetaPrincipalRole::kOperator);
}

TEST(MetaIdentitySecurity, RejectsNonCanonicalPrincipals) {
  EXPECT_FALSE(lavik::meta::ParseMetaPrincipal(
                   "lavik://node/0123456789ABCDEF0123456789abcdef01234567")
                   .ok());
  EXPECT_FALSE(lavik::meta::ParseMetaPrincipal("lavik://meta/01").ok());
  EXPECT_FALSE(lavik::meta::ParseMetaPrincipal("lavik://operator/").ok());
  EXPECT_FALSE(lavik::meta::ParseMetaPrincipal("spiffe://node/1").ok());
}

TEST(MetaIdentitySecurity, CertificateMustCarryExactlyOneLavikPrincipal) {
  EXPECT_FALSE(lavik::meta::AuthenticateMetaUriSans({}).ok());
  EXPECT_FALSE(lavik::meta::AuthenticateMetaUriSans(
                   std::vector<std::string>{"spiffe://unrelated/service"})
                   .ok());
  EXPECT_FALSE(lavik::meta::AuthenticateMetaUriSans(
                   std::vector<std::string>{"lavik://meta/1", "lavik://meta/2"})
                   .ok());
  auto identity = lavik::meta::AuthenticateMetaUriSans(
      std::vector<std::string>{"spiffe://unrelated/service", "lavik://meta/2"});
  ASSERT_TRUE(identity.ok()) << identity.status();
  EXPECT_EQ(identity->principal_, "lavik://meta/2");
}

TEST(MetaIdentitySecurity, RaftPeerClaimMatchesPersistedMemberBinding) {
  const lavik::meta::MetaMemberIdentity member{
      2, "lavik://meta/2", "10.0.0.2:7300", "10.0.0.2:7200"};
  const std::vector<std::string> sans{"lavik://meta/2"};
  EXPECT_TRUE(
      lavik::meta::VerifyRaftPeerIdentity(2, sans, member.EncodeAux()).ok());
  EXPECT_FALSE(
      lavik::meta::VerifyRaftPeerIdentity(3, sans, member.EncodeAux()).ok());
  EXPECT_FALSE(
      lavik::meta::VerifyRaftPeerIdentity(
          2, std::vector<std::string>{"lavik://meta/3"}, member.EncodeAux())
          .ok());
  EXPECT_FALSE(
      lavik::meta::VerifyRaftPeerIdentity(2, sans, "lavik://meta/2").ok());
}

TEST(MetaIdentitySecurity, MemberDescriptorRoundTrips) {
  const lavik::meta::MetaMemberIdentity member{
      7, "lavik://meta/7", "10.0.0.7:7300", "10.0.0.7:7200"};
  auto decoded = lavik::meta::MetaMemberIdentity::DecodeAux(member.EncodeAux());
  ASSERT_TRUE(decoded.ok()) << decoded.status();
  EXPECT_EQ(*decoded, member);
  EXPECT_TRUE(member.EncodeAux().starts_with("LMI1|"));
  std::string unsupported = member.EncodeAux();
  unsupported[3] = '2';
  EXPECT_FALSE(lavik::meta::MetaMemberIdentity::DecodeAux(unsupported).ok());
  EXPECT_FALSE(
      lavik::meta::MetaMemberIdentity::DecodeAux("LMI1|7|lavik://meta/7").ok());
}

TEST(MetaIdentitySecurity, MemberDescriptorRejectsMissingOrNoncanonicalFields) {
  for (const lavik::meta::MetaMemberIdentity& invalid : {
           lavik::meta::MetaMemberIdentity{7, "lavik://meta/8", "10.0.0.7:7300",
                                           "10.0.0.7:7200"},
           lavik::meta::MetaMemberIdentity{7, "lavik://meta/7", "",
                                           "10.0.0.7:7200"},
           lavik::meta::MetaMemberIdentity{7, "lavik://meta/7",
                                           "localhost:7300", "10.0.0.7:7200"},
           lavik::meta::MetaMemberIdentity{7, "lavik://meta/7", "10.0.0.7:7300",
                                           ""},
       }) {
    EXPECT_FALSE(
        lavik::meta::MetaMemberIdentity::DecodeAux(invalid.EncodeAux()).ok());
  }
}

TEST(MetaIdentitySecurity, RbacKeepsDataNodeAtItsObservationBoundary) {
  auto node = lavik::meta::ParseMetaPrincipal(std::string("lavik://node/") +
                                              std::string(kNodeId));
  ASSERT_TRUE(node.ok());
  EXPECT_TRUE(lavik::meta::AuthorizeMetaAccess(
                  *node, lavik::meta::MetaAccess::kObservationWrite, kNodeId)
                  .ok());
  EXPECT_FALSE(lavik::meta::AuthorizeMetaAccess(
                   *node, lavik::meta::MetaAccess::kObservationWrite,
                   "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
                   .ok());
  EXPECT_FALSE(lavik::meta::AuthorizeMetaAccess(
                   *node, lavik::meta::MetaAccess::kPrivileged)
                   .ok());

  auto op = lavik::meta::ParseMetaPrincipal("lavik://operator/alice");
  ASSERT_TRUE(op.ok());
  EXPECT_TRUE(lavik::meta::AuthorizeMetaAccess(
                  *op, lavik::meta::MetaAccess::kPrivileged)
                  .ok());
}

TEST(MetaIdentitySecurity, UnixPeerMustBeOnTheExplicitUidAllowlist) {
  const std::vector<uid_t> allowed{1000, 1002};
  auto operator_identity =
      lavik::meta::AuthenticateLocalOperator(/*peer_uid=*/1002, allowed);
  ASSERT_TRUE(operator_identity.ok()) << operator_identity.status();
  EXPECT_EQ(operator_identity->role_,
            lavik::meta::MetaPrincipalRole::kOperator);
  EXPECT_EQ(operator_identity->principal_, "lavik://operator/uid-1002");

  auto rejected =
      lavik::meta::AuthenticateLocalOperator(/*peer_uid=*/1001, allowed);
  ASSERT_FALSE(rejected.ok());
  EXPECT_EQ(rejected.status().code(), absl::StatusCode::kPermissionDenied);
}

TEST(MetaIdentitySecurity, TcpAdminSupportsPlaintextOrCompleteMtls) {
  lavik::meta::MetaCtlServerOptions options;
  options.transport_ =
      lavik::meta::MetaCtlServerOptions::Transport::kTcpPlaintext;
  options.bind_host_ = "127.0.0.1";
  options.port_ = 9000;
  options.local_ctl_endpoint_ = "127.0.0.1:9000";
  EXPECT_TRUE(lavik::meta::MetaCtlServer::ValidateOptions(options).ok());

  options.tls_ca_cert_file_ = "ca.pem";
  EXPECT_FALSE(lavik::meta::MetaCtlServer::ValidateOptions(options).ok());
  options.tls_cert_file_ = "server.pem";
  options.tls_key_file_ = "server.key";
  EXPECT_FALSE(lavik::meta::MetaCtlServer::ValidateOptions(options).ok());

  options.transport_ = lavik::meta::MetaCtlServerOptions::Transport::kTcpMtls;
  EXPECT_TRUE(lavik::meta::MetaCtlServer::ValidateOptions(options).ok());
  options.bind_host_ = "0.0.0.0";
  EXPECT_FALSE(lavik::meta::MetaCtlServer::ValidateOptions(options).ok());
  options.bind_host_ = "::";
  EXPECT_FALSE(lavik::meta::MetaCtlServer::ValidateOptions(options).ok());
  options.bind_host_ = "127.0.0.1";
  options.local_ctl_endpoint_ = "127.0.0.1:9001";
  EXPECT_FALSE(lavik::meta::MetaCtlServer::ValidateOptions(options).ok());
}

TEST(MetaIdentitySecurity, UnixAdminRequiresPathAndExplicitUid) {
  lavik::meta::MetaCtlServerOptions options;
  options.unix_socket_path_ = "/run/lavik/meta.sock";
  EXPECT_FALSE(lavik::meta::MetaCtlServer::ValidateOptions(options).ok());
  options.allowed_uids_.push_back(1000);
  EXPECT_TRUE(lavik::meta::MetaCtlServer::ValidateOptions(options).ok());
}

TEST(MetaCtlPolicyAdmin, PolicyVersionRequiresCanonicalPositiveDecimal) {
  std::uint64_t version = 0;
  EXPECT_TRUE(lavik::meta::detail::ParseAdminPolicyVersion("1", &version));
  EXPECT_EQ(version, 1u);
  EXPECT_TRUE(lavik::meta::detail::ParseAdminPolicyVersion(
      "18446744073709551615", &version));
  EXPECT_EQ(version, std::numeric_limits<std::uint64_t>::max());

  EXPECT_FALSE(lavik::meta::detail::ParseAdminPolicyVersion("0", &version));
  EXPECT_FALSE(lavik::meta::detail::ParseAdminPolicyVersion("01", &version));
  EXPECT_FALSE(lavik::meta::detail::ParseAdminPolicyVersion("0001", &version));
  EXPECT_FALSE(lavik::meta::detail::ParseAdminPolicyVersion(
      "18446744073709551616", &version));
}

TEST(MetaClusterStatusServiceTest, EnforcesSingleFlightAndRetainedBudget) {
  lavik::meta::MetaClusterStatusService service;
  EXPECT_TRUE(service.TryBeginCapture());
  EXPECT_FALSE(service.TryBeginCapture());
  service.EndCapture();
  EXPECT_TRUE(service.TryBeginCapture());
  service.EndCapture();

  constexpr std::size_t kTwoHundredMiB = 200u << 20;
  constexpr std::size_t kOneHundredMiB = 100u << 20;
  EXPECT_TRUE(service.TryRetain(kTwoHundredMiB));
  EXPECT_FALSE(service.TryBeginCapture());
  EXPECT_FALSE(service.TryRetain(kOneHundredMiB));
  service.Release(kTwoHundredMiB);
  EXPECT_TRUE(service.TryRetain(kOneHundredMiB));
  service.Release(kOneHundredMiB);
}

TEST(MetaClusterStatusRuntimeTest, HealthLossBeforeAckRemainsEncodable) {
  namespace control = lavik::cluster::control;
  using namespace lavik::meta;
  const std::string node_id(kNodeId);
  control::WireId128 assignment{};
  assignment[0] = 1;
  MetaCommittedStatusView view;
  MetaCommittedStatusGroup group;
  group.topology_.group_id_ = "group-a";
  group.topology_.members_.push_back(
      {.node_id_ = node_id, .assignment_id_ = assignment});
  group.grant_.group_term_ = 4;
  group.grant_.grant_ = MetaActiveAuthorityView{.owner_ = node_id};
  view.groups_.push_back(std::move(group));
  const ClusterCaptureWireV1 capture{.responder_id_ = 1,
                                     .term_ = 7,
                                     .config_index_ = 8,
                                     .committed_index_ = 9,
                                     .topology_epoch_ = 3};
  MetaDataControlRuntimeNode runtime;
  runtime.node_id_ = node_id;
  runtime.boot_id_ = std::string(40, '2');
  runtime.leader_term_ = 7;
  runtime.health_ =
      control::HeartbeatHealth{.storage_ready = true, .population_ready = true};
  runtime.health_received_unix_ms_ = 1000;
  runtime.last_lease_decision_ =
      control::LeaseGranted{.leader_id = 1,
                            .raft_term = 7,
                            .data_boot_id = runtime.boot_id_,
                            .control_revision = runtime.control_revision_,
                            .group_id = "group-a",
                            .assignment_id = assignment,
                            .group_term = 4,
                            .granted_duration_ms = 500};
  runtime.lease_decision_written_unix_ms_ = 1001;
  auto observe = [&](std::int64_t now_unix_ms) {
    ClusterDataNodeWireV1 node{.node_id_ = node_id,
                               .role_ = ClusterDataNodeRole::kPrimary,
                               .group_id_ = "group-a",
                               .current_session_ = true,
                               .projection_current_ = true};
    ClusterStatusWireV1 status;
    status.capture_ = capture;
    detail::ApplyClusterRuntimeObservation(node, runtime, view, status,
                                           now_unix_ms, /*ttl_ms=*/500);
    return node;
  };
  EXPECT_EQ(observe(1001).lease_status_, ClusterLeaseStatus::kRecentlyGranted);
  auto expect_not_ready = [&](const ClusterDataNodeWireV1& node) {
    EXPECT_EQ(node.lease_status_, ClusterLeaseStatus::kUnknown);
    EXPECT_FALSE(node.population_current_);
    ClusterStatusWireV1 status;
    status.capture_ = capture;
    status.meta_available_ = true;
    status.meta_membership_stable_ = true;
    status.meta_members_.push_back({.server_id_ = 1, .is_leader_ = true});
    status.data_nodes_.push_back(node);
    status.groups_.push_back({.group_id_ = "group-a",
                              .term_ = 4,
                              .owner_node_id_ = node_id,
                              .effective_threshold_ms_ = 1'000});
    const auto encoded = EncodeClusterStatusReply(status);
    ASSERT_TRUE(encoded.ok()) << encoded.status();
    const auto decoded = DecodeClusterStatusReply(*encoded);
    ASSERT_TRUE(decoded.ok()) << decoded.status();
    EXPECT_FALSE(decoded->cluster_ready_);
  };

  // These snapshots fall between receiving new health and finishing its Ack.
  // The previous granted decision is still present in each captured runtime.
  for (const auto health : {control::HeartbeatHealth{.storage_ready = false,
                                                     .population_ready = true},
                            control::HeartbeatHealth{.storage_ready = true,
                                                     .population_ready = false},
                            control::HeartbeatHealth{.storage_ready = true,
                                                     .population_ready = true,
                                                     .draining = true}}) {
    runtime.health_ = health;
    runtime.health_received_unix_ms_ = 1002;
    expect_not_ready(observe(1002));
  }
  // Ack completion can be newer than the health receipt. Health expiration
  // must also suppress the grant while its own freshness window still holds.
  runtime.health_ =
      control::HeartbeatHealth{.storage_ready = true, .population_ready = true};
  runtime.health_received_unix_ms_ = 1000;
  expect_not_ready(observe(1501));
}

TEST(MetaClusterStatusRuntimeTest, StorageStallRequiresRecentHeartbeat) {
  namespace control = lavik::cluster::control;
  using namespace lavik::meta;
  MetaDataControlRuntimeNode runtime;
  runtime.health_ = control::HeartbeatHealth{
      .storage_ready = false,
      .summary = std::string(control::kStorageStalledSummary) + "2300"};
  runtime.health_received_unix_ms_ = 1000;
  auto observe = [&](std::int64_t now_unix_ms) {
    ClusterStatusWireV1 status;
    ClusterDataNodeWireV1 node{.node_id_ = std::string(kNodeId)};
    detail::ApplyClusterRuntimeObservation(node, runtime, {}, status,
                                           now_unix_ms, /*ttl_ms=*/500);
    EXPECT_FALSE(node.health_fresh_);
    return status;
  };
  EXPECT_TRUE(observe(999).blockers_.empty());
  const auto current = observe(1500);
  ASSERT_EQ(current.blockers_.size(), 1u);
  EXPECT_EQ(current.blockers_.front().code_, "node_storage_stalled");
  EXPECT_EQ(current.blockers_.front().detail_, "oldest_device_write_ms=2300");
  EXPECT_TRUE(observe(1501).blockers_.empty());
}

TEST(MetaClusterStatusBracketTest, RejectsEveryMixedAuthorityCut) {
  using lavik::meta::detail::IsStableClusterStatusBracket;
  using lavik::meta::detail::MetaClusterStatusBracket;
  MetaClusterStatusBracket before{
      .is_leader_ = true,
      .leader_alive_ = true,
      .term_ = 5,
      .config_index_ = 11,
      .config_server_ids_ = {1, 2, 3},
      .active_meta_members_ =
          {
              {.server_id_ = 1,
               .principal_ = "lavik://meta/1",
               .data_control_endpoint_ = "127.0.0.1:7001",
               .ctl_endpoint_ = "127.0.0.1:7101"},
          },
      .leadership_ = {.leader_term_ = 5,
                      .leader_authority_eligible_ = true,
                      .leader_authority_eligibility_revision_ = 9},
  };
  EXPECT_TRUE(IsStableClusterStatusBracket(before, before));

  // A stable old runtime cut is still invalid under a newer Raft term.
  auto mismatched = before;
  ++mismatched.term_;
  EXPECT_FALSE(IsStableClusterStatusBracket(mismatched, mismatched));

  auto expect_changed = [&](auto mutate) {
    MetaClusterStatusBracket after = before;
    mutate(after);
    EXPECT_FALSE(IsStableClusterStatusBracket(before, after));
  };
  expect_changed([](auto& value) { value.is_leader_ = false; });
  expect_changed([](auto& value) { value.leader_alive_ = false; });
  expect_changed([](auto& value) { ++value.term_; });
  expect_changed([](auto& value) { ++value.config_index_; });
  expect_changed([](auto& value) { value.config_server_ids_.pop_back(); });
  expect_changed([](auto& value) {
    value.active_meta_members_.front().ctl_endpoint_ = "127.0.0.1:7199";
  });
  expect_changed([](auto& value) { ++value.leadership_.leader_term_; });
  expect_changed([](auto& value) {
    value.leadership_.leader_authority_eligible_ = false;
  });
  expect_changed([](auto& value) {
    ++value.leadership_.leader_authority_eligibility_revision_;
  });
}

TEST(MetaClusterStatusBracketTest,
     RejectsDetectorStateFromBeforeAnEligibilityAba) {
  lavik::meta::MetaDataControlRuntimeSnapshot runtime{
      .leader_term_ = 5,
      .leader_authority_eligible_ = true,
      .leader_authority_eligibility_revision_ = 3,
  };
  lavik::meta::MetaAutomaticFailoverDiagnosticsSnapshot detector{
      .leader_term_ = 5,
      .leader_authority_eligibility_revision_ = 1,
      .evaluated_applied_index_ = 17,
  };
  EXPECT_FALSE(lavik::meta::detail::IsCurrentAutomaticFailoverDiagnostics(
      runtime, detector, /*committed_applied_index=*/17));
  detector.leader_authority_eligibility_revision_ = 3;
  EXPECT_TRUE(lavik::meta::detail::IsCurrentAutomaticFailoverDiagnostics(
      runtime, detector, /*committed_applied_index=*/17));
  ++detector.evaluated_applied_index_;
  EXPECT_FALSE(lavik::meta::detail::IsCurrentAutomaticFailoverDiagnostics(
      runtime, detector, /*committed_applied_index=*/17));
}

TEST(MetaIdentitySecurity, RegistrationRejectsPrincipalForAnotherNode) {
  lavik::meta::MetaIdentityStore store;
  lavik::meta::RegisterNode command;
  command.node_id_ = std::string(kNodeId);
  command.principal_ = "lavik://node/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
  EXPECT_FALSE(store.Apply(command).ok());
  EXPECT_EQ(store.NodeCount(), 0);
}

TEST(MetaIdentitySecurity,
     MetaMemberBindingIsCommittedAndRetirementIsTerminal) {
  lavik::meta::MetaIdentityStore store;
  lavik::meta::BindMetaMember bind;
  bind.server_id_ = 7;
  bind.principal_ = "lavik://meta/7";
  bind.data_control_endpoint_ = "10.0.0.7:7100";
  bind.ctl_endpoint_ = "10.0.0.7:7200";
  ASSERT_TRUE(store.Apply(bind).ok());

  auto member = store.FindMetaMember(7);
  ASSERT_TRUE(member.has_value());
  EXPECT_EQ(member->principal_, "lavik://meta/7");
  EXPECT_EQ(member->data_control_endpoint_, "10.0.0.7:7100");
  EXPECT_EQ(member->ctl_endpoint_, std::optional<std::string>("10.0.0.7:7200"));
  EXPECT_FALSE(member->retired_);
  EXPECT_TRUE(store.Apply(bind).ok());

  lavik::meta::RetireMetaMember retire;
  retire.server_id_ = 7;
  ASSERT_TRUE(store.Apply(retire).ok());
  member = store.FindMetaMember(7);
  ASSERT_TRUE(member.has_value());
  EXPECT_TRUE(member->retired_);
  EXPECT_TRUE(store.Apply(retire).ok());

  EXPECT_FALSE(store.Apply(bind).ok());
  lavik::meta::BindMetaMember reused = bind;
  reused.server_id_ = 8;
  EXPECT_FALSE(store.Apply(reused).ok());
}

TEST(MetaIdentitySecurity, MetaMemberBindingSurvivesSnapshotRoundTrip) {
  lavik::meta::MetaIdentityStore store;
  lavik::meta::BindMetaMember bind;
  bind.server_id_ = 3;
  bind.principal_ = "lavik://meta/3";
  bind.data_control_endpoint_ = "10.0.0.3:7100";
  bind.ctl_endpoint_ = "10.0.0.3:7200";
  ASSERT_TRUE(store.Apply(bind).ok());

  auto restored =
      lavik::meta::MetaIdentityStore::Deserialize(store.Serialize());
  ASSERT_TRUE(restored.ok()) << restored.status();
  EXPECT_EQ(restored->FindMetaMember(3), store.FindMetaMember(3));
}

TEST(MetaIdentitySecurity, SentinelAddressIsDurableAndImmutable) {
  lavik::meta::MetaIdentityStore store;
  lavik::meta::BindMetaMember bind;
  bind.server_id_ = 3;
  bind.principal_ = "lavik://meta/3";
  bind.data_control_endpoint_ = "10.0.0.3:7100";
  bind.ctl_endpoint_ = "10.0.0.3:7200";
  bind.sentinel_endpoint_ = "10.0.0.3:26379";
  ASSERT_TRUE(store.Apply(bind).ok());
  auto restored =
      lavik::meta::MetaIdentityStore::Deserialize(store.Serialize());
  ASSERT_TRUE(restored.ok()) << restored.status();
  EXPECT_EQ(restored->FindMetaMember(3)->sentinel_endpoint_, "10.0.0.3:26379");
  bind.sentinel_endpoint_.clear();
  EXPECT_FALSE(restored->Apply(bind).ok());
  bind.sentinel_endpoint_ = "10.0.0.3:26380";
  EXPECT_FALSE(restored->Apply(bind).ok());
}

TEST(MetaIdentitySecurity,
     TaggedSentinelSurvivesRecoveryAndRejectsControlCollision) {
  for (const auto* address : {"10.0.0.3:26379", "tls://sentinel.example:26379",
                              "tcp://[2001:db8::3]:26379"}) {
    lavik::meta::MetaIdentityStore store;
    lavik::meta::BindMetaMember bind;
    bind.server_id_ = 3;
    bind.principal_ = "lavik://meta/3";
    bind.data_control_endpoint_ = "10.0.0.3:7100";
    bind.ctl_endpoint_ = "10.0.0.3:7200";
    bind.sentinel_endpoint_ = address;
    ASSERT_TRUE(store.Apply(bind).ok());
    auto restored =
        lavik::meta::MetaIdentityStore::Deserialize(store.Serialize());
    ASSERT_TRUE(restored.ok()) << restored.status();
    EXPECT_EQ(restored->Serialize(), store.Serialize());
    EXPECT_TRUE(restored->Apply(bind).ok());
    EXPECT_EQ(restored->FindMetaMember(3)->sentinel_endpoint_, address);
  }
  lavik::meta::MetaIdentityStore store;
  lavik::meta::BindMetaMember bind;
  bind.server_id_ = 3;
  bind.principal_ = "lavik://meta/3";
  bind.data_control_endpoint_ = "10.0.0.3:7100";
  bind.sentinel_endpoint_ = "tls://10.0.0.3:7100";
  EXPECT_FALSE(store.Apply(bind).ok());
}

TEST(MetaIdentitySecurity, SoleMemberCtlEndpointCanOnlyBeCompletedOnce) {
  lavik::meta::MetaIdentityStore store;
  lavik::meta::BindMetaMember bind;
  bind.server_id_ = 1;
  bind.principal_ = "lavik://meta/1";
  bind.data_control_endpoint_ = "10.0.0.1:7100";
  ASSERT_TRUE(store.Apply(bind).ok());

  bind.ctl_endpoint_ = "10.0.0.1:7200";
  ASSERT_TRUE(store.Apply(bind).ok());
  ASSERT_TRUE(store.FindMetaMember(1).has_value());
  EXPECT_EQ(store.FindMetaMember(1)->ctl_endpoint_, bind.ctl_endpoint_);

  bind.ctl_endpoint_ = "10.0.0.1:7300";
  EXPECT_FALSE(store.Apply(bind).ok());
  EXPECT_EQ(store.FindMetaMember(1)->ctl_endpoint_,
            std::optional<std::string>("10.0.0.1:7200"));
}

}  // namespace

TEST(ClientEndpoint, ConcreteRoutesAndDeterministicNormalization) {
  EXPECT_FALSE(
      lavik::ParseClientEndpoint("tls://" + std::string(250, 'a') + ":26379"));
  for (const auto* text : {"127.0.0.1:26379", "tcp://[2001:db8::1]:80",
                           "tls://data.example:443", "tls://localhost:6380"}) {
    const auto endpoint = lavik::ParseClientEndpoint(text);
    ASSERT_TRUE(endpoint.has_value()) << text;
    EXPECT_EQ(lavik::FormatClientEndpoint(*endpoint, true), text);
  }
  EXPECT_EQ(lavik::CanonicalClientEndpoint("tls://DATA.Example:443"),
            "tls://data.example:443");
  for (const auto* text :
       {"0.0.0.0:1", "[::]:1", "[::ffff:0.0.0.0]:1", "tls://foo..:1",
        "tls://foo..bar:1", "tls://foo:0", "tls://foo:65536",
        "tcp://tls://foo:1", "https://foo:1", "123.456:1"})
    EXPECT_FALSE(lavik::ParseClientEndpoint(text)) << text;
}
