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

#include <cstdint>
#include <string>
#include <vector>

#include "lavik/meta/cluster_create.h"
#include "lavik/meta/hash.h"
#include "lavik/meta/slot_move.h"

namespace lavik::test {

inline meta::SlotMoveRequest SlotMoveExample() {
  return {"a",
          "b",
          {{8000, 8191}},
          1,
          1,
          {.max_batch_bytes_ = 1 << 20,
           .staging_bytes_ = 2 << 20,
           .log_bytes_ = 1 << 20,
           .bytes_per_second_ = 1 << 20,
           .max_clock_skew_ms_ = 50,
           .max_write_pause_ms_ = 3000,
           .max_retries_ = 0}};
}

// Exercise the same Genesis and two-Group anchors through direct apply and
// the on-disk Raft fixture. Each command carries an absolute topology epoch.
inline std::vector<meta::MetaCommand> SlotMoveClusterCommands() {
  using namespace lavik::meta;
  const std::string owner_a(40, 'a');
  const std::string owner_b(40, 'b');
  std::vector<MetaCommand> commands;
  std::uint64_t epoch = 0;
  ClusterCreateManifestV1 manifest;
  manifest.schema_version_ = 1;
  manifest.client_mode_ = ClientMode::kCluster;
  manifest.meta_members_ = {{1, "tcp://127.0.0.1:7101", "tcp://127.0.0.1:7301",
                             "tcp://127.0.0.1:7201"}};
  manifest.data_nodes_ = {{owner_a, "tcp://127.0.0.1:6379"},
                          {owner_b, "tcp://127.0.0.1:6380"}};
  manifest.groups_ = {{"a", owner_a, {}}, {"b", owner_b, {}}};
  manifest.slot_ranges_ = {{0, 8191, "a"}, {8192, 16383, "b"}};
  SubmitOperation root;
  root.operation_id_ = {1};
  root.kind_ = kMetaClusterCreateOperationKind;
  auto intent = EncodeClusterCreateRequest(manifest, root.operation_id_);
  root.intent_ = intent.value();
  root.intent_hash_ = MetaSha256(root.intent_);
  commands.emplace_back(root);
  commands.emplace_back(PutPolicy{
      {},
      {},
      std::string(kAutomaticUncontrolledFailoverPolicyId),
      1,
      R"({"kind":"automatic-uncontrolled-failover-v1","suspect_after_ms":5000})"});
  commands.emplace_back(
      PutPolicy{{},
                {},
                std::string(kAuthorityLeasePolicyId),
                1,
                R"({"kind":"authority-lease-v1","duration_ms":5000})"});
  commands.emplace_back(
      PutPolicy{{},
                {},
                std::string(kCandidateRecoveryPolicyId),
                1,
                R"({"kind":"candidate-recovery-v1","budget_ms":2000})"});

  SetSlotMap slots;
  for (std::size_t i = 0; i < 2; ++i) {
    const auto& node = manifest.data_nodes_[i];
    const auto& range = manifest.slot_ranges_[i];
    const auto& id = range.group_id_;
    commands.emplace_back(RegisterNode{{},
                                       {},
                                       node.node_id_,
                                       "lavik://node/" + node.node_id_,
                                       {node.client_endpoint_}});
    commands.emplace_back(CreateGroup{{}, {}, id, ++epoch});
    commands.emplace_back(AssignNodeToGroup{{},
                                            {},
                                            id,
                                            node.node_id_,
                                            {static_cast<std::uint8_t>(i + 1)},
                                            MetaNodeRole::kPrimary,
                                            1,
                                            ++epoch});
    PutPopulationManifest doc;
    for (std::uint32_t slot = range.first_; slot <= range.last_; ++slot)
      doc.entries_.push_back({slot, 1});
    doc.manifest_digest_ =
        MetaPopulationManifestStore::CanonicalDigest(doc.entries_);
    commands.emplace_back(doc);
    commands.emplace_back(SetGroupReplicationState{
        {}, {}, id, 0, {}, 1, doc.manifest_digest_, 0, 1, ++epoch});
    slots.ranges_.push_back({range.first_, range.last_, id});
  }
  slots.new_topology_epoch_ = ++epoch;
  commands.emplace_back(slots);
  for (const auto& group : manifest.groups_) {
    commands.emplace_back(BeginGroupTerm{{}, {}, group.group_id_, 0, 1});
    commands.emplace_back(ActivateAuthority{
        {}, {}, group.group_id_, 1, group.primary_node_id_, ++epoch});
  }
  CompleteOperation complete;
  complete.operation_id_ = root.operation_id_;
  complete.result_ = "cluster-created";
  commands.emplace_back(complete);
  return commands;
}

}  // namespace lavik::test
