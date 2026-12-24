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
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "lavik/meta/population_manifest_store.h"
#include "lavik/meta/topology_store.h"
#include "lavik/storage/slot_capture_plan.h"
#include "lavik/storage/slot_import.h"

namespace lavik::meta {

struct MetaStores;

struct SlotMoveRequest {
  std::string source_group_;
  std::string target_group_;
  std::vector<SlotMoveRange> ranges_;
  std::uint32_t source_copies_ = 0;
  std::uint32_t target_copies_ = 0;
  SlotMoveLimits limits_;
};

struct SlotMoveGroupView {
  std::optional<MetaTopologyGroupView> group_;
  std::optional<MetaGroupAuthorityView> authority_;
  std::optional<MetaPopulationManifestDocument> manifest_;
};

// An owned cut for planning. Only the two named Groups need member lists and
// documents. A full slot map detects unassigned slots outside the batch too.
struct SlotMoveView {
  std::uint64_t applied_index_ = 0;
  MetaClusterLifecycleState lifecycle_;
  std::uint64_t topology_epoch_ = 0;
  std::uint64_t resize_high_water_ = 0;
  std::uint64_t lease_policy_version_ = 0;
  std::vector<MetaSlotAssignment> slots_;
  SlotMoveGroupView source_;
  SlotMoveGroupView target_;
  std::vector<std::string> failover_intents_;
  std::optional<MetaOperationId> active_move_;
  bool conflicting_work_ = false;
};

// The preview documents are derived output. Only the bounded task and its
// digests enter the journal. Neither new document is installed by BeginMove.
struct SlotMovePlan {
  SlotMoveTask task_;
  MetaPopulationManifestDocument source_next_;
  MetaPopulationManifestDocument target_next_;
};

// Extract under the caller's committed-state lock or from immutable stores.
SlotMoveView ExtractSlotMoveView(const MetaStores& stores,
                                 const SlotMoveRequest& request,
                                 std::uint64_t applied_index);

// Normalize the request and derive both manifests without consuming a sequence.
absl::StatusOr<SlotMovePlan> BuildMovePlan(const SlotMoveView& view,
                                           const SlotMoveRequest& request);

// Check the approval against the committed cut. Recovery permits later
// unrelated epochs and emergency revocation, never an alternate grant.
absl::Status ValidateMoveApproval(const MetaStores& stores,
                                  const SlotMoveTask& task);
absl::Status ValidateRestoredMove(const MetaStores& stores);

// A stop is legal only on its named side, at its committed index. The
// controller checks the live session digest (and A receipt on B) before
// passing this work to Data. An emergency fence revokes the projection.
absl::StatusOr<storage::SlotBarrier> ProjectSlotBarrier(
    const MetaStores& stores, const MetaAssignmentId& assignment);

// Abort has no serving preconditions and must be able to overtake the
// original Claim.
struct SlotImportWork {
  storage::SlotImportClaim claim_;
  std::optional<storage::SlotImportView> view_;
  std::uint64_t abort_index_ = 0;
  // On Abort the original source and target both receive the durable
  // barrier. Neither needs to reconstruct the lost transfer session.
  storage::SlotBarrier barrier_{};
};

// Project from a single immutable cut. The caller supplies the assignment
// installed at the recipient, independently of the approved target.
absl::StatusOr<SlotImportWork> ProjectSlotImport(
    const MetaStores& stores, const MetaAssignmentId& local_assignment);

// Only a durable Claim receipt permits the source to begin copying.
// The projection binds both sides to the same ordered slots and decision.
absl::StatusOr<storage::SlotCapturePlan> ProjectSlotCapture(
    const MetaStores& stores, const MetaAssignmentId& local_assignment);

// Only the original pair of active grants permits a Claim or its ACK.
bool SlotMoveGrantsActive(const MetaStores& stores, const SlotMoveTask& task);

// The command and the durable operation intent share one bounded v1 encoding.
// Decode rejects malformed bytes. Semantic validation runs at apply/restore.
absl::StatusOr<std::string> EncodeSlotMoveTask(const SlotMoveTask& task);
absl::StatusOr<SlotMoveTask> DecodeSlotMoveTask(std::string_view bytes);

// Verify self-contained intent invariants even after old documents retire.
bool IsCanonicalSlotMoveTask(const SlotMoveTask& task);

// Bind the canonical approval to the client operation UUID for archived retry.
MetaHash256 SlotMoveIntentHash(const MetaOperationId& id,
                               std::string_view encoded_task);

}  // namespace lavik::meta
