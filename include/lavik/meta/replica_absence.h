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
#include <map>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "lavik/meta/observation_facts_view.h"
#include "lavik/meta/observation_store.h"
#include "lavik/meta/operation_store.h"

namespace lavik::meta {

// The absence record of a Group lists the member assignments that were not
// following the Owner while the Owner served. Such a member can return with a
// valid Clean Shutdown Proof and still miss acknowledged writes, which its own
// progress cannot show. The record lets every later leader know that.
//
// It is one ordinary operation per Group, written only when the first member
// is away. Members of the previous version apply, snapshot and restore it like
// any other operation and give it no meaning, so it needs no format change.
inline constexpr std::string_view kReplicaAbsenceOperationKind =
    "replica-absence-v1";

MetaOperationId ReplicaAbsenceOperationId(std::string_view group_id);

// The sorted assignment ids one after another.
std::string EncodeReplicaAbsence(const std::vector<MetaAssignmentId>& away);
// An operation with other content is not a record and lists nobody.
std::vector<MetaAssignmentId> DecodeReplicaAbsence(
    const std::optional<MetaOperationRecord>& operation,
    std::string_view group_id);

// Fills away_replicas_ of one Group from its record in the same committed cut.
void JoinReplicaAbsence(const MetaOperationStore& operations,
                        std::string_view group_id,
                        std::vector<MetaObservationGroupFacts>& groups);

// Leader-local timing that turns observations of one Group into its absence
// record. Used by one worker.
class MetaReplicaAbsenceTracker {
 public:
  // Reconnects and missed heartbeats are shorter than this and leave no trace.
  static constexpr std::uint64_t kAwayAfterMs = 1000;

  // Returns the sorted record that must replace `committed`, or nullopt when
  // it is right. The caller has just seen the Owner serviceable. A new leader
  // can see the Owner before its replicas and list one too many for a moment;
  // that has no effect, because only populations from disk are compared.
  std::optional<std::vector<MetaAssignmentId>> Update(
      std::string_view group_id, const MetaObservationFactsView& facts,
      const std::vector<MetaAssignmentId>& committed,
      const MetaObservationStore& observations, std::int64_t now_unix_ms,
      std::uint64_t now_steady_ms);
  // The Owner is not known to serve, so nobody misses writes now.
  void Reset(std::string_view group_id);
  void Clear() { away_since_.clear(); }

 private:
  std::map<std::string, std::map<MetaAssignmentId, std::uint64_t>, std::less<>>
      away_since_;
};

}  // namespace lavik::meta
