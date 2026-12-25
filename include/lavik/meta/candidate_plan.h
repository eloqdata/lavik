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

#include "lavik/meta/observation_store.h"

namespace lavik::meta {

enum class CandidatePlanDisposition : std::uint8_t {
  kSelected,
  kGroupUnknown,
  kNoEligibleCandidates,
  kMultipleCompatibilityDomains,
};

enum class CandidateSelectionBasis : std::uint8_t {
  kUniqueGreatest,
  kEqualGreatestNodeTieBreak,
  kIncomparableEnvelopeDeficit,
};

// Immutable result of one internal failover-planning call. It is deliberately
// not an operation or RPC contract: the committed failover reconciler consumes
// the selected observation immediately and owns every later revalidation.
struct CandidatePlan {
  CandidatePlanDisposition disposition_ =
      CandidatePlanDisposition::kNoEligibleCandidates;
  std::optional<CandidateSelectionBasis> selection_basis_;
  std::optional<MetaCandidateProgressObs> selected_;
  // Node-sorted maximal candidates retained for diagnostics and audit input.
  std::vector<std::string> maximal_node_ids_;
};

// Returns the exact lineage domain in which this candidate's per-flow LSNs
// are comparable. Callers must only pass a validated typed observation.
MetaFailoverCompatibilityDomain CandidateCompatibilityDomain(
    const MetaCandidateProgressObs& candidate);

// Selects a completed replica population at one fixed receive-time cut. The
// selector depends only on committed group facts plus member-scoped semantic
// anchors and non-extendable observation TTLs; unrelated heartbeat traffic
// cannot invalidate or restart the calculation.
CandidatePlan CandidatePlanFor(std::string_view group_id,
                               const MetaCommittedFacts& facts,
                               const MetaObservationStore& observations,
                               std::int64_t now_unix_ms);

// Controlled failover compares only replicas copied from the exact current
// source incarnation. Other live domains are ignored, never compared by LSN.
CandidatePlan CandidatePlanForDomain(
    std::string_view group_id,
    const MetaFailoverCompatibilityDomain& required_domain,
    const MetaCommittedFacts& facts, const MetaObservationStore& observations,
    std::int64_t now_unix_ms);

// True for a population recovered from disk by a member that was away while the
// Owner served. Its proof covers what it holds, not the writes that it missed.
bool IsKnownStaleCandidate(const MetaCandidateProgressObs& candidate,
                           const MetaCommittedFacts& facts);

// Whether the best of these live automatic Candidates are all known to be
// stale. One that is behind another in the same source history does not count,
// because it lacks even more. False when there is no Candidate.
bool AllCandidatesKnownStale(std::vector<MetaCandidateProgressObs> candidates,
                             const MetaCommittedFacts& facts);

// Whether this member may be the operator-recovery Candidate of the Group now.
// Any eligible automatic Candidate excludes it, except that the committed Owner
// goes ahead of Candidates that are all known to be stale.
bool OperatorRecoveryAllowed(std::string_view group_id,
                             std::string_view node_id,
                             const MetaAssignmentId& assignment_id,
                             const MetaCommittedFacts& facts,
                             const MetaObservationStore& observations,
                             std::int64_t now_unix_ms);

// Uncontrolled failover considers compatibility domains newest source term
// first and falls back one exact domain at a time. Domains at the same term
// use canonical identity order, so every Meta leader makes the same choice.
// Known stale candidates are considered only when there is no other, or when
// the others are behind them in the same domain.
CandidatePlan UncontrolledCandidatePlanFor(
    std::string_view group_id, const MetaCommittedFacts& facts,
    const MetaObservationStore& observations, std::int64_t now_unix_ms,
    const std::optional<MetaFailoverCandidateAction>& excluded_action =
        std::nullopt);

}  // namespace lavik::meta
