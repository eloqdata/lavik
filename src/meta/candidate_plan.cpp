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

#include "lavik/meta/candidate_plan.h"

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <tuple>
#include <utility>
#include <vector>

#include "absl/numeric/int128.h"

namespace lavik::meta {
namespace {

bool DomainCanonicalLess(const MetaFailoverCompatibilityDomain& left,
                         const MetaFailoverCompatibilityDomain& right) {
  return std::tie(left.source_group_term_, left.source_node_id_,
                  left.source_assignment_id_, left.source_boot_id_,
                  left.source_history_id_, left.flow_count_) <
         std::tie(right.source_group_term_, right.source_node_id_,
                  right.source_assignment_id_, right.source_boot_id_,
                  right.source_history_id_, right.flow_count_);
}

bool NewestDomainFirst(const MetaFailoverCompatibilityDomain& left,
                       const MetaFailoverCompatibilityDomain& right) {
  if (left.source_group_term_ != right.source_group_term_) {
    return left.source_group_term_ > right.source_group_term_;
  }
  return DomainCanonicalLess(left, right);
}

bool StrictlyDominates(const MetaCandidateProgressObs& left,
                       const MetaCandidateProgressObs& right) {
  bool greater = false;
  for (std::size_t flow = 0; flow < left.applied_next_lsns_.size(); ++flow) {
    if (left.applied_next_lsns_[flow] < right.applied_next_lsns_[flow]) {
      return false;
    }
    greater = greater ||
              left.applied_next_lsns_[flow] > right.applied_next_lsns_[flow];
  }
  return greater;
}

// Positions in one source history are comparable whatever the absence record
// says, so a candidate behind another one of its own domain is never the best.
void EraseDominated(std::vector<MetaCandidateProgressObs>& candidates) {
  std::vector<MetaCandidateProgressObs> kept;
  kept.reserve(candidates.size());
  for (const auto& candidate : candidates) {
    const auto domain = CandidateCompatibilityDomain(candidate);
    if (std::ranges::none_of(candidates, [&](const auto& other) {
          return CandidateCompatibilityDomain(other) == domain &&
                 StrictlyDominates(other, candidate);
        })) {
      kept.push_back(candidate);
    }
  }
  candidates = std::move(kept);
}

CandidatePlan SelectWithinDomain(
    std::vector<MetaCandidateProgressObs> candidates) {
  CandidatePlan plan;
  if (candidates.empty()) return plan;
  std::sort(candidates.begin(), candidates.end(),
            [](const auto& left, const auto& right) {
              return left.node_id_ < right.node_id_;
            });

  std::vector<std::size_t> maximal;
  for (std::size_t candidate = 0; candidate < candidates.size(); ++candidate) {
    bool dominated = false;
    for (std::size_t other = 0; other < candidates.size(); ++other) {
      if (candidate != other &&
          StrictlyDominates(candidates[other], candidates[candidate])) {
        dominated = true;
        break;
      }
    }
    if (!dominated) maximal.push_back(candidate);
  }
  for (std::size_t index : maximal) {
    plan.maximal_node_ids_.push_back(candidates[index].node_id_);
  }

  std::size_t selected = maximal.front();
  if (maximal.size() == 1) {
    plan.selection_basis_ = CandidateSelectionBasis::kUniqueGreatest;
  } else {
    const bool equal =
        std::all_of(maximal.begin() + 1, maximal.end(), [&](std::size_t index) {
          return candidates[index].applied_next_lsns_ ==
                 candidates[maximal.front()].applied_next_lsns_;
        });
    if (equal) {
      // candidates and maximal are node-sorted, so the first is deterministic.
      plan.selection_basis_ =
          CandidateSelectionBasis::kEqualGreatestNodeTieBreak;
    } else {
      std::vector<std::uint64_t> envelope(
          candidates[selected].applied_next_lsns_.size(), 0);
      for (std::size_t index : maximal) {
        for (std::size_t flow = 0; flow < envelope.size(); ++flow) {
          envelope[flow] = std::max(envelope[flow],
                                    candidates[index].applied_next_lsns_[flow]);
        }
      }
      auto deficit = [&](std::size_t index) {
        absl::uint128 sum = 0;
        std::uint64_t maximum = 0;
        for (std::size_t flow = 0; flow < envelope.size(); ++flow) {
          const std::uint64_t item =
              envelope[flow] - candidates[index].applied_next_lsns_[flow];
          sum += item;
          maximum = std::max(maximum, item);
        }
        return std::tuple{sum, maximum, candidates[index].node_id_};
      };
      for (std::size_t index : maximal) {
        if (deficit(index) < deficit(selected)) selected = index;
      }
      plan.selection_basis_ =
          CandidateSelectionBasis::kIncomparableEnvelopeDeficit;
    }
  }
  plan.disposition_ = CandidatePlanDisposition::kSelected;
  plan.selected_ = std::move(candidates[selected]);
  return plan;
}

}  // namespace

MetaFailoverCompatibilityDomain CandidateCompatibilityDomain(
    const MetaCandidateProgressObs& candidate) {
  return {
      .source_group_term_ = candidate.source_group_term_,
      .source_node_id_ = candidate.source_node_id_,
      .source_assignment_id_ = candidate.source_assignment_id_,
      .source_boot_id_ = candidate.source_boot_incarnation_,
      .source_history_id_ = candidate.source_replication_history_id_,
      .flow_count_ =
          static_cast<std::uint32_t>(candidate.applied_next_lsns_.size()),
  };
}

CandidatePlan CandidatePlanFor(std::string_view group_id,
                               const MetaCommittedFacts& facts,
                               const MetaObservationStore& observations,
                               std::int64_t now_unix_ms) {
  CandidatePlan plan;
  if (facts.CurrentGroupTerm(group_id) == 0) {
    plan.disposition_ = CandidatePlanDisposition::kGroupUnknown;
    return plan;
  }

  std::vector<MetaCandidateProgressObs> candidates =
      observations.LiveCandidateProgressFor(group_id, facts, now_unix_ms);
  if (candidates.empty()) return plan;

  const MetaFailoverCompatibilityDomain domain =
      CandidateCompatibilityDomain(candidates.front());
  if (std::any_of(candidates.begin() + 1, candidates.end(),
                  [&](const auto& candidate) {
                    return CandidateCompatibilityDomain(candidate) != domain;
                  })) {
    plan.disposition_ = CandidatePlanDisposition::kMultipleCompatibilityDomains;
    return plan;
  }
  return SelectWithinDomain(std::move(candidates));
}

CandidatePlan CandidatePlanForDomain(
    std::string_view group_id,
    const MetaFailoverCompatibilityDomain& required_domain,
    const MetaCommittedFacts& facts, const MetaObservationStore& observations,
    std::int64_t now_unix_ms) {
  CandidatePlan plan;
  if (facts.CurrentGroupTerm(group_id) == 0) {
    plan.disposition_ = CandidatePlanDisposition::kGroupUnknown;
    return plan;
  }
  std::vector<MetaCandidateProgressObs> candidates =
      observations.LiveCandidateProgressFor(group_id, facts, now_unix_ms);
  std::erase_if(candidates, [&](const auto& candidate) {
    return CandidateCompatibilityDomain(candidate) != required_domain;
  });
  return SelectWithinDomain(std::move(candidates));
}

bool IsKnownStaleCandidate(const MetaCandidateProgressObs& candidate,
                           const MetaCommittedFacts& facts) {
  return candidate.recovered_ &&
         facts.MissedOwnerWrites(candidate.group_id_, candidate.node_id_,
                                 candidate.assignment_id_);
}

bool AllCandidatesKnownStale(std::vector<MetaCandidateProgressObs> candidates,
                             const MetaCommittedFacts& facts) {
  EraseDominated(candidates);
  return !candidates.empty() &&
         std::ranges::all_of(candidates, [&](const auto& candidate) {
           return IsKnownStaleCandidate(candidate, facts);
         });
}

bool OperatorRecoveryAllowed(std::string_view group_id,
                             std::string_view node_id,
                             const MetaAssignmentId& assignment_id,
                             const MetaCommittedFacts& facts,
                             const MetaObservationStore& observations,
                             std::int64_t now_unix_ms) {
  auto candidates =
      observations.LiveCandidateProgressFor(group_id, facts, now_unix_ms);
  return candidates.empty() ||
         (facts.IsOwnerAssignment(group_id, node_id, assignment_id) &&
          AllCandidatesKnownStale(std::move(candidates), facts));
}

CandidatePlan UncontrolledCandidatePlanFor(
    std::string_view group_id, const MetaCommittedFacts& facts,
    const MetaObservationStore& observations, std::int64_t now_unix_ms,
    const std::optional<MetaFailoverCandidateAction>& excluded_action) {
  CandidatePlan plan;
  if (facts.CurrentGroupTerm(group_id) == 0) {
    plan.disposition_ = CandidatePlanDisposition::kGroupUnknown;
    return plan;
  }
  std::vector<MetaCandidateProgressObs> candidates =
      observations.LiveCandidateProgressFor(group_id, facts, now_unix_ms);
  if (excluded_action.has_value()) {
    std::erase_if(candidates, [&](const auto& candidate) {
      return candidate.node_id_ == excluded_action->candidate_.node_id_ &&
             candidate.assignment_id_ ==
                 excluded_action->candidate_.assignment_id_ &&
             candidate.boot_incarnation_ ==
                 excluded_action->candidate_.boot_id_ &&
             CandidateCompatibilityDomain(candidate) ==
                 excluded_action->domain_;
    });
  }
  // Before the absence record is asked: it must not remove the candidate that
  // holds the most and leave one that is behind in the same history.
  EraseDominated(candidates);
  const auto stale = [&](const auto& candidate) {
    return IsKnownStaleCandidate(candidate, facts);
  };
  if (!std::ranges::all_of(candidates, stale)) {
    std::erase_if(candidates, stale);
  }
  if (candidates.empty()) return plan;

  std::vector<MetaFailoverCompatibilityDomain> domains;
  domains.reserve(candidates.size());
  for (const auto& candidate : candidates) {
    const auto domain = CandidateCompatibilityDomain(candidate);
    if (std::ranges::find(domains, domain) == domains.end()) {
      domains.push_back(domain);
    }
  }
  std::sort(domains.begin(), domains.end(), NewestDomainFirst);

  for (const auto& domain : domains) {
    std::vector<MetaCandidateProgressObs> exact;
    std::ranges::copy_if(
        candidates, std::back_inserter(exact), [&](const auto& candidate) {
          return CandidateCompatibilityDomain(candidate) == domain;
        });
    CandidatePlan selected = SelectWithinDomain(std::move(exact));
    if (selected.disposition_ == CandidatePlanDisposition::kSelected) {
      return selected;
    }
  }
  return plan;
}

}  // namespace lavik::meta
