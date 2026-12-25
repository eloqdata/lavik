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

#include "lavik/meta/replica_absence.h"

#include <algorithm>
#include <iterator>
#include <ranges>
#include <utility>

#include "absl/strings/str_cat.h"
#include "lavik/meta/hash.h"

namespace lavik::meta {

MetaOperationId ReplicaAbsenceOperationId(std::string_view group_id) {
  const MetaHash256 hash =
      MetaSha256(absl::StrCat(kReplicaAbsenceOperationKind, ":", group_id));
  MetaOperationId id;
  std::ranges::copy_n(hash.begin(), id.size(), id.begin());
  return id;
}

std::string EncodeReplicaAbsence(const std::vector<MetaAssignmentId>& away) {
  std::string encoded;
  encoded.reserve(away.size() * sizeof(MetaAssignmentId));
  for (const auto& id : away) encoded.append(id.begin(), id.end());
  return encoded;
}

std::vector<MetaAssignmentId> DecodeReplicaAbsence(
    const std::optional<MetaOperationRecord>& operation,
    std::string_view group_id) {
  constexpr std::size_t kIdBytes = std::tuple_size_v<MetaAssignmentId>;
  std::vector<MetaAssignmentId> away;
  if (!operation || operation->kind_ != kReplicaAbsenceOperationKind ||
      operation->intent_ != group_id || IsTerminal(operation->lifecycle_) ||
      operation->kind_phase_blob_.size() % kIdBytes != 0) {
    return away;
  }
  const std::string& encoded = operation->kind_phase_blob_;
  away.resize(encoded.size() / kIdBytes);
  for (std::size_t index = 0; index < away.size(); ++index) {
    std::ranges::copy_n(encoded.begin() + index * kIdBytes, kIdBytes,
                        away[index].begin());
  }
  std::ranges::sort(away);
  return away;
}

void JoinReplicaAbsence(const MetaOperationStore& operations,
                        std::string_view group_id,
                        std::vector<MetaObservationGroupFacts>& groups) {
  const auto group = std::ranges::find(groups, group_id,
                                       &MetaObservationGroupFacts::group_id_);
  if (group == groups.end()) return;
  group->away_replicas_ = DecodeReplicaAbsence(
      operations.FindOperation(ReplicaAbsenceOperationId(group_id)), group_id);
}

std::optional<std::vector<MetaAssignmentId>> MetaReplicaAbsenceTracker::Update(
    std::string_view group_id, const MetaObservationFactsView& facts,
    const std::vector<MetaAssignmentId>& committed,
    const MetaObservationStore& observations, std::int64_t now_unix_ms,
    std::uint64_t now_steady_ms) {
  const auto* group = facts.FindGroup(group_id);
  if (group == nullptr) return std::nullopt;
  const std::string& owner = group->record_.owner_;
  const auto owner_session = observations.SessionStateFor(owner);
  if (!owner_session || !owner_session->current_history_id_) {
    return std::nullopt;
  }

  const auto live =
      observations.LiveCandidateProgressFor(group_id, facts, now_unix_ms);
  // Following means a completed copy of the history that the Owner serves from
  // now. A population recovered from disk is not that, whatever its source.
  const auto follows = [&](const MetaObservationMemberFacts& member) {
    const auto session = observations.SessionStateFor(member.node_id_);
    return session && session->connected_ &&
           std::ranges::any_of(live, [&](const auto& progress) {
             return progress.node_id_ == member.node_id_ &&
                    progress.assignment_id_ == member.assignment_id_ &&
                    progress.boot_incarnation_ == session->current_boot_id_ &&
                    !progress.recovered_ && progress.source_node_id_ == owner &&
                    progress.source_boot_incarnation_ ==
                        owner_session->current_boot_id_ &&
                    progress.source_replication_history_id_ ==
                        *owner_session->current_history_id_;
           });
  };

  auto& since = away_since_[std::string(group_id)];
  std::map<MetaAssignmentId, std::uint64_t> still_away;
  std::vector<MetaAssignmentId> away;
  for (const auto& member : group->members_) {
    if (member.node_id_ == owner || !facts.IsActiveNode(member.node_id_) ||
        follows(member)) {
      continue;
    }
    const auto known = since.find(member.assignment_id_);
    const std::uint64_t started =
        known == since.end() ? now_steady_ms : known->second;
    still_away.emplace(member.assignment_id_, started);
    if (std::ranges::binary_search(committed, member.assignment_id_) ||
        now_steady_ms - started >= kAwayAfterMs) {
      away.push_back(member.assignment_id_);
    }
  }
  since = std::move(still_away);
  std::ranges::sort(away);
  if (away == committed) return std::nullopt;
  return away;
}

void MetaReplicaAbsenceTracker::Reset(std::string_view group_id) {
  if (const auto found = away_since_.find(group_id);
      found != away_since_.end()) {
    away_since_.erase(found);
  }
}

}  // namespace lavik::meta
