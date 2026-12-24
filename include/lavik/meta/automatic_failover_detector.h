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

// Pure, leader-local Automatic Failover Detector state machine. Runtime
// integration supplies one monotonic clock cut and one current Owner
// Serviceability result per call; this module performs no I/O, schedules no
// timers, and submits no commands.

#include <cstddef>
#include <cstdint>
#include <map>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "absl/status/statusor.h"
#include "lavik/meta/owner_serviceability.h"

namespace lavik::meta {

// The complete identity of one detector clock. Policy contents are immutable
// at a version, so the two current versions are sufficient Policy anchors.
// The leader-authority revision makes a temporary eligibility loss observable
// even when false -> true occurs between two detector polls.
struct MetaAutomaticFailoverAnchor {
  std::string group_id_;
  std::uint64_t leader_term_ = 0;
  std::uint64_t leader_authority_eligibility_revision_ = 0;
  std::string owner_node_id_;
  MetaAssignmentId owner_assignment_id_{};
  std::uint64_t group_term_ = 0;
  std::uint64_t automatic_failover_policy_version_ = 0;
  std::uint64_t authority_lease_policy_version_ = 0;
  // A complete reserve/release interval may fall between two leader polls.
  std::uint64_t last_released_move_seq_ = 0;

  bool operator==(const MetaAutomaticFailoverAnchor&) const = default;
};

enum class MetaAutomaticFailoverState : std::uint8_t {
  kHealthy = 2,
  kSuspect = 3,
  kBlocked = 4,
  kTriggering = 5,
};

// Detector diagnostics distinguish serviceability evidence from a committed
// slot reservation, which prevents a trigger regardless of Owner health.
enum class MetaAutomaticFailoverBlocker : std::uint8_t {
  kNone = 0,
  kLeaderIneligible = 1,
  kLeadershipWarmup = 2,
  kAuthorityHandoff = 3,
  kFailoverTransition = 4,
  kStaleOwnerAnchor = 5,
  kCausalLeasePending = 6,
  kIndeterminateEvidence = 7,
  kSlotMoveReserved = 8,
};

struct MetaAutomaticFailoverStatus {
  MetaAutomaticFailoverAnchor anchor_;
  MetaAutomaticFailoverState state_ = MetaAutomaticFailoverState::kBlocked;
  // Populated only while the current classification is exact Unserviceable or
  // after the corresponding trigger has latched.
  MetaOwnerServiceabilityReason current_reason_ =
      MetaOwnerServiceabilityReason::kNone;
  MetaAutomaticFailoverBlocker blocker_ = MetaAutomaticFailoverBlocker::kNone;
  std::uint64_t accumulated_suspect_ms_ = 0;
  std::uint64_t effective_threshold_ms_ = 0;

  bool operator==(const MetaAutomaticFailoverStatus&) const = default;
};

struct MetaAutomaticFailoverDiagnosticsSnapshot {
  std::uint64_t leader_term_ = 0;
  // Eligibility continuity cut used to produce every status in this batch.
  // This remains meaningful for an empty batch and lets status readers reject
  // a false -> true ABA within one Raft leader term.
  std::uint64_t leader_authority_eligibility_revision_ = 0;
  // Applied index of the one compact committed view used to evaluate every
  // status in this publication. Consumers must equality-check this identity
  // before joining the leader-local diagnostics to committed state.
  std::uint64_t evaluated_applied_index_ = 0;
  std::vector<MetaAutomaticFailoverStatus> statuses_;

  bool operator==(const MetaAutomaticFailoverDiagnosticsSnapshot&) const =
      default;
};

// Thread-safe publication Seam between the leader-owned detector reconciler
// and cross-thread diagnostic readers such as cluster status. A publication
// replaces one complete term cut; invalid batches and stale lifecycle
// callbacks are ignored atomically, so readers see neither partial nor
// cross-term detector state. Storage is capped at kMaxMetaGroups.
class MetaAutomaticFailoverDiagnosticsRegistry {
 public:
  // Opens a strictly newer nonzero leadership bracket and clears the prior
  // cut. Repeating the current term is an idempotent no-op rather than
  // erasing already published diagnostics; older or ended terms cannot
  // be reopened.
  void BeginLeadership(std::uint64_t leader_term);
  // Atomically replaces the current term's complete Group cut. Input
  // order is immaterial; Snapshot always returns Group-id order. An invalid,
  // oversized, duplicate, stale, future, cross-eligibility, or
  // ended-term batch is dropped without changing the last valid cut.
  void Publish(std::uint64_t leader_term,
               std::uint64_t leader_authority_eligibility_revision,
               std::uint64_t evaluated_applied_index,
               std::vector<MetaAutomaticFailoverStatus> statuses);
  // Closes and clears only the matching current bracket. A delayed teardown
  // from an older term cannot erase a newer leader's diagnostics.
  void EndLeadership(std::uint64_t leader_term);
  // Copies one mutex-consistent cut. Term zero means that no leadership
  // bracket is active and therefore statuses is empty.
  MetaAutomaticFailoverDiagnosticsSnapshot Snapshot() const;

 private:
  mutable std::mutex mutex_;
  std::uint64_t leader_term_ = 0;
  std::uint64_t leader_authority_eligibility_revision_ = 0;
  std::uint64_t evaluated_applied_index_ = 0;
  // Retained after EndLeadership so a delayed Begin for an already ended
  // term cannot resurrect diagnostics.
  std::uint64_t latest_leader_term_ = 0;
  std::vector<MetaAutomaticFailoverStatus> statuses_;
};

// Bounded per-Group state. `now_steady_ms` is an injected monotonic-clock
// reading in milliseconds; it has no relationship to wall-clock time. The
// Module is caller-serialized and deliberately has no internal synchronization.
class MetaAutomaticFailoverStateMachine {
 public:
  // One complete current input cut for a Group. This type belongs to the
  // detector API; callers cannot persist or publish it independently.
  struct Input {
    MetaAutomaticFailoverAnchor anchor_;
    // Eligibility is repeated explicitly because losing it discards SUSPECT
    // time even before a formal leader-term change.
    bool leader_authority_eligible_ = false;
    std::uint64_t suspect_after_ms_ = 0;
    MetaOwnerServiceabilityDecision owner_serviceability_;
    bool slot_move_reserved_ = false;
  };

  // Result of one Advance call. The edge is deliberately separate from the
  // retained diagnostic status. A confirmed edge enters TRIGGERING once;
  // deferred calls can preview that edge repeatedly without changing state.
  struct AdvanceResult {
    MetaAutomaticFailoverStatus status_;
    // Stable proposal identities require a confirmed (non-deferred) edge.
    bool trigger_now_ = false;
  };

  // Tests may choose a smaller capacity; larger values are clamped to the
  // committed topology's absolute Group bound.
  explicit MetaAutomaticFailoverStateMachine(
      std::size_t max_groups = kMaxMetaGroups);

  // Advances exactly one Group from one current input cut. A backwards clock
  // cut conservatively discards elapsed time. A zero threshold is invalid;
  // invalid input or capacity exhaustion leaves all existing Groups unchanged.
  // After a confirmed `trigger_now_`, the anchor remains TRIGGERING so later
  // health cannot retract an in-flight Begin; a definitive non-commit may be
  // restarted with EraseGroup, while committed-anchor changes reset naturally.
  // With defer_trigger, an edge is returned without changing that Group. The
  // caller can confirm a committed capture, then repeat the same input/time
  // without deferral to latch it. Ordinary non-trigger updates still commit.
  [[nodiscard]] absl::StatusOr<AdvanceResult> Advance(
      const Input& input, std::uint64_t now_steady_ms,
      bool defer_trigger = false);

  // Explicit Group/lifecycle cleanup. Neither operation emits trigger edges.
  void EraseGroup(std::string_view group_id);
  void Clear();
  // Returns Group-id-sorted diagnostic state without altering timers.
  std::vector<MetaAutomaticFailoverStatus> Snapshot() const;

 private:
  struct GroupRuntime {
    bool leader_authority_eligible_ = false;
    std::uint64_t suspect_after_ms_ = 0;
    MetaAutomaticFailoverStatus status_;
    std::optional<std::uint64_t> active_since_ms_;
    std::uint64_t frozen_suspect_ms_ = 0;
    std::uint64_t last_now_ms_ = 0;
  };

  std::size_t max_groups_;
  std::map<std::string, GroupRuntime> groups_;
};

// Returns the stable lowercase diagnostic spelling used by cluster status and
// structured logs. Values outside the declared enum return "unknown".
std::string_view MetaAutomaticFailoverStateName(
    MetaAutomaticFailoverState state) noexcept;
// Returns the stable lowercase diagnostic spelling used by cluster status and
// structured logs. Values outside the declared enum return "unknown".
std::string_view MetaAutomaticFailoverBlockerName(
    MetaAutomaticFailoverBlocker blocker) noexcept;

}  // namespace lavik::meta
