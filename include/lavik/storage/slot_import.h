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

#include <array>
#include <bitset>
#include <cstdint>
#include <string>
#include <vector>

namespace lavik::storage {

// Immutable identity from the committed Claiming decision. Storage has no
// authority to choose slots or to issue a grant. The controller supplies the
// current ownership proof separately, even on a retry.
struct SlotImportId {
  std::array<std::uint8_t, 16> cluster_root_{};
  std::uint64_t genesis_commit_index_ = 0;
  std::array<std::uint8_t, 16> operation_id_{};
  std::uint64_t resize_seq_ = 0;
  std::uint64_t batch_id_ = 0;
  std::uint64_t attempt_ = 0;
  std::string source_group_;
  std::string target_group_;
  std::array<std::uint8_t, 16> target_assignment_{};
  std::array<std::uint8_t, 32> plan_digest_{};
  std::uint64_t storage_set_id_ = 0;
  std::uint64_t claim_index_ = 0;
  bool operator==(const SlotImportId&) const = default;
};

struct SlotImportClaim {
  SlotImportId id_;
  std::vector<std::uint16_t> slots_;  // strictly increasing
  bool operator==(const SlotImportClaim&) const = default;
};

// Taken from one installed controller view. The target manifest is checked
// independently of the old owner's slot map. Neither implies local emptiness.
struct SlotImportView {
  std::array<std::uint8_t, 16> local_assignment_{};
  std::bitset<16384> source_owned_;
  std::bitset<16384> target_manifest_;
  // Approved upper bound for this local staging attempt, in bytes.
  std::uint64_t staging_bytes_ = 0;
};

enum class SlotImportPhase : std::uint32_t {
  kImporting = 1,
  kRetiring = 2,
  kRetired = 3,
};

// One atomic batch. For slot i, Claim installs reserved_epochs_[i] (old + 1)
// and Abort retires it at exactly reserved_epochs_[i] + 1. An Abort that
// overtook Claim retains only the identity and scope, with no epoch writes.
struct SlotImportManifest {
  SlotImportClaim claim_;
  SlotImportPhase phase_ = SlotImportPhase::kImporting;
  std::uint64_t db_epoch_ = 0;
  std::uint64_t abort_index_ = 0;
  std::vector<std::uint64_t> reserved_epochs_;
  // Set before accepting the first transfer fragment. A new process has
  // no duplicate window and must retire this Claim even for an empty slot.
  bool receiver_used_ = false;
  bool operator==(const SlotImportManifest&) const = default;
};

}  // namespace lavik::storage
