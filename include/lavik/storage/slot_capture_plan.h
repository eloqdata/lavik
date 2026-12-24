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

#include "lavik/storage/slot_import.h"

namespace lavik::storage {

// Derived by Meta from a Claimed operation. The source compares this approval
// to its installed assignment and manifest before accepting a local cut.
struct SlotCapturePlan {
  SlotImportClaim claim_;
  std::array<std::uint8_t, 16> source_assignment_{};
  std::bitset<16384> source_owned_;
  std::uint64_t log_bytes_ = 0;
  std::uint64_t staging_bytes_ = 0;
  std::uint64_t bytes_per_second_ = 0;
  std::uint64_t max_write_pause_ms_ = 0;
  std::uint64_t max_batch_bytes_ = 0;
  std::uint64_t max_clock_skew_ms_ = 0;
  // FULL coverage is the migration default. A fixed cut is useful for
  // callers that explicitly require the original point-in-time images.
  // The capture choice is immutable and bound to the transfer identity.
  bool rolling_snapshot_ = true;
  bool operator==(const SlotCapturePlan&) const = default;
};

}  // namespace lavik::storage
