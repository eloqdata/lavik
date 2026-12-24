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
#include <cstdint>

namespace lavik::storage {

using SlotDigest = std::array<std::uint8_t, 32>;

// Small Raft-facing projection of the two immutable storage proofs. The
// session commits to the claim and both installations. Each subsequent
// transition echoes every predecessor field, including its Raft stop index.
// The full reports live only in the originating Data boots. A retained
// digest cannot authorize resuming an interrupted transfer.
struct SlotBarrier {
  std::uint64_t source_storage_ = 0;
  std::uint64_t source_stop_index_ = 0;
  std::uint64_t target_stop_index_ = 0;
  SlotDigest session_{};
  SlotDigest source_receipt_{};
  SlotDigest target_receipt_{};
  bool operator==(const SlotBarrier&) const = default;
};

}  // namespace lavik::storage
