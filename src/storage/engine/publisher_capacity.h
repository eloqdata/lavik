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

#include <cstddef>
#include <limits>

namespace lavik::storage {

// Both native replication and slot migration account for accepted but
// unpublished bytes before taking DB/key holds. The queues and the policy
// for a stalled reader are independent.
inline bool PublisherHasCapacity(std::size_t logical_bytes,
                                 std::size_t capacity, std::size_t queued,
                                 std::size_t admitted) noexcept {
  const std::size_t occupied =
      queued > std::numeric_limits<std::size_t>::max() - admitted
          ? std::numeric_limits<std::size_t>::max()
          : queued + admitted;
  // An item larger than the configured waterline may proceed only while it is
  // the exclusive heap-backed item.
  return logical_bytes > capacity ? occupied == 0
                                  : occupied <= capacity - logical_bytes;
}

}  // namespace lavik::storage
