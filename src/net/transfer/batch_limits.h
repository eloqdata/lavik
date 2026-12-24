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

#include <algorithm>
#include <cstddef>

namespace lavik::transfer {

// A batch is a scheduling target, independent of admission. A single
// previously admitted event may exceed the target, but must travel alone.
// Check the remainder before adding untrusted wire lengths.
struct BatchLimits {
  std::size_t bytes;
  std::size_t frames;

  constexpr bool CanAppend(std::size_t count, std::size_t used,
                           std::size_t next) const noexcept {
    return count < frames && bytes && used <= bytes &&
           ((!count && !used) || next <= bytes - used);
  }
};

// Subtract first so the last fragment is well-defined even near SIZE_MAX.
constexpr std::size_t FragmentSize(std::size_t total, std::size_t offset,
                                   std::size_t limit) {
  return offset < total ? std::min(total - offset, limit) : 0;
}

}  // namespace lavik::transfer
