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
#include <span>

namespace lavik {

// Finds the locked key that came from `argument` of a queued or scripted
// command; nullptr when that argument is not a locked key. EXEC lists the keys
// in argument order, except that a STORE destination comes first.
template <class Key>
const Key* FindExecKey(std::span<const Key> keys, std::size_t argument) {
  if (keys.empty()) return nullptr;
  if (keys.front().arg_ == argument) return &keys.front();
  const auto found = std::ranges::lower_bound(keys.begin() + 1, keys.end(),
                                              argument, {}, &Key::arg_);
  return found != keys.end() && found->arg_ == argument ? &*found : nullptr;
}

}  // namespace lavik
