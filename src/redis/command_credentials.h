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

#include "absl/strings/match.h"
#include "lavik/command.h"

namespace lavik {

// True when args[index] is, or may be, a credential. MONITOR and SLOWLOG must
// show such an argument only as "(redacted)", whichever path ran the command.
inline bool IsCredentialArgument(CommandArgsView args, std::size_t index) {
  if (args.empty() || index == 0) return false;
  if (absl::EqualsIgnoreCase(args.front(), "AUTH")) return true;
  if (absl::EqualsIgnoreCase(args.front(), "HELLO")) {
    // Test the neighbours of every AUTH instead of parsing the options: a
    // client name may also read "auth", and a malformed HELLO is shown too.
    const auto is_auth = [&](std::size_t option) {
      return absl::EqualsIgnoreCase(args[option], "AUTH");
    };
    return (index >= 2 && is_auth(index - 1)) ||
           (index >= 3 && is_auth(index - 2));
  }
  // Redis 7 clients may set several parameters at once. Lavik refuses that, but
  // still records the command.
  return index >= 3 && absl::EqualsIgnoreCase(args.front(), "CONFIG") &&
         absl::EqualsIgnoreCase(args[1], "SET") &&
         (absl::EqualsIgnoreCase(args[index - 1], "requirepass") ||
          absl::EqualsIgnoreCase(args[index - 1], "masterauth"));
}

}  // namespace lavik
