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
#include <cstdint>
#include <limits>

#include "absl/status/statusor.h"
#include "lavik/command_args.h"
#include "lavik/error_detail.h"
#include "lavik/redis_parse.h"
#include "lavik/storage/format.h"

namespace lavik {

struct CopyOptions {
  std::uint8_t destination_db_ = 0;
  bool replace_ = false;
};

// Execution and replication must identify the same destination even when
// REPLACE precedes DB or several DB options occur. The last DB wins.
inline absl::StatusOr<CopyOptions> ParseCopyOptions(std::uint8_t source_db,
                                                    CommandArgsView args) {
  CopyOptions options{.destination_db_ = source_db};
  for (std::size_t i = 3; i < args.size();) {
    if (RedisEqualsIgnoreCase(args[i], "replace")) {
      options.replace_ = true;
      ++i;
      continue;
    }
    if (RedisEqualsIgnoreCase(args[i], "db") && i + 1 < args.size()) {
      std::int64_t db = 0;
      if (!ParseRedisInt64(args[i + 1], &db) ||
          db < std::numeric_limits<int>::min() ||
          db > std::numeric_limits<int>::max()) {
        return absl::InvalidArgumentError(
            "value is not an integer or out of range");
      }
      if (db < 0 || db >= storage::kLogicalDatabaseCount) {
        return absl::InvalidArgumentError("DB index is out of range");
      }
      options.destination_db_ = static_cast<std::uint8_t>(db);
      i += 2;
      continue;
    }
    return SyntaxError("syntax error");
  }
  return options;
}

}  // namespace lavik
