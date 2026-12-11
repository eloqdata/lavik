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

#include <cstdint>
#include <initializer_list>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <variant>
#include <vector>

#include "absl/status/statusor.h"

namespace lavik {

// The caller provisions the data files and grants the database exclusive use.
struct DBOptions {
  std::vector<std::string> data_files;
  unsigned workers = 1;
};

// Owned RESP3 command result. Null and empty bulk strings are distinct. Redis
// errors (e.g. WRONGTYPE) are replies; submission and runtime errors are
// Statuses.
struct DBReply {
  struct SimpleString {
    std::string text;
  };
  struct Error {
    std::string text;
  };
  using Array = std::vector<DBReply>;
  struct Set {
    Array members;
  };
  struct Map {
    std::vector<std::pair<DBReply, DBReply>> entries;
  };
  struct BigNumber {
    std::string digits;
  };
  // Exact decimal text of a floating-point reply outside the range of double.
  // INCRBYFLOAT and HINCRBYFLOAT use long double for their arithmetic.
  struct Decimal {
    std::string text;
  };
  struct VerbatimString {
    std::string format;
    std::string text;
  };
  std::variant<std::monostate, SimpleString, Error, std::int64_t, std::string,
               Array, bool, double, Set, Map, BigNumber, VerbatimString,
               Decimal>
      value;
};

// Single-process, single-instance host using dedicated io_uring workers.
// Open, Execute and Close are synchronous calls for ordinary application
// threads.
class DB {
 public:
  // Returns only after every data worker has recovered and can accept commands.
  // C++ exceptions raised during setup on the calling thread propagate.
  static absl::StatusOr<std::unique_ptr<DB>> Open(DBOptions options);
  ~DB();

  // Executes nonblocking keyed data commands and DB-local keyspace operations
  // in the database selected for this call (0 through 15, default 0). An
  // invalid index returns InvalidArgument. SELECT, FLUSHALL, scripts and
  // session commands are unavailable. Arguments and bulk replies are binary
  // safe. Caller-thread allocation failures may throw std::bad_alloc.
  // A failure to allocate the owned reply returns ResourceExhausted. The
  // command may already have applied its writes when this happens.
  // An unhandled exception in a Bycorf worker coroutine terminates the process.
  absl::StatusOr<DBReply> Execute(std::vector<std::string> args, int db_id = 0);

  // Views are binary safe and need only remain valid until Execute returns.
  absl::StatusOr<DBReply> Execute(std::span<const std::string_view> args,
                                  int db_id = 0);
  absl::StatusOr<DBReply> Execute(std::initializer_list<std::string_view> args,
                                  int db_id = 0) {
    return Execute(std::span<const std::string_view>(args), db_id);
  }

  // Decodes directly into out, reusing matching strings and containers
  // recursively. Grant exclusive access until the call returns. A Redis
  // error is a successful call containing DBReply::Error. On a non-OK
  // status, out may be partially updated and can be reused for another call.
  absl::Status Execute(std::span<const std::string_view> args, DBReply& out,
                       int db_id = 0);
  absl::Status Execute(std::span<const std::string> args, DBReply& out,
                       int db_id = 0);
  absl::Status Execute(std::initializer_list<std::string_view> args,
                       DBReply& out, int db_id = 0) {
    return Execute(std::span<const std::string_view>(args), out, db_id);
  }

  // Copies a GET hit directly into value, reusing its capacity. An empty
  // stored string is a hit. A missing key returns NotFound. On failure value
  // retains its previous contents. The caller grants exclusive access to
  // value until Get returns. key may refer to bytes in value.
  absl::Status Get(std::string_view key, std::string& value, int db_id = 0);

  // Rejects further submissions, drains accepted work, flushes and joins all
  // workers. Concurrent callers receive the same terminal status.
  absl::Status Close();

 private:
  struct Impl;
  DB();
  std::unique_ptr<Impl> impl_;
};

}  // namespace lavik
