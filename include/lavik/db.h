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
#include <initializer_list>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <variant>
#include <vector>

#include "absl/status/statusor.h"
#include "lavik/storage/flush_policy.h"

namespace lavik {

// The caller provisions the data files and grants the database exclusive use.
struct DBOptions {
  // Use files and block devices for io_uring, or exclusively SPDK namespace
  // URIs such as spdk://0000:01:00.0/1 with LAVIK_KERNEL_BYPASS=ON. Dedicate
  // those controllers to this process. Once initialized, the storage backend
  // is fixed for the process lifetime, including across Close and Open.
  std::vector<std::string> data_files;
  unsigned workers = 1;
  // Lavik's memory admission budget across all workers, in bytes. Zero uses
  // 80% of the smaller of host and cgroup capacity. Leave headroom for the
  // application, temporary allocations and replies outside this budget.
  std::uint64_t max_memory_bytes = 0;
  // Continuously poll for work instead of sleeping when idle. Reserve a CPU
  // per worker when enabled. This does not change how application threads wait.
  bool busy_loop = false;
  // Try to restore a one-use index checkpoint on Open and create a new one
  // on clean Close. This trades shutdown time for faster recovery without
  // changing write durability. Reopen with the same worker count to reuse it.
  bool shutdown_checkpoint = false;
  // Maximum bytes per data write for block flushes and payload extents.
  // Must be a positive multiple of the storage set's direct-I/O alignment,
  // at most 8 MiB. Smaller writes can reduce read stalls at the cost of
  // extra I/O completions. This does not change when a flush starts.
  std::size_t max_flush_write_bytes = storage::kDefaultMaxFlushWriteBytes;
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

  // Each predicate tests one reply type. String means a binary bulk string
  // (e.g. GET), while SimpleString carries a status such as SET's "OK".
  bool IsNull() const { return std::holds_alternative<std::monostate>(value); }
  bool IsSimpleString() const {
    return std::holds_alternative<SimpleString>(value);
  }
  bool IsError() const { return std::holds_alternative<Error>(value); }
  bool IsInteger() const { return std::holds_alternative<std::int64_t>(value); }
  bool IsString() const { return std::holds_alternative<std::string>(value); }
  bool IsArray() const { return std::holds_alternative<Array>(value); }
  bool IsBool() const { return std::holds_alternative<bool>(value); }
  bool IsDouble() const { return std::holds_alternative<double>(value); }
  bool IsSet() const { return std::holds_alternative<Set>(value); }
  bool IsMap() const { return std::holds_alternative<Map>(value); }
  bool IsBigNumber() const { return std::holds_alternative<BigNumber>(value); }
  bool IsVerbatimString() const {
    return std::holds_alternative<VerbatimString>(value);
  }
  bool IsDecimal() const { return std::holds_alternative<Decimal>(value); }

  // As* throws std::bad_variant_access on a type mismatch. Views and
  // references borrow this reply's storage. Finish using them before
  // modifying, moving, destroying, or reusing the reply in Execute.
  std::string_view AsSimpleString() const {
    return std::get<SimpleString>(value).text;
  }
  std::string_view AsError() const { return std::get<Error>(value).text; }
  std::int64_t AsInteger() const { return std::get<std::int64_t>(value); }
  std::string_view AsString() const { return std::get<std::string>(value); }
  std::span<const DBReply> AsArray() const { return std::get<Array>(value); }
  bool AsBool() const { return std::get<bool>(value); }
  double AsDouble() const { return std::get<double>(value); }
  std::span<const DBReply> AsSet() const {
    return std::get<Set>(value).members;
  }
  std::span<const std::pair<DBReply, DBReply>> AsMap() const;
  std::string_view AsBigNumber() const {
    return std::get<BigNumber>(value).digits;
  }
  const VerbatimString& AsVerbatimString() const {
    return std::get<VerbatimString>(value);
  }
  std::string_view AsDecimal() const { return std::get<Decimal>(value).text; }
};

// Instantiate the default reply before the span's iterator constraints ask
// Clang with libstdc++ to check the recursive pair's constructors.
static_assert(noexcept(DBReply{}));
inline std::span<const std::pair<DBReply, DBReply>> DBReply::AsMap() const {
  return std::get<Map>(value).entries;
}

struct AsyncOptions {
  // Each context preallocates this many request and completion slots.
  // Credits are returned when completions are consumed. Large arguments
  // and reply payloads can still allocate additional memory.
  std::size_t queue_depth = 256;
};

// user_data is echoed unchanged. Only inspect reply on OK status. As with
// Execute, a Redis error is a reply with OK status.
struct Completion {
  std::uint64_t user_data = 0;
  absl::Status status;
  DBReply reply;
};

// One application thread owns each context. Commands may execute and
// complete out of order, even for the same key. Wait for dependencies
// explicitly. Destruction drains accepted work and discards unread replies.
class AsyncContext {
 public:
  ~AsyncContext();

  // Copies arguments before returning. OK reserves exactly one completion,
  // including runtime failures and cancellation. Rejection (including
  // ResourceExhausted when full) produces none. Caller allocation may throw.
  // As with Execute, an exception escaping worker dispatch or a command
  // coroutine terminates the host process.
  absl::Status Submit(std::span<const std::string_view> args,
                      std::uint64_t user_data, int db_id = 0);
  absl::Status Submit(std::initializer_list<std::string_view> args,
                      std::uint64_t user_data, int db_id = 0) {
    return Submit(std::span<const std::string_view>(args), user_data, db_id);
  }

  // Move up to out.size() completed results into caller-owned storage.
  // Poll never waits for work. Wait blocks for at least one result unless
  // out is empty or there is no outstanding work. Both work after DB close.
  std::size_t Poll(std::span<Completion> out);
  std::size_t Wait(std::span<Completion> out);

 private:
  friend class DB;
  struct Impl;
  explicit AsyncContext(std::shared_ptr<Impl> impl);
  std::shared_ptr<Impl> impl_;
  AsyncContext(const AsyncContext&) = delete;
  AsyncContext& operator=(const AsyncContext&) = delete;
};

// Single-process, single-instance host using dedicated data workers.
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
  // An exception escaping worker dispatch or a command coroutine terminates
  // the host process. This includes std::bad_alloc while building a reply,
  // which can happen after a write takes effect.
  absl::StatusOr<DBReply> Execute(std::vector<std::string> args, int db_id = 0);

  // Views are binary safe and need only remain valid until Execute returns.
  absl::StatusOr<DBReply> Execute(std::span<const std::string_view> args,
                                  int db_id = 0);
  absl::StatusOr<DBReply> Execute(std::initializer_list<std::string_view> args,
                                  int db_id = 0) {
    return Execute(std::span<const std::string_view>(args), db_id);
  }

  // Writes into out, reusing matching strings and containers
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

  // Create one bounded completion queue per application thread.
  absl::StatusOr<std::unique_ptr<AsyncContext>> CreateAsyncContext(
      AsyncOptions options = {});

  // Rejects further submissions, drains accepted work, flushes and joins all
  // workers. Concurrent callers receive the same terminal status.
  // Caller-thread allocation failures may throw std::bad_alloc. An exception
  // escaping Close during DB destruction terminates the host process.
  absl::Status Close();

 private:
  struct Impl;
  DB();
  std::unique_ptr<Impl> impl_;
};

}  // namespace lavik
