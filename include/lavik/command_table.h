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
#include <optional>
#include <span>
#include <string>
#include <string_view>

#include "lavik/command.h"
#include "lavik/command_args.h"

namespace lavik {

// A bounded canonical command/subcommand identity. Indexes are process-local
// counters' slots, never durable or wire IDs. Structural arity validation uses
// the same identity before execution and MULTI queueing.
struct CommandIdentity {
  std::size_t index_;
  std::string_view name_;
  int arity_ = 0;  // Redis convention: positive exact, negative minimum.
  bool AcceptsArity(std::size_t argc) const noexcept {
    return arity_ == 0 ||
           (arity_ > 0 ? argc == static_cast<std::size_t>(arity_)
                       : argc >= static_cast<std::size_t>(-arity_));
  }
};
CommandIdentity ResolveCommandIdentity(const CommandRequest& request) noexcept;
std::size_t CommandIdentityCount() noexcept;
std::string_view CommandIdentityName(std::size_t index) noexcept;

// Static command metadata. The canonical table and request-specific specs are
// the single source of truth for write/read classification, DB-gate
// participation, and key positions.
enum CommandFlag : std::uint32_t {
  kCmdWrite = 1u << 0,  // mutates the keyspace; rejected on read-only replicas
  kCmdReadOnly = 1u << 1,     // never mutates the keyspace
  kCmdNoKeys = 1u << 2,       // takes no key arguments
  kCmdMultiShard = 1u << 3,   // key set may span multiple shard owners
  kCmdGlobal = 1u << 4,       // fans out to every worker
  kCmdUsesDbGate = 1u << 5,   // holds a DbOperationGuard while executing
  kCmdMovableKeys = 1u << 6,  // key range is derived from command arguments
  // The handler may wait indefinitely and therefore acquires the DB gate only
  // around each concrete attempt, never around the wait itself.
  kCmdMayBlock = 1u << 7,
  kCmdAdmin = 1u << 8,        // omitted from MONITOR output
  kCmdSkipMonitor = 1u << 9,  // explicit MONITOR suppression
  // May enter the runtime replication stream without mutating the keyspace.
  // PUBLISH uses this so replicas remain writable for local delivery while a
  // primary can still forward the event downstream.
  kCmdMayReplicate = 1u << 10,
  // The command may write depending on runtime behavior. EVAL/EVALSHA use
  // this so read-only scripts can run on replicas while redis.call() rejects
  // the first attempted write.
  kCmdDynamicWrite = 1u << 11,
  // DetermineKeys(spec, args) returns a key view that covers exactly the keys
  // this command can turn into transaction participants / replication envelope
  // flows. Only commands carrying this flag may skip the replication
  // transaction order gate when their concrete key view lands on a single
  // shard. Internal admission metadata: it must never surface as a
  // Redis-visible COMMAND flag.
  kCmdKeyViewComplete = 1u << 12,
  // Needs a persistent session or a server facility (e.g. scripting,
  // replication, or server-wide control). Internal execution metadata.
  kCmdRequiresServer = 1u << 13,
  // May notify list, sorted-set, or stream waiters directly or by committing
  // child commands. Dispatch drains their transitive wakes before replying.
  // Independent of kCmdMayBlock and internal to Lavik (not a COMMAND flag).
  kCmdMayWakeBlocking = 1u << 14,
};

// Key positions follow the Redis key-spec convention: `first_key` is the
// argument index of the first key (0 = no statically described keys),
// `last_key` is the index of
// the last key with negative values counting from the end (-1 = last arg),
// `key_step` is the distance between consecutive keys (MSET = 2). Arity is an
// inclusive [min_args, max_args] range over the full argument vector including
// the command name; max_args == 0 means unbounded (option parsing enforces the
// rest).
struct CommandSpec {
  std::string_view name_;  // lowercase canonical spelling
  CommandKind kind_ = CommandKind::kUnknown;
  std::uint8_t min_args_ = 1;
  std::uint8_t max_args_ = 0;
  std::uint8_t first_key_ = 0;
  std::int8_t last_key_ = 0;
  std::uint8_t key_step_ = 1;
  std::uint32_t flags_ = 0;
  // Explicit opt-in: the handler can evaluate one immutable compact value on
  // the connection worker. Transaction-owned dispatch never uses this path.
  storage::ValueType remote_read_type_ = storage::ValueType::kNone;
  bool remote_read_metadata_ = false;
};

// Case-insensitive lookup; nullptr when the command is unknown.
const CommandSpec* FindCommand(std::string_view name);
// Resolve execution metadata for a concrete request. FUNCTION inspection and
// run controls do not inherit the catalog mutation's write/publisher flags.
const CommandSpec* FindCommand(CommandArgsView args);

// Complete canonical command metadata, used by Redis-compatible COMMAND.
std::span<const CommandSpec> CommandSpecs() noexcept;

// Canonical lowercase spelling for metrics and diagnostics. Every supported
// CommandKind is checked against the table at compile time.
std::string_view CommandCanonicalName(CommandKind kind) noexcept;

// Key argument positions resolved against a concrete argc. Keys sit at
// indices first, first + step, ..., last (inclusive). The parser accepts
// INT_MAX arguments, so 32 bits hold every index.
struct KeyIndexView {
  std::uint32_t first_ = 0;
  std::uint32_t last_ = 0;
  std::uint32_t step_ = 1;

  bool empty() const { return first_ == 0; }
  std::size_t count() const {
    return empty() ? 0 : (last_ - first_) / step_ + 1;
  }
};

// Validates argc against the spec's arity range and resolves key positions.
// On arity mismatch returns kInvalidArgument with the canonical Redis message
// ("wrong number of arguments for '<name>' command"; callers prepend "ERR ").
// Commands with key_step > 1 (MSET) must additionally validate key/value
// pairing in their handler; this only resolves positions.
absl::StatusOr<KeyIndexView> DetermineKeys(const CommandSpec& spec,
                                           std::size_t argc);

// Resolves argument-dependent key ranges such as LMPOP/BLMPOP in addition to
// the static Redis key spec above.
absl::StatusOr<KeyIndexView> DetermineKeys(const CommandSpec& spec,
                                           CommandArgsView args);

// Position of a destination key that the view above does not cover: the one of
// ZDIFFSTORE, ZINTERSTORE and ZUNIONSTORE, and the STORE option of GEORADIUS
// and GEORADIUSBYMEMBER. Their handlers need the view to be the sources only.
// Use it with a view that DetermineKeys accepted.
std::optional<std::uint32_t> SeparateDestinationArg(const CommandSpec& spec,
                                                    CommandArgsView args);

}  // namespace lavik
