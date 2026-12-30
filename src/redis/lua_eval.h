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

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "absl/status/statusor.h"
#include "lavik/command_args.h"
#include "lavik/command_outcome.h"
#include "lavik/resp_version.h"

namespace lavik {

enum LuaFunctionFlag : std::uint64_t {
  kLuaFunctionNoWrites = 1ULL << 0,
  kLuaFunctionAllowOom = 1ULL << 1,
  kLuaFunctionAllowStale = 1ULL << 2,
  kLuaFunctionNoCluster = 1ULL << 3,
  kLuaFunctionAllowCrossSlotKeys = 1ULL << 4,
  // Internal: an EVAL script without a "#!" header. It declares nothing, so
  // each of its commands is checked on its own instead of the whole script.
  kLuaScriptWithoutHeader = 1ULL << 5,
};

struct LuaScriptHeader {
  std::uint64_t flags_ = kLuaScriptWithoutHeader;
  // Bytes before the Lua source. The newline stays with the source, so line
  // numbers in error messages count the header.
  std::size_t size_ = 0;
};

// Parses the optional "#!lua flags=..." first line of an EVAL script. Errors
// carry the message that Redis sends.
absl::StatusOr<LuaScriptHeader> ParseLuaScriptHeader(std::string_view script);

struct LuaFunctionInfo {
  std::string name_;
  std::optional<std::string> description_;
  std::uint64_t flags_ = 0;
};

struct LuaFunctionLibrary {
  std::string name_;
  std::string engine_ = "LUA";
  std::string code_;
  std::vector<LuaFunctionInfo> functions_;
  // Recovery preserves the source but publishes no callbacks if initialization
  // failed on a removed API. This is never serialized into FUNCTION DUMP.
  std::string disabled_api_ = {};
};

// Parses only the library name from a Function shebang, returning nullopt when
// the declaration is absent or malformed.
std::optional<std::string> LuaFunctionLibraryNameFromCode(
    std::string_view code);

struct LuaRedisCall {
  bool protected_call_ = false;
  // Own bytes copied from the Lua stack across suspension. Dispatch transfers
  // this handle without repacking arguments or moving their inline storage.
  CommandArgsHandle args_;
};

struct LuaErrorCount {
  CommandErrorPrefix prefix_;
  std::uint64_t count_;
};

struct LuaExecutionStep {
  std::optional<LuaRedisCall> call_;
  std::string reply_;
  CommandOutcome outcome_{};
  // Newly constructed errors only; forwarded child errors were already counted.
  std::vector<LuaErrorCount> errors_{};
  bool scheduler_yield_ = false;
};

enum class LuaScriptKillResult {
  kKilled,
  kNotBusy,
  kUnkillableWrite,
  kUnkillableReplication,
  kWrongInvocationKind,
};

struct LuaRunningInvocation {
  bool is_function_ = false;
  std::string name_;
  std::vector<std::string> command_;
  std::uint64_t duration_ms_ = 0;
};

class LuaExecution {
 public:
  // `script` starts after its header, whose flags are passed separately.
  static absl::StatusOr<std::unique_ptr<LuaExecution>> Create(
      std::string_view script, CommandArgsView keys, CommandArgsView argv,
      RespVersion client_resp_version = RespVersion::k2,
      std::uint64_t flags = kLuaScriptWithoutHeader);
  static absl::StatusOr<std::unique_ptr<LuaExecution>> CreateCached(
      std::string_view sha, CommandArgsView keys, CommandArgsView argv,
      RespVersion client_resp_version = RespVersion::k2);
  static absl::StatusOr<std::unique_ptr<LuaExecution>> CreateFunction(
      std::string_view name, CommandArgsView keys, CommandArgsView argv,
      RespVersion client_resp_version = RespVersion::k2);

  LuaExecution(const LuaExecution&) = delete;
  LuaExecution& operator=(const LuaExecution&) = delete;
  ~LuaExecution();

  // lua_dump output for the user chunk. It can be loaded into another
  // lua_State created by this binary without parsing the source again.
  std::string_view bytecode() const;
  // `in_writing_exec` says that the script may write and belongs to an EXEC in
  // which another command may write too; see SetLuaScriptsCancelled.
  LuaExecutionStep Start(bool replication_origin,
                         std::string_view script_name = "user_script",
                         CommandArgsView invocation_command = {},
                         bool in_writing_exec = false);
  // Preserve error provenance across redis.call/pcall and Lua error objects.
  LuaExecutionStep Resume(std::string_view command_reply,
                          bool error_already_counted = false);
  LuaExecutionStep ResumeAfterSchedulerYield();
  // Returns false if SCRIPT KILL won the race before this write started.
  bool MarkWriteCommand();
  RespVersion resp_version() const;
  // Whether `key` is one of the `keys` given to Create*, which must stay valid.
  bool DeclaresKey(std::string_view key);
  // Declared by the Function registration or by the header of the script.
  std::uint64_t flags() const;

 private:
  struct Impl;
  explicit LuaExecution(std::unique_ptr<Impl> impl);
  std::unique_ptr<Impl> impl_;
};

std::string LuaScriptSha1(std::string_view script);
// Stores one stable process-wide copy of the compiled chunk and returns a view
// that is valid until the script cache is flushed or the process exits.
std::string_view StoreLuaScript(std::string_view sha,
                                std::string_view bytecode);

// Each worker keeps a persistent Lua VM and one registry function per SHA.
// The bytecode view refers to StoreLuaScript-owned immutable storage.
bool CacheLuaScriptLocally(std::string_view sha, std::string_view bytecode,
                           std::uint64_t flags);
std::optional<std::string_view> FindCachedLuaScript(std::string_view sha);
void ClearLocalLuaScriptCache();
void ClearStoredLuaScripts();
// Returns the process-wide SCRIPT cache population. The count is synchronized
// with SCRIPT LOAD/EVAL insertion and SCRIPT FLUSH.
std::size_t StoredLuaScriptCount();

// Wall-clock time a client's FUNCTION command may spend running the top level
// of one library. Loading blocks each worker in turn.
inline constexpr std::chrono::milliseconds kLuaFunctionLoadLimit{500};

// Builds a complete replacement Function registry in a hidden Lua runtime.
// Callers commit only after every worker compiled the whole catalog and
// registered identical metadata; commit is a non-failing pointer swap. An
// execution retains the runtime that created its Lua thread, so replacing the
// current catalog cannot invalidate a suspended EVAL or FCALL.
//
// load_limit bounds libraries this worker has not accepted before. Callers
// pass nullopt for catalogs that were already accepted elsewhere (durable
// recovery, replication, RDB): a slower or busier machine must not reject
// them. Only these loads can disable a library on a removed sandbox API.
// Existing disabled entries survive unrelated mutations without running again.
// A client LOAD or RESTORE supplies fresh entries and must pass normal checks.
absl::StatusOr<std::vector<LuaFunctionLibrary>>
StageCompleteLuaFunctionCatalogLocally(
    std::span<const LuaFunctionLibrary> target,
    std::optional<std::chrono::milliseconds> load_limit =
        kLuaFunctionLoadLimit);
void CommitStagedLuaFunctionCatalogLocally();
void AbortStagedLuaFunctionCatalogLocally();

void ReplaceStoredLuaFunctionCatalog(std::vector<LuaFunctionLibrary> libraries);
std::vector<LuaFunctionLibrary> SnapshotLuaFunctionLibraries();

LuaScriptKillResult RequestLuaScriptKill(bool function);
// While set, client scripts end with the SCRIPT KILL error, those that start
// later included. A script that already wrote runs on, because ending it would
// commit part of its writes. So does a script started with `in_writing_exec`:
// its EXEC would continue and commit without the writes of the script.
// Callable from any thread.
void SetLuaScriptsCancelled(bool cancelled);
std::optional<LuaRunningInvocation> SnapshotLuaRunningInvocation();
bool LuaScriptsBusy();
void SetLuaScriptBusyThresholdMs(std::uint64_t milliseconds);
std::uint64_t LuaScriptBusyThresholdMs();

}  // namespace lavik
