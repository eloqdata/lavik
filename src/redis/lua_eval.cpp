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

#include "lua_eval.h"

#include <openssl/evp.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <cctype>
#include <charconv>
#include <chrono>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "absl/container/flat_hash_map.h"
#include "absl/container/flat_hash_set.h"
#include "absl/status/status.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/str_split.h"
#include "absl/strings/strip.h"
#include "lavik/resp.h"
#include "script_stack.h"
#include "spdlog/spdlog.h"

extern "C" {
#include "lauxlib.h"
#include "lua.h"
#include "lualib.h"

int luaopen_bit(lua_State* state);
int luaopen_cjson(lua_State* state);
int luaopen_cmsgpack(lua_State* state);
int luaopen_struct(lua_State* state);
}

namespace lavik {
namespace {

constexpr int kMaxReplyDepth = 128;
std::atomic<std::uint64_t> g_script_busy_threshold_ms{5000};

struct ScriptKey : std::array<char, 40> {
  ScriptKey() = default;
  explicit ScriptKey(std::string_view sha) {
    std::copy_n(sha.data(), size(), data());
  }
};

// Like Dragonfly's ScriptMgr, the flat table stores a separately allocated
// immutable body. Rehashing the table therefore cannot invalidate views held
// by worker-local indexes. SCRIPT FLUSH clears every local index before
// releasing these bodies.
std::mutex g_script_bodies_mutex;
absl::flat_hash_map<ScriptKey, std::unique_ptr<const std::string>>
    g_script_bodies;

std::mutex g_function_catalog_mutex;
absl::flat_hash_map<std::string, LuaFunctionLibrary> g_function_libraries;

enum class LuaRunState : std::uint8_t {
  kClean,
  kDirty,
  kKillRequested,
};

struct LuaRunControl {
  std::chrono::steady_clock::time_point started_at_;
  std::chrono::steady_clock::time_point deadline_;
  std::atomic<LuaRunState> state_{LuaRunState::kClean};
  std::atomic<bool> busy_{false};
  bool replication_origin_ = false;
  bool in_writing_exec_ = false;
  bool is_function_ = false;
  std::string script_name_;
  std::vector<std::string> invocation_command_;
  RespVersion resp_version_ = RespVersion::k2;

  // The script runs on its own C stack while this is set, and leaves it with a
  // command in call_, or without one to let the worker do other work. What
  // both sides use lives here: a script that is given up while suspended never
  // unwinds its stack.
  std::unique_ptr<ScriptStack> stack_;
  std::optional<LuaRedisCall> call_;
  std::string_view command_reply_;
  bool reply_error_counted_ = false;
  std::vector<LuaErrorCount> pending_errors_;
};

char g_run_control_registry_key;
char g_function_load_registry_key;
std::mutex g_active_scripts_mutex;
std::vector<LuaRunControl*> g_active_scripts;
bool g_scripts_cancelled = false;  // guarded by g_active_scripts_mutex
std::atomic<std::uint32_t> g_busy_script_count{0};

// Redis replaces Lua's libc-dependent rand() implementation with the fixed
// 48-bit LCG used by redisLrand48(). Keep one stream next to each worker-local
// Lua runtime; math.randomseed() makes a particular invocation reproducible
// regardless of the host libc or architecture.
thread_local std::uint64_t g_lua_random_state = 0x1234abcd330eULL;

std::string FoldFunctionName(std::string_view name) {
  std::string folded(name);
  for (char& byte : folded) {
    byte = static_cast<char>(std::tolower(static_cast<unsigned char>(byte)));
  }
  return folded;
}

bool ValidFunctionName(std::string_view name) {
  if (name.empty()) return false;
  return std::all_of(name.begin(), name.end(), [](unsigned char byte) {
    return std::isalnum(byte) != 0 || byte == '_';
  });
}

struct StagedLuaFunction {
  LuaFunctionInfo info_;
  int registry_ref_ = LUA_NOREF;
};

struct StagedLuaLibrary {
  LuaFunctionLibrary info_;
  std::vector<StagedLuaFunction> functions_;
};

struct FunctionLoadContext {
  StagedLuaLibrary* library_ = nullptr;
  std::chrono::steady_clock::time_point deadline_;
  bool limit_exceeded_ = false;
  std::string_view disabled_api_ = {};
};

void RawGetField(lua_State* state, int table, const char* field);
int RedisCall(lua_State* state);

std::optional<std::uint64_t> ParseScriptFlag(std::string_view flag) {
  if (flag == "no-writes") return kLuaFunctionNoWrites;
  if (flag == "allow-oom") return kLuaFunctionAllowOom;
  if (flag == "allow-stale") return kLuaFunctionAllowStale;
  if (flag == "no-cluster") return kLuaFunctionNoCluster;
  if (flag == "allow-cross-slot-keys") {
    return kLuaFunctionAllowCrossSlotKeys;
  }
  return std::nullopt;
}

std::optional<std::uint64_t> ParseFunctionFlag(std::string_view flag) {
  return ParseScriptFlag(FoldFunctionName(flag));
}

void RawGetFieldCaseInsensitive(lua_State* state, int table,
                                std::string_view field) {
  table = table < 0 ? lua_gettop(state) + table + 1 : table;
  lua_pushnil(state);
  while (lua_next(state, table) != 0) {
    if (lua_type(state, -2) == LUA_TSTRING) {
      std::size_t size = 0;
      const char* key = lua_tolstring(state, -2, &size);
      if (FoldFunctionName(std::string_view(key, size)) == field) {
        lua_remove(state, -2);
        return;
      }
    }
    lua_pop(state, 1);
  }
  lua_pushnil(state);
}

FunctionLoadContext* CurrentFunctionLoad(lua_State* state) {
  lua_pushlightuserdata(state, &g_function_load_registry_key);
  lua_rawget(state, LUA_REGISTRYINDEX);
  auto* context = static_cast<FunctionLoadContext*>(lua_touserdata(state, -1));
  lua_pop(state, 1);
  return context;
}

int RedisRegisterFunction(lua_State* state) {
  auto* context = CurrentFunctionLoad(state);
  if (context == nullptr || context->library_ == nullptr) {
    return luaL_error(
        state, "redis.register_function can only be called on FUNCTION LOAD");
  }

  int callback_index = 0;
  LuaFunctionInfo info;
  const int argc = lua_gettop(state);
  if (argc == 2) {
    if (lua_type(state, 1) != LUA_TSTRING ||
        lua_type(state, 2) != LUA_TFUNCTION) {
      return luaL_error(state,
                        "redis.register_function requires a name and callback");
    }
    std::size_t size = 0;
    const char* name = lua_tolstring(state, 1, &size);
    info.name_.assign(name, size);
    callback_index = 2;
  } else if (argc == 1 && lua_istable(state, 1)) {
    lua_pushnil(state);
    while (lua_next(state, 1) != 0) {
      if (lua_type(state, -2) != LUA_TSTRING) {
        lua_pop(state, 2);
        return luaL_error(
            state,
            "named argument key given to redis.register_function is not a "
            "string");
      }
      std::size_t key_size = 0;
      const char* key = lua_tolstring(state, -2, &key_size);
      const std::string folded =
          FoldFunctionName(std::string_view(key, key_size));
      if (folded != "function_name" && folded != "description" &&
          folded != "flags" && folded != "callback") {
        lua_pop(state, 2);
        return luaL_error(state,
                          "unknown argument given to redis.register_function");
      }
      lua_pop(state, 1);
    }

    RawGetFieldCaseInsensitive(state, 1, "function_name");
    if (lua_type(state, -1) != LUA_TSTRING) {
      lua_pop(state, 1);
      return luaL_error(state, "function_name must be a string");
    }
    std::size_t size = 0;
    const char* name = lua_tolstring(state, -1, &size);
    info.name_.assign(name, size);
    lua_pop(state, 1);

    RawGetFieldCaseInsensitive(state, 1, "description");
    if (!lua_isnil(state, -1)) {
      if (lua_type(state, -1) != LUA_TSTRING) {
        lua_pop(state, 1);
        return luaL_error(state, "description must be a string");
      }
      const char* description = lua_tolstring(state, -1, &size);
      info.description_.emplace(description, size);
    }
    lua_pop(state, 1);

    RawGetFieldCaseInsensitive(state, 1, "flags");
    if (!lua_isnil(state, -1)) {
      if (!lua_istable(state, -1)) {
        lua_pop(state, 1);
        return luaL_error(state, "flags must be a table");
      }
      for (int index = 1;; ++index) {
        lua_rawgeti(state, -1, index);
        if (lua_isnil(state, -1)) {
          lua_pop(state, 1);
          break;
        }
        if (lua_type(state, -1) != LUA_TSTRING) {
          lua_pop(state, 2);
          return luaL_error(state, "function flags must be strings");
        }
        const char* flag = lua_tolstring(state, -1, &size);
        auto parsed = ParseFunctionFlag(std::string_view(flag, size));
        if (!parsed.has_value()) {
          std::string invalid(flag, size);
          lua_pop(state, 2);
          return luaL_error(state, "unknown flag given: %s", invalid.c_str());
        }
        info.flags_ |= *parsed;
        lua_pop(state, 1);
      }
    }
    lua_pop(state, 1);

    RawGetFieldCaseInsensitive(state, 1, "callback");
    if (lua_type(state, -1) != LUA_TFUNCTION) {
      lua_pop(state, 1);
      return luaL_error(state, "callback must be a function");
    }
    callback_index = lua_gettop(state);
  } else {
    return luaL_error(state,
                      "wrong number of arguments to redis.register_function");
  }

  if (!ValidFunctionName(info.name_)) {
    if (callback_index > argc) lua_pop(state, 1);
    return luaL_error(
        state,
        "Function names can only contain letters, numbers, or underscores");
  }
  const std::string folded = FoldFunctionName(info.name_);
  const auto duplicate = std::find_if(
      context->library_->functions_.begin(),
      context->library_->functions_.end(), [&](const StagedLuaFunction& fn) {
        return FoldFunctionName(fn.info_.name_) == folded;
      });
  if (duplicate != context->library_->functions_.end()) {
    if (callback_index > argc) lua_pop(state, 1);
    return luaL_error(state, "Function already exists in the library");
  }

  lua_pushvalue(state, callback_index);
  const int registry_ref = luaL_ref(state, LUA_REGISTRYINDEX);
  context->library_->info_.functions_.push_back(info);
  context->library_->functions_.push_back(
      StagedLuaFunction{std::move(info), registry_ref});
  if (callback_index > argc) lua_pop(state, 1);
  return 0;
}

std::int32_t NextLuaRandom() {
  constexpr std::uint64_t kMask = (1ULL << 48) - 1;
  g_lua_random_state = (g_lua_random_state * 0x5deece66dULL + 0xbULL) & kMask;
  return static_cast<std::int32_t>(g_lua_random_state >> 17);
}

int RedisMathRandom(lua_State* state) {
  constexpr std::int32_t kRandomMax = 0x7fffffff;
  const lua_Number random =
      static_cast<lua_Number>(NextLuaRandom() % kRandomMax) /
      static_cast<lua_Number>(kRandomMax);
  switch (lua_gettop(state)) {
    case 0:
      lua_pushnumber(state, random);
      return 1;
    case 1: {
      const int upper = luaL_checkint(state, 1);
      luaL_argcheck(state, upper >= 1, 1, "interval is empty");
      lua_pushnumber(state, std::floor(random * upper) + 1);
      return 1;
    }
    case 2: {
      const int lower = luaL_checkint(state, 1);
      const int upper = luaL_checkint(state, 2);
      luaL_argcheck(state, lower <= upper, 2, "interval is empty");
      lua_pushnumber(state, std::floor(random * (upper - lower + 1.0)) + lower);
      return 1;
    }
    default:
      return luaL_error(state, "wrong number of arguments");
  }
}

int RedisMathRandomSeed(lua_State* state) {
  const std::int32_t seed = luaL_checkint(state, 1);
  g_lua_random_state =
      (static_cast<std::uint64_t>(static_cast<std::uint32_t>(seed)) << 16) |
      0x330eULL;
  return 0;
}

int RedisReplicateCommands(lua_State* state) {
  // Since Redis 7, effects replication is always enabled and this legacy API
  // is retained solely for compatibility.
  lua_pushboolean(state, 1);
  return 1;
}

int RedisSetResp(lua_State* state) {
  if (lua_gettop(state) != 1) {
    return luaL_error(state, "redis.setresp() requires one argument.");
  }
  const int version = static_cast<int>(lua_tonumber(state, 1));
  if (version != 2 && version != 3) {
    return luaL_error(state, "RESP version must be 2 or 3.");
  }
  lua_pushlightuserdata(state, &g_run_control_registry_key);
  lua_rawget(state, LUA_REGISTRYINDEX);
  auto* control = static_cast<LuaRunControl*>(lua_touserdata(state, -1));
  lua_pop(state, 1);
  if (control == nullptr) {
    return luaL_error(
        state, "redis.setresp() is only available while running a script.");
  }
  control->resp_version_ = version == 3 ? RespVersion::k3 : RespVersion::k2;
  return 0;
}

int RedisLog(lua_State* state) {
  const int argc = lua_gettop(state);
  if (argc < 2) {
    return luaL_error(state, "redis.log() requires two arguments or more.");
  }
  if (!lua_isnumber(state, 1)) {
    return luaL_error(state, "First argument must be a number (log level).");
  }
  const int level = static_cast<int>(lua_tonumber(state, 1));
  if (level < 0 || level > 3) {
    return luaL_error(state, "Invalid debug level.");
  }

  std::string message;
  for (int index = 2; index <= argc; ++index) {
    std::size_t size = 0;
    const char* value = lua_tolstring(state, index, &size);
    if (value == nullptr) continue;
    if (index != 2) message.push_back(' ');
    message.append(value, size);
  }
  switch (level) {
    case 0:
    case 1:
      spdlog::debug("{}", message);
      break;
    case 2:
      spdlog::info("{}", message);
      break;
    case 3:
      spdlog::warn("{}", message);
      break;
  }
  return 0;
}

void RegisterActiveScript(LuaRunControl* run) {
  std::lock_guard lock(g_active_scripts_mutex);
  if (g_scripts_cancelled && !run->replication_origin_ &&
      !run->in_writing_exec_) {
    run->state_.store(LuaRunState::kKillRequested, std::memory_order_release);
  }
  g_active_scripts.push_back(run);
}

void UnregisterActiveScript(LuaRunControl* run) {
  std::lock_guard lock(g_active_scripts_mutex);
  const auto found =
      std::find(g_active_scripts.begin(), g_active_scripts.end(), run);
  if (found != g_active_scripts.end()) g_active_scripts.erase(found);
}

void ScriptInstructionHook(lua_State* state, lua_Debug*) {
  lua_pushlightuserdata(state, &g_run_control_registry_key);
  lua_rawget(state, LUA_REGISTRYINDEX);
  auto* control = static_cast<LuaRunControl*>(lua_touserdata(state, -1));
  lua_pop(state, 1);
  if (control == nullptr) return;
  if (control->state_.load(std::memory_order_acquire) ==
      LuaRunState::kKillRequested) {
    // A count hook error can be caught by Lua pcall. Once a kill is pending,
    // run this hook at every line boundary so a script cannot catch the error
    // and return to an outer loop indefinitely. Backward jumps also generate
    // line-hook events, which covers single-line loops used by Redis clients.
    lua_sethook(state, ScriptInstructionHook, LUA_MASKLINE, 0);
    (void)luaL_error(state, control->is_function_
                                ? "Script killed by user with FUNCTION KILL..."
                                : "Script killed by user with SCRIPT KILL...");
    return;
  }
  if (std::chrono::steady_clock::now() < control->deadline_) return;
  if (!control->busy_.exchange(true, std::memory_order_acq_rel)) {
    g_busy_script_count.fetch_add(1, std::memory_order_acq_rel);
    spdlog::warn(
        "Slow script detected: still in execution after {} milliseconds. "
        "You can try killing the script using the {} KILL command. "
        "Script name is: {}.",
        g_script_busy_threshold_ms.load(std::memory_order_acquire),
        control->is_function_ ? "FUNCTION" : "SCRIPT", control->script_name_);
  }
  // After the busy threshold, return to the host from time to time so that this
  // worker can process pending requests, SCRIPT KILL included, without ending
  // the script.
  control->stack_->Suspend();
}

std::string LuaError(lua_State* state) {
  std::size_t size = 0;
  const char* text = lua_tolstring(state, -1, &size);
  return text == nullptr ? "unknown Lua error" : std::string(text, size);
}

int AppendBytecode(lua_State*, const void* bytes, std::size_t size,
                   void* output) {
  static_cast<std::string*>(output)->append(static_cast<const char*>(bytes),
                                            size);
  return 0;
}

void OpenLibrary(lua_State* state, const char* name, lua_CFunction open) {
  lua_pushcfunction(state, open);
  lua_pushstring(state, name);
  lua_call(state, 1, 0);
}

// pcall() as Redis 7 defines it: a caught error table with an `err` field,
// which is what redis.call raises, becomes that text. Scripts written for Redis
// pass the second result to string functions and to redis.error_reply().
int RedisPcall(lua_State* state) {
  luaL_checkany(state, 1);
  // Place the first result before the call, which may fill the stack.
  lua_pushboolean(state, 1);
  lua_insert(state, 1);
  if (lua_pcall(state, lua_gettop(state) - 2, LUA_MULTRET, 0) == 0) {
    return lua_gettop(state);
  }
  if (lua_istable(state, -1)) {
    RawGetField(state, -1, "err");
    if (lua_type(state, -1) == LUA_TSTRING)
      lua_replace(state, -2);
    else
      lua_pop(state, 1);
  }
  lua_pushboolean(state, 0);
  lua_replace(state, 1);
  return 2;
}

int Sha1Hex(lua_State* state) {
  if (lua_gettop(state) != 1) {
    return luaL_error(state, "wrong number of arguments");
  }
  std::size_t size = 0;
  const char* text = luaL_checklstring(state, 1, &size);
  const std::string sha = LuaScriptSha1(std::string_view(text, size));
  lua_pushlstring(state, sha.data(), sha.size());
  return 1;
}

constexpr std::string_view kRedisLibrary = R"LUA(
redis = {}

local function lavik_dispatch(protected_call, ...)
  local result = {__lavik_call(protected_call, ...)}
  if not result[1] then
    if protected_call then
      return {err = result[2], ignore_error_stats_update = result[3]}
    end
    error({err = result[2], ignore_error_stats_update = result[3]}, 2)
  end
  return result[2]
end

function redis.call(...)
  return lavik_dispatch(false, ...)
end

function redis.pcall(...)
  return lavik_dispatch(true, ...)
end

function redis.error_reply(message)
  if message == '' then message = 'ERR' end
  return {err = message}
end

function redis.status_reply(message)
  return {ok = message}
end

redis.sha1hex = __lavik_sha1hex
redis.REDIS_VERSION = "7.2.4"
redis.REDIS_VERSION_NUM = 0x00070204
redis.LOG_DEBUG = 0
redis.LOG_VERBOSE = 1
redis.LOG_NOTICE = 2
redis.LOG_WARNING = 3
)LUA";

void SetTableFunction(lua_State* state, int table, const char* name,
                      lua_CFunction function) {
  if (table < 0) table = lua_gettop(state) + table + 1;
  lua_pushcfunction(state, function);
  lua_setfield(state, table, name);
}

void SetStringArray(lua_State* state, const char* name,
                    CommandArgsView values) {
  lua_createtable(state, static_cast<int>(values.size()), 0);
  for (std::size_t i = 0; i < values.size(); ++i) {
    lua_pushlstring(state, values[i].data(), values[i].size());
    lua_rawseti(state, -2, static_cast<int>(i + 1));
  }
  lua_enablereadonlytable(state, LUA_GLOBALSINDEX, 0);
  lua_setglobal(state, name);
  lua_enablereadonlytable(state, LUA_GLOBALSINDEX, 1);
}

void SetGlobalNil(lua_State* state, const char* name) {
  lua_pushnil(state);
  lua_enablereadonlytable(state, LUA_GLOBALSINDEX, 0);
  lua_setglobal(state, name);
  lua_enablereadonlytable(state, LUA_GLOBALSINDEX, 1);
}

void PushStringArray(lua_State* state, CommandArgsView values) {
  lua_createtable(state, static_cast<int>(values.size()), 0);
  for (std::size_t i = 0; i < values.size(); ++i) {
    lua_pushlstring(state, values[i].data(), values[i].size());
    lua_rawseti(state, -2, static_cast<int>(i + 1));
  }
}

int AbsoluteStackIndex(lua_State* state, int index) {
  return index < 0 ? lua_gettop(state) + index + 1 : index;
}

void ProtectTableRecursively(lua_State* state, int index) {
  index = AbsoluteStackIndex(state, index);
  if (!lua_istable(state, index) || lua_isreadonlytable(state, index)) return;
  // Mark before descending so cycles such as _G._G terminate immediately.
  lua_enablereadonlytable(state, index, 1);
  lua_pushnil(state);
  while (lua_next(state, index) != 0) {
    if (lua_istable(state, -1)) ProtectTableRecursively(state, -1);
    lua_pop(state, 1);
  }
  if (lua_getmetatable(state, index) != 0) {
    ProtectTableRecursively(state, -1);
    lua_pop(state, 1);
  }
}

int ProtectedGlobalIndex(lua_State* state) {
  if (lua_gettop(state) != 2) {
    return luaL_error(state,
                      "Wrong number of arguments to protected global lookup");
  }
  std::size_t size = 0;
  const char* name = lua_tolstring(state, 2, &size);
  if (name == nullptr) {
    return luaL_error(state, "Global variable name must be a string or number");
  }
  // luaL_error's Lua 5.1 formatter does not support precision-qualified %s.
  // Build the value on the Lua stack so arbitrary-length names remain intact
  // without crossing a C++ destructor with lua_error's longjmp.
  lua_pushliteral(state,
                  "Script attempted to access nonexistent global variable '");
  lua_pushlstring(state, name, size);
  lua_pushliteral(state, "'");
  lua_concat(state, 3);
  return lua_error(state);
}

constexpr std::array kRemovedLuaApis{"newproxy", "getfenv", "setfenv"};

// The outer pcall invokes this handler before unwinding. Inspect the actual
// failing lookup and its key, never the error text a library can manufacture.
// A probe caught by the library's own pcall does not reach this handler.
int StoredLibraryError(lua_State* state) {
  lua_Debug frame{};
  if (lua_getstack(state, 1, &frame) && lua_getinfo(state, "f", &frame) &&
      lua_tocfunction(state, -1) == ProtectedGlobalIndex &&
      lua_getlocal(state, &frame, 2) != nullptr &&
      lua_type(state, -1) == LUA_TSTRING) {
    std::size_t size = 0;
    const char* key = lua_tolstring(state, -1, &size);
    for (const char* api : kRemovedLuaApis) {
      if (std::string_view(key, size) == api) {
        CurrentFunctionLoad(state)->disabled_api_ = api;
        break;
      }
    }
  }
  lua_settop(state, 1);
  return 1;
}

// Values of a basic type share one metatable per VM. Strings have one, and no
// table reachable from the globals leads to it, so protect these separately.
void ProtectBasicTypeMetatables(lua_State* state) {
  const int base = lua_gettop(state);
  lua_pushliteral(state, "");
  lua_pushnumber(state, 0);
  lua_pushboolean(state, 0);
  lua_pushnil(state);
  lua_pushcfunction(state, ProtectedGlobalIndex);
  lua_newthread(state);
  lua_pushlightuserdata(state, state);
  for (int value = lua_gettop(state); value > base; --value) {
    if (lua_getmetatable(state, value) != 0) {
      ProtectTableRecursively(state, -1);
      lua_pop(state, 1);
    }
  }
  lua_settop(state, base);
}

void InstallProtectedGlobalMetatable(lua_State* state) {
  lua_pushvalue(state, LUA_GLOBALSINDEX);
  lua_createtable(state, 0, 1);
  lua_pushcfunction(state, ProtectedGlobalIndex);
  lua_setfield(state, -2, "__index");
  lua_setmetatable(state, -2);
  lua_pop(state, 1);
}

struct CachedLuaFunction {
  std::string_view bytecode_;
  int registry_ref_ = LUA_NOREF;
  std::uint64_t flags_ = 0;
};

struct LocalLuaFunction {
  LuaFunctionInfo info_;
  int registry_ref_ = LUA_NOREF;
};

struct LocalLuaLibrary {
  std::string name_;
  std::string code_;
  absl::flat_hash_map<std::string, LocalLuaFunction> functions_;
};

struct LocalLuaFunctionLookup {
  LocalLuaLibrary* library_ = nullptr;
  LocalLuaFunction* function_ = nullptr;
};

absl::StatusOr<std::pair<std::string, std::string>> ParseLibraryMetadata(
    std::string_view code) {
  if (!code.starts_with("#!")) {
    return absl::InvalidArgumentError("Missing library metadata");
  }
  const std::size_t newline = code.find('\n');
  if (newline == std::string_view::npos) {
    return absl::InvalidArgumentError("Invalid library metadata");
  }
  std::string_view header = code.substr(2, newline - 2);
  while (!header.empty() &&
         std::isspace(static_cast<unsigned char>(header.front())) != 0) {
    header.remove_prefix(1);
  }
  const std::size_t engine_end = header.find_first_of(" \t\r");
  const std::string_view engine = header.substr(0, engine_end);
  if (FoldFunctionName(engine) != "lua") {
    return absl::InvalidArgumentError(
        absl::StrCat("Engine '", engine, "' not found"));
  }
  header = engine_end == std::string_view::npos ? std::string_view{}
                                                : header.substr(engine_end);
  std::optional<std::string> name;
  while (!header.empty()) {
    while (!header.empty() &&
           std::isspace(static_cast<unsigned char>(header.front())) != 0) {
      header.remove_prefix(1);
    }
    if (header.empty()) break;
    const std::size_t end = header.find_first_of(" \t\r");
    const std::string_view token = header.substr(0, end);
    if (!token.starts_with("name=") || name.has_value()) {
      return absl::InvalidArgumentError(
          absl::StrCat("Invalid metadata value given: ", token));
    }
    name.emplace(token.substr(5));
    header =
        end == std::string_view::npos ? std::string_view{} : header.substr(end);
  }
  if (!name.has_value()) {
    return absl::InvalidArgumentError("Library name was not given");
  }
  if (!ValidFunctionName(*name)) {
    return absl::InvalidArgumentError(
        "Library names can only contain letters, numbers, or underscores");
  }
  return std::pair{std::move(*name), std::string("LUA")};
}

constexpr char kFunctionLoadError[] =
    "FUNCTION LOAD exceeded the maximum execution time";

void FunctionLoadInstructionHook(lua_State* state, lua_Debug*) {
  auto* context = CurrentFunctionLoad(state);
  if (context != nullptr && context->library_ != nullptr &&
      std::chrono::steady_clock::now() >= context->deadline_) {
    // As for a kill: pcall can catch this error, so raise it again at every
    // following line until the whole library has unwound. The rest of the
    // current line may still finish, so record the failure as well.
    context->limit_exceeded_ = true;
    lua_sethook(state, FunctionLoadInstructionHook, LUA_MASKLINE, 0);
    (void)luaL_error(state, kFunctionLoadError);
  }
}

class LuaWorkerRuntime {
 public:
  static absl::StatusOr<std::shared_ptr<LuaWorkerRuntime>> Create() {
    auto runtime = std::shared_ptr<LuaWorkerRuntime>(new LuaWorkerRuntime());
    runtime->root_ = luaL_newstate();
    if (runtime->root_ == nullptr) {
      return absl::ResourceExhaustedError("unable to create Lua interpreter");
    }
    lua_State* state = runtime->root_;
    OpenLibrary(state, "", luaopen_base);
    OpenLibrary(state, LUA_TABLIBNAME, luaopen_table);
    OpenLibrary(state, LUA_STRLIBNAME, luaopen_string);
    OpenLibrary(state, LUA_MATHLIBNAME, luaopen_math);
    OpenLibrary(state, "cjson", luaopen_cjson);
    OpenLibrary(state, "struct", luaopen_struct);
    OpenLibrary(state, "cmsgpack", luaopen_cmsgpack);
    OpenLibrary(state, "bit", luaopen_bit);
    // newproxy() is the only way for a script to attach a __gc finalizer. Lua
    // runs finalizers with hooks disabled, out of reach of the time limit and
    // SCRIPT KILL, and possibly during a later script. getfenv() and setfenv()
    // reach the environments of any function on the call stack and of the
    // current thread, which later scripts share even though the global table
    // itself is read-only.
    for (const char* unsafe : {"dofile", "loadfile", "print"}) {
      lua_pushnil(state);
      lua_setglobal(state, unsafe);
    }
    for (const char* unsafe : kRemovedLuaApis) {
      lua_pushnil(state);
      lua_setglobal(state, unsafe);
    }
    lua_pushcfunction(state, RedisPcall);
    lua_setglobal(state, "pcall");
    lua_pushcfunction(state, RedisCall);
    lua_setglobal(state, "__lavik_call");
    lua_pushcfunction(state, Sha1Hex);
    lua_setglobal(state, "__lavik_sha1hex");
    if (luaL_loadbuffer(state, kRedisLibrary.data(), kRedisLibrary.size(),
                        "@lavik_redis") != 0 ||
        lua_pcall(state, 0, 0, 0) != 0) {
      return absl::InternalError(LuaError(state));
    }

    lua_getglobal(state, "redis");
    SetTableFunction(state, -1, "log", RedisLog);
    SetTableFunction(state, -1, "replicate_commands", RedisReplicateCommands);
    SetTableFunction(state, -1, "setresp", RedisSetResp);
    SetTableFunction(state, -1, "register_function", RedisRegisterFunction);
    lua_pop(state, 1);
    lua_getglobal(state, "math");
    SetTableFunction(state, -1, "random", RedisMathRandom);
    SetTableFunction(state, -1, "randomseed", RedisMathRandomSeed);
    lua_pop(state, 1);

    // Valkey protects its persistent global environment recursively. KEYS and
    // ARGV are replaced by the host between serialized executions by briefly
    // opening only the global table itself. Its protected __index also rejects
    // reads of absent globals; returning nil would let pcall hide sandbox
    // violations and would expose loadfile/dofile/print as ordinary nils.
    InstallProtectedGlobalMetatable(state);
    lua_pushvalue(state, LUA_GLOBALSINDEX);
    ProtectTableRecursively(state, -1);
    lua_pop(state, 1);
    ProtectBasicTypeMetatables(state);
    return runtime;
  }

  LuaWorkerRuntime(const LuaWorkerRuntime&) = delete;
  LuaWorkerRuntime& operator=(const LuaWorkerRuntime&) = delete;

  ~LuaWorkerRuntime() {
    if (root_ != nullptr) lua_close(root_);
  }

  lua_State* NewThread(int* registry_ref) {
    lua_State* thread = lua_newthread(root_);
    *registry_ref = luaL_ref(root_, LUA_REGISTRYINDEX);
    return thread;
  }

  void ReleaseThread(int registry_ref) {
    luaL_unref(root_, LUA_REGISTRYINDEX, registry_ref);
    if (++completed_executions_ % 50 == 0) {
      (void)lua_gc(root_, LUA_GCSTEP, 50);
    }
  }

  bool Cache(std::string_view sha, std::string_view bytecode,
             std::uint64_t flags) {
    if (sha.size() != ScriptKey{}.size()) return false;
    const ScriptKey key(sha);
    if (scripts_.contains(key)) return true;
    if (luaL_loadbytecode(root_, bytecode.data(), bytecode.size(),
                          "@cached_script") != 0) {
      lua_pop(root_, 1);
      return false;
    }
    const int function_ref = luaL_ref(root_, LUA_REGISTRYINDEX);
    scripts_.emplace(key, CachedLuaFunction{bytecode, function_ref, flags});
    return true;
  }

  bool PushCached(lua_State* thread, std::string_view sha,
                  std::uint64_t* flags) {
    if (sha.size() != ScriptKey{}.size()) return false;
    const auto found = scripts_.find(ScriptKey(sha));
    if (found == scripts_.end()) return false;
    *flags = found->second.flags_;
    lua_rawgeti(root_, LUA_REGISTRYINDEX, found->second.registry_ref_);
    lua_xmove(root_, thread, 1);
    return true;
  }

  std::optional<std::string_view> Find(std::string_view sha) const {
    if (sha.size() != ScriptKey{}.size()) return std::nullopt;
    const auto found = scripts_.find(ScriptKey(sha));
    if (found == scripts_.end()) return std::nullopt;
    return found->second.bytecode_;
  }

  void ClearScripts() {
    for (const auto& [key, script] : scripts_) {
      (void)key;
      luaL_unref(root_, LUA_REGISTRYINDEX, script.registry_ref_);
    }
    scripts_.clear();
    (void)lua_gc(root_, LUA_GCCOLLECT, 0);
  }

  absl::Status CopyScriptsTo(LuaWorkerRuntime* target) const {
    if (target == nullptr) {
      return absl::InvalidArgumentError("missing target Lua runtime");
    }
    for (const auto& [key, script] : scripts_) {
      if (!target->Cache(std::string_view(key.data(), key.size()),
                         script.bytecode_, script.flags_)) {
        return absl::InternalError("failed to clone Lua script cache");
      }
    }
    return absl::OkStatus();
  }

  bool HasLibrary(std::string_view name, std::string_view code) const {
    const auto found = libraries_.find(name);
    return found != libraries_.end() && found->second->code_ == code;
  }

  absl::StatusOr<LuaFunctionLibrary> StageFunctionLibrary(
      const LuaFunctionLibrary& entry,
      std::optional<std::chrono::milliseconds> load_limit, bool recovering) {
    const std::string_view code = entry.code_;
    if (staged_library_ != nullptr) {
      return absl::FailedPreconditionError(
          "another function library is already staged");
    }
    auto metadata = ParseLibraryMetadata(code);
    if (!metadata.ok()) return metadata.status();
    const std::string& library_name = metadata->first;
    const auto existing_library = libraries_.find(library_name);
    if (existing_library != libraries_.end()) {
      return absl::AlreadyExistsError(
          absl::StrCat("Library '", library_name, "' already exists"));
    }

    auto staged = std::make_unique<StagedLuaLibrary>();
    staged->info_.name_ = library_name;
    staged->info_.engine_ = metadata->second;
    staged->info_.code_.assign(code);
    if (!entry.disabled_api_.empty()) {
      staged->info_.disabled_api_ = entry.disabled_api_;
      staged_library_ = std::move(staged);
      return staged_library_->info_;
    }

    // Functions receive keys and arguments only through their two callback
    // parameters. Do not leak globals left by an earlier EVAL invocation into
    // library initialization or callback closures.
    SetGlobalNil(root_, "KEYS");
    SetGlobalNil(root_, "ARGV");

    const int base = lua_gettop(root_);
    FunctionLoadContext context{
        .library_ = staged.get(),
        .deadline_ = load_limit.has_value()
                         ? std::chrono::steady_clock::now() + *load_limit
                         : std::chrono::steady_clock::time_point::max(),
    };
    lua_pushlightuserdata(root_, &g_function_load_registry_key);
    lua_pushlightuserdata(root_, &context);
    lua_rawset(root_, LUA_REGISTRYINDEX);
    lua_sethook(root_, FunctionLoadInstructionHook, LUA_MASKCOUNT, 100000);
    const std::string chunk_name = absl::StrCat("@", library_name);
    const std::size_t body_offset = code.find('\n');
    const std::string_view body = code.substr(body_offset);
    if (recovering) lua_pushcfunction(root_, StoredLibraryError);
    const int loaded =
        luaL_loadbuffer(root_, body.data(), body.size(), chunk_name.c_str());
    const int executed = loaded == 0
                             ? lua_pcall(root_, 0, 0, recovering ? base + 1 : 0)
                             : loaded;
    lua_sethook(root_, nullptr, 0, 0);
    lua_pushlightuserdata(root_, &g_function_load_registry_key);
    lua_pushnil(root_);
    lua_rawset(root_, LUA_REGISTRYINDEX);
    if (executed != 0 || context.limit_exceeded_) {
      const std::string error =
          executed != 0 ? LuaError(root_) : std::string(kFunctionLoadError);
      lua_settop(root_, base);
      ReleaseStaged(staged.get());
      if (executed == LUA_ERRRUN && !context.disabled_api_.empty()) {
        // Registration is dynamic. Even callbacks registered before this
        // failure belong to an incomplete library and must never be exposed.
        staged->info_.functions_.clear();
        staged->info_.disabled_api_ = context.disabled_api_;
        return std::move(staged->info_);
      }
      return absl::InvalidArgumentError(error);
    }
    lua_settop(root_, base);

    for (const StagedLuaFunction& function : staged->functions_) {
      const auto collision =
          functions_.find(FoldFunctionName(function.info_.name_));
      if (collision != functions_.end()) {
        const std::string name = function.info_.name_;
        ReleaseStaged(staged.get());
        return absl::AlreadyExistsError(
            absl::StrCat("Function ", name, " already exists"));
      }
    }
    LuaFunctionLibrary info = staged->info_;
    staged_library_ = std::move(staged);
    return info;
  }

  void CommitStagedFunctionLibrary() {
    if (staged_library_ == nullptr) return;
    const std::string name = staged_library_->info_.name_;

    auto library = std::make_unique<LocalLuaLibrary>();
    library->name_ = name;
    // Reserve a disabled library's name, but keep its source only in the
    // catalog. Resubmitting it must not qualify for the load-time exemption.
    if (staged_library_->info_.disabled_api_.empty()) {
      library->code_ = std::move(staged_library_->info_.code_);
    }
    for (StagedLuaFunction& staged : staged_library_->functions_) {
      const std::string folded = FoldFunctionName(staged.info_.name_);
      library->functions_.emplace(
          folded,
          LocalLuaFunction{std::move(staged.info_),
                           std::exchange(staged.registry_ref_, LUA_NOREF)});
    }
    LocalLuaLibrary* library_ptr = library.get();
    auto [entry, inserted] = libraries_.emplace(name, std::move(library));
    if (!inserted) return;
    for (auto& [folded, function] : entry->second->functions_) {
      functions_.emplace(folded,
                         LocalLuaFunctionLookup{library_ptr, &function});
    }
    staged_library_.reset();
  }

  bool PushFunction(lua_State* thread, std::string_view name,
                    std::uint64_t* flags) {
    const auto found = functions_.find(FoldFunctionName(name));
    if (found == functions_.end()) return false;
    if (flags != nullptr) *flags = found->second.function_->info_.flags_;
    lua_rawgeti(root_, LUA_REGISTRYINDEX,
                found->second.function_->registry_ref_);
    lua_xmove(root_, thread, 1);
    return true;
  }

 private:
  LuaWorkerRuntime() = default;

  void ReleaseStaged(StagedLuaLibrary* staged) {
    for (StagedLuaFunction& function : staged->functions_) {
      if (function.registry_ref_ != LUA_NOREF) {
        luaL_unref(root_, LUA_REGISTRYINDEX, function.registry_ref_);
        function.registry_ref_ = LUA_NOREF;
      }
    }
  }

  lua_State* root_ = nullptr;
  absl::flat_hash_map<ScriptKey, CachedLuaFunction> scripts_;
  absl::flat_hash_map<std::string, std::unique_ptr<LocalLuaLibrary>> libraries_;
  absl::flat_hash_map<std::string, LocalLuaFunctionLookup> functions_;
  std::unique_ptr<StagedLuaLibrary> staged_library_;
  std::uint64_t completed_executions_ = 0;
};

thread_local std::shared_ptr<LuaWorkerRuntime> g_lua_runtime;
thread_local std::shared_ptr<LuaWorkerRuntime> g_staged_lua_runtime;
// A worker runs one script at a time, so one stack serves all of them.
thread_local std::unique_ptr<ScriptStack> g_idle_script_stack;

absl::StatusOr<std::shared_ptr<LuaWorkerRuntime>> WorkerLuaRuntime() {
  if (g_lua_runtime == nullptr) {
    auto runtime = LuaWorkerRuntime::Create();
    if (!runtime.ok()) return runtime.status();
    g_lua_runtime = std::move(*runtime);
  }
  return g_lua_runtime;
}

absl::Status ReadLine(std::string_view encoded, std::size_t* position,
                      std::string_view* line) {
  const std::size_t end = encoded.find("\r\n", *position);
  if (end == std::string_view::npos) {
    return absl::InvalidArgumentError("truncated RESP reply");
  }
  *line = encoded.substr(*position, end - *position);
  *position = end + 2;
  return absl::OkStatus();
}

absl::StatusOr<long long> ParseLength(std::string_view text) {
  long long value = 0;
  const char* begin = text.data();
  const char* end = begin + text.size();
  const auto parsed = std::from_chars(begin, end, value);
  if (parsed.ec != std::errc{} || parsed.ptr != end) {
    return absl::InvalidArgumentError("invalid RESP length");
  }
  return value;
}

absl::Status PushWrappedString(lua_State* state, const char* field,
                               std::string_view value) {
  lua_createtable(state, 0, 1);
  lua_pushlstring(state, value.data(), value.size());
  lua_setfield(state, -2, field);
  return absl::OkStatus();
}

absl::Status ReadBulkPayload(std::string_view encoded, std::size_t* position,
                             std::string_view* payload) {
  std::string_view line;
  absl::Status status = ReadLine(encoded, position, &line);
  if (!status.ok()) return status;
  auto length = ParseLength(line);
  if (!length.ok()) return length.status();
  if (*length < 0 ||
      static_cast<std::uint64_t>(*length) > encoded.size() - *position) {
    return absl::InvalidArgumentError("invalid RESP bulk length");
  }
  const std::size_t size = static_cast<std::size_t>(*length);
  if (encoded.size() - *position < size + 2 ||
      encoded.substr(*position + size, 2) != "\r\n") {
    return absl::InvalidArgumentError("truncated RESP bulk reply");
  }
  *payload = encoded.substr(*position, size);
  *position += size + 2;
  return absl::OkStatus();
}

absl::Status PushRespValue(lua_State* state, std::string_view encoded,
                           std::size_t* position, int depth) {
  if (depth > kMaxReplyDepth || *position >= encoded.size()) {
    return absl::InvalidArgumentError("invalid RESP reply");
  }
  // Every open container keeps its table, and a map also its wrapper and key,
  // on the stack while its elements are parsed.
  if (lua_checkstack(state, LUA_MINSTACK) == 0) {
    return absl::ResourceExhaustedError("reached lua stack limit");
  }
  const char type = encoded[(*position)++];
  std::string_view line;
  switch (type) {
    case '+': {
      absl::Status status = ReadLine(encoded, position, &line);
      if (!status.ok()) return status;
      return PushWrappedString(state, "ok", line);
    }
    case ':': {
      absl::Status status = ReadLine(encoded, position, &line);
      if (!status.ok()) return status;
      auto value = ParseLength(line);
      if (!value.ok()) return value.status();
      lua_pushnumber(state, static_cast<lua_Number>(*value));
      return absl::OkStatus();
    }
    case '$': {
      absl::Status status = ReadLine(encoded, position, &line);
      if (!status.ok()) return status;
      auto length = ParseLength(line);
      if (!length.ok()) return length.status();
      if (*length == -1) {
        lua_pushboolean(state, 0);
        return absl::OkStatus();
      }
      if (*length < 0 ||
          static_cast<std::uint64_t>(*length) > encoded.size() - *position) {
        return absl::InvalidArgumentError("invalid RESP bulk length");
      }
      const std::size_t size = static_cast<std::size_t>(*length);
      if (encoded.size() - *position < size + 2 ||
          encoded.substr(*position + size, 2) != "\r\n") {
        return absl::InvalidArgumentError("truncated RESP bulk reply");
      }
      lua_pushlstring(state, encoded.data() + *position, size);
      *position += size + 2;
      return absl::OkStatus();
    }
    case '=': {
      std::string_view payload;
      absl::Status status = ReadBulkPayload(encoded, position, &payload);
      if (!status.ok()) return status;
      if (payload.size() < 4 || payload[3] != ':') {
        return absl::InvalidArgumentError("invalid RESP verbatim string");
      }
      lua_createtable(state, 0, 1);
      lua_createtable(state, 0, 2);
      lua_pushlstring(state, payload.data() + 4, payload.size() - 4);
      lua_setfield(state, -2, "string");
      lua_pushlstring(state, payload.data(), 3);
      lua_setfield(state, -2, "format");
      lua_setfield(state, -2, "verbatim_string");
      return absl::OkStatus();
    }
    case '_': {
      absl::Status status = ReadLine(encoded, position, &line);
      if (!status.ok() || !line.empty()) {
        return absl::InvalidArgumentError("invalid RESP null");
      }
      lua_pushnil(state);
      return absl::OkStatus();
    }
    case '#': {
      absl::Status status = ReadLine(encoded, position, &line);
      if (!status.ok() || (line != "t" && line != "f")) {
        return absl::InvalidArgumentError("invalid RESP boolean");
      }
      lua_pushboolean(state, line == "t");
      return absl::OkStatus();
    }
    case ',': {
      absl::Status status = ReadLine(encoded, position, &line);
      if (!status.ok()) return status;
      double value = 0;
      if (line == "inf") {
        value = std::numeric_limits<double>::infinity();
      } else if (line == "-inf") {
        value = -std::numeric_limits<double>::infinity();
      } else if (line == "nan") {
        value = std::numeric_limits<double>::quiet_NaN();
      } else {
        const auto parsed =
            std::from_chars(line.data(), line.data() + line.size(), value);
        if (parsed.ec != std::errc{} ||
            parsed.ptr != line.data() + line.size()) {
          return absl::InvalidArgumentError("invalid RESP double");
        }
      }
      lua_createtable(state, 0, 1);
      lua_pushnumber(state, value);
      lua_setfield(state, -2, "double");
      return absl::OkStatus();
    }
    case '(': {
      absl::Status status = ReadLine(encoded, position, &line);
      if (!status.ok()) return status;
      return PushWrappedString(state, "big_number", line);
    }
    case '*': {
      absl::Status status = ReadLine(encoded, position, &line);
      if (!status.ok()) return status;
      auto length = ParseLength(line);
      if (!length.ok()) return length.status();
      if (*length == -1) {
        lua_pushboolean(state, 0);
        return absl::OkStatus();
      }
      if (*length < 0 || *length > std::numeric_limits<int>::max()) {
        return absl::InvalidArgumentError("invalid RESP array length");
      }
      lua_createtable(state, static_cast<int>(*length), 0);
      for (int i = 1; i <= static_cast<int>(*length); ++i) {
        status = PushRespValue(state, encoded, position, depth + 1);
        if (!status.ok()) return status;
        lua_rawseti(state, -2, i);
      }
      return absl::OkStatus();
    }
    case '%': {
      absl::Status status = ReadLine(encoded, position, &line);
      if (!status.ok()) return status;
      auto length = ParseLength(line);
      if (!length.ok()) return length.status();
      if (*length < 0 || *length > std::numeric_limits<int>::max()) {
        return absl::InvalidArgumentError("invalid RESP map length");
      }
      lua_createtable(state, 0, 1);
      lua_createtable(state, 0, static_cast<int>(*length));
      for (int i = 0; i < static_cast<int>(*length); ++i) {
        status = PushRespValue(state, encoded, position, depth + 1);
        if (!status.ok()) return status;
        status = PushRespValue(state, encoded, position, depth + 1);
        if (!status.ok()) return status;
        lua_rawset(state, -3);
      }
      lua_setfield(state, -2, "map");
      return absl::OkStatus();
    }
    case '~': {
      absl::Status status = ReadLine(encoded, position, &line);
      if (!status.ok()) return status;
      auto length = ParseLength(line);
      if (!length.ok()) return length.status();
      if (*length < 0 || *length > std::numeric_limits<int>::max()) {
        return absl::InvalidArgumentError("invalid RESP set length");
      }
      lua_createtable(state, 0, 1);
      lua_createtable(state, 0, static_cast<int>(*length));
      for (int i = 0; i < static_cast<int>(*length); ++i) {
        status = PushRespValue(state, encoded, position, depth + 1);
        if (!status.ok()) return status;
        lua_pushboolean(state, 1);
        lua_rawset(state, -3);
      }
      lua_setfield(state, -2, "set");
      return absl::OkStatus();
    }
    case '>': {
      absl::Status status = ReadLine(encoded, position, &line);
      if (!status.ok()) return status;
      auto length = ParseLength(line);
      if (!length.ok()) return length.status();
      if (*length < 0 || *length > std::numeric_limits<int>::max()) {
        return absl::InvalidArgumentError("invalid RESP push length");
      }
      lua_createtable(state, static_cast<int>(*length), 0);
      for (int i = 1; i <= static_cast<int>(*length); ++i) {
        status = PushRespValue(state, encoded, position, depth + 1);
        if (!status.ok()) return status;
        lua_rawseti(state, -2, i);
      }
      return absl::OkStatus();
    }
    case '|': {
      absl::Status status = ReadLine(encoded, position, &line);
      if (!status.ok()) return status;
      auto length = ParseLength(line);
      if (!length.ok()) return length.status();
      if (*length < 0 || *length > std::numeric_limits<int>::max()) {
        return absl::InvalidArgumentError("invalid RESP attribute length");
      }
      for (int i = 0; i < static_cast<int>(*length) * 2; ++i) {
        status = PushRespValue(state, encoded, position, depth + 1);
        if (!status.ok()) return status;
        lua_pop(state, 1);
      }
      return PushRespValue(state, encoded, position, depth + 1);
    }
    default:
      return absl::InvalidArgumentError("unsupported RESP reply type");
  }
}

std::string_view RespErrorMessage(std::string_view encoded) {
  if (!encoded.empty() && encoded.front() == '-') encoded.remove_prefix(1);
  const std::size_t end = encoded.find("\r\n");
  if (end != std::string_view::npos) encoded = encoded.substr(0, end);
  return encoded;
}

void RawGetField(lua_State* state, int table, const char* field) {
  table = AbsoluteStackIndex(state, table);
  lua_pushstring(state, field);
  lua_rawget(state, table);
}

std::size_t LuaTableEntryCount(lua_State* state, int table) {
  table = AbsoluteStackIndex(state, table);
  std::size_t count = 0;
  lua_pushnil(state);
  while (lua_next(state, table) != 0) {
    ++count;
    lua_pop(state, 1);
  }
  return count;
}

std::string SanitizeRespLine(std::string_view value) {
  std::string result(value);
  for (char& byte : result) {
    if (byte == '\r' || byte == '\n') byte = ' ';
  }
  return result;
}

// Keep error transport bounded even when a script catches an error in a loop.
// This vector grows only for a new member of the fixed prefix vocabulary.
void AddLuaError(std::vector<LuaErrorCount>* errors, CommandErrorPrefix prefix,
                 std::uint64_t count = 1) {
  for (auto& error : *errors) {
    if (error.prefix_ == prefix) {
      error.count_ += count;
      return;
    }
  }
  errors->push_back({prefix, count});
}

// Hands a command to the host and returns `true, reply` or `false, error text,
// whether the error was counted`. Runs on the script's own stack, so it can
// wait for the host at any depth of C functions and Lua coroutines. Building
// the reply here keeps a Lua error on the stack that it unwinds.
int RedisCall(lua_State* state) {
  lua_pushlightuserdata(state, &g_run_control_registry_key);
  lua_rawget(state, LUA_REGISTRYINDEX);
  auto* control = static_cast<LuaRunControl*>(lua_touserdata(state, -1));
  lua_pop(state, 1);
  if (control == nullptr) {
    return luaL_error(
        state, "redis commands can only be called inside a script invocation");
  }

  const int count = lua_gettop(state);
  const bool missing_command = count < 2;
  bool valid = count >= 2 && lua_isboolean(state, 1);
  if (valid) {
    LuaRedisCall& call = control->call_.emplace();
    call.protected_call_ = lua_toboolean(state, 1) != 0;
    call.args_.reserve(static_cast<std::size_t>(count - 1));
    for (int i = 2; i <= count; ++i) {
      if (lua_type(state, i) == LUA_TNUMBER) {
        // Lua 5.1's lua_tolstring uses a precision-losing format, and
        // commands that take integers do not accept an exponent. Use
        // Redis's spelling. Adding zero turns -0 into 0, as Redis does for
        // arguments but not for replies.
        std::array<char, kMaximumFormattedDoubleBytes> buffer;
        call.args_.push_back(
            FormatDoubleTo(lua_tonumber(state, i) + 0.0, buffer));
      } else {
        std::size_t size = 0;
        const char* value = lua_tolstring(state, i, &size);
        if (value == nullptr) {
          valid = false;
          break;
        }
        call.args_.push_back(std::string_view(value, size));
      }
    }
  }
  lua_settop(state, 0);
  if (!valid) {
    control->call_.reset();
    AddLuaError(&control->pending_errors_, CommandErrorPrefix::kErr);
    lua_pushboolean(state, 0);
    lua_pushstring(
        state, missing_command
                   ? "ERR Please specify at least one argument for this redis "
                     "lib call"
                   : "ERR Lua redis lib command arguments must be strings or "
                     "integers");
    lua_pushboolean(state, 1);
    return 3;
  }

  control->stack_->Suspend();

  const std::string_view reply = control->command_reply_;
  if (reply.starts_with('-')) {
    const std::string_view error = RespErrorMessage(reply);
    lua_pushboolean(state, 0);
    lua_pushlstring(state, error.data(), error.size());
    lua_pushboolean(state, control->reply_error_counted_);
    return 3;
  }
  lua_pushboolean(state, 1);
  std::size_t position = 0;
  const absl::Status parsed = PushRespValue(state, reply, &position, 0);
  if (!parsed.ok() || position != reply.size()) {
    AddLuaError(&control->pending_errors_, CommandErrorPrefix::kErr);
    lua_settop(state, 0);
    lua_pushboolean(state, 0);
    const std::string error =
        absl::StrCat("ERR invalid internal command reply: ", parsed.message());
    lua_pushlstring(state, error.data(), error.size());
    lua_pushboolean(state, 1);
    return 3;
  }
  return 2;
}

void AppendLuaValue(lua_State* state, int index, ReplyBuilder* builder,
                    RespVersion script_resp_version, int depth,
                    std::vector<LuaErrorCount>* errors) {
  // Error objects carry provenance, not text-based deduplication: returning a
  // caught pcall error preserves its count, while {err = caught.err} is new.
  const auto append_error = [&](std::string_view message,
                                bool counted = false) {
    builder->AppendError(message);
    if (!counted) AddLuaError(errors, builder->outcome().prefix_);
  };
  if (depth > kMaxReplyDepth) {
    append_error("ERR Lua reply has too many nested levels");
    return;
  }
  if (index < 0) index = lua_gettop(state) + index + 1;
  switch (lua_type(state, index)) {
    case LUA_TNIL:
      builder->AppendNull();
      return;
    case LUA_TBOOLEAN:
      if (script_resp_version == RespVersion::k3) {
        builder->AppendBoolean(lua_toboolean(state, index) != 0);
      } else if (lua_toboolean(state, index) != 0) {
        builder->AppendInteger(1);
      } else {
        builder->AppendNull();
      }
      return;
    case LUA_TNUMBER: {
      const lua_Number number = lua_tonumber(state, index);
      if (!std::isfinite(number) ||
          number >
              static_cast<lua_Number>(std::numeric_limits<long long>::max()) ||
          number <
              static_cast<lua_Number>(std::numeric_limits<long long>::min())) {
        append_error("ERR invalid Lua number");
      } else {
        builder->AppendInteger(static_cast<long long>(number));
      }
      return;
    }
    case LUA_TSTRING: {
      std::size_t size = 0;
      const char* text = lua_tolstring(state, index, &size);
      builder->AppendBulkString(std::string_view(text, size));
      return;
    }
    case LUA_TTABLE: {
      // A map keeps four slots in use while its key is converted. Nothing else
      // reserves them: this runs in the host, not inside a Lua C function, so
      // each nesting level has to grow the stack itself.
      if (lua_checkstack(state, LUA_MINSTACK) == 0) {
        append_error("ERR reached lua stack limit");
        return;
      }
      RawGetField(state, index, "err");
      if (lua_type(state, -1) == LUA_TSTRING) {
        std::size_t size = 0;
        const char* text = lua_tolstring(state, -1, &size);
        if (text == nullptr)
          append_error("ERR invalid error reply");
        else {
          RawGetField(state, index, "ignore_error_stats_update");
          const bool counted =
              lua_isboolean(state, -1) && lua_toboolean(state, -1) != 0;
          lua_pop(state, 1);
          append_error(SanitizeRespLine(std::string_view(text, size)), counted);
        }
        lua_pop(state, 1);
        return;
      }
      lua_pop(state, 1);
      RawGetField(state, index, "ok");
      if (lua_type(state, -1) == LUA_TSTRING) {
        std::size_t size = 0;
        const char* text = lua_tolstring(state, -1, &size);
        if (text == nullptr)
          append_error("ERR invalid status reply");
        else
          builder->AppendSimpleString(
              SanitizeRespLine(std::string_view(text, size)));
        lua_pop(state, 1);
        return;
      }
      lua_pop(state, 1);
      RawGetField(state, index, "double");
      if (lua_type(state, -1) == LUA_TNUMBER) {
        builder->AppendDouble(lua_tonumber(state, -1));
        lua_pop(state, 1);
        return;
      }
      lua_pop(state, 1);
      RawGetField(state, index, "big_number");
      if (lua_type(state, -1) == LUA_TSTRING) {
        std::size_t size = 0;
        const char* text = lua_tolstring(state, -1, &size);
        builder->AppendBigNumber(
            SanitizeRespLine(std::string_view(text, size)));
        lua_pop(state, 1);
        return;
      }
      lua_pop(state, 1);
      RawGetField(state, index, "verbatim_string");
      if (lua_istable(state, -1)) {
        RawGetField(state, -1, "format");
        RawGetField(state, -2, "string");
        if (lua_type(state, -2) == LUA_TSTRING &&
            lua_type(state, -1) == LUA_TSTRING) {
          std::size_t format_size = 0;
          std::size_t value_size = 0;
          const char* format = lua_tolstring(state, -2, &format_size);
          const char* value = lua_tolstring(state, -1, &value_size);
          if (format_size == 3) {
            builder->AppendVerbatimString(std::string_view(format, format_size),
                                          std::string_view(value, value_size));
            lua_pop(state, 3);
            return;
          }
        }
        lua_pop(state, 2);
      }
      lua_pop(state, 1);
      RawGetField(state, index, "map");
      if (lua_istable(state, -1)) {
        const int map = AbsoluteStackIndex(state, -1);
        builder->AppendMapHeader(LuaTableEntryCount(state, map));
        lua_pushnil(state);
        while (lua_next(state, map) != 0) {
          lua_pushvalue(state, -2);
          AppendLuaValue(state, -1, builder, script_resp_version, depth + 1,
                         errors);
          lua_pop(state, 1);
          AppendLuaValue(state, -1, builder, script_resp_version, depth + 1,
                         errors);
          lua_pop(state, 1);
        }
        lua_pop(state, 1);
        return;
      }
      lua_pop(state, 1);
      RawGetField(state, index, "set");
      if (lua_istable(state, -1)) {
        const int set = AbsoluteStackIndex(state, -1);
        builder->AppendSetHeader(LuaTableEntryCount(state, set));
        lua_pushnil(state);
        while (lua_next(state, set) != 0) {
          lua_pop(state, 1);
          lua_pushvalue(state, -1);
          AppendLuaValue(state, -1, builder, script_resp_version, depth + 1,
                         errors);
          lua_pop(state, 1);
        }
        lua_pop(state, 1);
        return;
      }
      lua_pop(state, 1);
      std::size_t count = 0;
      for (;;) {
        lua_rawgeti(state, index, static_cast<int>(count + 1));
        const bool end = lua_isnil(state, -1);
        lua_pop(state, 1);
        if (end) break;
        ++count;
      }
      builder->AppendArrayHeader(count);
      for (std::size_t i = 1; i <= count; ++i) {
        lua_rawgeti(state, index, static_cast<int>(i));
        AppendLuaValue(state, -1, builder, script_resp_version, depth + 1,
                       errors);
        lua_pop(state, 1);
      }
      return;
    }
    default:
      builder->AppendNullBulkString();
      return;
  }
}

LuaExecutionStep LuaErrorStep(std::string message, bool counted = false) {
  LuaExecutionStep step;
  step.reply_ = EncodeError(message);
  step.outcome_ = {CommandResult::kFailed, CommandErrorReason::kScript};
  if (!counted) AddLuaError(&step.errors_, CommandErrorPrefixForReply(message));
  return step;
}

LuaExecutionStep RuntimeErrorStep(lua_State* state) {
  if (lua_istable(state, -1)) {
    RawGetField(state, -1, "ignore_error_stats_update");
    const bool counted =
        lua_isboolean(state, -1) && lua_toboolean(state, -1) != 0;
    lua_pop(state, 1);
    RawGetField(state, -1, "err");
    if (lua_type(state, -1) == LUA_TSTRING) {
      std::size_t size = 0;
      const char* text = lua_tolstring(state, -1, &size);
      return LuaErrorStep(SanitizeRespLine({text, size}), counted);
    }
    lua_pop(state, 1);
  }
  std::string error = LuaError(state);
  if (error.starts_with("ERR Lua redis lib command arguments ") ||
      error.starts_with("ERR Please specify at least one argument ") ||
      error == "ERR Write commands are not allowed from read-only scripts.")
    return LuaErrorStep(std::move(error));
  return LuaErrorStep(absl::StrCat("ERR Error running script: ", error));
}

LuaExecutionStep KilledStep(bool function) {
  return LuaErrorStep(function
                          ? "ERR Script killed by user with FUNCTION KILL..."
                          : "ERR Script killed by user with SCRIPT KILL...");
}

}  // namespace

struct LuaExecution::Impl {
  // Catalog replacement swaps the worker's current runtime while an EVAL or
  // FCALL coroutine may be suspended in a Redis call. Keep that retired VM
  // alive until this execution releases its Lua thread.
  std::shared_ptr<LuaWorkerRuntime> runtime_;
  lua_State* state_ = nullptr;
  int thread_ref_ = LUA_NOREF;
  LuaRunControl run_control_;
  std::string bytecode_;
  bool active_registered_ = false;
  RespVersion client_resp_version_ = RespVersion::k2;
  int initial_args_ = 0;
  int status_ = 0;
  std::uint64_t flags_ = 0;
  bool is_function_ = false;
  CommandArgsView keys_;
  absl::flat_hash_set<std::string_view> key_index_;

  ~Impl() {
    if (state_ == nullptr) return;
    lua_sethook(state_, nullptr, 0, 0);
    if (run_control_.busy_.exchange(false, std::memory_order_acq_rel)) {
      g_busy_script_count.fetch_sub(1, std::memory_order_acq_rel);
    }
    if (active_registered_) {
      UnregisterActiveScript(&run_control_);
      lua_pushlightuserdata(state_, &g_run_control_registry_key);
      lua_pushnil(state_);
      lua_rawset(state_, LUA_REGISTRYINDEX);
    }
    runtime_->ReleaseThread(thread_ref_);
  }

  LuaExecutionStep WithPendingErrors(LuaExecutionStep step) {
    for (const auto& error : run_control_.pending_errors_)
      AddLuaError(&step.errors_, error.prefix_, error.count_);
    run_control_.pending_errors_.clear();
    return step;
  }

  // Runs on the script's own stack.
  static void CallScript(void* argument) {
    auto* impl = static_cast<Impl*>(argument);
    // The reply is the first returned value; further ones are ignored.
    impl->status_ = lua_pcall(impl->state_, impl->initial_args_, 1, 0);
  }

  // Tells why the script returned control to the host.
  LuaExecutionStep NextStep() {
    if (!run_control_.stack_->finished()) {
      LuaExecutionStep step;
      step.scheduler_yield_ = !run_control_.call_.has_value();
      step.call_.swap(run_control_.call_);
      return WithPendingErrors(std::move(step));
    }
    g_idle_script_stack = std::move(run_control_.stack_);
    if (status_ != 0) return WithPendingErrors(RuntimeErrorStep(state_));
    if (run_control_.state_.load(std::memory_order_acquire) ==
        LuaRunState::kKillRequested) {
      return WithPendingErrors(KilledStep(run_control_.is_function_));
    }
    ReplyBuilder builder(client_resp_version_);
    std::vector<LuaErrorCount> errors;
    AppendLuaValue(state_, 1, &builder, run_control_.resp_version_, 0, &errors);
    auto outcome = builder.outcome();
    if (outcome.result_ == CommandResult::kFailed)
      outcome.reason_ = CommandErrorReason::kScript;
    // The coordinator records the individual fresh errors. The outer
    // command still failed, but must not recount the final array element.
    outcome.prefix_ = CommandErrorPrefix::kNone;
    return WithPendingErrors(
        LuaExecutionStep{.call_ = std::nullopt,
                         .reply_ = std::move(builder).Release(),
                         .outcome_ = outcome,
                         .errors_ = std::move(errors)});
  }
};

LuaExecution::LuaExecution(std::unique_ptr<Impl> impl)
    : impl_(std::move(impl)) {}

LuaExecution::~LuaExecution() = default;

absl::StatusOr<LuaScriptHeader> ParseLuaScriptHeader(std::string_view script) {
  if (!script.starts_with("#!")) return LuaScriptHeader{};
  const std::size_t newline = script.find('\n');
  if (newline == std::string_view::npos) {
    return absl::InvalidArgumentError("Invalid script shebang");
  }
  const std::vector<std::string_view> parts = absl::StrSplit(
      script.substr(0, newline), absl::ByAnyChar(" \t\r"), absl::SkipEmpty());
  if (parts.front() != "#!lua") {
    return absl::InvalidArgumentError(
        absl::StrCat("Unexpected engine in script shebang: ", parts.front()));
  }
  LuaScriptHeader header{.flags_ = 0, .size_ = newline};
  for (std::string_view option : std::span(parts).subspan(1)) {
    std::string_view flags = option;
    if (!absl::ConsumePrefix(&flags, "flags=")) {
      return absl::InvalidArgumentError(
          absl::StrCat("Unknown lua shebang option: ", option));
    }
    if (flags.empty()) continue;
    for (std::string_view name : absl::StrSplit(flags, ',')) {
      const auto flag = ParseScriptFlag(name);
      if (!flag.has_value()) {
        return absl::InvalidArgumentError(
            absl::StrCat("Unexpected flag in script shebang: ", name));
      }
      header.flags_ |= *flag;
    }
  }
  return header;
}

absl::StatusOr<std::unique_ptr<LuaExecution>> LuaExecution::Create(
    std::string_view script, CommandArgsView keys, CommandArgsView argv,
    RespVersion client_resp_version, std::uint64_t flags) {
  auto runtime = WorkerLuaRuntime();
  if (!runtime.ok()) return runtime.status();
  auto impl = std::make_unique<Impl>();
  impl->keys_ = keys;
  impl->flags_ = flags;
  impl->client_resp_version_ = client_resp_version;
  impl->runtime_ = *runtime;
  impl->state_ = (*runtime)->NewThread(&impl->thread_ref_);
  lua_State* state = impl->state_;
  lua_sethook(state, ScriptInstructionHook, LUA_MASKCOUNT, 100000);
  SetStringArray(state, "KEYS", keys);
  SetStringArray(state, "ARGV", argv);
  if (luaL_loadbuffer(state, script.data(), script.size(), "@user_script") !=
      0) {
    return absl::InvalidArgumentError(LuaError(state));
  }
  if (lua_dump(state, AppendBytecode, &impl->bytecode_) != 0) {
    return absl::InternalError("unable to serialize compiled Lua script");
  }
  return std::unique_ptr<LuaExecution>(new LuaExecution(std::move(impl)));
}

absl::StatusOr<std::unique_ptr<LuaExecution>> LuaExecution::CreateCached(
    std::string_view sha, CommandArgsView keys, CommandArgsView argv,
    RespVersion client_resp_version) {
  auto runtime = WorkerLuaRuntime();
  if (!runtime.ok()) return runtime.status();
  auto impl = std::make_unique<Impl>();
  impl->keys_ = keys;
  impl->client_resp_version_ = client_resp_version;
  impl->runtime_ = *runtime;
  impl->state_ = (*runtime)->NewThread(&impl->thread_ref_);
  lua_State* state = impl->state_;
  lua_sethook(state, ScriptInstructionHook, LUA_MASKCOUNT, 100000);
  SetStringArray(state, "KEYS", keys);
  SetStringArray(state, "ARGV", argv);
  if (!(*runtime)->PushCached(state, sha, &impl->flags_)) {
    return absl::NotFoundError("script is not present in the worker cache");
  }
  return std::unique_ptr<LuaExecution>(new LuaExecution(std::move(impl)));
}

absl::StatusOr<std::unique_ptr<LuaExecution>> LuaExecution::CreateFunction(
    std::string_view name, CommandArgsView keys, CommandArgsView argv,
    RespVersion client_resp_version) {
  auto runtime = WorkerLuaRuntime();
  if (!runtime.ok()) return runtime.status();
  auto impl = std::make_unique<Impl>();
  impl->keys_ = keys;
  impl->client_resp_version_ = client_resp_version;
  impl->runtime_ = *runtime;
  impl->state_ = (*runtime)->NewThread(&impl->thread_ref_);
  lua_State* state = impl->state_;
  lua_sethook(state, ScriptInstructionHook, LUA_MASKCOUNT, 100000);
  SetGlobalNil(state, "KEYS");
  SetGlobalNil(state, "ARGV");
  if (!(*runtime)->PushFunction(state, name, &impl->flags_)) {
    return absl::NotFoundError("function is not present in the worker catalog");
  }
  impl->is_function_ = true;
  PushStringArray(state, keys);
  PushStringArray(state, argv);
  impl->initial_args_ = 2;
  return std::unique_ptr<LuaExecution>(new LuaExecution(std::move(impl)));
}

std::string_view LuaExecution::bytecode() const { return impl_->bytecode_; }

LuaExecutionStep LuaExecution::Start(bool replication_origin,
                                     std::string_view script_name,
                                     CommandArgsView invocation_command,
                                     bool in_writing_exec) {
  const auto now = std::chrono::steady_clock::now();
  const std::uint64_t threshold =
      g_script_busy_threshold_ms.load(std::memory_order_acquire);
  const auto remaining = std::chrono::duration_cast<std::chrono::milliseconds>(
                             std::chrono::steady_clock::time_point::max() - now)
                             .count();
  impl_->run_control_.started_at_ = now;
  impl_->run_control_.deadline_ =
      threshold > static_cast<std::uint64_t>(remaining)
          ? std::chrono::steady_clock::time_point::max()
          : now + std::chrono::milliseconds(threshold);
  impl_->run_control_.replication_origin_ = replication_origin;
  impl_->run_control_.in_writing_exec_ = in_writing_exec;
  impl_->run_control_.is_function_ = impl_->is_function_;
  impl_->run_control_.busy_.store(false, std::memory_order_release);
  impl_->run_control_.script_name_.assign(script_name);
  impl_->run_control_.invocation_command_.assign(invocation_command.begin(),
                                                 invocation_command.end());
  impl_->run_control_.resp_version_ = RespVersion::k2;
  impl_->run_control_.state_.store(LuaRunState::kClean,
                                   std::memory_order_release);
  lua_pushlightuserdata(impl_->state_, &g_run_control_registry_key);
  lua_pushlightuserdata(impl_->state_, &impl_->run_control_);
  lua_rawset(impl_->state_, LUA_REGISTRYINDEX);
  impl_->active_registered_ = true;
  RegisterActiveScript(&impl_->run_control_);
  std::unique_ptr<ScriptStack>& stack = impl_->run_control_.stack_;
  stack = std::move(g_idle_script_stack);
  if (stack == nullptr) stack = ScriptStack::Create();
  if (stack == nullptr) {
    return LuaErrorStep("ERR unable to allocate a stack for the script");
  }
  stack->Start(&Impl::CallScript, impl_.get());
  return impl_->NextStep();
}

LuaExecutionStep LuaExecution::Resume(std::string_view command_reply,
                                      bool error_already_counted) {
  impl_->run_control_.command_reply_ = command_reply;
  impl_->run_control_.reply_error_counted_ = error_already_counted;
  impl_->run_control_.stack_->Resume();
  return impl_->NextStep();
}

LuaExecutionStep LuaExecution::ResumeAfterSchedulerYield() {
  impl_->run_control_.stack_->Resume();
  return impl_->NextStep();
}

bool LuaExecution::MarkWriteCommand() {
  LuaRunState expected = LuaRunState::kClean;
  if (impl_->run_control_.state_.compare_exchange_strong(
          expected, LuaRunState::kDirty, std::memory_order_acq_rel,
          std::memory_order_acquire)) {
    return true;
  }
  return expected == LuaRunState::kDirty;
}

RespVersion LuaExecution::resp_version() const {
  return impl_->run_control_.resp_version_;
}

bool LuaExecution::DeclaresKey(std::string_view key) {
  // redis.call checks each of its key arguments here on the script's worker
  // without yielding. A few keys are compared directly. More get an index,
  // because a script that uses all of its keys would otherwise need a quadratic
  // number of comparisons.
  constexpr std::size_t kLinearKeys = 32;
  const CommandArgsView keys = impl_->keys_;
  if (keys.size() <= kLinearKeys) {
    return std::any_of(
        keys.begin(), keys.end(),
        [&](std::string_view declared) { return declared == key; });
  }
  auto& index = impl_->key_index_;
  if (index.empty()) {
    index.reserve(keys.size());
    for (std::string_view declared : keys) index.insert(declared);
  }
  return index.contains(key);
}

std::uint64_t LuaExecution::flags() const { return impl_->flags_; }

std::string LuaScriptSha1(std::string_view script) {
  std::array<unsigned char, EVP_MAX_MD_SIZE> digest{};
  unsigned int digest_size = 0;
  EVP_MD_CTX* context = EVP_MD_CTX_new();
  if (context == nullptr) return {};
  const bool ok =
      EVP_DigestInit_ex(context, EVP_sha1(), nullptr) == 1 &&
      EVP_DigestUpdate(context, script.data(), script.size()) == 1 &&
      EVP_DigestFinal_ex(context, digest.data(), &digest_size) == 1;
  EVP_MD_CTX_free(context);
  if (!ok) return {};
  constexpr char hex[] = "0123456789abcdef";
  std::string result(digest_size * 2, '\0');
  for (unsigned int i = 0; i < digest_size; ++i) {
    result[i * 2] = hex[digest[i] >> 4];
    result[i * 2 + 1] = hex[digest[i] & 0x0f];
  }
  return result;
}

std::string_view StoreLuaScript(std::string_view sha,
                                std::string_view bytecode) {
  if (sha.size() != ScriptKey{}.size()) return {};
  std::lock_guard<std::mutex> lock(g_script_bodies_mutex);
  auto [found, inserted] = g_script_bodies.try_emplace(ScriptKey(sha), nullptr);
  if (inserted || found->second == nullptr) {
    found->second = std::make_unique<const std::string>(bytecode);
  }
  return *found->second;
}

bool CacheLuaScriptLocally(std::string_view sha, std::string_view bytecode,
                           std::uint64_t flags) {
  auto runtime = WorkerLuaRuntime();
  return runtime.ok() && (*runtime)->Cache(sha, bytecode, flags);
}

std::optional<std::string_view> FindCachedLuaScript(std::string_view sha) {
  if (g_lua_runtime == nullptr) return std::nullopt;
  return g_lua_runtime->Find(sha);
}

void ClearLocalLuaScriptCache() {
  if (g_lua_runtime != nullptr) g_lua_runtime->ClearScripts();
}

void ClearStoredLuaScripts() {
  std::lock_guard<std::mutex> lock(g_script_bodies_mutex);
  g_script_bodies.clear();
}

std::size_t StoredLuaScriptCount() {
  std::lock_guard<std::mutex> lock(g_script_bodies_mutex);
  return g_script_bodies.size();
}

absl::StatusOr<std::vector<LuaFunctionLibrary>>
StageCompleteLuaFunctionCatalogLocally(
    std::span<const LuaFunctionLibrary> target,
    std::optional<std::chrono::milliseconds> load_limit) {
  if (g_staged_lua_runtime != nullptr) {
    return absl::FailedPreconditionError(
        "another complete Function catalog is already staged");
  }
  auto current = WorkerLuaRuntime();
  if (!current.ok()) return current.status();
  const auto random_state = g_lua_random_state;
  auto staged = LuaWorkerRuntime::Create();
  if (!staged.ok()) return staged.status();
  auto stage = [&](const LuaFunctionLibrary& entry,
                   bool recovering) -> absl::StatusOr<LuaFunctionLibrary> {
    // An existing library keeps its exemption from the load deadline. This
    // does not give a byte-identical client submission recovery privileges.
    auto limit = load_limit;
    if (limit && (*current)->HasLibrary(entry.name_, entry.code_)) {
      limit = std::nullopt;
    }
    auto library = (*staged)->StageFunctionLibrary(entry, limit, recovering);
    if (!library.ok() && !load_limit) {
      return absl::Status(library.status().code(),
                          absl::StrCat("Function library '", entry.name_,
                                       "': ", library.status().message()));
    }
    return library;
  };

  std::vector<LuaFunctionLibrary> libraries;
  libraries.reserve(target.size());
  bool rebuild = false;
  for (const LuaFunctionLibrary& entry : target) {
    auto library = stage(entry, !load_limit);
    if (!library.ok()) return library.status();
    if (entry.disabled_api_.empty() && !library->disabled_api_.empty()) {
      // A failed initializer may already have changed VM state (e.g. cjson
      // settings). Discard it before inspecting another library. Rebuild the
      // surviving set only once, even if several libraries are disabled.
      staged = LuaWorkerRuntime::Create();
      if (!staged.ok()) return staged.status();
      g_lua_random_state = random_state;
      rebuild = true;
    } else {
      (*staged)->CommitStagedFunctionLibrary();
    }
    libraries.push_back(std::move(*library));
  }
  if (rebuild) {
    staged = LuaWorkerRuntime::Create();
    if (!staged.ok()) return staged.status();
    g_lua_random_state = random_state;
    for (auto& entry : libraries) {
      auto library = stage(entry, false);
      if (!library.ok()) return library.status();
      (*staged)->CommitStagedFunctionLibrary();
      entry = std::move(*library);
    }
  }
  absl::Status scripts = (*current)->CopyScriptsTo(staged->get());
  if (!scripts.ok()) return scripts;
  g_staged_lua_runtime = std::move(*staged);
  return libraries;
}

void CommitStagedLuaFunctionCatalogLocally() {
  if (g_staged_lua_runtime == nullptr) return;
  g_lua_runtime.swap(g_staged_lua_runtime);
  g_staged_lua_runtime.reset();
}

void AbortStagedLuaFunctionCatalogLocally() { g_staged_lua_runtime.reset(); }

void ReplaceStoredLuaFunctionCatalog(
    std::vector<LuaFunctionLibrary> libraries) {
  std::lock_guard lock(g_function_catalog_mutex);
  g_function_libraries.clear();
  for (LuaFunctionLibrary& library : libraries) {
    const std::string name = library.name_;
    g_function_libraries.emplace(name, std::move(library));
  }
}

std::vector<LuaFunctionLibrary> SnapshotLuaFunctionLibraries() {
  std::lock_guard lock(g_function_catalog_mutex);
  std::vector<LuaFunctionLibrary> libraries;
  libraries.reserve(g_function_libraries.size());
  for (const auto& [name, library] : g_function_libraries) {
    (void)name;
    libraries.push_back(library);
  }
  std::sort(
      libraries.begin(), libraries.end(),
      [](const LuaFunctionLibrary& left, const LuaFunctionLibrary& right) {
        return left.name_ < right.name_;
      });
  return libraries;
}

std::optional<std::string> LuaFunctionLibraryNameFromCode(
    std::string_view code) {
  auto metadata = ParseLibraryMetadata(code);
  if (!metadata.ok()) return std::nullopt;
  return metadata->first;
}

LuaScriptKillResult RequestLuaScriptKill(bool function) {
  std::lock_guard lock(g_active_scripts_mutex);
  if (g_active_scripts.empty()) return LuaScriptKillResult::kNotBusy;

  bool killed = false;
  bool dirty = false;
  bool replication = false;
  bool matching = false;
  for (LuaRunControl* run : g_active_scripts) {
    if (run->is_function_ != function) continue;
    matching = true;
    if (run->replication_origin_) {
      replication = true;
      continue;
    }
    LuaRunState expected = LuaRunState::kClean;
    if (run->state_.compare_exchange_strong(
            expected, LuaRunState::kKillRequested, std::memory_order_acq_rel,
            std::memory_order_acquire) ||
        expected == LuaRunState::kKillRequested) {
      killed = true;
    } else if (expected == LuaRunState::kDirty) {
      dirty = true;
    }
  }
  if (killed) return LuaScriptKillResult::kKilled;
  if (replication) return LuaScriptKillResult::kUnkillableReplication;
  if (dirty) return LuaScriptKillResult::kUnkillableWrite;
  return matching ? LuaScriptKillResult::kNotBusy
                  : LuaScriptKillResult::kWrongInvocationKind;
}

void SetLuaScriptsCancelled(bool cancelled) {
  std::lock_guard lock(g_active_scripts_mutex);
  g_scripts_cancelled = cancelled;
  if (!cancelled) return;
  for (LuaRunControl* run : g_active_scripts) {
    if (run->replication_origin_ || run->in_writing_exec_) continue;
    LuaRunState expected = LuaRunState::kClean;
    run->state_.compare_exchange_strong(expected, LuaRunState::kKillRequested,
                                        std::memory_order_acq_rel,
                                        std::memory_order_acquire);
  }
}

std::optional<LuaRunningInvocation> SnapshotLuaRunningInvocation() {
  std::lock_guard lock(g_active_scripts_mutex);
  if (g_active_scripts.empty()) return std::nullopt;
  const LuaRunControl& run = *g_active_scripts.front();
  const auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
      std::chrono::steady_clock::now() - run.started_at_);
  return LuaRunningInvocation{
      .is_function_ = run.is_function_,
      .name_ = run.script_name_,
      .command_ = run.invocation_command_,
      .duration_ms_ = static_cast<std::uint64_t>(elapsed.count()),
  };
}

bool LuaScriptsBusy() {
  return g_busy_script_count.load(std::memory_order_acquire) != 0;
}

void SetLuaScriptBusyThresholdMs(std::uint64_t milliseconds) {
  g_script_busy_threshold_ms.store(milliseconds, std::memory_order_release);
}

std::uint64_t LuaScriptBusyThresholdMs() {
  return g_script_busy_threshold_ms.load(std::memory_order_acquire);
}

}  // namespace lavik
