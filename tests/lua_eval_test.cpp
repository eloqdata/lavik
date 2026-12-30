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

#include <gtest/gtest.h>

#include <chrono>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "lavik/command.h"
#include "lavik/resp.h"

namespace {

auto StageCatalog(const std::vector<std::string>& codes,
                  std::optional<std::chrono::milliseconds> limit =
                      lavik::kLuaFunctionLoadLimit) {
  std::vector<lavik::LuaFunctionLibrary> target;
  for (const auto& code : codes) {
    target.push_back(
        {.name_ = lavik::LuaFunctionLibraryNameFromCode(code).value_or(""),
         .code_ = code,
         .functions_ = {}});
  }
  return lavik::StageCompleteLuaFunctionCatalogLocally(target, limit);
}

class LuaCatalogReset {
 public:
  ~LuaCatalogReset() {
    lavik::AbortStagedLuaFunctionCatalogLocally();
    const std::vector<std::string> empty;
    if (StageCatalog(empty).ok()) {
      lavik::CommitStagedLuaFunctionCatalogLocally();
    }
  }
};

// Runs a script that makes no redis.call and returns its encoded reply.
std::string RunScript(std::string_view script) {
  const std::vector<std::string> no_arguments;
  auto execution =
      lavik::LuaExecution::Create(script, no_arguments, no_arguments);
  if (!execution.ok()) return std::string(execution.status().message());
  return (*execution)->Start(false).reply_;
}

TEST(LuaEvalTest, CatalogSwapKeepsSuspendedExecutionRuntimeAlive) {
  LuaCatalogReset reset;
  const std::vector<std::string> first_catalog{
      "#!lua name=runtime_owner\n"
      "redis.register_function{function_name='runtime_owner_value', "
      "callback=function(keys, args) return redis.call('PING') end, "
      "flags={'no-writes'}}"};
  ASSERT_TRUE(StageCatalog(first_catalog).ok());
  lavik::CommitStagedLuaFunctionCatalogLocally();

  const std::vector<std::string> no_arguments;
  auto old_execution = lavik::LuaExecution::CreateFunction(
      "runtime_owner_value", no_arguments, no_arguments);
  ASSERT_TRUE(old_execution.ok());
  lavik::LuaExecutionStep old_step = (*old_execution)->Start(false);
  ASSERT_TRUE(old_step.call_.has_value());
  ASSERT_EQ(old_step.call_->args_.size(), 1);
  EXPECT_EQ(old_step.call_->args_.front(), "PING");

  const std::vector<std::string> replacement_catalog{
      "#!lua name=runtime_owner\n"
      "redis.register_function{function_name='runtime_owner_value', "
      "callback=function(keys, args) return 'new' end, "
      "flags={'no-writes'}}"};
  ASSERT_TRUE(StageCatalog(replacement_catalog).ok());
  lavik::CommitStagedLuaFunctionCatalogLocally();

  old_step = (*old_execution)->Resume("+PONG\r\n");
  EXPECT_FALSE(old_step.call_.has_value());
  EXPECT_EQ(old_step.reply_, "+PONG\r\n");

  auto new_execution = lavik::LuaExecution::CreateFunction(
      "runtime_owner_value", no_arguments, no_arguments);
  ASSERT_TRUE(new_execution.ok());
  const lavik::LuaExecutionStep new_step = (*new_execution)->Start(false);
  EXPECT_FALSE(new_step.call_.has_value());
  EXPECT_EQ(new_step.reply_, "$3\r\nnew\r\n");
}

TEST(LuaEvalTest, FunctionLoadLimitCannotBeCaught) {
  LuaCatalogReset reset;
  // The loops are finite so that a limit that can be caught shows up as a
  // successful load instead of a hang. In the last case nothing after the
  // caught error starts a new line. The limit is short, so that a single loop
  // runs into it on a fast machine too.
  constexpr std::chrono::milliseconds kLimit{50};
  for (const std::string_view body :
       {"for i=1,50 do pcall(spin) end\n",
        "for i=1,50 do coroutine.resume(coroutine.create(spin)) end\n",
        "for i=1,50 do pcall(pcall, spin) end\n",
        "for i=1,50 do xpcall(spin, spin) end\n", "pcall(spin) "}) {
    const std::vector<std::string> catalog{
        "#!lua name=slow_load\n"
        "local function spin() for i=1,300000000 do end end\n" +
        std::string(body) +
        "redis.register_function('slow_load', function() return 1 end)"};
    const auto staged = StageCatalog(catalog, kLimit);
    ASSERT_FALSE(staged.ok()) << body;
    EXPECT_NE(staged.status().message().find(
                  "FUNCTION LOAD exceeded the maximum execution time"),
              std::string_view::npos)
        << staged.status();
  }
}

TEST(LuaEvalTest, UnpackRejectsOverflowingRanges) {
  for (const std::string_view range :
       {"-2, 2147483647", "0, 2147483647", "-2147483648, -2",
        "-2147483648, 2147483647"}) {
    EXPECT_NE(RunScript("return {unpack({1,2,3}, " + std::string(range) + ")}")
                  .find("too many results to unpack"),
              std::string::npos)
        << range;
  }
  EXPECT_EQ(RunScript("return {unpack({1,2,3}, -1, -2)}"), "*0\r\n");
  EXPECT_EQ(RunScript("return select('#', unpack({1,2,3}, -1, 5))"), ":7\r\n");
  EXPECT_EQ(
      RunScript("return select('#', unpack({1}, -2147483648, -2147483646))"),
      ":3\r\n");
  // Stepping past the last index would overflow, which UBSan reports.
  EXPECT_EQ(RunScript("return {unpack({[2147483647]=7}, 2147483647, "
                      "2147483647)}"),
            "*1\r\n:7\r\n");
  EXPECT_EQ(
      RunScript("return select('#', unpack({1}, 2147483646, 2147483647))"),
      ":2\r\n");
}

TEST(LuaEvalTest, LongBracketDelimitersParse) {
  EXPECT_EQ(RunScript("return [[a]]"), "$1\r\na\r\n");
  EXPECT_EQ(RunScript("return [==[a]=]]]==]"), "$5\r\na]=]]\r\n");
  EXPECT_EQ(RunScript("--[==[ x ]] ]==] return ({7})[1]"), ":7\r\n");
  EXPECT_EQ(RunScript("--[== not a long comment\nreturn 1"), ":1\r\n");
  EXPECT_NE(RunScript("return [==a]==]").find("invalid long string delimiter"),
            std::string::npos);
  // Lua 5.1 refuses to nest only the form without '='.
  for (const std::string_view nested :
       {"return [[a [[ b]]", "--[[ a [[ b ]] return 1"}) {
    EXPECT_NE(RunScript(nested).find("nesting of [[...]] is deprecated"),
              std::string::npos)
        << nested;
  }
  EXPECT_EQ(RunScript("return [=[a [[ b]=]"), "$6\r\na [[ b\r\n");
  EXPECT_EQ(RunScript("return [=[a [=[ b]=]"), "$7\r\na [=[ b\r\n");
}

TEST(LuaEvalTest, BasicTypeMetatablesAreReadOnly) {
  for (const std::string_view value :
       {"nil", "''", "123.5", "true", "function() end",
        "coroutine.create(function() end)", "cjson.null"}) {
    const std::string reply =
        RunScript("getmetatable(" + std::string(value) +
                  ").__index = function() return 'changed' end");
    EXPECT_TRUE(
        reply.find("attempt to index a nil value") != std::string::npos ||
        reply.find("Attempt to modify a readonly table") != std::string::npos)
        << value << " -> " << reply;
  }
  EXPECT_EQ(RunScript("return ('abc'):upper()"), "$3\r\nABC\r\n");
  EXPECT_EQ(RunScript("return tostring(('x').foo)"), "$3\r\nnil\r\n");
}

TEST(LuaEvalTest, BitTohexAcceptsTheSmallestWidth) {
  EXPECT_EQ(RunScript("return bit.tohex(65535, -2147483648)"),
            "$8\r\n0000FFFF\r\n");
  EXPECT_EQ(RunScript("return bit.tohex(65535, -4)"), "$4\r\nFFFF\r\n");
}

TEST(LuaEvalTest, SandboxHidesFinalizersAndEnvironments) {
  LuaCatalogReset reset;
  for (const std::string name : {"newproxy", "getfenv", "setfenv"}) {
    const std::string expected = "nonexistent global variable '" + name + "'";
    EXPECT_NE(RunScript("return " + name + "(0)").find(expected),
              std::string::npos)
        << name;
    // The top level of a library runs on the thread that all later scripts of
    // the worker derive from.
    const std::vector<std::string> catalog{
        "#!lua name=sandbox\n" + name +
        "(0, {})\n"
        "redis.register_function('sandbox', function() return 1 end)"};
    const auto staged = StageCatalog(catalog);
    ASSERT_FALSE(staged.ok()) << name;
    EXPECT_NE(staged.status().message().find(expected), std::string_view::npos)
        << staged.status();
  }
}

TEST(LuaEvalTest, FunctionLoadLimitSkipsAcceptedLibraries) {
  LuaCatalogReset reset;
  const auto library = [](std::string_view name) {
    return "#!lua name=" + std::string(name) +
           "\nfor i=1,10000000 do end\n"
           "redis.register_function('" +
           std::string(name) + "', function() return 1 end)";
  };
  constexpr std::chrono::milliseconds kLimit{1};
  const std::vector<std::string> first{library("slow_first")};
  EXPECT_FALSE(StageCatalog(first, kLimit).ok());
  // Recovery and replication pass no limit.
  ASSERT_TRUE(StageCatalog(first, std::nullopt).ok());
  lavik::CommitStagedLuaFunctionCatalogLocally();
  // An installed library is not judged again, but a new or changed one is.
  EXPECT_TRUE(StageCatalog(first, kLimit).ok());
  lavik::AbortStagedLuaFunctionCatalogLocally();
  const std::vector<std::string> both{first.front(), library("slow_second")};
  EXPECT_FALSE(StageCatalog(both, kLimit).ok());
}

TEST(LuaEvalTest, RemovedApisDisableOnlyTheStoredLibraryThatFailsToLoad) {
  LuaCatalogReset reset;
  const std::vector<std::string> no_args;
  const auto precision = RunScript("return cjson.encode_number_precision()");
  for (const std::string api : {"getfenv", "setfenv", "newproxy"}) {
    SCOPED_TRACE(api);
    const std::vector<std::string> catalog{
        "#!lua name=legacy\n"
        "redis.register_function('partial', function() return 0 end)\n"
        "cjson.encode_number_precision(2)\n"
        "local old = _G['" +
            api + "']",
        "#!lua name=good\n"
        "redis.register_function('good', function() return 1 end)\n"
        "redis.register_function('late', function() return getfenv(0) end)"};
    auto staged = StageCatalog(catalog, std::nullopt);
    ASSERT_TRUE(staged.ok()) << staged.status();
    ASSERT_EQ(staged->size(), 2);
    EXPECT_EQ(staged->front().disabled_api_, api);
    EXPECT_EQ(staged->front().code_, catalog.front());
    EXPECT_TRUE(staged->front().functions_.empty());
    EXPECT_TRUE(staged->back().disabled_api_.empty());
    lavik::CommitStagedLuaFunctionCatalogLocally();
    EXPECT_EQ(RunScript("return cjson.encode_number_precision()"), precision);
    EXPECT_FALSE(
        lavik::LuaExecution::CreateFunction("partial", no_args, no_args).ok());
    auto good = lavik::LuaExecution::CreateFunction("good", no_args, no_args);
    ASSERT_TRUE(good.ok());
    EXPECT_EQ((*good)->Start(false).reply_, ":1\r\n");
    auto late = lavik::LuaExecution::CreateFunction("late", no_args, no_args);
    ASSERT_TRUE(late.ok());
    EXPECT_NE((*late)->Start(false).reply_.find("getfenv"), std::string::npos);

    // A fresh client submission is strict even with byte-identical source.
    EXPECT_FALSE(StageCatalog(catalog).ok());
    EXPECT_TRUE(lavik::StageCompleteLuaFunctionCatalogLocally(*staged).ok());
    lavik::AbortStagedLuaFunctionCatalogLocally();
  }
}

TEST(LuaEvalTest, RecoveryPreservesPriorInitializersAcrossWrappedErrors) {
  LuaCatalogReset reset;
  const std::vector<std::string> catalog{
      "#!lua name=first\n"
      "cjson.encode_number_precision(2)\n"
      "redis.register_function('first', function() return 1 end)",
      "#!lua name=legacy\n"
      "cjson.encode_number_precision(5)\n"
      "coroutine.wrap(function() return getfenv(0) end)()",
      "#!lua name=last\n"
      "assert(cjson.encode_number_precision() == 2)\n"
      "redis.register_function('last', function() return 3 end)"};
  auto staged = StageCatalog(catalog, std::nullopt);
  ASSERT_TRUE(staged.ok()) << staged.status();
  ASSERT_EQ(staged->size(), 3);
  EXPECT_EQ((*staged)[1].disabled_api_, "getfenv");
  lavik::CommitStagedLuaFunctionCatalogLocally();
  const std::vector<std::string> args;
  EXPECT_TRUE(lavik::LuaExecution::CreateFunction("first", args, args).ok());
  EXPECT_TRUE(lavik::LuaExecution::CreateFunction("last", args, args).ok());
}

TEST(LuaEvalTest, DisabledLibraryDoesNotExemptClientLoadFromDeadline) {
  LuaCatalogReset reset;
  const std::vector<std::string> catalog{
      "#!lua name=legacy\n"
      "for i=1,1000000 do end\n"
      "local proxy = newproxy(true)\n"
      "redis.register_function('legacy', function() return 1 end)"};
  ASSERT_TRUE(StageCatalog(catalog, std::nullopt).ok());
  lavik::CommitStagedLuaFunctionCatalogLocally();
  const auto submitted = StageCatalog(catalog, std::chrono::milliseconds(0));
  ASSERT_FALSE(submitted.ok());
  EXPECT_NE(submitted.status().message().find("maximum execution time"),
            std::string_view::npos)
      << submitted.status();
}

TEST(LuaEvalTest, RefusedStoredLibraryIsNamed) {
  LuaCatalogReset reset;
  for (
      const std::string_view body :
      {"local broken = ", "getmetatable('').__mod = string.format",
       "return other_missing_api",
       "local f,e = load(function() return getfenv(0) end); error('unrelated')",
       "local f = coroutine.wrap(function() return getfenv(0) end); pcall(f); "
       "f()",
       "local ok,e = pcall(function() return getfenv(0) end); error(e,0)",
       "pcall(function() return getfenv end); error('unrelated')",
       R"(error("Script attempted to access nonexistent global variable 'getfenv'", 0))"}) {
    const std::vector<std::string> catalog{
        "#!lua name=good\n"
        "redis.register_function('good', function() return 1 end)",
        "#!lua name=stored\n" + std::string(body)};
    const auto staged = StageCatalog(catalog, std::nullopt);
    ASSERT_FALSE(staged.ok()) << body;
    EXPECT_TRUE(
        staged.status().message().starts_with("Function library 'stored': "))
        << staged.status();
  }
}

TEST(LuaEvalTest, ErrorTextCannotForgeReplies) {
  EXPECT_EQ(RunScript("error('a\\r\\n+OK')"),
            "-ERR Error running script: user_script:1: a  +OK\r\n");
  EXPECT_EQ(RunScript("return redis.error_reply('a\\r\\n+OK')"), "-a  +OK\r\n");
}

TEST(LuaEvalTest, NumberArgumentsUseRedisSpelling) {
  const std::vector<std::string> no_arguments;
  constexpr std::pair<std::string_view, std::string_view> kNumbers[] = {
      {"100000", "100000"},
      {"1e15", "1000000000000000"},
      {"-1e18", "-1000000000000000000"},
      {"2^53-1", "9007199254740991"},
      {"2^62", "4611686018427387904"},
      {"2^63", "9223372036854776000"},
      {"1e21", "1e+21"},
      {"3.0", "3"},
      {"-0.0", "0"},
      {"0.1", "0.1"},
      {"0.1+0.2", "0.30000000000000004"},
      {"1238149735313913.25", "1238149735313913.3"},
      {"0.00001", "0.00001"},
      {"1.5e-9", "1.5e-9"},
      {"-1234567.891", "-1234567.891"},
      {"1.7976931348623157e308", "1.7976931348623157e+308"},
      {"5e-324", "5e-324"},
      {"1/0", "inf"},
      {"-1/0", "-inf"},
  };
  for (const auto& [number, text] : kNumbers) {
    auto execution = lavik::LuaExecution::Create(
        "return redis.call('ECHO', " + std::string(number) + ")", no_arguments,
        no_arguments);
    ASSERT_TRUE(execution.ok());
    const auto step = (*execution)->Start(false);
    ASSERT_TRUE(step.call_.has_value());
    EXPECT_EQ(step.call_->args_[1], text) << number;
  }
  EXPECT_EQ(RunScript("return {double=100000}"), "$6\r\n100000\r\n");
  EXPECT_EQ(RunScript("return {double=-0.0}"), "$2\r\n-0\r\n");
}

TEST(LuaEvalTest, ReplyIsTheFirstReturnedValue) {
  EXPECT_EQ(RunScript("return 'a', 'b'"), "$1\r\na\r\n");
  EXPECT_EQ(RunScript("return {1, 2}, {3}"), "*2\r\n:1\r\n:2\r\n");
  EXPECT_EQ(RunScript("return nil, 1"), "$-1\r\n");
  EXPECT_EQ(RunScript("return {err='ERR first'}, 1"), "-ERR first\r\n");
  EXPECT_EQ(RunScript("return"), "$-1\r\n");
}

// Plays the host for a script: answers ECHO with its argument and every other
// command with an error, and grants all scheduler turns.
struct HostRun {
  std::string reply_;
  std::vector<std::string> commands_;
  int turns_ = 0;
};

HostRun RunWithHost(std::string_view script) {
  const std::vector<std::string> no_arguments;
  HostRun run;
  auto execution =
      lavik::LuaExecution::Create(script, no_arguments, no_arguments);
  if (!execution.ok()) return {std::string(execution.status().message())};
  auto step = (*execution)->Start(false);
  for (;;) {
    if (step.scheduler_yield_) {
      ++run.turns_;
      step = (*execution)->ResumeAfterSchedulerYield();
    } else if (step.call_.has_value()) {
      const auto& args = step.call_->args_;
      const std::string text(args[args.size() - 1]);
      run.commands_.push_back(text);
      step =
          (*execution)
              ->Resume(args[0] == "ECHO" ? "$" + std::to_string(text.size()) +
                                               "\r\n" + text + "\r\n"
                                         : "-WRONGTYPE wrong kind\r\n");
    } else {
      run.reply_ = std::move(step.reply_);
      return run;
    }
  }
}

// Every way in which a script can have C functions or coroutines of its own
// below the point where it leaves for the host. Each calls `body` once or more.
constexpr std::string_view kNestings[] = {
    "body()",
    "pcall(body)",
    "xpcall(body, function(e) return e end)",
    "xpcall(error, body)",
    "pcall(pcall, xpcall, body, error)",
    "coroutine.resume(coroutine.create(body))",
    "coroutine.wrap(function() pcall(body) coroutine.yield() end)()",
    "pcall(coroutine.wrap(function() coroutine.wrap(body)() end))",
    "table.sort({2, 1}, function(a, b) body() return a < b end)",
    "string.gsub('a', 'a', function() body() end)",
    "local _ = setmetatable({}, {__index = function() body() end}).x",
    "local mt = {__lt = function() body() return true end} "
    "local _ = setmetatable({}, mt) < setmetatable({}, mt)",
    "for _ in body do end",
    "loadstring('local f = ... f()')(body)",
};

std::string Nested(std::string_view body, std::string_view nesting) {
  return "local function body() " + std::string(body) + " end " +
         std::string(nesting);
}

TEST(LuaEvalTest, RedisCallWorksAtAnyDepth) {
  for (const std::string_view nesting : kNestings) {
    const HostRun run = RunWithHost(
        "local seen = {} " +
        Nested("seen[#seen + 1] = redis.call('ECHO', 'in')", nesting) +
        " seen[#seen + 1] = redis.call('ECHO', 'after') "
        "return table.concat(seen, ' ')");
    EXPECT_EQ(run.reply_, "$8\r\nin after\r\n") << nesting;
    EXPECT_EQ(run.commands_, (std::vector<std::string>{"in", "after"}))
        << nesting;
  }
  // As deep as Lua lets C calls nest.
  const HostRun deep = RunWithHost(
      "local function f(n) if n == 0 then return redis.call('ECHO', 'x') end "
      "return select(2, pcall(f, n - 1)) end return f(150)");
  EXPECT_EQ(deep.reply_, "$1\r\nx\r\n");
}

TEST(LuaEvalTest, CommandErrorsCanBeCaughtAtAnyDepth) {
  EXPECT_EQ(RunWithHost("local ok, e = pcall(redis.call, 'GET', 'k') "
                        "return {tostring(ok), e, redis.call('ECHO', 'x')}")
                .reply_,
            "*3\r\n$5\r\nfalse\r\n$20\r\nWRONGTYPE wrong kind\r\n"
            "$1\r\nx\r\n");
  EXPECT_EQ(RunWithHost("local ok, e = coroutine.resume(coroutine.create("
                        "function() redis.call('GET', 'k') end)) "
                        "return e")
                .reply_,
            "-WRONGTYPE wrong kind\r\n");
  EXPECT_EQ(RunWithHost("pcall(function() local x = redis.pcall('GET', 'k') "
                        "redis.call('ECHO', x.err) end) "
                        "return redis.call('GET', 'k')")
                .reply_,
            "-WRONGTYPE wrong kind\r\n");
}

TEST(LuaEvalTest, PcallReturnsTheTextOfAnErrorTable) {
  EXPECT_EQ(RunWithHost("local ok, e = pcall(redis.call, 'GET', 'k') "
                        "return {type(e), e:sub(1, 9), "
                        "redis.error_reply(e).err}")
                .reply_,
            "*3\r\n$6\r\nstring\r\n$9\r\nWRONGTYPE\r\n"
            "$20\r\nWRONGTYPE wrong kind\r\n");
  // Any other error and all results of a call that returns are unchanged.
  EXPECT_EQ(RunWithHost("local _, a = pcall(error, {code = 7}) "
                        "local _, b = pcall(error, 'text', 0) "
                        "local _, c = pcall(error, {err = {}}) "
                        "local _, d = pcall(error, {err = 42}) "
                        "return {a.code, b, type(c), type(d), d.err, "
                        "select('#', pcall(error)), "
                        "select('#', pcall(function() return 1, nil, nil end))"
                        "}")
                .reply_,
            "*7\r\n:7\r\n$4\r\ntext\r\n$5\r\ntable\r\n$5\r\ntable\r\n"
            ":42\r\n:2\r\n:4\r\n");
  EXPECT_EQ(RunWithHost("local t = {} for i = 1, 7000 do t[i] = i end "
                        "return select('#', pcall(unpack, t))")
                .reply_,
            ":7001\r\n");
  // xpcall hands the table to its handler and returns what that returns.
  EXPECT_EQ(RunWithHost("local ok, e = xpcall(function() "
                        "redis.call('GET', 'k') end, "
                        "function(e) return e end) return {type(e), e.err}")
                .reply_,
            "*2\r\n$5\r\ntable\r\n$20\r\nWRONGTYPE wrong kind\r\n");
}

TEST(LuaEvalTest, YieldOfTheScriptItselfIsAnError) {
  const HostRun run = RunWithHost("coroutine.yield(true, 'ECHO', 'x')");
  EXPECT_NE(run.reply_.find("attempt to yield across"), std::string::npos)
      << run.reply_;
  EXPECT_TRUE(run.commands_.empty());
}

class BusyThreshold {
 public:
  explicit BusyThreshold(std::uint64_t milliseconds) {
    lavik::SetLuaScriptBusyThresholdMs(milliseconds);
  }
  ~BusyThreshold() { lavik::SetLuaScriptBusyThresholdMs(previous_); }

 private:
  const std::uint64_t previous_ = lavik::LuaScriptBusyThresholdMs();
};

// The threshold only reports a script as slow. The script goes on, and its
// worker gets a turn from time to time.
TEST(LuaEvalTest, SlowCodeGivesTheWorkerTurnsAtAnyDepth) {
  BusyThreshold threshold(1);
  for (const std::string_view nesting : kNestings) {
    const HostRun run =
        RunWithHost("local count = 0 " +
                    Nested("for i = 1, 10000000 do count = i end", nesting) +
                    " return redis.call('ECHO', count)");
    EXPECT_EQ(run.reply_, "$8\r\n10000000\r\n") << nesting;
    EXPECT_GT(run.turns_, 1) << nesting;
  }
}

TEST(LuaEvalTest, KillEndsScriptsAtAnyDepth) {
  BusyThreshold threshold(1);
  const std::vector<std::string> no_arguments;
  for (const std::string_view body :
       {"while true do end", "while true do redis.call('ECHO', 'x') end"}) {
    for (const std::string_view nesting : kNestings) {
      SCOPED_TRACE(std::string(body) + " in " + std::string(nesting));
      // The outer loop starts again whatever was caught.
      auto execution = lavik::LuaExecution::Create(
          "while true do " + Nested(body, nesting) + " end", no_arguments,
          no_arguments);
      ASSERT_TRUE(execution.ok()) << execution.status();
      auto step = (*execution)->Start(false);
      int turns = 0;
      while (step.scheduler_yield_ || step.call_.has_value()) {
        if (step.call_.has_value()) {
          step = (*execution)->Resume("$1\r\nx\r\n");
          continue;
        }
        if (++turns == 2) {
          EXPECT_EQ(lavik::RequestLuaScriptKill(false),
                    lavik::LuaScriptKillResult::kKilled);
        }
        ASSERT_LT(turns, 100);
        step = (*execution)->ResumeAfterSchedulerYield();
      }
      EXPECT_NE(step.reply_.find("Script killed by user with SCRIPT KILL"),
                std::string::npos)
          << step.reply_;
    }
  }
}

// Other workers publish and flush scripts in this worker's VM while its script
// is away, which can run a full garbage collection.
TEST(LuaEvalTest, SuspendedScriptSurvivesGarbageCollection) {
  const std::vector<std::string> no_arguments;
  for (const std::string_view nesting : kNestings) {
    SCOPED_TRACE(nesting);
    auto execution = lavik::LuaExecution::Create(
        "local kept " +
            Nested("local t = {} for i = 1, 50 do t[i] = {'v' .. i} end "
                   "redis.call('ECHO', 'x') kept = t[50][1] .. #t",
                   nesting) +
            " return kept",
        no_arguments, no_arguments);
    ASSERT_TRUE(execution.ok()) << execution.status();
    ASSERT_TRUE((*execution)->Start(false).call_.has_value());
    const std::string sha = lavik::LuaScriptSha1(nesting);
    ASSERT_TRUE(lavik::CacheLuaScriptLocally(
        sha, lavik::StoreLuaScript(sha, (*execution)->bytecode()), 0));
    lavik::ClearLocalLuaScriptCache();
    EXPECT_EQ((*execution)->Resume("$1\r\nx\r\n").reply_, "$5\r\nv5050\r\n");
  }
}

TEST(LuaEvalTest, NestedLoadReclaimsScannerBuffersOnResumeAndDrop) {
  LuaCatalogReset reset;
  // Each reader has consumed a large token when its next call suspends.
  // Exercise nested parsers on one thread and on a child coroutine.
  constexpr std::string_view script = R"lua(
    local function parse(depth)
      local first = true
      local chunk = assert(load(function()
        if first then
          first = false
          return "return #'" .. string.rep("x", 262144) .. "'"
        end
        if depth > 0 then
          assert(parse(depth - 1) == 262144)
        else
          redis.call("ECHO", "x")
        end
        return nil
      end))
      return chunk()
    end
    return coroutine.wrap(parse)(1)
  )lua";
  auto memory_kib = [] {
    const auto reply = RunScript(
        "collectgarbage() collectgarbage() return collectgarbage('count')");
    EXPECT_TRUE(reply.starts_with(':')) << reply;
    return std::stoll(reply.substr(1));
  };
  const auto baseline = memory_kib();
  const std::vector<std::string> no_args;
  for (bool resume : {true, false, false}) {
    auto execution = lavik::LuaExecution::Create(script, no_args, no_args);
    ASSERT_TRUE(execution.ok()) << execution.status();
    auto step = (*execution)->Start(false);
    ASSERT_TRUE(step.call_) << step.reply_;
    lavik::ClearLocalLuaScriptCache();  // full GC while the readers are live
    if (resume) {
      EXPECT_EQ((*execution)->Resume("$1\r\nx\r\n").reply_, ":262144\r\n");
    }
    execution->reset();
    // Leave room for interned strings and stack growth, well below one token.
    EXPECT_LT(memory_kib(), baseline + 64) << "resume=" << resume;
  }
}

// A worker that stops destroys its suspended invocations.
TEST(LuaEvalTest, SuspendedScriptCanBeDropped) {
  BusyThreshold threshold(1);
  const std::vector<std::string> no_arguments;
  for (const std::string_view body :
       {"redis.call('ECHO', 'x')", "while true do end"}) {
    for (const std::string_view nesting : kNestings) {
      auto execution = lavik::LuaExecution::Create(Nested(body, nesting),
                                                   no_arguments, no_arguments);
      ASSERT_TRUE(execution.ok()) << execution.status();
      const auto step = (*execution)->Start(false);
      EXPECT_TRUE(step.scheduler_yield_ || step.call_.has_value()) << nesting;
      execution->reset();
      EXPECT_EQ(RunWithHost("collectgarbage() return 1").reply_, ":1\r\n");
    }
  }
}

TEST(LuaEvalTest, RedisCallOwnsPackedArgumentsAcrossVmTeardownAndHandoff) {
  const std::vector<std::string> keys{std::string("key\0suffix", 10)};
  for (std::size_t size : {64, 4096}) {
    std::string value(size, 'v');
    value[size / 2] = '\0';
    const std::vector<std::string> argv{value};
    auto execution = lavik::LuaExecution::Create(
        "return redis.pcall('SET', KEYS[1], ARGV[1], 'PX', 9007199254740991)",
        keys, argv);
    ASSERT_TRUE(execution.ok());
    auto step = (*execution)->Start(false);
    ASSERT_TRUE(step.call_.has_value());
    EXPECT_TRUE(step.call_->protected_call_);
    auto* owner = &step.call_->args_.Get();
    auto* index = owner->args.data();
    auto* bytes = owner->bytes.data();

    // Subcommand bytes belong to the yielded handle, not the suspended VM.
    execution->reset();
    auto call = std::move(*step.call_);
    auto request = lavik::BuildCommandRequest(
        lavik::RespCommand{.args_ = std::move(call.args_)}, 0);
    ASSERT_TRUE(request.ok());
    EXPECT_FALSE(call.args_.HasStorage());
    EXPECT_EQ(&request->args_.Get(), owner);
    EXPECT_EQ(request->args_.Get().args.data(), index);
    EXPECT_EQ(request->args_.Get().bytes.data(), bytes);
    ASSERT_EQ(request->args_.size(), 5);
    EXPECT_EQ(request->args_[0], "SET");
    EXPECT_EQ(request->args_[1], keys.front());
    EXPECT_EQ(request->args_[2], value);
    EXPECT_EQ(request->args_[3], "PX");
    EXPECT_EQ(request->args_[4], "9007199254740991");
  }
}

TEST(LuaEvalTest, ScriptHeaderDeclaresFlags) {
  using lavik::ParseLuaScriptHeader;
  auto header = ParseLuaScriptHeader("return 1");
  ASSERT_TRUE(header.ok());
  EXPECT_EQ(header->size_, 0);
  EXPECT_EQ(header->flags_, lavik::kLuaScriptWithoutHeader);

  header = ParseLuaScriptHeader("#!lua\nreturn 1");
  ASSERT_TRUE(header.ok());
  EXPECT_EQ(header->size_, 5);
  EXPECT_EQ(header->flags_, 0);

  header = ParseLuaScriptHeader(
      "#!lua flags=no-writes,allow-stale  flags=allow-oom\r\nreturn 1");
  ASSERT_TRUE(header.ok());
  EXPECT_EQ(header->flags_, lavik::kLuaFunctionNoWrites |
                                lavik::kLuaFunctionAllowStale |
                                lavik::kLuaFunctionAllowOom);

  for (const auto& [script, error] :
       std::vector<std::pair<std::string_view, std::string_view>>{
           {"#!lua", "Invalid script shebang"},
           {"#!not-lua\nreturn 1",
            "Unexpected engine in script shebang: #!not-lua"},
           {"#!lua badger=data\nreturn 1",
            "Unknown lua shebang option: badger=data"},
           {"#!lua flags=allow-what\nreturn 1",
            "Unexpected flag in script shebang: allow-what"},
           {"#!lua flags=no-writes,\nreturn 1",
            "Unexpected flag in script shebang: "}}) {
    const auto rejected = ParseLuaScriptHeader(script);
    ASSERT_FALSE(rejected.ok()) << script;
    EXPECT_EQ(rejected.status().message(), error);
  }
}

TEST(LuaEvalTest, ErrorObjectsPreserveCountedProvenance) {
  const std::vector<std::string> no_arguments;
  for (const auto script :
       {"return redis.pcall('GET','key')", "return redis.call('GET','key')",
        "local e=redis.pcall('GET','key'); return {e,e}"}) {
    auto execution =
        lavik::LuaExecution::Create(script, no_arguments, no_arguments);
    ASSERT_TRUE(execution.ok());
    ASSERT_TRUE((*execution)->Start(false).call_.has_value());
    auto step = (*execution)->Resume("-WRONGTYPE wrong kind\r\n", true);
    EXPECT_EQ(step.outcome_.result_, lavik::CommandResult::kFailed);
    EXPECT_TRUE(step.errors_.empty()) << script;
    EXPECT_NE(step.reply_.find("-WRONGTYPE wrong kind\r\n"), std::string::npos);
  }
  auto execution = lavik::LuaExecution::Create(
      "local e=redis.pcall('GET','key'); return {err=e.err}", no_arguments,
      no_arguments);
  ASSERT_TRUE(execution.ok());
  ASSERT_TRUE((*execution)->Start(false).call_.has_value());
  auto step = (*execution)->Resume("-WRONGTYPE wrong kind\r\n", true);
  ASSERT_EQ(step.errors_.size(), 1);
  EXPECT_EQ(step.errors_[0].prefix_, lavik::CommandErrorPrefix::kWrongType);
}

TEST(LuaEvalTest, CaughtBoundaryErrorsAndNestedNewErrorsAreCounted) {
  const std::vector<std::string> no_arguments;
  auto execution = lavik::LuaExecution::Create("redis.pcall(); return 1",
                                               no_arguments, no_arguments);
  ASSERT_TRUE(execution.ok());
  auto step = (*execution)->Start(false);
  EXPECT_EQ(step.reply_, ":1\r\n");
  ASSERT_EQ(step.errors_.size(), 1);
  EXPECT_EQ(step.errors_[0].prefix_, lavik::CommandErrorPrefix::kErr);

  execution = lavik::LuaExecution::Create(
      "return {redis.error_reply('ERR first'), {redis.error_reply('OOM "
      "second')}}",
      no_arguments, no_arguments);
  ASSERT_TRUE(execution.ok());
  step = (*execution)->Start(false);
  ASSERT_EQ(step.errors_.size(), 2);
  EXPECT_EQ(step.errors_[0].prefix_, lavik::CommandErrorPrefix::kErr);
  EXPECT_EQ(step.errors_[1].prefix_, lavik::CommandErrorPrefix::kOom);
  EXPECT_EQ(step.outcome_.result_, lavik::CommandResult::kFailed);
  EXPECT_EQ(step.outcome_.prefix_, lavik::CommandErrorPrefix::kNone);
}

TEST(LuaEvalTest, ErrorProvenanceRequiresBooleanAndTransportIsBounded) {
  const std::vector<std::string> no_arguments;
  for (const auto script :
       {"return {err='ERR test',ignore_error_stats_update='false'}",
        "error({err='ERR test',ignore_error_stats_update=1})"}) {
    auto execution =
        lavik::LuaExecution::Create(script, no_arguments, no_arguments);
    ASSERT_TRUE(execution.ok());
    const auto step = (*execution)->Start(false);
    ASSERT_EQ(step.errors_.size(), 1);
    EXPECT_EQ(step.errors_[0].prefix_, lavik::CommandErrorPrefix::kErr);
    EXPECT_EQ(step.errors_[0].count_, 1);
  }
  auto execution =
      lavik::LuaExecution::Create("for i=1,1000 do redis.pcall() end; return 1",
                                  no_arguments, no_arguments);
  ASSERT_TRUE(execution.ok());
  const auto step = (*execution)->Start(false);
  EXPECT_EQ(step.reply_, ":1\r\n");
  ASSERT_EQ(step.errors_.size(), 1);
  EXPECT_EQ(step.errors_[0].count_, 1000);
}

std::string Repeat(std::string_view text, int count) {
  std::string repeated;
  for (int i = 0; i < count; ++i) repeated.append(text);
  return repeated;
}

// One container kind nested by wrapping `t` again and again. Each level adds
// prefix_ before and suffix_ after the encoding of the level inside it.
struct NestedShape {
  std::string_view wrap_;
  std::string_view resp2_prefix_;
  std::string_view resp3_prefix_;
  std::string_view suffix_;
};

constexpr NestedShape kNestedShapes[] = {
    {"{t}", "*1\r\n", "*1\r\n", ""},
    {"{map={a=t}}", "*2\r\n$1\r\na\r\n", "%1\r\n$1\r\na\r\n", ""},
    {"{map={[t]='v'}}", "*2\r\n", "%1\r\n", "$1\r\nv\r\n"},
    {"{set={[t]=true}}", "*1\r\n", "~1\r\n", ""},
};

TEST(LuaEvalTest, NestedTablesConvertUpToTheDepthLimit) {
  constexpr int kDepthLimit = 128;
  const std::vector<std::string> no_arguments;
  for (const NestedShape& shape : kNestedShapes) {
    const std::string script = "local t='x'; for i=1,tonumber(ARGV[1]) do t=" +
                               std::string(shape.wrap_) + " end; return t";
    for (const auto version :
         {lavik::RespVersion::k2, lavik::RespVersion::k3}) {
      const std::string_view prefix = version == lavik::RespVersion::k2
                                          ? shape.resp2_prefix_
                                          : shape.resp3_prefix_;
      for (const int depth : {1, 12, 24, 60, kDepthLimit, kDepthLimit + 1}) {
        SCOPED_TRACE(std::string(shape.wrap_) + " depth " +
                     std::to_string(depth));
        const std::vector<std::string> argv{std::to_string(depth)};
        auto execution =
            lavik::LuaExecution::Create(script, no_arguments, argv, version);
        ASSERT_TRUE(execution.ok());
        const std::string reply = (*execution)->Start(false).reply_;
        if (depth > kDepthLimit) {
          // Scalars next to the innermost container are too deep as well.
          EXPECT_TRUE(reply.starts_with(prefix));
          EXPECT_NE(reply.find("-ERR Lua reply has too many nested levels"),
                    std::string::npos);
          continue;
        }
        EXPECT_EQ(reply, Repeat(prefix, depth) + "$1\r\nx\r\n" +
                             Repeat(shape.suffix_, depth));
      }
    }
  }
}

TEST(LuaEvalTest, NestedCommandRepliesConvertUpToTheDepthLimit) {
  constexpr int kDepthLimit = 128;
  const std::vector<std::string> no_arguments;
  for (const NestedShape& shape : kNestedShapes) {
    for (const int depth : {1, 12, 24, 60, kDepthLimit}) {
      SCOPED_TRACE(std::string(shape.wrap_) + " depth " +
                   std::to_string(depth));
      const std::string reply = Repeat(shape.resp3_prefix_, depth) +
                                "$1\r\nx\r\n" + Repeat(shape.suffix_, depth);
      auto execution = lavik::LuaExecution::Create(
          "redis.setresp(3); return redis.call('PING')", no_arguments,
          no_arguments, lavik::RespVersion::k3);
      ASSERT_TRUE(execution.ok());
      ASSERT_TRUE((*execution)->Start(false).call_.has_value());
      EXPECT_EQ((*execution)->Resume(reply).reply_, reply);
    }
  }
}

}  // namespace
