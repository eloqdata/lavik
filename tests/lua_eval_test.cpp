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

class LuaCatalogReset {
 public:
  ~LuaCatalogReset() {
    lavik::AbortStagedLuaFunctionCatalogLocally();
    const std::vector<std::string> empty;
    if (lavik::StageCompleteLuaFunctionCatalogLocally(empty).ok()) {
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
  ASSERT_TRUE(
      lavik::StageCompleteLuaFunctionCatalogLocally(first_catalog).ok());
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
  ASSERT_TRUE(
      lavik::StageCompleteLuaFunctionCatalogLocally(replacement_catalog).ok());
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
  // caught error starts a new line.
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
    const auto staged = lavik::StageCompleteLuaFunctionCatalogLocally(catalog);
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
}

TEST(LuaEvalTest, LongBracketDelimitersParse) {
  EXPECT_EQ(RunScript("return [[a]]"), "$1\r\na\r\n");
  EXPECT_EQ(RunScript("return [==[a]=]]]==]"), "$5\r\na]=]]\r\n");
  EXPECT_EQ(RunScript("--[==[ x ]] ]==] return ({7})[1]"), ":7\r\n");
  EXPECT_EQ(RunScript("--[== not a long comment\nreturn 1"), ":1\r\n");
  EXPECT_NE(RunScript("return [==a]==]").find("invalid long string delimiter"),
            std::string::npos);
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
    const auto staged = lavik::StageCompleteLuaFunctionCatalogLocally(catalog);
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
  EXPECT_FALSE(
      lavik::StageCompleteLuaFunctionCatalogLocally(first, kLimit).ok());
  // Recovery and replication pass no limit.
  ASSERT_TRUE(
      lavik::StageCompleteLuaFunctionCatalogLocally(first, std::nullopt).ok());
  lavik::CommitStagedLuaFunctionCatalogLocally();
  // An installed library is not judged again, but a new or changed one is.
  EXPECT_TRUE(
      lavik::StageCompleteLuaFunctionCatalogLocally(first, kLimit).ok());
  lavik::AbortStagedLuaFunctionCatalogLocally();
  const std::vector<std::string> both{first.front(), library("slow_second")};
  EXPECT_FALSE(
      lavik::StageCompleteLuaFunctionCatalogLocally(both, kLimit).ok());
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

TEST(LuaEvalTest, RedisCallOutsideTheMainThreadIsAnError) {
  const std::vector<std::string> no_arguments;
  for (const std::string_view script : {
           "local ok, e = pcall(redis.call, 'PING') return tostring(ok) .. e",
           "local ok, e = pcall(function() return redis.pcall('PING') end) "
           "return tostring(ok) .. e",
           "local ok, e = coroutine.resume(coroutine.create(function() "
           "return redis.call('PING') end)) return tostring(ok) .. e",
           "local ok, e = coroutine.resume(coroutine.create(function() "
           "return redis.pcall('PING') end)) return tostring(ok) .. e",
           "return (string.gsub('a', 'a', function() "
           "return redis.call('PING') end))",
           "local t = {2, 1} table.sort(t, function(a, b) "
           "redis.call('PING') return a < b end) return t",
           "return setmetatable({}, {__index = function() "
           "return redis.call('PING') end}).x",
       }) {
    auto execution =
        lavik::LuaExecution::Create(script, no_arguments, no_arguments);
    ASSERT_TRUE(execution.ok());
    const auto step = (*execution)->Start(false);
    EXPECT_FALSE(step.call_.has_value()) << script;
    EXPECT_NE(step.reply_.find("redis commands cannot run inside a coroutine"),
              std::string::npos)
        << script << " -> " << step.reply_;
  }
}

// Past the slow-script threshold the hook wants to yield, but cannot inside
// pcall or a coroutine. The command that follows must still reach the host.
TEST(LuaEvalTest, SlowUnyieldableCodeDoesNotDropTheNextCommand) {
  struct ThresholdReset {
    std::uint64_t threshold_ = lavik::LuaScriptBusyThresholdMs();
    ~ThresholdReset() { lavik::SetLuaScriptBusyThresholdMs(threshold_); }
  } reset;
  lavik::SetLuaScriptBusyThresholdMs(1);
  const std::vector<std::string> no_arguments;
  for (const std::string_view call :
       {"pcall(spin)", "coroutine.resume(coroutine.create(spin))",
        "coroutine.wrap(function() pcall(spin) end)()"}) {
    auto execution = lavik::LuaExecution::Create(
        "local function spin() for i=1,10000000 do end end " +
            std::string(call) + " return redis.call('ECHO', 'x')",
        no_arguments, no_arguments);
    ASSERT_TRUE(execution.ok());
    auto step = (*execution)->Start(false);
    while (step.scheduler_yield_) {
      step = (*execution)->ResumeAfterSchedulerYield();
    }
    ASSERT_TRUE(step.call_.has_value()) << call << " -> " << step.reply_;
    EXPECT_EQ(step.call_->args_[0], "ECHO");
    EXPECT_EQ((*execution)->Resume("$1\r\nx\r\n").reply_, "$1\r\nx\r\n");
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
