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

#include <fcntl.h>
#include <sys/file.h>
#include <unistd.h>

#include <array>
#include <chrono>
#include <future>
#include <latch>
#include <limits>
#include <thread>

#include "../src/embedded/async_test_hooks.h"
#include "../src/embedded/reply.h"
#include "../src/embedded/reply_builder.h"
#include "absl/cleanup/cleanup.h"
#include "gtest/gtest.h"
#include "lavik/db.h"
#include "lavik/fault_injection.h"
#include "lavik/memory.h"
#include "lavik/storage/format.h"

namespace lavik {
namespace {

TEST(EmbeddedReplyTest, AccessorsPreserveScalarTypes) {
  DBReply reply;
  EXPECT_TRUE(reply.IsNull());
  EXPECT_FALSE(reply.IsString());
  EXPECT_THROW(reply.AsString(), std::bad_variant_access);

  reply.value = std::string("a\0b", 3);
  ASSERT_TRUE(reply.IsString());
  EXPECT_FALSE(reply.IsSimpleString());
  EXPECT_EQ(reply.AsString(), std::string_view("a\0b", 3));
  EXPECT_EQ(reply.AsString().data(), std::get<std::string>(reply.value).data());

  reply.value = DBReply::SimpleString{"OK"};
  ASSERT_TRUE(reply.IsSimpleString());
  EXPECT_FALSE(reply.IsString());
  EXPECT_EQ(reply.AsSimpleString(), "OK");
  reply.value = DBReply::Error{"WRONGTYPE"};
  ASSERT_TRUE(reply.IsError());
  EXPECT_EQ(reply.AsError(), "WRONGTYPE");

  reply.value = true;
  ASSERT_TRUE(reply.IsBool());
  EXPECT_TRUE(reply.AsBool());
  reply.value = 1.25;
  ASSERT_TRUE(reply.IsDouble());
  EXPECT_EQ(reply.AsDouble(), 1.25);
  reply.value = DBReply::Decimal{"1e400"};
  ASSERT_TRUE(reply.IsDecimal());
  EXPECT_FALSE(reply.IsDouble());
  EXPECT_EQ(reply.AsDecimal(), "1e400");
  reply.value = DBReply::BigNumber{"9223372036854775808"};
  ASSERT_TRUE(reply.IsBigNumber());
  EXPECT_EQ(reply.AsBigNumber(), "9223372036854775808");

  reply.value = DBReply::VerbatimString{"txt", "hello"};
  ASSERT_TRUE(reply.IsVerbatimString());
  EXPECT_EQ(reply.AsVerbatimString().format, "txt");
  EXPECT_EQ(reply.AsVerbatimString().text, "hello");
}

TEST(EmbeddedReplyTest, DirectOutputReusesNestedStorageWithoutWireBytes) {
  DBReply reply;
  EmbeddedReplyBuilder builder(reply);
  auto write = [&](std::string_view payload) {
    const auto encoded = WriteReply(builder, [&](auto& out) {
      out.AppendMapHeader(2);
      out.AppendBulkString("members");
      out.AppendSetHeader(1);
      out.AppendBulkString(payload);
      out.AppendBulkString("values");
      out.AppendArrayHeader(4);
      out.AppendArrayHeader(0);
      out.AppendNull();
      out.AppendDouble(1.25);
      out.AppendDoubleText("1e400");
    });
    EXPECT_TRUE(encoded.empty());
    EXPECT_TRUE(builder.View().empty());
    EXPECT_TRUE(builder.status().ok()) << builder.status();
  };
  const std::string large(256, '\0');
  write(large);
  ASSERT_EQ(reply.AsMap().size(), 2u);
  const auto members = reply.AsMap()[0].second.AsSet();
  ASSERT_EQ(members.size(), 1u);
  EXPECT_EQ(members.front().AsString(), large);
  const auto* buffer = members.front().AsString().data();
  const auto values = reply.AsMap()[1].second.AsArray();
  ASSERT_EQ(values.size(), 4u);
  EXPECT_TRUE(values[0].AsArray().empty());
  EXPECT_TRUE(values[1].IsNull());
  EXPECT_EQ(values[2].AsDouble(), 1.25);
  EXPECT_EQ(values[3].AsDecimal(), "1e400");
  write("abc");
  const auto reused = reply.AsMap()[0].second.AsSet().front().AsString();
  EXPECT_EQ(reused, "abc");
  EXPECT_EQ(reused.data(), buffer);
}

TEST(EmbeddedReplyTest, DirectOutputHandlesReplacementAndFailure) {
  DBReply reply;
  EmbeddedReplyBuilder builder(reply);
  EXPECT_TRUE(IntegerReply(builder, 5).empty());
  EXPECT_EQ(reply.AsInteger(), 5);
  builder.ResetReply();
  EXPECT_TRUE(
      builder.AppendError(CommandErrorReason::kStorage, "ERR ", "failed")
          .empty());
  ASSERT_TRUE(builder.status().ok());
  EXPECT_EQ(reply.AsError(), "ERR failed");
  EXPECT_EQ(builder.outcome().result_, CommandResult::kFailed);
  EXPECT_EQ(builder.outcome().reason_, CommandErrorReason::kStorage);
  EXPECT_TRUE(builder.View().empty());

  builder.ResetReply();
  EXPECT_TRUE(builder
                  .AppendRejectedError(CommandErrorReason::kArity,
                                       "ERR wrong arguments")
                  .empty());
  EXPECT_EQ(reply.AsError(), "ERR wrong arguments");
  EXPECT_EQ(builder.outcome().result_, CommandResult::kRejected);
  EXPECT_EQ(builder.outcome().reason_, CommandErrorReason::kArity);
  EXPECT_TRUE(builder.View().empty());

  builder.Write([](auto& out) { out.AppendArrayHeader(1); });
  EXPECT_TRUE(absl::IsInternal(builder.status()));
  builder.Write([](auto& out) {
    out.AppendSetHeader(2);
    throw std::bad_alloc();
  });
  EXPECT_TRUE(absl::IsResourceExhausted(builder.status()));
  builder.Write([](auto& out) { out.AppendNull(); });
  EXPECT_TRUE(builder.status().ok());
  EXPECT_TRUE(reply.IsNull());
}

TEST(EmbeddedReplyTest, ReusesNestedStorageAcrossDecodes) {
  DBReply reply;
  const std::string nested =
      "%1\r\n+key\r\n*1\r\n~1\r\n$64\r\n" + std::string(64, 'x') + "\r\n";
  auto decode = [&](std::string_view frame) {
    auto status = embedded::Decode(frame, reply);
    ASSERT_TRUE(status.ok()) << status;
    EXPECT_TRUE(frame.empty());
  };
  using Buffers = std::array<const void*, 4>;
  auto check = [&](std::string_view expected, Buffers& buffers) {
    ASSERT_TRUE(reply.IsMap());
    const auto entries = reply.AsMap();
    ASSERT_EQ(entries.size(), 1u);
    const auto& [key, value] = entries.front();
    EXPECT_TRUE(key.IsSimpleString());
    ASSERT_TRUE(value.IsArray());
    const auto array = value.AsArray();
    ASSERT_EQ(array.size(), 1u);
    ASSERT_TRUE(array.front().IsSet());
    const auto members = array.front().AsSet();
    ASSERT_EQ(members.size(), 1u);
    const auto text = members.front().AsString();
    EXPECT_EQ(text, expected);
    buffers = {entries.data(), array.data(), members.data(), text.data()};
  };
  Buffers before{}, after{};
  decode(nested);
  check(std::string(64, 'x'), before);
  decode("%1\r\n+new\r\n*1\r\n~1\r\n$3\r\naaa\r\n");
  check("aaa", after);
  EXPECT_EQ(after, before);
  decode("%0\r\n");
  EXPECT_TRUE(reply.AsMap().empty());
  decode(":17\r\n");
  ASSERT_TRUE(reply.IsInteger());
  EXPECT_EQ(reply.AsInteger(), 17);
}

class EmbeddedDBTest : public ::testing::Test {
 protected:
  void SetUp() override {
    char path[] = "/tmp/lavik-embedded-XXXXXX";
    const int fd = mkstemp(path);
    ASSERT_GE(fd, 0);
    options_.data_files.emplace_back(path);
    const int sized = ftruncate(fd, 256ULL << 20);
    close(fd);
    ASSERT_EQ(sized, 0);
    options_.workers = 2;
  }
  void TearDown() override {
    for (auto& path : options_.data_files) unlink(path.c_str());
  }
  DBOptions options_;
};

TEST_F(EmbeddedDBTest, RejectsInvalidStorageSetsBeforeOpeningOrProbing) {
  const std::string ns = "spdk://0000:ab:01.0/1";
  const std::string missing = options_.data_files.front() + ".missing";
  const std::vector<std::vector<std::string>> invalid = {
      {missing, ns},
      {ns, missing},
      {ns, ns},
      {ns, "spdk://0000:AB:01.0"},
      {ns, "spdk://0000:ab:01.0/01"},
      {"spdk://"},
      {"spdk://0000:00:20.0/1"},
      {"spdk://0000:00:00.8/1"},
      {"spdk://0000:0g:00.0/1"},
      {"spdk://0000:ab:01.0/"},
      {"spdk://0000:ab:01.0/0"},
      {"spdk://0000:ab:01.0/4294967296"},
      {"spdk://0000:ab:01.0/1/2"},
      {ns + '\0' + "suffix"},
      {missing + '\0' + "suffix"},
  };
  for (const auto& paths : invalid) {
    auto db = DB::Open({.data_files = paths});
    EXPECT_TRUE(absl::IsInvalidArgument(db.status()))
        << paths.front() << " " << db.status();
  }
  EXPECT_TRUE(DB::Open(options_).ok());
}

TEST_F(EmbeddedDBTest, SpdkUsesTheProcessBackendWithoutOpeningUriAsFile) {
  // Freeze kernel storage first so even bypass builds never touch real devices.
  auto db = DB::Open(options_);
  ASSERT_TRUE(db.ok()) << db.status();
  ASSERT_TRUE((*db)->Close().ok());
  auto spdk = DB::Open(
      {.data_files = {"spdk://0000:ab:01.0/1", "spdk://0000:ab:01.0/2"}});
  // Kernel-only builds reject the unavailable backend. Bypass builds reject
  // changing the process-wide backend after a kernel open.
  EXPECT_TRUE(absl::IsUnimplemented(spdk.status()) ||
              absl::IsFailedPrecondition(spdk.status()))
      << spdk.status();
  EXPECT_TRUE(DB::Open(options_).ok());
}

TEST_F(EmbeddedDBTest, BusyLoopServesRequestsAndClosesWhenIdle) {
  ASSERT_FALSE(options_.busy_loop);
  options_.busy_loop = true;
  auto db = DB::Open(options_);
  ASSERT_TRUE(db.ok()) << db.status();
  ASSERT_TRUE((*db)->Execute({"SET", "k", "value"}).ok());
  auto ctx = (*db)->CreateAsyncContext({.queue_depth = 1});
  ASSERT_TRUE(ctx.ok()) << ctx.status();
  ASSERT_TRUE((*ctx)->Submit({"GET", "k"}, 1).ok());
  std::array<Completion, 1> out;
  ASSERT_EQ((*ctx)->Wait(out), 1u);
  ASSERT_TRUE(out[0].status.ok()) << out[0].status;
  EXPECT_EQ(out[0].reply.AsString(), "value");
  EXPECT_TRUE((*db)->Close().ok());
}

TEST_F(EmbeddedDBTest, FlushWriteLimitMustFitAndAlignToTheStorageSet) {
  EXPECT_EQ(options_.max_flush_write_bytes, 1024u * 1024);
  // The regular-file backend requires 4 KiB alignment, even when the host
  // also has devices that allow smaller direct writes.
  for (std::size_t limit : {0u, 2048u, 4097u, 8u * 1024 * 1024 + 4096}) {
    options_.max_flush_write_bytes = limit;
    auto db = DB::Open(options_);
    ASSERT_FALSE(db.ok()) << limit;
    EXPECT_TRUE(absl::IsInvalidArgument(db.status())) << db.status();
  }

  // An aligned cap need not be a power of two or divide the flush trigger.
  options_.max_flush_write_bytes = 12 * 1024;
  // Force payload extents as well as the block containing their manifest.
  const std::string value(storage::kStorageBlockBytes, 'v');
  {
    auto db = DB::Open(options_);
    ASSERT_TRUE(db.ok()) << db.status();
    auto set = (*db)->Execute({"SET", "key", value});
    ASSERT_TRUE(set.ok()) << set.status();
    ASSERT_FALSE(set->IsError());
    ASSERT_TRUE((*db)->Close().ok());
  }
  options_.max_flush_write_bytes = 1024 * 1024;
  auto db = DB::Open(options_);
  ASSERT_TRUE(db.ok()) << db.status();
  auto get = (*db)->Execute({"GET", "key"});
  ASSERT_TRUE(get.ok()) << get.status();
  ASSERT_TRUE(get->IsString());
  EXPECT_EQ(get->AsString(), value);
  EXPECT_TRUE((*db)->Close().ok());
}

TEST_F(EmbeddedDBTest, ShutdownCheckpointRestoresIndexOnReopen) {
  ASSERT_FALSE(options_.shutdown_checkpoint);
  options_.shutdown_checkpoint = true;
  const auto seed = storage::CurrentDigestSeed();
  absl::Cleanup restore_seed = [&] { storage::RestoreDigestSeed(seed); };
  {
    auto db = DB::Open(options_);
    ASSERT_TRUE(db.ok()) << db.status();
    auto set = (*db)->Execute({"SET", "key", "value"});
    ASSERT_TRUE(set.ok()) << set.status();
    ASSERT_FALSE(set->IsError());
    ASSERT_TRUE((*db)->Close().ok());
  }

  // A cold scan would recover the value too. Simulate a new process seed
  // while the runtime is stopped so only checkpoint recovery restores it.
  auto fresh_seed = seed;
  fresh_seed[0] ^= 1;
  storage::RestoreDigestSeed(fresh_seed);
  auto db = DB::Open(options_);
  ASSERT_TRUE(db.ok()) << db.status();
  EXPECT_EQ(storage::CurrentDigestSeed(), seed);
  auto get = (*db)->Execute({"GET", "key"});
  ASSERT_TRUE(get.ok()) << get.status();
  ASSERT_TRUE(get->IsString());
  EXPECT_EQ(get->AsString(), "value");
  EXPECT_TRUE((*db)->Close().ok());
}

TEST_F(EmbeddedDBTest, ExplicitMemoryBudgetIsSharedAcrossWorkers) {
  options_.max_memory_bytes = 5ULL << 30;
  auto db = DB::Open(options_);
  ASSERT_TRUE(db.ok()) << db.status();
  EXPECT_EQ(GetMemoryStats().max_bytes_, options_.max_memory_bytes);
  const auto steady =
      options_.max_memory_bytes - options_.max_memory_bytes / 10;
  for (unsigned i = 0; i < options_.workers; ++i)
    EXPECT_EQ(GetWorkerMemoryStats(i).retained_limit_bytes_,
              steady / options_.workers);
}

TEST_F(EmbeddedDBTest, InsufficientBudgetRejectsOpenAndAllowsRetry) {
  options_.workers = 1;
  options_.max_memory_bytes = 1;
  auto rejected = DB::Open(options_);
  ASSERT_TRUE(absl::IsResourceExhausted(rejected.status()))
      << rejected.status();
  options_.max_memory_bytes = 0;
  auto db = DB::Open(options_);
  ASSERT_TRUE(db.ok()) << db.status();
}

TEST_F(EmbeddedDBTest, RefusesLockedStorage) {
  const int fd = open(options_.data_files.front().c_str(), O_RDWR);
  ASSERT_GE(fd, 0);
  ASSERT_EQ(flock(fd, LOCK_EX | LOCK_NB), 0);
  EXPECT_FALSE(DB::Open(options_).ok());
  close(fd);
  EXPECT_TRUE(DB::Open(options_).ok());
}

TEST_F(EmbeddedDBTest, RepliesAndReopen) {
  ASSERT_FALSE(DB::Open({{options_.data_files[0] + ".missing"}, 1}).ok());
  auto db = DB::Open(options_);
  ASSERT_TRUE(db.ok()) << db.status();
  EXPECT_FALSE(DB::Open(options_).ok());
  auto exec = [&](std::vector<std::string> args) {
    return (*db)->Execute(std::move(args)).value().value;
  };
  const std::string key("k\0", 2), value("v\0xyz", 5);
  EXPECT_TRUE(std::holds_alternative<std::monostate>(exec({"GET", key})));
  EXPECT_EQ(std::get<DBReply::SimpleString>(exec({"SET", key, value})).text,
            "OK");
  EXPECT_EQ(std::get<std::string>(exec({"GET", key})), value);
  const std::string large(256 << 10, '\0');
  ASSERT_TRUE(std::holds_alternative<DBReply::SimpleString>(
      exec({"SET", "large", large})));
  EXPECT_EQ(std::get<std::int64_t>(exec({"HSET", "hash", "field", ""})), 1);
  EXPECT_EQ(std::get<std::string>(exec({"HGET", "hash", "field"})), "");
  EXPECT_TRUE(std::holds_alternative<DBReply::Error>(exec({"GET", "hash"})));
  EXPECT_TRUE(std::holds_alternative<DBReply::Error>(exec({"SET", "x"})));
  EXPECT_EQ(std::get<std::int64_t>(exec({"RPUSH", "list", "", value})), 2);
  auto array = std::get<DBReply::Array>(exec({"LRANGE", "list", "0", "-1"}));
  ASSERT_EQ(array.size(), 2u);
  EXPECT_EQ(std::get<std::string>(array[1].value), value);
  for (const char* index : {"0", "1"}) {
    auto select = (*db)->Execute({"sElEcT", index});
    EXPECT_TRUE(absl::IsUnimplemented(select.status()));
    EXPECT_EQ(std::get<std::string>(exec({"GET", key})), value);
  }
  EXPECT_EQ(std::get<std::int64_t>(exec({"INCR", "counter"})), 1);
  EXPECT_EQ(std::get<std::int64_t>(exec({"SADD", "set", value})), 1);
  EXPECT_EQ(std::get<std::int64_t>(exec({"COPY", key, "db", "DB", "0"})), 1);
  EXPECT_FALSE((*db)->Execute({"FLUSHALL"}).ok());
  EXPECT_FALSE((*db)->Execute({"WATCH", key}).ok());
  EXPECT_FALSE((*db)->Execute({"BLPOP", "absent", "0"}).ok());
  auto values =
      std::get<DBReply::Array>(exec({"MGET", "db", "counter", "absent"}));
  ASSERT_EQ(values.size(), 3u);
  EXPECT_EQ(std::get<std::string>(values[0].value), value);
  EXPECT_EQ(std::get<std::string>(values[1].value), "1");
  EXPECT_TRUE(std::holds_alternative<std::monostate>(values[2].value));
  EXPECT_FALSE((*db)->Execute({"MULTI"}).ok());
  ASSERT_TRUE((*db)->Close().ok());
  EXPECT_FALSE((*db)->Execute({"GET", key}).ok());

  options_.workers = 1;
  auto reopened = DB::Open(options_);
  ASSERT_TRUE(reopened.ok()) << reopened.status();
  auto recovered = (*reopened)->Execute({"GET", key});
  ASSERT_TRUE(recovered.ok()) << recovered.status();
  EXPECT_EQ(std::get<std::string>(recovered->value), value);
  auto disk = (*reopened)->Execute({"GET", "large"});
  ASSERT_TRUE(disk.ok()) << disk.status();
  EXPECT_EQ(std::get<std::string>(disk->value), large);
  EXPECT_TRUE((*reopened)->Close().ok());
}

TEST_F(EmbeddedDBTest, CommandRequirementsAndTypedReplies) {
  auto db = DB::Open(options_);
  ASSERT_TRUE(db.ok()) << db.status();
  auto exec = [&](std::vector<std::string> args) {
    return (*db)->Execute(std::move(args)).value().value;
  };
  EXPECT_EQ(std::get<std::int64_t>(exec({"DBSIZE"})), 0);
  exec({"HSET", "hash", "field", "value"});
  auto map = std::get<DBReply::Map>(exec({"HGETALL", "hash"}));
  ASSERT_EQ(map.entries.size(), 1u);
  EXPECT_EQ(std::get<std::string>(map.entries.front().first.value), "field");
  EXPECT_EQ(std::get<std::string>(map.entries.front().second.value), "value");
  exec({"SADD", "set", "member"});
  auto set = std::get<DBReply::Set>(exec({"SMEMBERS", "set"}));
  ASSERT_EQ(set.members.size(), 1u);
  EXPECT_EQ(std::get<std::string>(set.members.front().value), "member");
  exec({"ZADD", "scores", "1.5", "member"});
  EXPECT_EQ(std::get<double>(exec({"ZSCORE", "scores", "member"})), 1.5);
  auto scored = std::get<DBReply::Array>(
      exec({"ZRANGE", "scores", "0", "-1", "WITHSCORES"}));
  ASSERT_EQ(scored.size(), 1u);
  auto& entry = std::get<DBReply::Array>(scored.front().value);
  ASSERT_EQ(entry.size(), 2u);
  EXPECT_EQ(std::get<std::string>(entry[0].value), "member");
  EXPECT_EQ(std::get<double>(entry[1].value), 1.5);
  EXPECT_TRUE(std::holds_alternative<std::monostate>(
      exec({"ZSCORE", "scores", "missing"})));
  for (auto args :
       std::vector<std::vector<std::string>>{{"SUBSCRIBE", "channel"},
                                             {"FUNCTION", "LIST"},
                                             {"SELECT", "0"},
                                             {"BLPOP", "list", "0"}}) {
    EXPECT_TRUE(absl::IsUnimplemented((*db)->Execute(args).status()))
        << args.front();
  }
}

TEST_F(EmbeddedDBTest, FloatingPointIncrementsPreserveExtendedRange) {
  auto db = DB::Open(options_);
  ASSERT_TRUE(db.ok()) << db.status();
  for (const auto& cmd : std::vector<std::vector<std::string>>{
           {"INCRBYFLOAT", "number"}, {"HINCRBYFLOAT", "hash", "field"}}) {
    auto increment = [&](std::string delta) {
      auto args = cmd;
      args.push_back(std::move(delta));
      return (*db)->Execute(std::move(args));
    };
    auto ordinary = increment("1.5");
    ASSERT_TRUE(ordinary.ok()) << ordinary.status();
    EXPECT_EQ(std::get<double>(ordinary->value), 1.5);
    if constexpr (std::numeric_limits<long double>::max_exponent10 >= 400) {
      auto wide = increment("-1e400");
      ASSERT_TRUE(wide.ok()) << wide.status();
      auto text = std::get_if<DBReply::Decimal>(&wide->value);
      ASSERT_NE(text, nullptr);
      EXPECT_TRUE(text->text.starts_with("-"));
      EXPECT_GE(text->text.size(), 401u);
      auto read = cmd;
      read[0] = cmd.size() == 2 ? "GET" : "HGET";
      auto stored = (*db)->Execute(std::move(read));
      ASSERT_TRUE(stored.ok()) << stored.status();
      EXPECT_EQ(text->text, std::get<std::string>(stored->value));
    }
  }
}

TEST_F(EmbeddedDBTest, ExecuteIntoCallerReply) {
  auto db = DB::Open(options_);
  ASSERT_TRUE(db.ok()) << db.status();
  DBReply reply;
  const std::vector<std::string> set = {"HSET", "hash", "name", "value"};
  ASSERT_TRUE((*db)->Execute(set, reply, 3).ok());
  EXPECT_EQ(std::get<std::int64_t>(reply.value), 1);
  ASSERT_TRUE((*db)->Execute({"HGETALL", "hash"}, reply, 3).ok());
  auto& entries = std::get<DBReply::Map>(reply.value).entries;
  ASSERT_EQ(entries.size(), 1u);
  EXPECT_EQ(std::get<std::string>(entries[0].second.value), "value");
  ASSERT_TRUE((*db)->Execute({"GET", "hash"}, reply, 3).ok());
  EXPECT_TRUE(std::holds_alternative<DBReply::Error>(reply.value));
}

TEST_F(EmbeddedDBTest, GetReusesCallerStorage) {
  auto db = DB::Open(options_);
  ASSERT_TRUE(db.ok()) << db.status();
  const std::string key("k\0x", 3);
  std::string payload(256 << 10, '\0');
  payload.back() = 'z';
  const std::array<std::string_view, 3> args = {"SET", key, payload};
  ASSERT_TRUE((*db)->Execute(args, 3).ok());
  ASSERT_TRUE((*db)->Close().ok());
  db = DB::Open(options_);
  ASSERT_TRUE(db.ok()) << db.status();
  DBReply reply;
  auto& out = reply.value.emplace<std::string>(key);
  out.reserve(payload.size() + 1);
  const char* buffer = out.data();
  ASSERT_TRUE((*db)->Execute({"GET", out}, reply, 3).ok());
  ASSERT_EQ(std::get<std::string>(reply.value), payload);
  EXPECT_EQ(std::get<std::string>(reply.value).data(), buffer);
  ASSERT_TRUE((*db)->Execute({"GET", key}, reply).ok());
  EXPECT_TRUE(std::holds_alternative<std::monostate>(reply.value));
  ASSERT_TRUE((*db)->Execute({"SET", key, ""}).ok());
  ASSERT_TRUE((*db)->Execute({"GET", key}, reply).ok());
  EXPECT_TRUE(std::get<std::string>(reply.value).empty());
}

TEST_F(EmbeddedDBTest, ReplacesProvisionalValueAndPreservesMultiGetOrder) {
  auto db = DB::Open(options_);
  ASSERT_TRUE(db.ok()) << db.status();
  DBReply reply;
  const std::string binary("a\0b", 3);
  ASSERT_TRUE((*db)->Execute({"MSET", "one", binary, "two", ""}, reply).ok());
  ASSERT_TRUE(reply.IsSimpleString());
  // GETEX reads the old value before validating the requested expiration.
  ASSERT_TRUE((*db)->Execute({"GETEX", "one", "EX", "bad"}, reply).ok());
  EXPECT_TRUE(reply.IsError());
  ASSERT_TRUE(
      (*db)->Execute({"MGET", "one", "missing", "two", "one"}, reply).ok());
  ASSERT_EQ(reply.AsArray().size(), 4u);
  EXPECT_EQ(reply.AsArray()[0].AsString(), binary);
  EXPECT_TRUE(reply.AsArray()[1].IsNull());
  EXPECT_TRUE(reply.AsArray()[2].AsString().empty());
  EXPECT_EQ(reply.AsArray()[3].AsString(), binary);
}

TEST_F(EmbeddedDBTest, PerCallDatabase) {
  auto db = DB::Open(options_);
  ASSERT_TRUE(db.ok()) << db.status();
  auto exec = [&](std::vector<std::string> args, int db_id) {
    return (*db)->Execute(std::move(args), db_id).value().value;
  };
  ASSERT_TRUE((*db)->Execute({"SET", "same", "default"}).ok());
  ASSERT_TRUE((*db)->Execute({"SET", "same", "other"}, 15).ok());
  for (int invalid : {-1, 16, 256}) {
    EXPECT_TRUE(absl::IsInvalidArgument(
        (*db)->Execute({"SET", "same", "invalid"}, invalid).status()));
  }
  EXPECT_TRUE(
      absl::IsUnimplemented((*db)->Execute({"SELECT", "0"}, 15).status()));
  EXPECT_EQ(
      std::get<std::int64_t>(exec({"COPY", "same", "copied", "DB", "3"}, 15)),
      1);
  EXPECT_EQ(std::get<std::string>(exec({"GET", "copied"}, 3)), "other");
  EXPECT_TRUE(
      std::holds_alternative<std::monostate>(exec({"GET", "copied"}, 15)));
  ASSERT_TRUE(
      std::holds_alternative<DBReply::SimpleString>(exec({"FLUSHDB"}, 3)));
  EXPECT_EQ(std::get<std::string>(exec({"GET", "same"}, 15)), "other");
  EXPECT_EQ(std::get<std::string>((*db)->Execute({"GET", "same"})->value),
            "default");
  EXPECT_TRUE(
      std::holds_alternative<std::monostate>(exec({"GET", "copied"}, 3)));
}

TEST_F(EmbeddedDBTest, AsyncReusesArgumentsAfterEarlyReturnAndLargeValues) {
  auto db = DB::Open(options_);
  ASSERT_TRUE(db.ok());
  auto ctx = (*db)->CreateAsyncContext({.queue_depth = 1});
  ASSERT_TRUE(ctx.ok());
  std::array<Completion, 1> out;
  // Force every command through the same slot, including requests that
  // fail to build and those requiring a larger argument allocation.
  for (std::size_t i = 0; i < 128; ++i) {
    ASSERT_TRUE((*ctx)->Submit({}, 1).ok());
    ASSERT_EQ((*ctx)->Wait(out), 1u);
    EXPECT_TRUE(absl::IsInvalidArgument(out[0].status));
    const std::string key = std::to_string(i);
    const std::string value(i % 2 ? 4096 : 7, static_cast<char>(i));
    ASSERT_TRUE((*ctx)->Submit({"SET", key, std::string(value)}, 2).ok());
    ASSERT_EQ((*ctx)->Wait(out), 1u);
    ASSERT_TRUE(out[0].status.ok());
    ASSERT_TRUE((*ctx)->Submit({"GET", key}, 3).ok());
    ASSERT_EQ((*ctx)->Wait(out), 1u);
    ASSERT_TRUE(out[0].status.ok());
    EXPECT_EQ(out[0].reply.AsString(), value);
  }
}

TEST_F(EmbeddedDBTest, AsyncBoundedOwnedResults) {
  auto db = DB::Open(options_);
  ASSERT_TRUE(db.ok()) << db.status();
  EXPECT_TRUE(absl::IsInvalidArgument(
      (*db)->CreateAsyncContext({.queue_depth = 0}).status()));
  auto ctx = (*db)->CreateAsyncContext({.queue_depth = 1});
  ASSERT_TRUE(ctx.ok());
  std::array<Completion, 2> out;
  EXPECT_EQ((*ctx)->Wait(out), 0u);
  EXPECT_TRUE(absl::IsInvalidArgument((*ctx)->Submit({"GET", "x"}, 1, 16)));
  std::string key("a\0b", 3);
  std::string value("xyz\0", 4);
  ASSERT_TRUE((*ctx)->Submit({"SET", key, value}, 17, 3).ok());
  value.clear();
  EXPECT_EQ((*ctx)->Wait({}), 0u);
  EXPECT_TRUE(absl::IsResourceExhausted((*ctx)->Submit({"GET", key}, 18)));
  ASSERT_EQ((*ctx)->Wait(out), 1u);
  EXPECT_EQ(out[0].user_data, 17u);
  ASSERT_TRUE(out[0].status.ok());
  EXPECT_EQ(out[0].reply.AsSimpleString(), "OK");
  ASSERT_TRUE((*ctx)->Submit({"GET", key}, 19, 3).ok());
  ASSERT_EQ((*ctx)->Wait(out), 1u);
  EXPECT_EQ(out[0].user_data, 19u);
  EXPECT_EQ(out[0].reply.AsString(), std::string("xyz\0", 4));
  ASSERT_TRUE((*ctx)->Submit({"GET", key}, 20).ok());
  ASSERT_EQ((*ctx)->Wait(out), 1u);
  EXPECT_TRUE(out[0].reply.IsNull());
  ASSERT_TRUE((*ctx)->Submit({"SELECT", "0"}, 21).ok());
  ASSERT_EQ((*ctx)->Wait(out), 1u);
  EXPECT_TRUE(absl::IsUnimplemented(out[0].status));
  ASSERT_TRUE((*ctx)->Submit({"GET"}, 22).ok());
  ASSERT_EQ((*ctx)->Wait(out), 1u);
  ASSERT_TRUE(out[0].status.ok());
  EXPECT_TRUE(out[0].reply.IsError());
  EXPECT_EQ((*ctx)->Poll(out), 0u);
}

TEST_F(EmbeddedDBTest, AsyncClosePreservesUnreadCompletions) {
  auto db = DB::Open(options_);
  ASSERT_TRUE(db.ok());
  auto ctx = (*db)->CreateAsyncContext({.queue_depth = 64});
  ASSERT_TRUE(ctx.ok());
  for (unsigned i = 0; i < 64; ++i)
    ASSERT_TRUE((*ctx)->Submit({"SET", std::to_string(i), "v"}, i).ok());
  std::array<Completion, 3> batch;
  std::array<bool, 64> seen{};
  auto consume = [&](std::size_t count) {
    for (std::size_t i = 0; i < count; ++i) {
      const auto& c = batch[i];
      ASSERT_TRUE(c.status.ok());
      ASSERT_LT(c.user_data, seen.size());
      EXPECT_FALSE(seen[c.user_data]);
      seen[c.user_data] = true;
    }
  };
  consume((*ctx)->Wait(batch));
  ASSERT_TRUE((*db)->Close().ok());
  EXPECT_TRUE(absl::IsFailedPrecondition((*db)->CreateAsyncContext().status()));
  db->reset();
  EXPECT_TRUE(absl::IsFailedPrecondition((*ctx)->Submit({"GET", "k"}, 65)));
  while (auto count = (*ctx)->Poll(batch)) consume(count);
  for (bool found : seen) EXPECT_TRUE(found);
  EXPECT_EQ((*ctx)->Wait(batch), 0u);
}

TEST_F(EmbeddedDBTest, AsyncDestructionDrainsAcceptedWrites) {
  auto db = DB::Open(options_);
  ASSERT_TRUE(db.ok());
  {
    auto ctx = (*db)->CreateAsyncContext();
    ASSERT_TRUE(ctx.ok());
    for (unsigned i = 0; i < 64; ++i)
      ASSERT_TRUE((*ctx)->Submit({"INCR", "count"}, i).ok());
  }
  auto result = (*db)->Execute({"GET", "count"});
  ASSERT_TRUE(result.ok());
  EXPECT_EQ(result->AsString(), "64");
}

TEST_F(EmbeddedDBTest, AsyncSubmitAndWaitRaceClose) {
  auto db = DB::Open(options_);
  ASSERT_TRUE(db.ok());
  std::array<std::thread, 4> callers;
  std::latch started(callers.size());
  for (auto& thread : callers) {
    thread = std::thread([&] {
      auto ctx = (*db)->CreateAsyncContext({.queue_depth = 16});
      if (!ctx.ok()) {
        started.count_down();
        FAIL() << ctx.status();
      }
      unsigned accepted = 0;
      unsigned consumed = 0;
      std::array<Completion, 7> batch;
      for (;;) {
        auto status =
            (*ctx)->Submit({"GET", std::to_string(accepted)}, accepted);
        if (status.ok()) {
          if (++accepted == 16) started.count_down();
        } else if (absl::IsResourceExhausted(status)) {
          consumed += (*ctx)->Wait(batch);
        } else {
          if (accepted < 16) started.count_down();
          EXPECT_TRUE(absl::IsFailedPrecondition(status));
          break;
        }
      }
      while (auto count = (*ctx)->Wait(batch)) consumed += count;
      EXPECT_EQ(accepted, consumed);
    });
  }
  started.wait();
  EXPECT_TRUE((*db)->Close().ok());
  for (auto& thread : callers) thread.join();
}

#if LAVIK_FAULTS_ENABLED
TEST_F(EmbeddedDBTest, AsyncWaitReadsReadyResultWhileCloseDrains) {
  using namespace std::chrono_literals;
  embedded::DrainTest hooks;
  struct Reset {
    ~Reset() { embedded::drain_test = nullptr; }
  } reset;
  embedded::drain_test = &hooks;
  options_.workers = 1;
  auto db = DB::Open(options_);
  ASSERT_TRUE(db.ok());
  auto ctx = (*db)->CreateAsyncContext({.queue_depth = 2});
  ASSERT_TRUE(ctx.ok());
  ASSERT_TRUE((*ctx)->Submit({"PING"}, 1).ok());
  ASSERT_TRUE((*ctx)->Submit({"GET", "later"}, 2).ok());
  auto close = std::async(std::launch::async, [&] { return (*db)->Close(); });
  if (!hooks.parked.try_acquire_for(5s)) {
    hooks.resume.release();
    FAIL() << "Close never parked with the first result ready";
  }
  std::array<Completion, 1> batch;
  auto first =
      std::async(std::launch::async, [&] { return (*ctx)->Wait(batch); });
  const auto available = first.wait_for(5s);
  EXPECT_EQ(close.wait_for(0s), std::future_status::timeout);
  hooks.resume.release();
  EXPECT_EQ(available, std::future_status::ready);
  ASSERT_EQ(first.get(), 1u);
  EXPECT_EQ(batch[0].user_data, 1u);
  EXPECT_TRUE(batch[0].status.ok());
  ASSERT_EQ((*ctx)->Wait(batch), 1u);
  EXPECT_EQ(batch[0].user_data, 2u);
  EXPECT_TRUE(batch[0].status.ok());
  EXPECT_TRUE(close.get().ok());
  EXPECT_EQ((*ctx)->Wait(batch), 0u);
}

TEST_F(EmbeddedDBTest, AsyncReplyFailureDoesNotRetainArguments) {
  struct ResetFault {
    ~ResetFault() { unsetenv("LAVIK_EMBEDDED_REPLY_OOM"); }
  } reset;
  ASSERT_EQ(setenv("LAVIK_EMBEDDED_REPLY_OOM", "SET", 1), 0);
  auto db = DB::Open(options_);
  ASSERT_TRUE(db.ok());
  auto ctx = (*db)->CreateAsyncContext({.queue_depth = 1});
  ASSERT_TRUE(ctx.ok());
  std::array<Completion, 1> out;
  const std::string value(4096, 'x');
  ASSERT_TRUE((*ctx)->Submit({"SET", "k", value}, 11).ok());
  ASSERT_EQ((*ctx)->Wait(out), 1u);
  EXPECT_TRUE(absl::IsResourceExhausted(out[0].status));
  ASSERT_TRUE((*ctx)->Submit({"GET", "k"}, 12).ok());
  ASSERT_EQ((*ctx)->Wait(out), 1u);
  EXPECT_EQ(out[0].user_data, 12u);
  ASSERT_TRUE(out[0].status.ok());
  EXPECT_EQ(out[0].reply.AsString(), value);
}

TEST_F(EmbeddedDBTest, AsyncWorkerExitCompletesQueuedRequest) {
  struct ResetFault {
    ~ResetFault() { unsetenv("LAVIK_EMBEDDED_EXIT_WITH_PENDING"); }
  } reset;
  options_.workers = 1;
  ASSERT_EQ(setenv("LAVIK_EMBEDDED_EXIT_WITH_PENDING", "1", 1), 0);
  auto db = DB::Open(options_);
  ASSERT_TRUE(db.ok());
  auto ctx = (*db)->CreateAsyncContext();
  ASSERT_TRUE(ctx.ok());
  ASSERT_TRUE((*ctx)->Submit({"INCR", "counter"}, 77).ok());
  std::array<Completion, 1> out;
  ASSERT_EQ((*ctx)->Wait(out), 1u);
  EXPECT_TRUE(absl::IsUnavailable(out[0].status));
  EXPECT_EQ(out[0].user_data, 77u);
  EXPECT_EQ((*ctx)->Poll(out), 0u);
  EXPECT_FALSE((*db)->Close().ok());
}

TEST_F(EmbeddedDBTest, AsyncCancellationReturnsCredit) {
  struct ResetFault {
    ~ResetFault() { unsetenv("LAVIK_EMBEDDED_DROP_REPLY"); }
  } reset;
  ASSERT_EQ(setenv("LAVIK_EMBEDDED_DROP_REPLY", "INCR", 1), 0);
  auto db = DB::Open(options_);
  ASSERT_TRUE(db.ok());
  auto ctx = (*db)->CreateAsyncContext({.queue_depth = 1});
  ASSERT_TRUE(ctx.ok());
  ASSERT_TRUE((*ctx)->Submit({"INCR", "counter"}, 1).ok());
  std::array<Completion, 1> out;
  ASSERT_EQ((*ctx)->Wait(out), 1u);
  EXPECT_TRUE(absl::IsUnavailable(out[0].status));
  ASSERT_TRUE((*ctx)->Submit({"INCRBY", "counter", "7"}, 2).ok());
  ASSERT_EQ((*ctx)->Wait(out), 1u);
  EXPECT_TRUE(out[0].status.ok());
  EXPECT_EQ(out[0].reply.AsInteger(), 7);
  EXPECT_EQ(out[0].user_data, 2u);
}

TEST_F(EmbeddedDBTest, WorkerExitCancelsQueuedCommandAndUnblocksClose) {
  struct ResetFault {
    ~ResetFault() { unsetenv("LAVIK_EMBEDDED_EXIT_WITH_PENDING"); }
  } reset;
  options_.workers = 1;
  ASSERT_EQ(setenv("LAVIK_EMBEDDED_EXIT_WITH_PENDING", "1", 1), 0);
  auto db = DB::Open(options_);
  ASSERT_TRUE(db.ok()) << db.status();
  auto result = (*db)->Execute({"INCR", "counter"});
  EXPECT_TRUE(absl::IsUnavailable(result.status())) << result.status();
  EXPECT_EQ(result.status().message(), "data worker cancelled the request");
  // No worker remains to perform a clean shutdown flush.
  EXPECT_FALSE((*db)->Close().ok());
}

TEST_F(EmbeddedDBTest, CancelledDeliveryDoesNotPoisonNextCommand) {
  struct ResetFault {
    ~ResetFault() { unsetenv("LAVIK_EMBEDDED_DROP_REPLY"); }
  } reset;
  ASSERT_EQ(setenv("LAVIK_EMBEDDED_DROP_REPLY", "INCR", 1), 0);
  auto db = DB::Open(options_);
  ASSERT_TRUE(db.ok()) << db.status();
  EXPECT_TRUE(
      absl::IsUnavailable((*db)->Execute({"INCR", "counter"}).status()));
  auto next = (*db)->Execute({"INCRBY", "counter", "7"});
  ASSERT_TRUE(next.ok()) << next.status();
  ASSERT_TRUE(next->IsInteger());
  EXPECT_EQ(next->AsInteger(), 7);
}

TEST_F(EmbeddedDBTest, ReplyAllocationFailureAfterWrite) {
  struct ResetFault {
    ~ResetFault() { unsetenv("LAVIK_EMBEDDED_REPLY_OOM"); }
  } reset;
  ASSERT_EQ(setenv("LAVIK_EMBEDDED_REPLY_OOM", "INCR", 1), 0);
  auto db = DB::Open(options_);
  ASSERT_TRUE(db.ok()) << db.status();
  auto increment = (*db)->Execute({"INCR", "count"});
  EXPECT_TRUE(absl::IsResourceExhausted(increment.status()));
  auto value = (*db)->Execute({"GET", "count"});
  ASSERT_TRUE(value.ok()) << value.status();
  EXPECT_EQ(std::get<std::string>(value->value), "1");
}
#endif

TEST_F(EmbeddedDBTest, ConcurrentCallersReuseReplySlots) {
  auto db = DB::Open(options_);
  ASSERT_TRUE(db.ok()) << db.status();
  std::array<std::thread, 8> callers;
  std::latch start(callers.size());
  for (unsigned i = 0; i < callers.size(); ++i) {
    callers[i] = std::thread([&, i] {
      start.arrive_and_wait();
      const auto key = std::to_string(i);
      for (int n = 1; n <= 256; ++n) {
        auto result = (*db)->Execute({"INCR", key});
        ASSERT_TRUE(result.ok()) << result.status();
        ASSERT_TRUE(result->IsInteger());
        EXPECT_EQ(result->AsInteger(), n);
      }
    });
  }
  for (auto& caller : callers) caller.join();
  EXPECT_TRUE((*db)->Close().ok());
}

TEST_F(EmbeddedDBTest, CloseRacesFirstUseOnNewThreads) {
  auto db = DB::Open(options_);
  ASSERT_TRUE(db.ok()) << db.status();
  std::array<std::thread, 12> callers;
  std::array<bool, 12> accepted{};
  std::latch ready(callers.size() + 1);
  for (unsigned i = 0; i < callers.size(); ++i) {
    callers[i] = std::thread([&, i] {
      ready.arrive_and_wait();
      auto result = (*db)->Execute({"SET", std::to_string(i), "value"});
      accepted[i] = result.ok();
      if (!result.ok())
        EXPECT_TRUE(absl::IsFailedPrecondition(result.status()));
    });
  }
  ready.arrive_and_wait();
  EXPECT_TRUE((*db)->Close().ok());
  for (auto& caller : callers) caller.join();

  auto reopened = DB::Open(options_);
  ASSERT_TRUE(reopened.ok()) << reopened.status();
  for (unsigned i = 0; i < callers.size(); ++i) {
    auto value = (*reopened)->Execute({"GET", std::to_string(i)});
    ASSERT_TRUE(value.ok()) << value.status();
    EXPECT_EQ(std::holds_alternative<std::string>(value->value), accepted[i]);
  }
}

TEST_F(EmbeddedDBTest, CloseDrainsConcurrentCallers) {
  auto db = DB::Open(options_);
  ASSERT_TRUE(db.ok()) << db.status();
  std::array<std::thread, 4> writers;
  std::array<unsigned, 4> accepted{};
  std::latch started(writers.size());
  for (unsigned i = 0; i < writers.size(); ++i) {
    writers[i] = std::thread([&, i] {
      for (unsigned n = 1;; ++n) {
        auto result =
            (*db)->Execute({"SET", std::to_string(i), std::to_string(n)});
        if (n == 1) started.count_down();
        if (!result.ok()) {
          EXPECT_TRUE(absl::IsFailedPrecondition(result.status()))
              << result.status();
          break;
        }
        ASSERT_TRUE(
            std::holds_alternative<DBReply::SimpleString>(result->value));
        accepted[i] = n;
      }
    });
  }
  started.wait();
  auto closer = std::async(std::launch::async, [&] { return (*db)->Close(); });
  EXPECT_TRUE((*db)->Close().ok());
  EXPECT_TRUE(closer.get().ok());
  for (auto& writer : writers) writer.join();
  auto reopened = DB::Open(options_);
  ASSERT_TRUE(reopened.ok()) << reopened.status();
  for (unsigned i = 0; i < writers.size(); ++i) {
    auto val = (*reopened)->Execute({"GET", std::to_string(i)});
    ASSERT_TRUE(val.ok()) << val.status();
    EXPECT_EQ(std::get<std::string>(val->value), std::to_string(accepted[i]));
  }
}
}  // namespace
}  // namespace lavik
