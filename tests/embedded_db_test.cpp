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
#include <future>
#include <latch>
#include <thread>

#include "gtest/gtest.h"
#include "lavik/db.h"
#include "lavik/fault_injection.h"

namespace lavik {
namespace {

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

#if LAVIK_FAULTS_ENABLED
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

TEST_F(EmbeddedDBTest, MultiKeyPreparationFailureLeavesKeysIntact) {
  struct ResetFault {
    ~ResetFault() { unsetenv("LAVIK_MULTIKEY_PREPARE_OOM"); }
  } reset;
  ASSERT_EQ(setenv("LAVIK_MULTIKEY_PREPARE_OOM", "first", 1), 0);
  auto db = DB::Open(options_);
  ASSERT_TRUE(db.ok()) << db.status();
  ASSERT_TRUE((*db)->Execute({"SET", "first", "one"}).ok());
  ASSERT_TRUE((*db)->Execute({"SET", "second", "two"}).ok());
  auto del = (*db)->Execute({"DEL", "first", "second"});
  ASSERT_TRUE(del.ok()) << del.status();
  ASSERT_EQ(std::get<DBReply::Error>(del->value).text,
            "OOM preparing multi-key command");
  auto keys = (*db)->Execute({"EXISTS", "second", "first"});
  ASSERT_TRUE(keys.ok()) << keys.status();
  EXPECT_EQ(std::get<std::int64_t>(keys->value), 2);
}
#endif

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
