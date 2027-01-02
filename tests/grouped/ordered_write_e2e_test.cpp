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

#include <algorithm>
#include <cmath>
#include <cstdint>
#include <future>
#include <tuple>

#include "lavik/rdb.h"
#include "lavik/storage/detail/collection_limits.h"
#include "lavik/storage/detail/hash_codec.h"
#include "lavik/storage/detail/ordered_compact_codec.h"
#include "write_e2e_support.h"

namespace {
using namespace grouped_e2e;

// A one-shot child-process gate makes lock ownership observable independently
// of disk latency and scheduling. Environment and signal files are scoped to
// this fixture, including early assertion failures.
class ListReadGate {
 public:
  explicit ListReadGate(const PrivateDisk& disk)
      : base_(disk.path() + ".read"), fault_(kVariable, base_.c_str()) {}
  ~ListReadGate() {
    for (const auto* suffix : {"arm", "release"})
      ::unlink((base_ + "." + suffix).c_str());
  }
  void Signal(std::string_view suffix) const {
    std::ofstream file(base_ + "." + std::string(suffix));
    Check(file.good(), "create List read gate signal");
  }
  bool WaitForReader(const Server& server) const {
    const auto until = std::chrono::steady_clock::now() + 5s;
    while (std::chrono::steady_clock::now() < until) {
      if (server.Log().find("grouped List read gate armed") !=
          std::string::npos)
        return true;
      if (!server.Running()) return false;
      std::this_thread::sleep_for(1ms);
    }
    return false;
  }

 private:
  static constexpr const char* kVariable = "LAVIK_GROUPED_LIST_READ_GATE";
  std::string base_;
  ScopedEnvironment fault_;
};

TEST(GroupedListWriteE2e, RangeReadsFitReplyBudgetAndKeepRankOrder) {
  PrivateDisk disk;
  const std::string key = "range-budget";
  constexpr unsigned count = 65536;
  auto value = [](unsigned i) {
    auto bytes = std::to_string(i);
    bytes.resize(128, static_cast<char>(i % 251));
    bytes[16] = '\0';
    return bytes;
  };
  {
    Server server(disk, 1);
    Client client(server.port());
    for (unsigned first = 0; first < count; first += 256) {
      std::vector<std::string> command{"RPUSH", key};
      for (unsigned i = first; i < first + 256; ++i)
        command.push_back(value(i));
      ASSERT_EQ(client.Command(command).text_, std::to_string(first + 256));
    }
    client.Durable();
    ASSERT_EQ(server.Wait(true), 0) << server.Log();
  }
  // The 8 MiB payload and its reply fit this limit. Reserving four complete
  // mutation/encoding copies exceeds it before the first range page is read.
  // Disable the separate client-buffer quota to isolate storage admission.
  Server server(disk, 1, {}, {}, false, 2, WithStorageBaseline(96 * kMiB, 1),
                {}, "0");
  Client client(server.port());
  const auto all = client.Command({"LRANGE", key, "0", "-1"});
  ASSERT_EQ(all.kind_, '*') << all.text_;
  ASSERT_EQ(all.items_.size(), count);
  for (unsigned i = 0; i < count; ++i)
    ASSERT_EQ(all.items_[i].text_, value(i)) << i;
  // Nonzero first offsets, partial final pages and several read windows must
  // retain logical rank order regardless of physical completion order.
  const auto middle = client.Command({"LRANGE", key, "17", "4137"});
  ASSERT_EQ(middle.items_.size(), 4121);
  for (unsigned i = 0; i < middle.items_.size(); ++i)
    ASSERT_EQ(middle.items_[i].text_, value(i + 17)) << i;
  const auto tail = client.Command({"LRANGE", key, "-83", "-1"});
  ASSERT_EQ(tail.items_.size(), 83);
  for (unsigned i = 0; i < tail.items_.size(); ++i)
    ASSERT_EQ(tail.items_[i].text_, value(count - 83 + i)) << i;
  EXPECT_EQ(client.Command({"LINDEX", key, "-1"}).text_, value(count - 1));
  EXPECT_EQ(client.Command({"SET", "unrelated", "after-range"}).text_, "OK");
  client.Durable();
  ASSERT_EQ(server.Wait(true), 0) << server.Log();
}

TEST(GroupedListWriteE2e, RangeReadFailureJoinsStartedPages) {
#if !LAVIK_TEST_FAULTS_AVAILABLE
  GTEST_SKIP() << "requires read and partial batch start failure injection";
#endif
  PrivateDisk disk;
  const std::string key = "range-failure";
  const std::string value(128, 'v');
  {
    Server server(disk, 1);
    Client client(server.port());
    std::vector<std::string> seed{"RPUSH", key};
    seed.insert(seed.end(), 1024, value);
    ASSERT_EQ(client.Command(seed).text_, "1024");
    client.Durable();
    ASSERT_EQ(server.Wait(true), 0) << server.Log();
  }
  for (const char* variable :
       {"LAVIK_FAIL_LIST_READ_BATCH_START_KEY", "LAVIK_FAIL_VALUE_READ_KEY"}) {
    SCOPED_TRACE(variable);
    ScopedEnvironment fault(variable, key.c_str());
    Server server(disk, 3);
    Client client(server.port());
    const auto failed = client.Command({"LRANGE", key, "0", "-1"});
    ASSERT_EQ(failed.kind_, '-');
    EXPECT_NE(failed.text_.find(
                  variable == std::string_view("LAVIK_FAIL_VALUE_READ_KEY")
                      ? "injected value payload read failure"
                      : "OOM grouped List read batch admission"),
              std::string::npos)
        << failed.text_;
    EXPECT_EQ(client.Command({"LLEN", key}).text_, "1024");
    EXPECT_EQ(client.Command({"SET", "unrelated", "after-failure"}).text_,
              "OK");
    client.Durable();
    ASSERT_EQ(server.Wait(true), 0) << server.Log();
  }
  Server recovered(disk, 2);
  Client client(recovered.port());
  const auto all = client.Command({"LRANGE", key, "0", "-1"});
  ASSERT_EQ(all.items_.size(), 1024);
  for (const auto& item : all.items_) EXPECT_EQ(item.text_, value);
}

TEST(GroupedListWriteE2e, SuspendedReadersReleaseWorkerState) {
#if !LAVIK_TEST_FAULTS_AVAILABLE
  GTEST_SKIP() << "requires grouped List read gate";
#endif
  const std::string value(17000, 'v');
  for (const auto& command :
       std::vector<std::vector<std::string>>{{"LINDEX", "list", "0"},
                                             {"LRANGE", "list", "0", "0"},
                                             {"LPOS", "list", value}}) {
    SCOPED_TRACE(command.front());
    PrivateDisk disk;
    ListReadGate gate(disk);
    // Destroy the server before async futures even on assertion failure, so
    // a held socket cannot hang std::async's joining destructor.
    std::future<Reply> held, concurrent;
    Server server(disk, 1);
    Client client(server.port());
    ASSERT_EQ(client.Command({"RPUSH", "list", value}).text_, "1");
    client.Durable();
    gate.Signal("arm");
    held = std::async(std::launch::async, [port = server.port(), command] {
      Client reader(port);
      return reader.Command(command);
    });
    ASSERT_TRUE(gate.WaitForReader(server)) << server.Log();
    concurrent = std::async(std::launch::async, [port = server.port(), value] {
      Client other(port);
      Check(other.Command({"LINDEX", "list", "0"}).text_ == value,
            "concurrent read changed value");
      return other.Command({"SET", "unrelated", "written"});
    });
    ASSERT_EQ(concurrent.wait_for(5s), std::future_status::ready)
        << server.Log();
    EXPECT_EQ(concurrent.get().text_, "OK");
    EXPECT_EQ(held.wait_for(0s), std::future_status::timeout);
    gate.Signal("release");
    ASSERT_EQ(held.wait_for(5s), std::future_status::ready) << server.Log();
    const auto reply = held.get();
    if (command.front() == "LRANGE") {
      ASSERT_EQ(reply.items_.size(), 1);
      EXPECT_EQ(reply.items_[0].text_, value);
    } else {
      EXPECT_EQ(reply.text_, command.front() == "LPOS" ? "0" : value);
    }
    EXPECT_EQ(client.Command({"GET", "unrelated"}).text_, "written");
  }
}

TEST(GroupedPromotionE2e, AllTypesPromoteAtEightKiBAndRecover) {
  PrivateDisk disk;
  // Fresh Hash and Set values have no routing seed. Both encode the field
  // and value lengths, even though a Set member has an empty value.
  constexpr std::size_t kHashEntryFraming =
      kHashValueHeaderBytes + 2 * sizeof(std::uint32_t);
  // One-entry compact framing: raw String, Hash with field "f", Set,
  // indexed List/Sorted Set, and Stream with one message and logical node.
  const std::vector<std::pair<std::vector<std::string>, std::size_t>> cases{
      {{"SET"}, 0},
      {{"HSET", "f"}, kHashEntryFraming + 1},
      {{"SADD"}, kHashEntryFraming},
      {{"RPUSH"}, 16},
      {{"ZADD", "1"}, 24},
      {{"XADD", "1-0", "f"}, 89}};
  std::map<std::string, std::string> dumps;
  std::map<std::string, bool> layouts;
  {
    Server server(disk);
    Client client(server.port());
    for (const auto& [prefix, framing] : cases) {
      for (int delta : {-1, 0, 1}) {
        const auto key = prefix.front() + "-" + std::to_string(delta);
        SCOPED_TRACE(key);
        const auto size = 8 * 1024 + delta - framing;
        auto command = prefix;
        command.insert(command.begin() + 1, key);
        command.emplace_back(size, 'v');
        const auto created = client.Command(command);
        ASSERT_NE(created.kind_, '-') << created.text_;
        ASSERT_EQ(client.Command({"PEXPIRE", key, "600000"}).text_, "1");
        const auto dump = client.Command({"DUMP", key});
        ASSERT_EQ(dump.kind_, '$');
        dumps.emplace(key, dump.text_);
        layouts.emplace(key, delta >= 0);
      }
    }
    client.Durable();
    ASSERT_EQ(server.Wait(true), 0) << server.Log();
  }
  for (const auto& [key, grouped] : layouts)
    EXPECT_EQ(disk.LatestRootGrouped(key), grouped) << key;
  Server recovered(disk, 3);
  Client client(recovered.port());
  for (const auto& [key, dump] : dumps) {
    EXPECT_EQ(client.Command({"DUMP", key}).text_, dump) << key;
    EXPECT_GT(std::stoll(client.Command({"PTTL", key}).text_), 0) << key;
  }
}

TEST(GroupedDemotionE2e, RetainsGroupedLayoutBetweenFourAndEightKiB) {
  PrivateDisk disk;
  const std::string keep(3000, 'a'), middle(3000, 'b'), last(4000, 'c');
  const std::array<std::string, 5> keys{"hash", "set", "list", "zset",
                                        "stream"};
  {
    Server server(disk);
    Client client(server.port());
    ASSERT_EQ(
        client.Command({"HSET", "hash", "a", keep, "b", middle, "c", last})
            .text_,
        "3");
    ASSERT_EQ(client.Command({"SADD", "set", keep, middle, last}).text_, "3");
    ASSERT_EQ(client.Command({"RPUSH", "list", keep, middle, last}).text_, "3");
    ASSERT_EQ(
        client.Command({"ZADD", "zset", "1", keep, "2", middle, "3", last})
            .text_,
        "3");
    for (const auto& [id, value] :
         {std::pair{"1-0", keep}, {"2-0", middle}, {"3-0", last}})
      ASSERT_EQ(client.Command({"XADD", "stream", id, "f", value}).text_, id);
    client.Durable();
    ASSERT_EQ(server.Wait(true), 0) << server.Log();
  }
  for (const auto& key : keys) ASSERT_EQ(disk.LatestRootGrouped(key), true);
  for (const bool demote : {false, true}) {
    SCOPED_TRACE(demote);
    {
      Server server(disk);
      Client client(server.port());
      ASSERT_EQ(client.Command({"HDEL", "hash", demote ? "b" : "c"}).text_,
                "1");
      ASSERT_EQ(client.Command({"SREM", "set", demote ? middle : last}).text_,
                "1");
      ASSERT_EQ(client.Command({"RPOP", "list"}).text_, demote ? middle : last);
      ASSERT_EQ(client.Command({"ZREM", "zset", demote ? middle : last}).text_,
                "1");
      ASSERT_EQ(
          client.Command({"XDEL", "stream", demote ? "2-0" : "3-0"}).text_,
          "1");
      client.Durable();
      ASSERT_EQ(server.Wait(true), 0) << server.Log();
    }
    for (const auto& key : keys)
      EXPECT_EQ(disk.LatestRootGrouped(key), !demote) << key;
  }
  Server recovered(disk, 3);
  Client client(recovered.port());
  EXPECT_EQ(client.Command({"HGET", "hash", "a"}).text_, keep);
  EXPECT_EQ(client.Command({"SISMEMBER", "set", keep}).text_, "1");
  EXPECT_EQ(client.Command({"LINDEX", "list", "0"}).text_, keep);
  EXPECT_EQ(client.Command({"ZSCORE", "zset", keep}).text_, "1");
  const auto range = client.Command({"XRANGE", "stream", "-", "+"});
  ASSERT_EQ(range.items_.size(), 1);
  ASSERT_EQ(range.items_[0].items_.size(), 2);
  ASSERT_EQ(range.items_[0].items_[1].items_.size(), 2);
  EXPECT_EQ(range.items_[0].items_[1].items_[1].text_, keep);
}

TEST(GroupedDemotionE2e, StringListSetSortedSetGeoAndStreamRecoverCompact) {
  PrivateDisk disk;
  std::string stream_id;
  {
    Server server(disk);
    Client client(server.port());
    ASSERT_EQ(
        client.Command({"SET", "demote-string", std::string(17000, 's')}).text_,
        "OK");
    ASSERT_EQ(client
                  .Command({"SET", "demote-string",
                            std::string(kCollectionDemotionBytes - 1, 't')})
                  .text_,
              "OK");

    ASSERT_EQ(
        client.Command({"RPUSH", "demote-list", std::string(17000, 'l')}).text_,
        "1");
    ASSERT_EQ(client.Command({"LSET", "demote-list", "0", "short"}).text_,
              "OK");

    const std::string large_member(17000, 'm');
    ASSERT_EQ(
        client.Command({"SADD", "demote-set", large_member, "small"}).text_,
        "2");
    ASSERT_EQ(client.Command({"SREM", "demote-set", large_member}).text_, "1");
    const auto dump = client.Command({"DUMP", "demote-set"});
    ASSERT_EQ(dump.kind_, '$');
    ASSERT_EQ(
        client.Command({"RESTORE", "demote-import", "0", dump.text_}).text_,
        "OK");

    ASSERT_EQ(
        client.Command({"ZADD", "demote-zset", "1", large_member, "2", "small"})
            .text_,
        "2");
    ASSERT_EQ(client.Command({"ZREM", "demote-zset", large_member}).text_, "1");

    ASSERT_EQ(client
                  .Command({"GEOADD", "demote-geo", "0", "0", large_member, "1",
                            "1", "near"})
                  .text_,
              "2");
    ASSERT_EQ(client.Command({"ZREM", "demote-geo", large_member}).text_, "1");

    const auto added = client.Command(
        {"XADD", "demote-stream", "*", "field", std::string(17000, 'v')});
    ASSERT_EQ(added.kind_, '$');
    stream_id = added.text_;
    ASSERT_EQ(client.Command({"XDEL", "demote-stream", stream_id}).text_, "1");
    ASSERT_EQ(client.Command({"XLEN", "demote-stream"}).text_, "0");
    client.Durable();
    ASSERT_EQ(server.Wait(true), 0) << server.Log();
  }
  for (const auto key :
       {"demote-string", "demote-list", "demote-set", "demote-import",
        "demote-zset", "demote-geo", "demote-stream"})
    EXPECT_EQ(disk.LatestRootGrouped(key), false) << key;
  Server recovered(disk);
  Client client(recovered.port());
  EXPECT_EQ(client.Command({"GET", "demote-string"}).text_,
            std::string(kCollectionDemotionBytes - 1, 't'));
  EXPECT_EQ(client.Command({"LINDEX", "demote-list", "0"}).text_, "short");
  const auto members = client.Command({"SMEMBERS", "demote-set"});
  ASSERT_EQ(members.items_.size(), 1);
  EXPECT_EQ(members.items_[0].text_, "small");
  EXPECT_EQ(client.Command({"SCARD", "demote-import"}).text_, "1");
  EXPECT_EQ(client.Command({"ZSCORE", "demote-zset", "small"}).text_, "2");
  EXPECT_EQ(client.Command({"ZCARD", "demote-geo"}).text_, "1");
  EXPECT_EQ(client.Command({"XLEN", "demote-stream"}).text_, "0");
}

TEST(GroupedStringWriteE2e, FixedSegmentsPointWritesTtlAndRecovery) {
  PrivateDisk disk;
  disk.PreserveOnFailure();
  std::string value(8192 * 70 + 17, 'x');
  {
    Server server(disk);
    server.PreserveOnFailure();
    Client client(server.port());
    ASSERT_EQ(client.Command({"SETRANGE", "missing", "9223372036854775807", ""})
                  .text_,
              "0");
    ASSERT_EQ(client.Command({"EXISTS", "missing"}).text_, "0");
    ASSERT_EQ(client.Command({"SET", "string", value}).text_, "OK");
    ASSERT_EQ(client.Command({"GET", "string"}).text_, value);
    ASSERT_EQ(client.Command({"STRLEN", "string"}).text_,
              std::to_string(value.size()));
    client.Durable();
    ASSERT_EQ(server.Wait(true), 0) << server.Log();
  }
  const auto initial = disk.Auxiliaries("string");
  ASSERT_EQ(initial.size(), 1);
  ASSERT_EQ(initial.begin()->second.size(), 71);
  {
    Server server(disk, 3);
    server.PreserveOnFailure();
    Client client(server.port());
    ASSERT_EQ(
        client.Command({"SETRANGE", "string", "9223372036854775807", ""}).text_,
        std::to_string(value.size()));
    ASSERT_EQ(client.Command({"SETRANGE", "string", "524287", "AB"}).text_,
              std::to_string(value.size()));
    value.replace(524287, 2, "AB");
    ASSERT_EQ(client.Command({"GETRANGE", "string", "524286", "524289"}).text_,
              "xABx");
    ASSERT_EQ(client.Command({"EXPIRE", "string", "3600"}).text_, "1");
    ASSERT_EQ(client.Command({"PERSIST", "string"}).text_, "1");
    ASSERT_EQ(client.Command({"GET", "string"}).text_, value);
    const auto mget = client.Command({"MGET", "string", "missing"});
    ASSERT_EQ(mget.items_.size(), 2);
    EXPECT_EQ(mget.items_[0].text_, value);
    client.Durable();
    ASSERT_EQ(server.Wait(true), 0) << server.Log();
  }
  const auto updated = disk.Auxiliaries("string");
  ASSERT_GT(updated.rbegin()->first, initial.rbegin()->first);
  EXPECT_EQ(updated.rbegin()->second,
            (std::set<std::pair<std::uint64_t, unsigned>>{{64, 0}, {65, 0}}));
  {
    Server server(disk);
    server.PreserveOnFailure();
    Client client(server.port());
    ASSERT_EQ(client.Command({"GET", "string"}).text_, value);
    ASSERT_EQ(client.Command({"APPEND", "string", ""}).text_,
              std::to_string(value.size()));
    ASSERT_EQ(
        client.Command({"APPEND", "string", std::string(8192, 'z')}).text_,
        std::to_string(value.size() + 8192));
    value.append(8192, 'z');
    ASSERT_EQ(client
                  .Command({"SETRANGE", "string",
                            std::to_string(value.size() + 9000), "!"})
                  .text_,
              std::to_string(value.size() + 9001));
    value.append(9000, '\0');
    value += '!';
    ASSERT_EQ(client.Command({"SETBIT", "string", "0", "1"}).text_, "0");
    value[0] = static_cast<char>(static_cast<unsigned char>(value[0]) | 128);
    ASSERT_EQ(client.Command({"GETBIT", "string", "0"}).text_, "1");
    ASSERT_EQ(client.Command({"GET", "string"}).text_, value);
    ASSERT_EQ(client.Command({"GETRANGE", "string", "-4", "-1"}).text_,
              value.substr(value.size() - 4));
    client.Durable();
    ASSERT_EQ(server.Wait(true), 0) << server.Log();
  }
  Server server(disk, 3);
  Client client(server.port());
  EXPECT_EQ(client.Command({"GET", "string"}).text_, value);
}

std::string BinaryString(std::size_t bytes, unsigned seed) {
  std::string value(bytes, '\0');
  for (std::size_t i = 0; i < bytes; ++i)
    value[i] = static_cast<char>((i * 37 + i / 8192 + seed) % 256);
  return value;
}

TEST(GroupedStringWriteE2e, WholeBinaryReplacementsKeepOptionsAndRecover) {
  PrivateDisk disk;
  // Exercise compact/grouped promotion, the fixed read-slot boundary, full
  // segments and a partial tail. Binary bytes expose accidental C-string
  // assumptions in borrowed payloads and direct reply assembly.
  const std::vector<std::size_t> sizes{127,   8192,  16383, 16384,
                                       16385, 24576, 24577, 1024 * 1024 + 19};
  std::vector<std::string> values;
  for (const auto size : sizes) values.push_back(BinaryString(size, 91));
  {
    Server server(disk, 2);
    Client client(server.port());
    for (std::size_t i = 0; i < sizes.size(); ++i) {
      const auto key = "binary-" + std::to_string(i);
      const auto original = BinaryString(sizes[i], 7);
      ASSERT_EQ(client.Command({"SET", key, original, "PX", "600000"}).text_,
                "OK");
      EXPECT_EQ(client.Command({"GET", key}).text_, original);
      EXPECT_EQ(client.Command({"SET", key, "rejected", "NX"}).text_, "-1");
      EXPECT_EQ(
          client.Command({"SET", key, values[i], "XX", "GET", "KEEPTTL"}).text_,
          original);
      EXPECT_EQ(client.Command({"GET", key}).text_, values[i]);
      EXPECT_GT(std::stoll(client.Command({"PTTL", key}).text_), 0);
    }
    // A compact replacement must also read the complete old grouped String
    // for SET GET before its graph retires.
    EXPECT_EQ(client.Command({"SET", "binary-7", "small", "GET"}).text_,
              values.back());
    EXPECT_EQ(client.Command({"GET", "binary-7"}).text_, "small");
    ASSERT_EQ(client.Command({"SET", "binary-7", values.back()}).text_, "OK");
    client.Durable();
    // Destruction kills the process; shutdown cannot make the writes durable.
  }
  Server recovered(disk, 3);
  Client client(recovered.port());
  for (std::size_t i = 0; i < values.size(); ++i)
    EXPECT_EQ(client.Command({"GET", "binary-" + std::to_string(i)}).text_,
              values[i]);
}

TEST(GroupedStringWriteE2e, InlineEncodingFailureKeepsPreviousValueAndWriter) {
#if !LAVIK_TEST_FAULTS_AVAILABLE
  GTEST_SKIP() << "requires inline encoder failure hook";
#endif
  PrivateDisk disk;
  const auto before = BinaryString(1024 * 1024 + 13, 23);
  const auto after = BinaryString(before.size(), 47);
  {
    Server server(disk, 2);
    Client client(server.port());
    ASSERT_EQ(client.Command({"SET", "encode-failure", before}).text_, "OK");
    client.Durable();
    ASSERT_EQ(server.Wait(true), 0) << server.Log();
  }
  {
    ScopedEnvironment fault("LAVIK_FAIL_INLINE_GROUP_ENCODE_KEY",
                            "encode-failure");
    Server server(disk, 2);
    Client client(server.port());
    const auto failed = client.Command({"SET", "encode-failure", after});
    ASSERT_EQ(failed.kind_, '-') << failed.text_;
    EXPECT_NE(failed.text_.find("injected inline group encoding fault"),
              std::string::npos);
    EXPECT_EQ(client.Command({"GET", "encode-failure"}).text_, before);
    ASSERT_EQ(client.Command({"SET", "healthy", "still writable"}).text_, "OK");
    EXPECT_EQ(client.Command({"GET", "healthy"}).text_, "still writable");
    // The one-shot failure left only an unpublished staging tail. Retrying
    // must overwrite it without exposing a partial page or leaking a lease.
    ASSERT_EQ(client.Command({"SET", "encode-failure", after}).text_, "OK");
    EXPECT_EQ(client.Command({"GET", "encode-failure"}).text_, after);
    client.Durable();
  }
  Server recovered(disk, 3);
  Client client(recovered.port());
  EXPECT_EQ(client.Command({"GET", "encode-failure"}).text_, after);
  EXPECT_EQ(client.Command({"GET", "healthy"}).text_, "still writable");
}

TEST(GroupedStringWriteE2e, QueuedWholeReplacementsRetainBorrowedArguments) {
  PrivateDisk disk;
  const auto first = BinaryString(1024 * 1024 + 1, 17);
  const auto second = BinaryString(1024 * 1024 + 31, 29);
  {
    Server server(disk, 2);
    Client client(server.port());
    ASSERT_EQ(client.Command({"MULTI"}).text_, "OK");
    EXPECT_EQ(client.Command({"SET", "queued", first}).text_, "QUEUED");
    EXPECT_EQ(client.Command({"GET", "queued"}).text_, "QUEUED");
    EXPECT_EQ(client.Command({"SET", "queued", second, "GET"}).text_, "QUEUED");
    EXPECT_EQ(client.Command({"GET", "queued"}).text_, "QUEUED");
    const auto exec = client.Command({"EXEC"});
    ASSERT_EQ(exec.items_.size(), 4);
    EXPECT_EQ(exec.items_[0].text_, "OK");
    EXPECT_EQ(exec.items_[1].text_, first);
    EXPECT_EQ(exec.items_[2].text_, first);
    EXPECT_EQ(exec.items_[3].text_, second);
    // Replace the connection's parser/reply owners before deferred commit
    // drain. Queued storage work must retain staged bytes, never request views.
    ASSERT_EQ(client.Command({"SET", "unrelated", first}).text_, "OK");
    EXPECT_EQ(client.Command({"GET", "queued"}).text_, second);
    client.Durable();
  }
  Server recovered(disk, 3);
  Client client(recovered.port());
  EXPECT_EQ(client.Command({"GET", "queued"}).text_, second);
}

class StringPreparationGate {
 public:
  StringPreparationGate(const PrivateDisk& disk, const char* key,
                        const char* phase)
      : path_(disk.path() + ".string-prepare"),
        key_("LAVIK_GROUPED_WRITE_PAUSE_KEY", key),
        phase_("LAVIK_GROUPED_WRITE_PAUSE_PHASE", phase),
        hold_("LAVIK_GROUPED_WRITE_HOLD_FILE", path_.c_str()) {}
  ~StringPreparationGate() {
    ::unlink(path_.c_str());
    ::unlink((path_ + ".arm").c_str());
  }
  void Arm() const {
    std::ofstream hold(path_);
    Check(hold.good(), "create String preparation hold");
    std::ofstream arm(path_ + ".arm");
    Check(arm.good(), "arm String preparation hold");
  }
  void Release() const {
    Check(::unlink(path_.c_str()) == 0, "release String preparation hold");
  }
  bool Wait(const Server& server) const {
    const auto until = std::chrono::steady_clock::now() + 5s;
    while (std::chrono::steady_clock::now() < until) {
      if (server.Log().find(
              "fault pause reached: LAVIK_GROUPED_WRITE_HOLD_FILE") !=
          std::string::npos)
        return true;
      if (!server.Running()) return false;
      std::this_thread::sleep_for(1ms);
    }
    return false;
  }

 private:
  std::string path_;
  ScopedEnvironment key_, phase_, hold_;
};

TEST(GroupedStringWriteE2e, ColdSegmentsReleaseWorkerStateAndRetainKeyIntent) {
#if !LAVIK_TEST_FAULTS_AVAILABLE
  GTEST_SKIP() << "requires grouped preparation pause hook";
#endif
  for (const std::string mode : {"SETRANGE", "APPEND", "SETBIT", "noop",
                                 "GETRANGE", "GETBIT", "EXEC", "Lua"}) {
    SCOPED_TRACE(mode);
    PrivateDisk disk;
    const std::string key = "string-prepare";
    std::string value(1024 * 1024, 'v');
    std::string expiry;
    {
      Server server(disk, 1);
      Client client(server.port());
      ASSERT_EQ(client.Command({"SET", key, value}).text_, "OK");
      ASSERT_EQ(client.Command({"EXPIRE", key, "3600"}).text_, "1");
      expiry = client.Command({"PEXPIRETIME", key}).text_;
      client.Durable();
      ASSERT_EQ(server.Wait(true), 0) << server.Log();
    }
    const bool read_only = mode == "GETRANGE" || mode == "GETBIT";
    {
      StringPreparationGate gate(disk, key.c_str(),
                                 read_only ? "read" : "prepare");
      // On failure the child dies before futures join, so no held command
      // can strand a future's destructor while the gate remains armed.
      std::future<Reply> held, same_key, independent;
      Server server(disk, 1);
      Client client(server.port());
      gate.Arm();
      held = std::async(std::launch::async, [port = server.port(), key, mode] {
        Client writer(port);
        if (mode == "EXEC") {
          Check(writer.Command({"MULTI"}).text_ == "OK", "begin String EXEC");
          Check(
              writer.Command({"SETRANGE", key, "8191", "AB"}).text_ == "QUEUED",
              "queue String range");
          Check(writer.Command({"APPEND", key, "tail"}).text_ == "QUEUED",
                "queue String append");
          return writer.Command({"EXEC"});
        }
        if (mode == "Lua")
          return writer.Command({"EVAL",
                                 "redis.call('SETRANGE', KEYS[1], 8191, 'AB'); "
                                 "return redis.call('APPEND', KEYS[1], 'tail')",
                                 "1", key});
        if (mode == "SETRANGE")
          return writer.Command({mode, key, "8191", "AB"});
        if (mode == "APPEND") return writer.Command({mode, key, "tail"});
        if (mode == "GETRANGE")
          return writer.Command({mode, key, "8190", "8193"});
        if (mode == "GETBIT") return writer.Command({mode, key, "0"});
        return writer.Command({"SETBIT", key, "0", mode == "noop" ? "0" : "1"});
      });
      ASSERT_TRUE(gate.Wait(server)) << server.Log();
      same_key = std::async(std::launch::async, [port = server.port(), key] {
        Client writer(port);
        return writer.Command({"SETRANGE", key, "16383", "CD"});
      });
      independent = std::async(std::launch::async, [port = server.port()] {
        Client writer(port);
        // Both operations require worker store state; PING or ordinary GET
        // could pass while the tested preparation still owned the mutex.
        Check(writer.Command({"SET", "independent", "progress"}).text_ == "OK",
              "unrelated String write");
        return writer.Command(
            {"HSET", "independent-hash", "field", std::string(20000, 'h')});
      });
      ASSERT_EQ(independent.wait_for(5s), std::future_status::ready)
          << server.Log();
      EXPECT_EQ(independent.get().text_, "1");
      EXPECT_EQ(held.wait_for(0s), std::future_status::timeout);
      EXPECT_EQ(same_key.wait_for(0s), std::future_status::timeout);
      gate.Release();
      ASSERT_EQ(held.wait_for(5s), std::future_status::ready) << server.Log();
      ASSERT_EQ(same_key.wait_for(5s), std::future_status::ready)
          << server.Log();
      const auto first = held.get();
      ASSERT_NE(first.kind_, '-') << first.text_;
      if (mode == "SETRANGE" || mode == "EXEC" || mode == "Lua")
        value.replace(8191, 2, "AB");
      if (mode == "APPEND" || mode == "EXEC" || mode == "Lua") value += "tail";
      if (mode == "SETBIT") value[0] = static_cast<char>(0xf6);
      if (mode == "EXEC") {
        ASSERT_EQ(first.items_.size(), 2);
        EXPECT_EQ(first.items_[0].text_, "1048576");
        EXPECT_EQ(first.items_[1].text_, "1048580");
      } else {
        EXPECT_EQ(first.text_,
                  mode == "GETRANGE" ? "vvvv"
                  : mode == "GETBIT" || mode == "SETBIT" || mode == "noop"
                      ? "0"
                      : std::to_string(value.size()));
      }
      EXPECT_EQ(same_key.get().text_, std::to_string(value.size()));
      value.replace(16383, 2, "CD");
      EXPECT_EQ(client.Command({"GET", key}).text_, value);
      EXPECT_EQ(client.Command({"PEXPIRETIME", key}).text_, expiry);
      client.Durable();
      ASSERT_EQ(server.Wait(true), 0) << server.Log();
    }
    // Recovery redistributes old page ownership. An unlocked preparation
    // must not leave torn roots or retire pages still needed by another owner.
    Server recovered(disk, 3);
    Client client(recovered.port());
    EXPECT_EQ(client.Command({"GET", key}).text_, value);
    EXPECT_EQ(client.Command({"GET", "independent"}).text_, "progress");
    ASSERT_EQ(recovered.Wait(true), 0) << recovered.Log();
  }
}

TEST(GroupedStringWriteE2e, SegmentNoOpsPreserveWatchAndTtl) {
  PrivateDisk disk;
  Server server(disk, 1);
  Client client(server.port()), watcher(server.port());
  const std::string key = "string-noop", value(32768, 'v');
  ASSERT_EQ(client.Command({"SET", key, value}).text_, "OK");
  ASSERT_EQ(client.Command({"EXPIRE", key, "3600"}).text_, "1");
  const auto expiry = client.Command({"PEXPIRETIME", key}).text_;
  for (const std::string mode : {"ordinary", "EXEC", "Lua"}) {
    SCOPED_TRACE(mode);
    ASSERT_EQ(watcher.Command({"WATCH", key}).text_, "OK");
    if (mode == "EXEC") ASSERT_EQ(client.Command({"MULTI"}).text_, "OK");
    if (mode == "Lua") {
      EXPECT_EQ(
          client
              .Command({"EVAL", "return redis.call('SETBIT', KEYS[1], 0, 0)",
                        "1", key})
              .text_,
          "0");
    } else {
      EXPECT_EQ(client.Command({"SETBIT", key, "0", "0"}).text_,
                mode == "EXEC" ? "QUEUED" : "0");
      EXPECT_EQ(
          client.Command({"SETRANGE", key, "9223372036854775807", ""}).text_,
          mode == "EXEC" ? "QUEUED" : "32768");
    }
    if (mode == "EXEC") {
      const auto executed = client.Command({"EXEC"});
      ASSERT_EQ(executed.items_.size(), 2);
      EXPECT_EQ(executed.items_[0].text_, "0");
      EXPECT_EQ(executed.items_[1].text_, "32768");
    }
    EXPECT_EQ(client.Command({"GETRANGE", key, "32768", "32769"}).text_, "");
    EXPECT_EQ(client.Command({"GETBIT", key, "262144"}).text_, "0");
    EXPECT_EQ(client.Command({"PEXPIRETIME", key}).text_, expiry);
    ASSERT_EQ(watcher.Command({"MULTI"}).text_, "OK");
    ASSERT_EQ(watcher.Command({"GET", key}).text_, "QUEUED");
    const auto watched = watcher.Command({"EXEC"});
    ASSERT_EQ(watched.items_.size(), 1);
    EXPECT_EQ(watched.items_.front().text_, value);
  }
  client.Durable();
  ASSERT_EQ(server.Wait(true), 0) << server.Log();
}

TEST(GroupedStringWriteE2e, SegmentReadFailureKeepsOldValueAndWorkerUsable) {
#if !LAVIK_TEST_FAULTS_AVAILABLE
  GTEST_SKIP() << "requires payload read-failure injection";
#endif
  PrivateDisk disk;
  const std::string key = "string-read-failure", value(32768, 'v');
  {
    Server server(disk, 1);
    Client client(server.port());
    ASSERT_EQ(client.Command({"SET", key, value}).text_, "OK");
    client.Durable();
    ASSERT_EQ(server.Wait(true), 0) << server.Log();
  }
  {
    ScopedEnvironment fault("LAVIK_FAIL_VALUE_READ_KEY", key.c_str());
    Server server(disk, 1);
    Client client(server.port());
    const auto failed = client.Command({"SETRANGE", key, "8191", "AB"});
    ASSERT_EQ(failed.kind_, '-');
    EXPECT_NE(failed.text_.find("injected value payload read failure"),
              std::string::npos);
    ASSERT_EQ(client.Command({"MULTI"}).text_, "OK");
    ASSERT_EQ(client.Command({"SETBIT", key, "0", "1"}).text_, "QUEUED");
    ASSERT_EQ(client.Command({"SET", "independent", "after-failure"}).text_,
              "QUEUED");
    const auto executed = client.Command({"EXEC"});
    ASSERT_EQ(executed.items_.size(), 2);
    EXPECT_EQ(executed.items_[0].kind_, '-');
    EXPECT_EQ(executed.items_[1].text_, "OK");
    EXPECT_EQ(client.Command({"GET", "independent"}).text_, "after-failure");
    client.Durable();
    ASSERT_EQ(server.Wait(true), 0) << server.Log();
  }
  Server recovered(disk, 3);
  Client client(recovered.port());
  EXPECT_EQ(client.Command({"GET", key}).text_, value);
  EXPECT_EQ(client.Command({"GET", "independent"}).text_, "after-failure");
  ASSERT_EQ(recovered.Wait(true), 0) << recovered.Log();
}

TEST(GroupedStringWriteE2e, LongKeysPromoteAndRecover) {
  PrivateDisk disk;
  const std::string direct_key(8193, 'd');
  const std::string append_key(8193, 'a');
  const std::string value(16 * 1024, 'v');
  {
    Server server(disk);
    Client client(server.port());
    ASSERT_EQ(client.Command({"SET", direct_key, value}).text_, "OK");
    ASSERT_EQ(client.Command({"SET", append_key, value.substr(1)}).text_, "OK");
    ASSERT_EQ(client.Command({"APPEND", append_key, "!"}).text_,
              std::to_string(value.size()));
    client.Durable();
    ASSERT_EQ(server.Wait(true), 0) << server.Log();
  }
  EXPECT_GE(disk.GroupedStringRootCount(), 2);
  {
    Server server(disk);
    Client client(server.port());
    EXPECT_EQ(client.Command({"GET", direct_key}).text_, value);
    EXPECT_EQ(client.Command({"GETRANGE", append_key, "16383", "-1"}).text_,
              "!");
    ASSERT_EQ(client.Command({"SETRANGE", direct_key, "8191", "XY"}).text_,
              std::to_string(value.size()));
    client.Durable();
    ASSERT_EQ(server.Wait(true), 0) << server.Log();
  }
  Server recovered(disk);
  Client client(recovered.port());
  std::string changed = value;
  changed.replace(8191, 2, "XY");
  EXPECT_EQ(client.Command({"GET", direct_key}).text_, changed);
  EXPECT_EQ(client.Command({"GET", append_key}).text_, value.substr(1) + "!");
}

TEST(IndirectKeyE2e, BoundarySharedSegmentsAndExtentRecoverAcrossWorkers) {
  PrivateDisk disk;
  const std::string inline_key(2048, 'i');
  const std::string shared_key(2049, 's');
  const std::string extent_key(8 * 1024 * 1024, 'e');
  const std::string value(256 * 1024, 'v');
  const std::string extent_value(64 * 1024, 'e');
  {
    Server server(disk, 2);
    Client client(server.port());
    ASSERT_EQ(client.Command({"SET", inline_key, "inline"}).text_, "OK");
    ASSERT_EQ(client.Command({"SET", shared_key, value}).text_, "OK");
    ASSERT_EQ(client.Command({"SET", extent_key, extent_value}).text_, "OK");
    client.Durable();
    ASSERT_EQ(server.Wait(true), 0) << server.Log();
  }
  const auto layout = disk.IndirectKeyLayout();
  ASSERT_EQ(layout.keys_.size(), 2);
  EXPECT_TRUE(layout.inline_keys_.contains(2048));
  EXPECT_FALSE(layout.inline_keys_.contains(2049));
  EXPECT_LE(layout.largest_indirect_record_, 16 * 1024);
  for (const auto& [id, metadata] : layout.keys_) {
    EXPECT_EQ(metadata.second, metadata.first == extent_key.size());
    EXPECT_TRUE(layout.references_.contains(id));
    if (metadata.first == shared_key.size())
      EXPECT_GE(layout.references_.at(id), 33);
  }
  {
    Server server(disk, 3);
    Client client(server.port());
    EXPECT_EQ(client.Command({"GET", inline_key}).text_, "inline");
    EXPECT_EQ(client.Command({"GET", shared_key}).text_, value);
    EXPECT_EQ(client.Command({"GET", extent_key}).text_, extent_value);
    EXPECT_NE(server.Log().find("(100.0%) swept="), std::string::npos)
        << server.Log();
    ASSERT_EQ(client.Command({"SETRANGE", shared_key, "8191", "XY"}).text_,
              std::to_string(value.size()));
    ASSERT_EQ(client.Command({"DEL", extent_key}).text_, "1");
    ASSERT_EQ(client.Command({"SET", extent_key, "again"}).text_, "OK");
    ASSERT_EQ(client.Command({"PEXPIRE", shared_key, "1"}).text_, "1");
    std::this_thread::sleep_for(10ms);
    EXPECT_EQ(client.Command({"EXISTS", shared_key}).text_, "0");
    client.Durable();
    // Scope exit kills the process after the explicit durability frontier.
  }
  Server recovered(disk, 1);
  Client client(recovered.port());
  EXPECT_EQ(client.Command({"GET", extent_key}).text_, "again");
  EXPECT_EQ(client.Command({"GET", shared_key}).kind_, '$');
  EXPECT_EQ(client.Command({"EXISTS", shared_key}).text_, "0");
}

TEST(IndirectKeyE2e, RegistryGrowthAndRecoveryPreserveUuidIdentity) {
  PrivateDisk disk;
  // One logical slot forces several expansions of the same UUID registry,
  // while changing worker counts exercises recovery's foreign-owner lookups.
  std::vector<std::string> keys;
  for (unsigned i = 0; i < 257; ++i) {
    keys.push_back("{uuid-registry}:" + std::to_string(i));
    keys.back().resize(2049, 'k');
  }
  {
    Server server(disk, 1);
    Client client(server.port());
    for (std::size_t i = 0; i < keys.size(); ++i)
      ASSERT_EQ(client.Command({"SET", keys[i], std::to_string(i)}).text_,
                "OK");
    for (std::size_t i = 0; i < keys.size(); ++i) {
      ASSERT_EQ(client.Command({"GET", keys[i]}).text_, std::to_string(i));
      ASSERT_EQ(client.Command({"SET", keys[i], "updated"}).text_, "OK");
    }
    client.Durable();
    ASSERT_EQ(server.Wait(true), 0) << server.Log();
  }
  // Rehash and updates must keep resolving the original UUID, without writing
  // duplicate KeyRecords for already-known original bytes.
  EXPECT_EQ(disk.IndirectKeyLayout().keys_.size(), keys.size());
  {
    Server server(disk, 3);
    Client client(server.port());
    for (std::size_t i = 0; i < keys.size(); ++i) {
      ASSERT_EQ(client.Command({"GET", keys[i]}).text_, "updated");
      if (i % 2 == 0) ASSERT_EQ(client.Command({"DEL", keys[i]}).text_, "1");
    }
    client.Durable();
  }
  {
    Server server(disk, 2);
    Client client(server.port());
    for (std::size_t i = 0; i < keys.size(); ++i) {
      if (i % 2 == 0) {
        ASSERT_EQ(client.Command({"EXISTS", keys[i]}).text_, "0");
        ASSERT_EQ(client.Command({"SET", keys[i], "recreated"}).text_, "OK");
        ASSERT_EQ(client.Command({"GET", keys[i]}).text_, "recreated");
      } else {
        ASSERT_EQ(client.Command({"GET", keys[i]}).text_, "updated");
      }
    }
    client.Durable();
    ASSERT_EQ(server.Wait(true), 0) << server.Log();
  }
  EXPECT_EQ(disk.IndirectKeyLayout().keys_.size(), keys.size());
}

TEST(IndirectKeyE2e, KeyLargerThanExternalGroupReadsAndMutates) {
  PrivateDisk disk;
  // Key extents are independent of the smaller, indivisible Hash value.
  // Page admission must budget the complete value without subtracting the key.
  const std::string key(10 * 1024 * 1024, 'k');
  const std::string value(9 * 1024 * 1024, 'v');
  {
    Server server(disk, 2);
    Client client(server.port());
    ASSERT_EQ(client.Command({"HSET", key, "field", value}).text_, "1");
    const auto read = client.Command({"HGET", key, "field"});
    ASSERT_EQ(read.kind_, '$') << read.text_;
    EXPECT_EQ(read.text_, value);
    ASSERT_EQ(client.Command({"HSET", key, "another", "small"}).text_, "1");
    client.Durable();
    ASSERT_EQ(server.Wait(true), 0) << server.Log();
  }
  Server recovered(disk, 3);
  Client client(recovered.port());
  const auto read = client.Command({"HGET", key, "field"});
  ASSERT_EQ(read.kind_, '$') << read.text_;
  EXPECT_EQ(read.text_, value);
  ASSERT_EQ(client.Command({"HDEL", key, "field"}).text_, "1");
  EXPECT_EQ(client.Command({"HGET", key, "another"}).text_, "small");
}

TEST(IndirectKeyE2e, RemoteGroupedReadsRespectParentKeyOwnership) {
  PrivateDisk disk;
  disk.PreserveOnFailure();
  auto make_key = [](unsigned owner, char type) {
    std::string key;
    for (unsigned tag = 0;; ++tag) {
      key = "{key-copy-" + std::to_string(tag) + "}";
      if (RedisSlot(key) % 3 == owner) break;
    }
    key += type;
    key.resize(16 * 1024 * 1024, 'k');
    return key;
  };
  const std::array hash_keys{make_key(0, 'h'), make_key(1, 'h')};
  const std::array list_keys{make_key(0, 'l'), make_key(1, 'l')};
  const std::string value(20000, 'v');
  {
    // One writer packs these small grouped pages into one physical block.
    // After recovery with three workers, at least one of the two logical key
    // owners must read remotely, for both the Hash and ordered loaders.
    Server server(disk, 1, {}, {}, false, 2, "1G", {}, "128M");
    Client client(server.port());
    for (const auto& key : hash_keys)
      ASSERT_EQ(client.Command({"HSET", key, "field", value}).text_, "1");
    for (const auto& key : list_keys)
      ASSERT_EQ(client.Command({"RPUSH", key, value}).text_, "1");
    client.Durable();
    ASSERT_EQ(server.Wait(true), 0) << server.Log();
  }
  {
    // Keep recovery's shared physical block until the cross-owner reads.
    // The autonomous Tx cleaner can otherwise move each page to its logical
    // owner before the first request, bypassing the key-copy admission path.
    ScopedEnvironment pause_cleaner("LAVIK_TX_CLEANER_START_PAUSED", "1");
    // Each logical owner retains two 16 MiB side-index keys plus its fixed
    // 16 MiB arena directory. Its 57.6 MiB working quota, after fixed map
    // objects and I/O pools, fits the pages,
    // but not another complete key copy.
    // Hash remote reads still own a key copy and must reject that allocation.
    // Ordered remote reads borrow the caller's key across the awaited hop, so
    // they must succeed with only page scratch. Client request buffers have a
    // separate budget so they cannot mask this storage admission check.
    Server limited(disk, 3, {}, {}, false, 2,
                   WithStorageBaseline(192 * kMiB, 3), {}, "128M");
    limited.PreserveOnFailure();
    Client client(limited.port());
    const auto stats = client.Command({"INFO", "STATS"}).text_;
    ASSERT_NE(stats.find("tx_cleaner_cooldown_ms:0\r\n"), std::string::npos)
        << stats;
    unsigned rejected_hash = 0;
    for (unsigned i = 0; i < hash_keys.size(); ++i) {
      EXPECT_EQ(client.Command({"HLEN", hash_keys[i]}).text_, "1");
      EXPECT_EQ(client.Command({"LLEN", list_keys[i]}).text_, "1");
      const auto hash = client.Command({"HGET", hash_keys[i], "field"});
      const auto list = client.Command({"LINDEX", list_keys[i], "0"});
      if (hash.kind_ == '-') {
        EXPECT_EQ(hash.text_, "OOM grouped parent key copy admission");
      } else {
        ASSERT_EQ(hash.kind_, '$') << hash.text_;
        EXPECT_EQ(hash.text_, value);
      }
      ASSERT_EQ(list.kind_, '$') << list.text_;
      EXPECT_EQ(list.text_, value);
      rejected_hash += hash.kind_ == '-';
    }
    EXPECT_GT(rejected_hash, 0);
    EXPECT_NE(client.Command({"INFO", "MEMORY"})
                  .text_.find("memory_admission_pending:0\r\n"),
              std::string::npos);
    ASSERT_EQ(limited.Wait(true), 0) << limited.Log();
  }
  Server recovered(disk, 3, {}, {}, false, 2,
                   WithStorageBaseline(1024 * kMiB, 3), {}, "128M");
  Client client(recovered.port());
  for (const auto& key : hash_keys)
    EXPECT_EQ(client.Command({"HGET", key, "field"}).text_, value);
  for (const auto& key : list_keys)
    EXPECT_EQ(client.Command({"LINDEX", key, "0"}).text_, value);
  EXPECT_NE(client.Command({"INFO", "MEMORY"})
                .text_.find("memory_admission_pending:0\r\n"),
            std::string::npos);
}

TEST(IndirectKeyE2e, CollectionsTransactionsAndExpiryKeepOriginalNames) {
  PrivateDisk disk;
  const std::string prefix(4096, 'k');
  {
    Server server(disk, 2);
    Client client(server.port());
    ASSERT_EQ(client.Command({"MULTI"}).text_, "OK");
    EXPECT_EQ(client
                  .Command({"HSET", prefix + "h", "a",
                            std::string(9 * 1024 * 1024, 'h')})
                  .text_,
              "QUEUED");
    EXPECT_EQ(
        client.Command({"RPUSH", prefix + "l", std::string(20000, 'l')}).text_,
        "QUEUED");
    EXPECT_EQ(
        client.Command({"SADD", prefix + "s", std::string(20000, 's')}).text_,
        "QUEUED");
    EXPECT_EQ(
        client.Command({"ZADD", prefix + "z", "1", std::string(20000, 'z')})
            .text_,
        "QUEUED");
    EXPECT_EQ(client
                  .Command({"XADD", prefix + "x", "1-0", "a",
                            std::string(20000, 'x')})
                  .text_,
              "QUEUED");
    const auto result = client.Command({"EXEC"});
    ASSERT_EQ(result.items_.size(), 5);
    for (const auto& item : result.items_) EXPECT_NE(item.kind_, '-');
    client.Durable();
    ASSERT_EQ(server.Wait(true), 0) << server.Log();
  }
  Server recovered(disk, 3);
  Client client(recovered.port());
  EXPECT_EQ(client.Command({"HGET", prefix + "h", "a"}).text_,
            std::string(9 * 1024 * 1024, 'h'));
  EXPECT_EQ(client.Command({"LINDEX", prefix + "l", "0"}).text_,
            std::string(20000, 'l'));
  EXPECT_EQ(client.Command({"SISMEMBER", prefix + "s", std::string(20000, 's')})
                .text_,
            "1");
  EXPECT_EQ(
      client.Command({"ZSCORE", prefix + "z", std::string(20000, 'z')}).text_,
      "1");
  EXPECT_EQ(client.Command({"XLEN", prefix + "x"}).text_, "1");
  for (const auto suffix : {"h", "l", "s", "z", "x"}) {
    EXPECT_EQ(client.Command({"EXPIRE", prefix + suffix, "3600"}).text_, "1");
    EXPECT_EQ(client.Command({"DEL", prefix + suffix}).text_, "1");
  }
}

TEST(IndirectKeyE2e, DedicatedCleanerRelocatesLiveUuidAfterFlushDb) {
  PrivateDisk disk;
  const std::string survivor(9001, 's');
  {
    Server server(disk, 1);
    Client client(server.port());
    ASSERT_EQ(client.Command({"SELECT", "1"}).text_, "OK");
    ASSERT_EQ(client.Command({"SET", survivor, "survives"}).text_, "OK");
    ASSERT_EQ(client.Command({"SELECT", "0"}).text_, "OK");
    for (int i = 0; i < 32; ++i) {
      const std::string key = std::string(8193, 'd') + std::to_string(i);
      ASSERT_EQ(client.Command({"SET", key, "discard"}).text_, "OK");
    }
    client.Durable();
    ASSERT_EQ(server.Wait(true), 0) << server.Log();
  }
  {
    // Recovery seals both streams and changes their physical/logical owners.
    // The surviving DB-1 root cannot leave the ordinary source block active.
    Server server(disk, 3);
    Client client(server.port());
    ASSERT_EQ(client.Command({"FLUSHDB"}).text_, "OK");
    ASSERT_EQ(client.Command({"CONFIG", "SET", "defrag-paused", "no"}).text_,
              "OK");
    std::this_thread::sleep_for(1500ms);
    ASSERT_EQ(client.Command({"SELECT", "1"}).text_, "OK");
    EXPECT_EQ(client.Command({"GET", survivor}).text_, "survives");
    client.Durable();
    ASSERT_EQ(server.Wait(true), 0) << server.Log();
  }
  const auto layout = disk.IndirectKeyLayout();
  bool relocated = false;
  for (const auto& [id, metadata] : layout.keys_) {
    if (metadata.first == survivor.size())
      relocated = relocated || layout.copies_.at(id) >= 2;
  }
  EXPECT_TRUE(relocated);
  Server recovered(disk, 3);
  Client client(recovered.port());
  EXPECT_EQ(client.Command({"DBSIZE"}).text_, "0");
  ASSERT_EQ(client.Command({"SELECT", "1"}).text_, "OK");
  EXPECT_EQ(client.Command({"GET", survivor}).text_, "survives");
}

TEST(IndirectKeyE2e, RepeatedFlushReclaimsLargeKeyExtents) {
  PrivateDisk disk(32 * kStorageBlockBytes);
  {
    Server server(disk, 1);
    Client client(server.port());
    ASSERT_EQ(client.Command({"CONFIG", "SET", "defrag-paused", "no"}).text_,
              "OK");
    for (int i = 0; i < 12; ++i) {
      const std::string key(9 * 1024 * 1024, static_cast<char>('a' + i));
      ASSERT_EQ(client.Command({"SET", key, "value"}).text_, "OK")
          << "round " << i;
      client.Durable();
      ASSERT_EQ(client.Command({"FLUSHDB"}).text_, "OK");
      std::this_thread::sleep_for(300ms);
    }
    ASSERT_EQ(server.Wait(true), 0) << server.Log();
  }
  Server recovered(disk, 2);
  Client client(recovered.port());
  EXPECT_EQ(client.Command({"DBSIZE"}).text_, "0");
  EXPECT_EQ(
      client.Command({"SET", std::string(9 * 1024 * 1024, 'z'), "after"}).text_,
      "OK");
}

TEST(GroupedStringWriteE2e, TransactionsTransferAndRdbKeepStringSemantics) {
  PrivateDisk disk;
  std::string value(8192 * 4, 'v');
  {
    Server server(disk);
    Client client(server.port());
    ASSERT_EQ(client.Command({"SET", "str", value}).text_, "OK");
    ASSERT_EQ(client.Command({"MULTI"}).text_, "OK");
    ASSERT_EQ(client.Command({"APPEND", "str", "tail"}).text_, "QUEUED");
    ASSERT_EQ(client.Command({"SETRANGE", "str", "8191", "AB"}).text_,
              "QUEUED");
    ASSERT_EQ(client.Command({"EXPIRE", "str", "3600"}).text_, "QUEUED");
    const auto exec = client.Command({"EXEC"});
    ASSERT_EQ(exec.items_.size(), 3);
    EXPECT_EQ(exec.items_[0].text_, std::to_string(value.size() + 4));
    value += "tail";
    value.replace(8191, 2, "AB");
    ASSERT_EQ(client.Command({"GET", "str"}).text_, value);
    ASSERT_EQ(client.Command({"COPY", "str", "copy"}).text_, "1");
    ASSERT_EQ(client.Command({"RENAME", "copy", "renamed"}).text_, "OK");
    ASSERT_EQ(client.Command({"GET", "renamed"}).text_, value);
    auto dump = client.Command({"DUMP", "str"});
    ASSERT_EQ(dump.kind_, '$');
    ASSERT_EQ(client.Command({"RESTORE", "restored", "0", dump.text_}).text_,
              "OK");
    ASSERT_EQ(client.Command({"GET", "restored"}).text_, value);
    ASSERT_EQ(client.Command({"SAVE"}).text_, "OK");
    auto reader = lavik::rdb::FileReader::Open(disk.path() + ".rdb");
    ASSERT_TRUE(reader.ok()) << reader.status();
    std::size_t strings = 0;
    for (;;) {
      auto entry = reader->Next();
      ASSERT_TRUE(entry.ok()) << entry.status();
      if (!entry->has_value()) break;
      EXPECT_EQ((**entry).value_.value_type_, ValueType::kString);
      EXPECT_EQ((**entry).value_.encoded_, value);
      ++strings;
    }
    EXPECT_EQ(strings, 3);
    ASSERT_EQ(client.Command({"SET", "str", "small", "GET"}).text_, value);
    ASSERT_EQ(client.Command({"TYPE", "str"}).text_, "string");
    client.Durable();
    ASSERT_EQ(server.Wait(true), 0) << server.Log();
  }
  Server server(disk, 3);
  Client client(server.port());
  EXPECT_EQ(client.Command({"GET", "str"}).text_, "small");
  EXPECT_EQ(client.Command({"GET", "renamed"}).text_, value);
  EXPECT_EQ(client.Command({"GET", "restored"}).text_, value);
}

void CheckExpirationRestoresBoundedDeviceCapacity(bool prime_ordinary) {
  // Grouped writes need a transaction stream in addition to ordinary cleaner
  // output/tombstones. Bound the device to three foreground blocks, then fill
  // it rather than assuming a byte count implies physical exhaustion.
  PrivateDisk disk(96ULL * 1024 * 1024);
  disk.PreserveOnFailure();
  ScopedEnvironment trace_standby("LAVIK_TRACE_STANDBY_BLOCKS",
                                  prime_ordinary ? "1" : "0");
  ScopedEnvironment delay_standby("LAVIK_STANDBY_PREFETCH_PAUSE_MS",
                                  prime_ordinary ? "200" : "0");
  Server server(disk, 1);
  server.PreserveOnFailure();
  Client client(server.port());
  const std::string value(900 * 1024, 'e');
  std::string consumed_standby;
  ASSERT_EQ(client.Command({"DEFRAG", "RESUME"}).text_, "OK");
  if (prime_ordinary) {
    // Create the ordinary stream and its prefetched successor before filling
    // the transaction stream. Cleaner/expiration timing can produce the same
    // layout. Durability alone does not wait for the separate prefetch task.
    ASSERT_EQ(client.Command({"SET", "{expiry-387}ordinary", "v", "PX", "2000"})
                  .text_,
              "OK");
    client.Durable();
    const std::string marker = "standby prefetch published block ";
    const auto deadline = std::chrono::steady_clock::now() + 5s;
    std::string log;
    while ((log = server.Log()).find(marker) == std::string::npos &&
           server.Running() && std::chrono::steady_clock::now() < deadline)
      std::this_thread::sleep_for(1ms);
    const auto at = log.find(marker);
    ASSERT_NE(at, std::string::npos) << log;
    const auto block = std::stoull(log.substr(at + marker.size()));
    consumed_standby = "foreground fallback consumed standby block " +
                       std::to_string(block) + "\n";
  }
  const unsigned initial_values = prime_ordinary ? 0 : 7;
  for (unsigned i = 0; i < initial_values; ++i) {
    ASSERT_EQ(client
                  .Command({"SET", "{expiry-387}" + std::to_string(i), value,
                            "PX", "2000"})
                  .text_,
              "OK");
  }
  bool full = false;
  for (unsigned i = 0; i < 32; ++i) {
    const auto reply = client.Command(
        {"SET", "{expiry-387}fill:" + std::to_string(i), value, "PX", "2000"});
    if (reply.text_ == "OK") continue;
    ASSERT_NE(reply.text_.find("out of disk space"), std::string::npos);
    full = true;
    break;
  }
  ASSERT_TRUE(full);
  const auto deadline = std::chrono::steady_clock::now() + 15s;
  Reply reply;
  do {
    // Enqueue lazy expiration as well: this is a storage-capacity test, not a
    // deadline for a complete sweep of all partition/database maps.
    bool expired = true;
    for (unsigned i = 0; i < 32; ++i) {
      expired &= client
                     .Command({"EXISTS", "{expiry-387}" + std::to_string(i),
                               "{expiry-387}fill:" + std::to_string(i)})
                     .text_ == "0";
    }
    if (prime_ordinary)
      expired &=
          client.Command({"EXISTS", "{expiry-387}ordinary"}).text_ == "0";
    // Defrag can make room before the TTLs elapse. A successful replacement
    // alone does not establish that the old keys should be absent on recovery.
    if (!expired) {
      std::this_thread::sleep_for(100ms);
      continue;
    }
    reply = client.Command({"SET", "replacement", value});
    if (reply.text_ == "OK") break;
    ASSERT_NE(reply.text_.find("out of disk space"), std::string::npos);
    std::this_thread::sleep_for(100ms);
  } while (std::chrono::steady_clock::now() < deadline);
  ASSERT_EQ(reply.text_, "OK")
      << client.Command({"INFO", "STATS"}).text_
      << client.Command({"INFO", "KEYSPACE"}).text_ << server.Log();
  EXPECT_EQ(client.Command({"GET", "replacement"}).text_, value);
  client.Durable();
  if (prime_ordinary)
    EXPECT_NE(server.Log().find(consumed_standby), std::string::npos)
        << server.Log();
  ASSERT_EQ(server.Wait(true), 0) << server.Log();
  EXPECT_EQ(server.Log().find("commit append failed"), std::string::npos)
      << server.Log();
  Server recovered(disk, 1);
  recovered.PreserveOnFailure();
  try {
    Client reader(recovered.port());
    EXPECT_EQ(reader.Command({"GET", "replacement"}).text_, value);
    EXPECT_EQ(reader.Command({"EXISTS", "{expiry-387}0"}).text_, "0");
    if (prime_ordinary)
      EXPECT_EQ(reader.Command({"EXISTS", "{expiry-387}ordinary"}).text_, "0");
  } catch (const std::exception& error) {
    // A startup exception otherwise loses the recovery process's log when
    // this second Server is destroyed, hiding whether it exited or stalled.
    recovered.RecordDiagnostics("expiration recovery startup/read failed");
    FAIL() << error.what() << '\n' << recovered.Log();
  }
}

TEST(GroupedStringWriteE2e, ExpirationRestoresBoundedDeviceCapacity) {
  ASSERT_NO_FATAL_FAILURE(CheckExpirationRestoresBoundedDeviceCapacity(false));
}

TEST(GroupedStringWriteE2e, ExpirationCanUseOrdinaryPrefetchCapacity) {
#if !LAVIK_TEST_FAULTS_AVAILABLE
  GTEST_SKIP() << "requires standby publication and consumption tracing";
#endif
  ASSERT_NO_FATAL_FAILURE(CheckExpirationRestoresBoundedDeviceCapacity(true));
}

class GroupedStringCrashE2e : public testing::TestWithParam<const char*> {};

TEST_P(GroupedStringCrashE2e, PartialSegmentBatchKeepsPreviousRoot) {
#if !LAVIK_TEST_FAULTS_AVAILABLE
  GTEST_SKIP() << "requires grouped crash hooks";
#endif
  PrivateDisk disk;
  const std::string value(32768, 'x');
  {
    Server server(disk);
    Client client(server.port());
    ASSERT_EQ(client.Command({"SET", "str", value}).text_, "OK");
    client.Durable();
    ASSERT_EQ(server.Wait(true), 0) << server.Log();
  }
  {
    Server server(disk, 2, GetParam());
    Client client(server.port());
    ASSERT_EQ(client.Command({"MULTI"}).text_, "OK");
    ASSERT_EQ(client.Command({"SETRANGE", "str", "8191", "AB"}).text_,
              "QUEUED");
    EXPECT_THROW(client.Command({"EXEC"}), std::runtime_error);
    EXPECT_EQ(server.Wait(), 86) << server.Log();
  }
  Server recovered(disk, 3);
  Client client(recovered.port());
  EXPECT_EQ(client.Command({"GET", "str"}).text_, value);
}

INSTANTIATE_TEST_SUITE_P(
    BatchWindows, GroupedStringCrashE2e,
    testing::Values("group-batch-before-root",
                    "group-root-staged-before-batch-decision",
                    "group-batch-durable-before-outer-decision"));

std::vector<std::string> Items(unsigned count = 256) {
  std::vector<std::string> items;
  for (unsigned i = 0; i < count; ++i) {
    auto item = "item" + std::to_string(i);
    item.resize(128, 'x');
    items.push_back(std::move(item));
  }
  return items;
}

std::vector<std::string> Push(std::string key,
                              const std::vector<std::string>& items) {
  std::vector<std::string> command{"RPUSH", std::move(key)};
  command.insert(command.end(), items.begin(), items.end());
  return command;
}

void ExpectList(Client& client, const std::string& key,
                const std::vector<std::string>& items) {
  auto result = client.Command({"LRANGE", key, "0", "-1"});
  ASSERT_EQ(result.kind_, '*') << result.text_;
  ASSERT_EQ(result.items_.size(), items.size());
  for (std::size_t i = 0; i < items.size(); ++i)
    EXPECT_EQ(result.items_[i].text_, items[i]) << "rank " << i;
  EXPECT_EQ(client.Command({"LLEN", key}).text_, std::to_string(items.size()));
}

TEST(GroupedOrderedWriteE2e, ConcurrentListSetsSurviveRecovery) {
  PrivateDisk disk;
  auto items = Items(1024);
  {
    Server server(disk);
    Client client(server.port());
    ASSERT_EQ(client.Command(Push("list", items)).text_, "1024");
    std::vector<std::future<void>> writers;
    for (unsigned worker = 0; worker < 8; ++worker) {
      writers.push_back(std::async(std::launch::async, [&, worker] {
        Client writer(server.port());
        for (unsigned i = 0; i < 32; ++i) {
          // Adjacent ranks contend on one page; distant ranks share only
          // the root publication. Each writer owns distinct expected slots.
          const unsigned rank = i % 2 ? worker * 64 + 512 + i : 8 * i + worker;
          const std::string value(128, 'A' + worker);
          EXPECT_EQ(
              writer.Command({"LSET", "list", std::to_string(rank), value})
                  .text_,
              "OK");
        }
      }));
    }
    for (auto& writer : writers) writer.get();
    for (unsigned worker = 0; worker < 8; ++worker) {
      for (unsigned i = 0; i < 32; ++i) {
        const unsigned rank = i % 2 ? worker * 64 + 512 + i : 8 * i + worker;
        items[rank].assign(128, 'A' + worker);
      }
    }
    ExpectList(client, "list", items);
    client.Durable();
    ASSERT_EQ(server.Wait(true), 0) << server.Log();
  }
  Server recovered(disk);
  Client client(recovered.port());
  ExpectList(client, "list", items);
}

TEST(GroupedOrderedWriteE2e, ListPointSetOnlyRewritesTargetAndNeighbours) {
  PrivateDisk disk;
  auto items = Items();
  {
    Server server(disk);
    Client client(server.port());
    ASSERT_EQ(client.Command(Push("list", items)).text_, "256");
    client.Durable();
    ASSERT_EQ(server.Wait(true), 0) << server.Log();
  }
  const auto before = disk.Auxiliaries("list");
  ASSERT_FALSE(before.empty());
  EXPECT_GT(before.rbegin()->second.size(), 3);
  {
    Server server(disk, 3);
    Client client(server.port());
    items[128].assign(128, 'n');
    ASSERT_EQ(client.Command({"LSET", "list", "128", items[128]}).text_, "OK");
    ExpectList(client, "list", items);
    client.Durable();
    ASSERT_EQ(server.Wait(true), 0) << server.Log();
  }
  const auto after = disk.Auxiliaries("list");
  ASSERT_FALSE(after.empty());
  EXPECT_GT(after.rbegin()->first, before.rbegin()->first);
  EXPECT_LE(after.rbegin()->second.size(), 3);
  Server recovered(disk);
  Client client(recovered.port());
  ExpectList(client, "list", items);
}

TEST(GroupedOrderedWriteE2e,
     ListEndSplitsWrapGrowAndRetireWithoutRewritingMiddle) {
  PrivateDisk disk;
  auto items = Items();
  {
    Server server(disk);
    Client client(server.port());
    ASSERT_EQ(client.Command(Push("list", items)).text_, "256");
    client.Durable();
    ASSERT_EQ(server.Wait(true), 0) << server.Log();
  }
  const auto before = disk.Auxiliaries("list");
  ASSERT_FALSE(before.empty());
  {
    Server server(disk);
    Client client(server.port());
    // Each large item occupies a page. Forty front splits exercise ring wrap
    // and capacity growth, followed by both-end removal and slot reuse.
    for (unsigned i = 0; i < 40; ++i) {
      std::string item(8192, static_cast<char>('a' + i % 26));
      ASSERT_EQ(client.Command({"LPUSH", "list", item}).text_,
                std::to_string(items.size() + 1));
      items.insert(items.begin(), std::move(item));
    }
    items[128].assign(128, 'z');
    ASSERT_EQ(client.Command({"LSET", "list", "128", items[128]}).text_, "OK");
    ExpectList(client, "list", items);
    for (unsigned i = 0; i < 40; ++i) {
      ASSERT_EQ(client.Command({"LPOP", "list"}).text_, items.front());
      items.erase(items.begin());
    }
    for (unsigned i = 0; i < 4; ++i) {
      const std::string item(8192, 't');
      ASSERT_EQ(client.Command({"RPUSH", "list", item}).text_,
                std::to_string(items.size() + 1));
      ASSERT_EQ(client.Command({"RPOP", "list"}).text_, item);
    }
    ExpectList(client, "list", items);
    client.Durable();
    ASSERT_EQ(server.Wait(true), 0) << server.Log();
  }
  const auto after = disk.Auxiliaries("list");
  for (const auto& [revision, pages] : after) {
    if (revision <= before.rbegin()->first) continue;
    EXPECT_LE(pages.size(), 3) << "revision " << revision;
  }
  Server recovered(disk);
  Client client(recovered.port());
  ExpectList(client, "list", items);
}

TEST(GroupedListWriteE2e, FullRangeTrimReadsNoPayloadAndPreservesWatch) {
#if !LAVIK_TEST_FAULTS_AVAILABLE
  GTEST_SKIP() << "requires payload read failure injection";
#endif
  PrivateDisk disk;
  const std::string key = "trim-noop";
  {
    Server server(disk, 1);
    Client client(server.port());
    ASSERT_EQ(client.Command(Push(key, Items())).text_, "256");
    client.Durable();
    ASSERT_EQ(server.Wait(true), 0) << server.Log();
  }
  ScopedEnvironment fault("LAVIK_FAIL_VALUE_READ_KEY", key.c_str());
  Server server(disk, 3);
  Client watcher(server.port());
  Client writer(server.port());
  ASSERT_EQ(watcher.Command({"WATCH", key}).text_, "OK");
  EXPECT_EQ(writer.Command({"LTRIM", key, "0", "-1"}).text_, "OK");
  EXPECT_EQ(writer.Command({"LTRIM", key, "-99999", "99999"}).text_, "OK");
  ASSERT_EQ(watcher.Command({"MULTI"}).text_, "OK");
  ASSERT_EQ(watcher.Command({"LLEN", key}).text_, "QUEUED");
  const auto result = watcher.Command({"EXEC"});
  ASSERT_EQ(result.items_.size(), 1) << result.text_;
  EXPECT_EQ(result.items_[0].text_, "256");
  // A real trim still needs checked payloads and cannot partially publish
  // when that read fails.
  EXPECT_EQ(writer.Command({"LTRIM", key, "1", "-1"}).kind_, '-');
  EXPECT_EQ(writer.Command({"LLEN", key}).text_, "256");
}

TEST(GroupedOrderedWriteE2e, ListReusedPivotAndDeferredNeighboursRecover) {
  PrivateDisk disk;
  auto items = Items();
  {
    Server server(disk);
    Client client(server.port());
    ASSERT_EQ(client.Command(Push("list", items)).text_, "256");
    // Shrink, then grow within the old page; the following growth splits it.
    for (const auto size : {1, 120, 18000, 0, 128}) {
      items[128] = std::string(size, 'v');
      ASSERT_EQ(client.Command({"LSET", "list", "128", items[128]}).text_,
                "OK");
      ExpectList(client, "list", items);
    }
    for (const auto size : {0, 1, 1000, 17000}) {
      std::string value(size, 'h');
      ASSERT_EQ(client.Command({"LPUSH", "list", value}).text_,
                std::to_string(items.size() + 1));
      items.insert(items.begin(), value);
    }
    for (const auto at : {0u, 57u, 128u, 259u}) {
      const auto pivot = items[at];
      const std::string value("insert\0value", 12);
      ASSERT_EQ(
          client.Command({"LINSERT", "list", "AFTER", pivot, value}).text_,
          std::to_string(items.size() + 1));
      // Redis uses the first matching pivot even when page values repeat.
      items.insert(std::find(items.begin(), items.end(), pivot) + 1, value);
    }
    ExpectList(client, "list", items);
    client.Durable();
    ASSERT_EQ(server.Wait(true), 0) << server.Log();
  }
  Server recovered(disk, 3);
  Client client(recovered.port());
  ExpectList(client, "list", items);
}

TEST(GroupedOrderedWriteE2e, ListReadIntervalsAcrossPagesAndRecovery) {
  PrivateDisk disk;
  auto items = Items();
  items[0].clear();
  items[63] = std::string("binary\0item", 11);
  items[64].assign(9000, 'x');
  auto check = [&](Client& client) {
    for (const auto [first, last] :
         {std::pair{0, 0}, {1, 70}, {63, 65}, {100, 200}, {255, 255}}) {
      const auto reply = client.Command(
          {"LRANGE", "list", std::to_string(first), std::to_string(last)});
      ASSERT_EQ(reply.items_.size(), last - first + 1);
      for (int i = first; i <= last; ++i)
        EXPECT_EQ(reply.items_[i - first].text_, items[i]);
      EXPECT_EQ(client.Command({"LINDEX", "list", std::to_string(first)}).text_,
                items[first]);
    }
    const auto tail = client.Command({"LRANGE", "list", "-3", "999"});
    ASSERT_EQ(tail.items_.size(), 3);
    for (int i = 0; i < 3; ++i)
      EXPECT_EQ(tail.items_[i].text_, items[items.size() - 3 + i]);
    EXPECT_EQ(client.Command({"LINDEX", "list", "-1"}).text_, items.back());
    EXPECT_TRUE(
        client.Command({"LRANGE", "list", "256", "300"}).items_.empty());
  };
  {
    Server server(disk);
    Client client(server.port());
    ASSERT_EQ(client.Command(Push("list", items)).text_, "256");
    check(client);
    client.Durable();
    ASSERT_EQ(server.Wait(true), 0) << server.Log();
  }
  Server recovered(disk, 3);
  Client client(recovered.port());
  check(client);
}

TEST(GroupedOrderedWriteE2e, ListCommandSurfaceAndEmptyRecreation) {
  PrivateDisk disk;
  auto items = Items();
  {
    Server server(disk);
    Client client(server.port());
    ASSERT_EQ(client.Command(Push("list", items)).text_, "256");
    // Both normalized full ranges are metadata-only no-ops.
    EXPECT_EQ(client.Command({"LTRIM", "list", "0", "-1"}).text_, "OK");
    EXPECT_EQ(client.Command({"LTRIM", "list", "-99999", "99999"}).text_, "OK");
    EXPECT_EQ(client.Command({"LPUSHX", "missing", "x"}).text_, "0");
    EXPECT_EQ(client.Command({"RPUSHX", "missing", "x"}).text_, "0");
    EXPECT_EQ(client.Command({"LPUSH", "list", "a", "b"}).text_, "258");
    items.insert(items.begin(), {"b", "a"});
    EXPECT_EQ(client.Command({"RPUSHX", "list", "tail"}).text_, "259");
    items.push_back("tail");
    EXPECT_EQ(client.Command({"LPOP", "list"}).text_, "b");
    items.erase(items.begin());
    EXPECT_EQ(client.Command({"RPOP", "list"}).text_, "tail");
    items.pop_back();
    const auto pivot = items[128];
    EXPECT_EQ(
        client.Command({"LINSERT", "list", "BEFORE", pivot, "inserted"}).text_,
        "258");
    items.insert(items.begin() + 128, "inserted");
    EXPECT_EQ(client.Command({"LPOS", "list", "inserted"}).text_, "128");
    EXPECT_EQ(client.Command({"LINDEX", "list", "128"}).text_, "inserted");
    EXPECT_EQ(client.Command({"LREM", "list", "0", "inserted"}).text_, "1");
    items.erase(items.begin() + 128);
    EXPECT_EQ(client.Command({"LSET", "list", "128", "changed"}).text_, "OK");
    items[128] = "changed";
    EXPECT_EQ(client.Command({"LTRIM", "list", "10", "-11"}).text_, "OK");
    items = std::vector<std::string>(items.begin() + 10, items.end() - 10);
    EXPECT_EQ(client.Command({"LMOVE", "list", "list", "RIGHT", "LEFT"}).text_,
              items.back());
    std::rotate(items.begin(), items.end() - 1, items.end());
    EXPECT_EQ(client.Command({"RPOPLPUSH", "list", "list"}).text_,
              items.back());
    std::rotate(items.begin(), items.end() - 1, items.end());
    EXPECT_EQ(
        client.Command({"BLMOVE", "list", "list", "LEFT", "RIGHT", "1"}).text_,
        items.front());
    std::rotate(items.begin(), items.begin() + 1, items.end());
    auto popped = client.Command({"LMPOP", "1", "list", "LEFT", "COUNT", "2"});
    ASSERT_EQ(popped.items_.size(), 2);
    ASSERT_EQ(popped.items_[1].items_.size(), 2);
    EXPECT_EQ(popped.items_[1].items_[0].text_, items[0]);
    EXPECT_EQ(popped.items_[1].items_[1].text_, items[1]);
    items.erase(items.begin(), items.begin() + 2);
    popped =
        client.Command({"BLMPOP", "0", "1", "list", "RIGHT", "COUNT", "2"});
    ASSERT_EQ(popped.items_.size(), 2);
    EXPECT_EQ(popped.items_[1].items_[0].text_, items.back());
    items.resize(items.size() - 2);
    popped = client.Command({"BLPOP", "list", "1"});
    ASSERT_EQ(popped.items_.size(), 2);
    EXPECT_EQ(popped.items_[1].text_, items.front());
    items.erase(items.begin());
    popped = client.Command({"BRPOP", "list", "1"});
    ASSERT_EQ(popped.items_.size(), 2);
    EXPECT_EQ(popped.items_[1].text_, items.back());
    items.pop_back();
    const auto moved = items.front();
    EXPECT_EQ(
        client.Command({"LMOVE", "list", "destination", "LEFT", "RIGHT"}).text_,
        moved);
    items.erase(items.begin());
    ExpectList(client, "list", items);
    EXPECT_EQ(client.Command({"LINDEX", "destination", "0"}).text_, moved);
    EXPECT_EQ(client.Command({"LTRIM", "list", "1", "0"}).text_, "OK");
    EXPECT_EQ(client.Command({"EXISTS", "list"}).text_, "0");
    items = Items();
    items[0] = "recreated";
    EXPECT_EQ(client.Command(Push("list", items)).text_, "256");
    client.Durable();
    ASSERT_EQ(server.Wait(true), 0) << server.Log();
  }
  Server recovered(disk, 3);
  Client client(recovered.port());
  ExpectList(client, "list", items);
}

TEST(GroupedOrderedWriteE2e, LargeListItemUsesExtentsWithoutRewritingAllPages) {
  PrivateDisk disk;
  auto items = Items();
  items[128].assign(9 * 1024 * 1024, 'L');
  {
    Server server(disk);
    Client client(server.port());
    ASSERT_EQ(client.Command(Push("list", Items())).text_, "256");
    ASSERT_EQ(client.Command({"LSET", "list", "128", items[128]}).text_, "OK");
    ASSERT_EQ(client.Command({"LSET", "list", "129", "neighbor"}).text_, "OK");
    items[129] = "neighbor";
    EXPECT_EQ(client.Command({"LINDEX", "list", "128"}).text_, items[128]);
    client.Durable();
    ASSERT_EQ(server.Wait(true), 0) << server.Log();
  }
  Server recovered(disk, 3);
  Client client(recovered.port());
  ExpectList(client, "list", items);
}

TEST(GroupedOrderedWriteE2e, FailedListBatchCannotLeakIntoLaterExecCommand) {
#if !LAVIK_TEST_FAULTS_AVAILABLE
  GTEST_SKIP() << "requires Debug/fault command-local auxiliary hook";
#endif
  PrivateDisk disk;
  auto items = Items();
  {
    Server server(disk);
    Client client(server.port());
    ASSERT_EQ(client.Command(Push("list", items)).text_, "256");
    client.Durable();
    ASSERT_EQ(server.Wait(true), 0) << server.Log();
  }
  {
    Server server(disk, 2, {}, "list", false, 4);
    Client client(server.port());
    EXPECT_EQ(client.Command({"MULTI"}).text_, "OK");
    EXPECT_EQ(client.Command(Push("list", Items(512))).text_, "QUEUED");
    EXPECT_EQ(client.Command({"LSET", "list", "0", "survivor"}).text_,
              "QUEUED");
    auto result = client.Command({"EXEC"});
    ASSERT_EQ(result.items_.size(), 2);
    EXPECT_EQ(result.items_[0].kind_, '-');
    EXPECT_EQ(result.items_[1].text_, "OK");
    items[0] = "survivor";
    ExpectList(client, "list", items);
    client.Durable();
    ASSERT_EQ(server.Wait(true), 0) << server.Log();
  }
  Server recovered(disk, 3);
  Client client(recovered.port());
  ExpectList(client, "list", items);
}

std::vector<std::string> Zadd(std::string key,
                              const std::vector<std::string>& members,
                              unsigned first_score = 0) {
  std::vector<std::string> command{"ZADD", std::move(key)};
  for (std::size_t i = 0; i < members.size(); ++i) {
    command.push_back(std::to_string(first_score + i));
    command.push_back(members[i]);
  }
  return command;
}

TEST(GroupedOrderedWriteE2e, SortedSetPointUpdateOnlyRewritesNearbyPages) {
  PrivateDisk disk;
  const auto members = Items();
  {
    Server server(disk);
    Client client(server.port());
    ASSERT_EQ(client.Command(Zadd("zset", members)).text_, "256");
    client.Durable();
    ASSERT_EQ(server.Wait(true), 0) << server.Log();
  }
  const auto before = disk.Auxiliaries("zset");
  ASSERT_FALSE(before.empty());
  EXPECT_GT(before.rbegin()->second.size(), 3);
  {
    Server server(disk, 3);
    Client client(server.port());
    EXPECT_EQ(client.Command({"ZINCRBY", "zset", "0.25", members[128]}).text_,
              "128.25");
    EXPECT_EQ(client.Command({"ZRANK", "zset", members[128]}).text_, "128");
    client.Durable();
    ASSERT_EQ(server.Wait(true), 0) << server.Log();
  }
  const auto after = disk.Auxiliaries("zset");
  ASSERT_FALSE(after.empty());
  EXPECT_GT(after.rbegin()->first, before.rbegin()->first);
  EXPECT_LE(after.rbegin()->second.size(), 3);
  Server recovered(disk);
  Client client(recovered.port());
  EXPECT_EQ(client.Command({"ZSCORE", "zset", members[128]}).text_, "128.25");
  EXPECT_EQ(client.Command({"ZCARD", "zset"}).text_, "256");
  EXPECT_EQ(client.Command({"ZRANGE", "zset", "0", "-1"}).items_.size(), 256);
}

TEST(GroupedOrderedWriteE2e, SortedSetCrossEndMovesDoNotRewriteMiddlePages) {
  PrivateDisk disk;
  const auto members = Items(2048);
  {
    Server server(disk);
    Client client(server.port());
    ASSERT_EQ(client.Command(Zadd("zset", members)).text_, "2048");
    client.Durable();
    ASSERT_EQ(server.Wait(true), 0) << server.Log();
  }
  const auto before = disk.Auxiliaries("zset");
  ASSERT_FALSE(before.empty());
  ASSERT_GT(before.rbegin()->second.size(), 6);
  {
    Server server(disk, 3);
    Client client(server.port());
    EXPECT_EQ(client.Command({"ZINCRBY", "zset", "10000", members[0]}).text_,
              "10000");
    EXPECT_EQ(client.Command({"ZRANK", "zset", members[0]}).text_, "2047");
    auto first = client.Command({"ZRANGE", "zset", "0", "0"});
    ASSERT_EQ(first.items_.size(), 1);
    EXPECT_EQ(first.items_[0].text_, members[1]);
    client.Durable();
    ASSERT_EQ(server.Wait(true), 0) << server.Log();
  }
  const auto at_tail = disk.Auxiliaries("zset");
  ASSERT_FALSE(at_tail.empty());
  EXPECT_GT(at_tail.rbegin()->first, before.rbegin()->first);
  EXPECT_LE(at_tail.rbegin()->second.size(), 6);
  {
    Server server(disk);
    Client client(server.port());
    EXPECT_EQ(client.Command({"ZRANK", "zset", members[0]}).text_, "2047");
    EXPECT_EQ(client.Command({"ZINCRBY", "zset", "-20000", members[0]}).text_,
              "-10000");
    EXPECT_EQ(client.Command({"ZRANK", "zset", members[0]}).text_, "0");
    client.Durable();
    ASSERT_EQ(server.Wait(true), 0) << server.Log();
  }
  const auto at_head = disk.Auxiliaries("zset");
  ASSERT_FALSE(at_head.empty());
  EXPECT_GT(at_head.rbegin()->first, at_tail.rbegin()->first);
  EXPECT_LE(at_head.rbegin()->second.size(), 6);
  Server recovered(disk, 3);
  Client client(recovered.port());
  auto range = client.Command({"ZRANGE", "zset", "0", "-1"});
  ASSERT_EQ(range.items_.size(), members.size());
  for (std::size_t i = 0; i < members.size(); ++i)
    EXPECT_EQ(range.items_[i].text_, members[i]);
  EXPECT_EQ(client.Command({"ZSCORE", "zset", members[0]}).text_, "-10000");
}

TEST(GroupedOrderedWriteE2e, ExpirationOnlyChangesRootsForAllCollectionTypes) {
  PrivateDisk disk;
  const auto members = Items();
  const std::vector<std::string> keys{"hash", "set", "list", "zset"};
  {
    Server server(disk);
    Client client(server.port());
    std::vector<std::string> hash{"HSET", "hash"};
    std::vector<std::string> set{"SADD", "set"};
    for (const auto& member : members) {
      hash.insert(hash.end(), {member, "value"});
      set.push_back(member);
    }
    ASSERT_EQ(client.Command(hash).text_, "256");
    ASSERT_EQ(client.Command(set).text_, "256");
    ASSERT_EQ(client.Command(Push("list", members)).text_, "256");
    ASSERT_EQ(client.Command(Zadd("zset", members)).text_, "256");
    client.Durable();
    ASSERT_EQ(server.Wait(true), 0) << server.Log();
  }
  using Records = decltype(disk.Auxiliaries("hash"));
  std::map<std::string, Records> before;
  for (const auto& key : keys) {
    before[key] = disk.Auxiliaries(key);
    ASSERT_FALSE(before[key].empty()) << key;
  }
  const auto deadline =
      std::chrono::duration_cast<std::chrono::milliseconds>(
          (std::chrono::system_clock::now() + 1h).time_since_epoch())
          .count();
  {
    Server server(disk, 3);
    Client client(server.port());
    for (const auto& key : keys) {
      EXPECT_EQ(client.Command({"EXPIRE", key, "3600"}).text_, "1") << key;
      EXPECT_GT(std::stoll(client.Command({"PTTL", key}).text_), 0) << key;
      EXPECT_EQ(client.Command({"PERSIST", key}).text_, "1") << key;
      EXPECT_EQ(client.Command({"PTTL", key}).text_, "-1") << key;
      EXPECT_EQ(
          client.Command({"PEXPIREAT", key, std::to_string(deadline)}).text_,
          "1")
          << key;
    }
    client.Durable();
    ASSERT_EQ(server.Wait(true), 0) << server.Log();
  }
  for (const auto& key : keys)
    EXPECT_EQ(disk.Auxiliaries(key), before.at(key)) << key;
  Server recovered(disk);
  Client client(recovered.port());
  for (const auto& key : keys) {
    EXPECT_EQ(client.Command({"PEXPIRETIME", key}).text_,
              std::to_string(deadline))
        << key;
    EXPECT_GT(std::stoll(client.Command({"PTTL", key}).text_), 0) << key;
  }
  EXPECT_EQ(client.Command({"HGET", "hash", members[0]}).text_, "value");
  EXPECT_EQ(client.Command({"SISMEMBER", "set", members[0]}).text_, "1");
  EXPECT_EQ(client.Command({"LINDEX", "list", "0"}).text_, members[0]);
  EXPECT_EQ(client.Command({"ZSCORE", "zset", members[0]}).text_, "0");
}

class GroupedFullDiskExpirationE2e
    : public ::testing::TestWithParam<std::tuple<ValueType, bool>> {};

TEST_P(GroupedFullDiskExpirationE2e, ReclaimsGraphAndRecovers) {
  const auto [type, indirect_key] = GetParam();
  // Inline groups occupy the only foreground block on the minimum device.
  // Oversized groups instead consume two value extents each; their indirect
  // parent keys share one additional dedicated key block. UUID dependencies
  // survive until the referencing transaction record block retires.
  // Indexed Sorted Sets persist the member in two graphs. Keep inline bytes
  // per key unchanged, and give that case its six extra extent blocks;
  // the final 1 MiB/9 MiB SET below must still prove the device is actually
  // full.
  const bool indexed = type == ValueType::kSortedSet;
  PrivateDisk disk((indirect_key ? (indexed ? 184ULL : 136ULL) : 80ULL) * 1024 *
                   1024);
  disk.PreserveOnFailure();
  const std::string member(
      indirect_key ? 9 * 1024 * 1024 : (indexed ? 512 : 1024) * 1024, 'v');
  absl::StatusOr<std::string> compact;
  if (type == ValueType::kHash || type == ValueType::kSet) {
    HashValue value;
    value.entries_.push_back(
        {.field_ = type == ValueType::kHash ? "f" : member,
         .value_ = type == ValueType::kHash ? member : ""});
    compact = EncodeHashValue(value);
  } else {
    const std::vector<OrderedCollectionEntry> entries{{.value_ = member}};
    compact = EncodeOrderedCompactValue(type == ValueType::kList
                                            ? OrderedCollectionKind::kList
                                            : OrderedCollectionKind::kSortedSet,
                                        entries);
  }
  ASSERT_TRUE(compact.ok()) << compact.status();
  auto dump = lavik::rdb::EncodeDump(RawValue{.encoded_ = std::move(*compact),
                                              .logical_size_ = 1,
                                              .value_type_ = type});
  ASSERT_TRUE(dump.ok()) << dump.status();
  std::vector<std::string> expired_keys;
  const auto key_count = indirect_key ? 3 : 7;
  for (int i = 0; i < key_count; ++i) {
    auto key = "expiring:" + std::to_string(i);
    if (indirect_key) key.resize(32 * 1024, 'k');
    expired_keys.push_back(std::move(key));
  }
  const std::string replacement = indirect_key ? member : "space reclaimed";
  {
    Server server(disk, 1);
    server.PreserveOnFailure();
    Client client(server.port());
    ASSERT_EQ(
        client.Command({"CONFIG", "SET", "tx-cleaner-cooldown-ms", "0"}).text_,
        "OK");
    const auto deadline =
        std::chrono::duration_cast<std::chrono::milliseconds>(
            (std::chrono::system_clock::now() + 10s).time_since_epoch())
            .count();
    for (std::size_t i = 0; i < expired_keys.size(); ++i) {
      const auto& key = expired_keys[i];
      // RESTORE creates a grouped root with its final TTL in one publication.
      // Adding TTL afterward would create a shielding successor, which must
      // never take the full-disk, non-durable expiration escape valve.
      const auto started = std::chrono::steady_clock::now();
      try {
        ASSERT_EQ(client
                      .Command({"RESTORE", key, std::to_string(deadline), *dump,
                                "ABSTTL"})
                      .text_,
                  "OK");
      } catch (const std::exception& error) {
        // The client exception otherwise loses the restore ordinal and the
        // live worker state when Server unwinds. Do not send another command
        // to a potentially stalled worker while collecting failure evidence.
        const auto elapsed =
            std::chrono::duration_cast<std::chrono::milliseconds>(
                std::chrono::steady_clock::now() - started)
                .count();
        server.RecordDiagnostics(
            "full-disk RESTORE failed",
            "restore_index=" + std::to_string(i) +
                " key_count=" + std::to_string(expired_keys.size()) +
                " key_bytes=" + std::to_string(key.size()) +
                " elapsed_ms=" + std::to_string(elapsed));
        FAIL() << error.what() << '\n' << server.Log();
      }
    }
    ASSERT_EQ(client.Command({"MULTI"}).text_, "OK");
    ASSERT_EQ(
        client
            .Command({"SET", "cannot-fit",
                      indirect_key ? member : std::string(1024 * 1024, 'v')})
            .text_,
        "QUEUED");
    const auto exhausted = client.Command({"EXEC"});
    ASSERT_EQ(exhausted.items_.size(), 1);
    ASSERT_EQ(exhausted.items_[0].kind_, '-');
    ASSERT_NE(exhausted.items_[0].text_.find("out of disk space"),
              std::string::npos);
    std::vector<std::string> exists{"EXISTS"};
    exists.insert(exists.end(), expired_keys.begin(), expired_keys.end());
    ASSERT_EQ(client.Command(exists).text_, std::to_string(key_count));

    const auto expiry_timeout = std::chrono::steady_clock::now() + 20s;
    while (client.Command({"DBSIZE"}).text_ != "0" &&
           std::chrono::steady_clock::now() < expiry_timeout) {
      (void)client.Command(exists);  // Also exercise lazy candidate enqueueing.
      std::this_thread::sleep_for(20ms);
    }
    ASSERT_EQ(client.Command({"DBSIZE"}).text_, "0") << server.Log();
    ASSERT_EQ(client.Command(exists).text_, "0");

    ASSERT_EQ(
        client.Command({"CONFIG", "SET", "tx-cleaner-cooldown-ms", "1"}).text_,
        "OK");
    const auto stat = [](const std::string& info, std::string_view name) {
      const auto offset = info.find(std::string(name) + ':');
      Check(offset != std::string::npos, "missing cleaner statistic");
      return std::stoull(info.substr(offset + name.size() + 1));
    };
    std::string stats;
    const auto reclaim_timeout = std::chrono::steady_clock::now() + 10s;
    do {
      stats = client.Command({"INFO", "STATS"}).text_;
      if (stat(stats, "tx_cleaner_retired_blocks") != 0) break;
      std::this_thread::sleep_for(20ms);
    } while (std::chrono::steady_clock::now() < reclaim_timeout);
    ASSERT_GT(stat(stats, "tx_cleaner_retired_blocks"), 0)
        << stats << server.Log();
    ASSERT_EQ(stat(stats, "tx_cleaner_failures"), 0) << stats << server.Log();

    // Extent debt settles asynchronously after its source block retires.
    Reply written;
    const auto write_timeout = std::chrono::steady_clock::now() + 10s;
    do {
      written = client.Command({"SET", "after-expiry", replacement});
      if (written.text_ == "OK") break;
      ASSERT_NE(written.text_.find("out of disk space"), std::string::npos)
          << written.text_ << server.Log();
      std::this_thread::sleep_for(20ms);
    } while (std::chrono::steady_clock::now() < write_timeout);
    ASSERT_EQ(written.text_, "OK") << server.Log();
    client.Durable();
    ASSERT_EQ(server.Wait(true), 0) << server.Log();
  }
  Server recovered(disk, 2);
  recovered.PreserveOnFailure();
  Client client(recovered.port());
  EXPECT_EQ(client.Command({"DBSIZE"}).text_, "1");
  for (const auto& key : expired_keys)
    EXPECT_EQ(client.Command({"EXISTS", key}).text_, "0");
  EXPECT_EQ(client.Command({"GET", "after-expiry"}).text_, replacement);
  ASSERT_EQ(recovered.Wait(true), 0) << recovered.Log();
}

INSTANTIATE_TEST_SUITE_P(
    AllTypes, GroupedFullDiskExpirationE2e,
    ::testing::Combine(::testing::Values(ValueType::kHash, ValueType::kSet,
                                         ValueType::kList,
                                         ValueType::kSortedSet),
                       ::testing::Bool()),
    [](const ::testing::TestParamInfo<GroupedFullDiskExpirationE2e::ParamType>&
           info) {
      const auto type = std::get<0>(info.param);
      const auto indirect = std::get<1>(info.param);
      std::string name = type == ValueType::kHash   ? "Hash"
                         : type == ValueType::kSet  ? "Set"
                         : type == ValueType::kList ? "List"
                                                    : "SortedSet";
      return name + (indirect ? "Indirect" : "Inline");
    });

TEST(GroupedOrderedWriteE2e, SortedSetRemovalPopAndStoreCommandSurface) {
  PrivateDisk disk;
  const auto members = Items();
  {
    Server server(disk);
    Client client(server.port());
    ASSERT_EQ(client.Command(Zadd("zset", members)).text_, "256");
    EXPECT_EQ(client.Command({"ZADD", "zset", "NX", "99", members[0]}).text_,
              "0");
    EXPECT_EQ(
        client.Command({"ZADD", "zset", "XX", "CH", "0.5", members[0]}).text_,
        "1");
    EXPECT_EQ(client.Command({"ZREM", "zset", members[0]}).text_, "1");
    EXPECT_EQ(client.Command({"ZREMRANGEBYSCORE", "zset", "1", "3"}).text_,
              "3");
    EXPECT_EQ(client.Command({"ZREMRANGEBYRANK", "zset", "0", "1"}).text_, "2");
    auto popped = client.Command({"ZPOPMIN", "zset", "2"});
    ASSERT_EQ(popped.items_.size(), 4);
    EXPECT_EQ(popped.items_[0].text_, members[6]);
    EXPECT_EQ(popped.items_[2].text_, members[7]);
    popped = client.Command({"ZPOPMAX", "zset", "2"});
    ASSERT_EQ(popped.items_.size(), 4);
    EXPECT_EQ(popped.items_[0].text_, members[255]);
    EXPECT_EQ(popped.items_[2].text_, members[254]);
    EXPECT_EQ(client.Command({"ZCARD", "zset"}).text_, "246");
    EXPECT_EQ(client.Command({"ZCOUNT", "zset", "8", "10"}).text_, "3");
    auto range =
        client.Command({"ZRANGE", "zset", "8", "10", "BYSCORE", "WITHSCORES"});
    ASSERT_EQ(range.items_.size(), 6);
    EXPECT_EQ(range.items_[0].text_, members[8]);
    EXPECT_EQ(client.Command({"ZUNIONSTORE", "union", "1", "zset"}).text_,
              "246");
    EXPECT_EQ(
        client.Command({"ZINTERSTORE", "intersection", "2", "zset", "union"})
            .text_,
        "246");
    EXPECT_EQ(client.Command({"ZSCORE", "intersection", members[8]}).text_,
              "16");
    EXPECT_EQ(client.Command({"ZDIFFSTORE", "difference", "2", "zset", "union"})
                  .text_,
              "0");
    client.Durable();
    ASSERT_EQ(server.Wait(true), 0) << server.Log();
  }
  Server recovered(disk, 3);
  Client client(recovered.port());
  EXPECT_EQ(client.Command({"ZCARD", "zset"}).text_, "246");
  EXPECT_EQ(client.Command({"ZCARD", "union"}).text_, "246");
  EXPECT_EQ(client.Command({"ZSCORE", "intersection", members[8]}).text_, "16");
  EXPECT_EQ(client.Command({"EXISTS", "difference"}).text_, "0");
}

TEST(GroupedOrderedWriteE2e,
     SortedSetPopReusesTiedPagesAndRecoversBothIndexes) {
  PrivateDisk disk;
  auto members = Items();
  std::sort(members.begin(), members.end());
  {
    Server server(disk);
    Client client(server.port());
    std::vector<std::string> command{"ZADD", "tied"};
    for (const auto& member : members) {
      command.push_back("7");
      command.push_back(member);
    }
    ASSERT_EQ(client.Command(command).text_, "256");
    // Equal scores span pages. Exercise both bounded probe reuse and its
    // read fallback, still checking exact members in the prefix index.
    for (const auto& operation : {"ZPOPMIN", "ZPOPMAX"}) {
      auto popped = client.Command({operation, "tied", "70"});
      ASSERT_EQ(popped.items_.size(), 140) << popped.text_;
      for (std::size_t i = 0; i < 70; ++i) {
        const auto at = std::string_view(operation) == "ZPOPMIN"
                            ? i
                            : members.size() - 1 - i;
        EXPECT_EQ(popped.items_[2 * i].text_, members[at]);
        EXPECT_EQ(popped.items_[2 * i + 1].text_, "7");
        EXPECT_EQ(client.Command({"ZSCORE", "tied", members[at]}).text_, "-1");
      }
      if (std::string_view(operation) == "ZPOPMIN")
        members.erase(members.begin(), members.begin() + 70);
      else
        members.resize(members.size() - 70);
    }
    client.Durable();
    ASSERT_EQ(server.Wait(true), 0) << server.Log();
  }
  Server recovered(disk, 3);
  Client client(recovered.port());
  const auto range = client.Command({"ZRANGE", "tied", "0", "-1"});
  ASSERT_EQ(range.items_.size(), members.size());
  for (std::size_t i = 0; i < members.size(); ++i) {
    EXPECT_EQ(range.items_[i].text_, members[i]);
    EXPECT_EQ(client.Command({"ZRANK", "tied", members[i]}).text_,
              std::to_string(i));
  }
}

TEST(GroupedOrderedWriteE2e, LargeSortedSetMemberUsesExtents) {
  PrivateDisk disk;
  const auto members = Items();
  const std::string huge(9 * 1024 * 1024, 'M');
  {
    Server server(disk);
    Client client(server.port());
    ASSERT_EQ(client.Command(Zadd("zset", members)).text_, "256");
    EXPECT_EQ(client.Command({"ZADD", "zset", "128.5", huge}).text_, "1");
    const auto score = client.Command({"ZINCRBY", "zset", "0.1", members[128]});
    ASSERT_EQ(score.kind_, '$') << score.text_;
    EXPECT_NEAR(std::stod(score.text_), 128.1, 0.0000001);
    EXPECT_EQ(client.Command({"ZRANK", "zset", huge}).text_, "129");
    client.Durable();
    ASSERT_EQ(server.Wait(true), 0) << server.Log();
  }
  Server recovered(disk, 3);
  Client client(recovered.port());
  EXPECT_EQ(client.Command({"ZSCORE", "zset", huge}).text_, "128.5");
  auto range = client.Command({"ZRANGEBYSCORE", "zset", "128.5", "128.5"});
  ASSERT_EQ(range.items_.size(), 1);
  EXPECT_EQ(range.items_[0].text_, huge);
  EXPECT_EQ(client.Command({"ZCARD", "zset"}).text_, "257");
}

TEST(GroupedOrderedWriteE2e, GeoUsesGroupedSortedSetAndStoreSurvivesRecovery) {
  PrivateDisk disk;
  const auto members = Items();
  {
    Server server(disk);
    Client client(server.port());
    std::vector<std::string> insert{"GEOADD", "geo"};
    for (std::size_t i = 0; i < members.size(); ++i) {
      insert.push_back(std::to_string(10.0 + (i % 10) * 0.01));
      insert.push_back(std::to_string(20.0 + (i / 10) * 0.01));
      insert.push_back(members[i]);
    }
    ASSERT_EQ(client.Command(insert).text_, "256");
    auto positions = client.Command({"GEOPOS", "geo", members[0]});
    ASSERT_EQ(positions.items_.size(), 1);
    ASSERT_EQ(positions.items_[0].items_.size(), 2);
    EXPECT_NEAR(std::stod(positions.items_[0].items_[0].text_), 10, 0.00001);
    EXPECT_NEAR(std::stod(positions.items_[0].items_[1].text_), 20, 0.00001);
    auto search = client.Command({"GEOSEARCH", "geo", "FROMMEMBER", members[0],
                                  "BYRADIUS", "100", "km", "COUNT", "5"});
    EXPECT_EQ(search.items_.size(), 5);
    EXPECT_EQ(client
                  .Command({"GEOSEARCHSTORE", "nearby", "geo", "FROMMEMBER",
                            members[0], "BYRADIUS", "100", "km"})
                  .text_,
              "256");
    client.Durable();
    ASSERT_EQ(server.Wait(true), 0) << server.Log();
  }
  ASSERT_FALSE(disk.Auxiliaries("geo").empty());
  Server recovered(disk, 3);
  Client client(recovered.port());
  EXPECT_EQ(client.Command({"ZCARD", "geo"}).text_, "256");
  EXPECT_EQ(client.Command({"ZCARD", "nearby"}).text_, "256");
  EXPECT_EQ(client.Command({"GEOPOS", "nearby", members[0]}).items_.size(), 1);
}

TEST(GroupedOrderedWriteE2e,
     FailedSortedSetBatchCannotLeakIntoLaterExecCommand) {
#if !LAVIK_TEST_FAULTS_AVAILABLE
  GTEST_SKIP() << "requires Debug/fault command-local auxiliary hook";
#endif
  PrivateDisk disk;
  const auto members = Items();
  {
    Server server(disk);
    Client client(server.port());
    ASSERT_EQ(client.Command(Zadd("zset", members)).text_, "256");
    client.Durable();
    ASSERT_EQ(server.Wait(true), 0) << server.Log();
  }
  {
    Server server(disk, 2, {}, "zset", false, 4);
    Client client(server.port());
    auto extra = Items(512);
    for (auto& member : extra) member.append("-new");
    EXPECT_EQ(client.Command({"MULTI"}).text_, "OK");
    EXPECT_EQ(client.Command(Zadd("zset", extra, 1000)).text_, "QUEUED");
    EXPECT_EQ(client.Command({"ZINCRBY", "zset", "0.25", members[0]}).text_,
              "QUEUED");
    auto result = client.Command({"EXEC"});
    ASSERT_EQ(result.items_.size(), 2);
    EXPECT_EQ(result.items_[0].kind_, '-');
    EXPECT_EQ(result.items_[1].text_, "0.25");
    EXPECT_EQ(client.Command({"ZCARD", "zset"}).text_, "256");
    client.Durable();
    ASSERT_EQ(server.Wait(true), 0) << server.Log();
  }
  Server recovered(disk, 3);
  Client client(recovered.port());
  EXPECT_EQ(client.Command({"ZCARD", "zset"}).text_, "256");
  EXPECT_EQ(client.Command({"ZSCORE", "zset", members[0]}).text_, "0.25");
}

class GroupedSortedSetCrashE2e : public testing::TestWithParam<const char*> {};

TEST_P(GroupedSortedSetCrashE2e, InterruptedSortedSetBatchKeepsPreviousValue) {
#if !LAVIK_TEST_FAULTS_AVAILABLE
  GTEST_SKIP() << "requires Debug/fault crash hooks";
#endif
  PrivateDisk disk;
  const auto members = Items();
  {
    Server server(disk);
    Client client(server.port());
    ASSERT_EQ(client.Command(Zadd("zset", members)).text_, "256");
    client.Durable();
    ASSERT_EQ(server.Wait(true), 0) << server.Log();
  }
  {
    Server server(disk, 2, GetParam());
    Client client(server.port());
    EXPECT_EQ(client.Command({"MULTI"}).text_, "OK");
    if (std::string_view(GetParam()) == "group-extents-durable-before-record") {
      EXPECT_EQ(client
                    .Command({"ZADD", "zset", "128.5",
                              std::string(9 * 1024 * 1024, 'X')})
                    .text_,
                "QUEUED");
    } else {
      EXPECT_EQ(client.Command({"ZINCRBY", "zset", "0.25", members[128]}).text_,
                "QUEUED");
    }
    EXPECT_THROW(client.Command({"EXEC"}), std::runtime_error);
    EXPECT_EQ(server.Wait(), 86) << server.Log();
  }
  Server recovered(disk, 3);
  Client client(recovered.port());
  EXPECT_EQ(client.Command({"ZCARD", "zset"}).text_, "256");
  EXPECT_EQ(client.Command({"ZSCORE", "zset", members[128]}).text_, "128");
}

INSTANTIATE_TEST_SUITE_P(
    BatchWindows, GroupedSortedSetCrashE2e,
    testing::Values("group-batch-before-root",
                    "group-root-staged-before-batch-decision",
                    "group-batch-durable-before-outer-decision",
                    "group-extents-durable-before-record"));

class GroupedListCrashE2e : public testing::TestWithParam<const char*> {};

TEST_P(GroupedListCrashE2e, InterruptedListBatchRestoresCompletePreviousValue) {
#if !LAVIK_TEST_FAULTS_AVAILABLE
  GTEST_SKIP() << "requires Debug/fault crash hooks";
#endif
  PrivateDisk disk;
  const auto items = Items();
  {
    Server server(disk);
    Client client(server.port());
    ASSERT_EQ(client.Command(Push("list", items)).text_, "256");
    client.Durable();
    ASSERT_EQ(server.Wait(true), 0) << server.Log();
  }
  {
    Server server(disk, 2, GetParam());
    Client client(server.port());
    EXPECT_EQ(client.Command({"MULTI"}).text_, "OK");
    const std::string replacement =
        std::string_view(GetParam()) == "group-extents-durable-before-record"
            ? std::string(9 * 1024 * 1024, 'X')
            : "uncommitted";
    EXPECT_EQ(client.Command({"LSET", "list", "128", replacement}).text_,
              "QUEUED");
    EXPECT_THROW(client.Command({"EXEC"}), std::runtime_error);
    EXPECT_EQ(server.Wait(), 86) << server.Log();
  }
  Server recovered(disk, 3);
  Client client(recovered.port());
  ExpectList(client, "list", items);
}

INSTANTIATE_TEST_SUITE_P(
    BatchWindows, GroupedListCrashE2e,
    testing::Values("group-batch-before-root",
                    "group-root-staged-before-batch-decision",
                    "group-batch-durable-before-outer-decision",
                    "group-extents-durable-before-record"));

}  // namespace

int main(int argc, char** argv) {
  testing::InitGoogleTest(&argc, argv);
  // CMake discovery lists cases without a server argument. Listing never
  // enters a fixture or creates storage; actual runs still require a server.
  if (GTEST_FLAG_GET(list_tests)) return RUN_ALL_TESTS();
  if (argc != 2) return 2;
  grouped_e2e::server_binary = argv[1];
  return RUN_ALL_TESTS();
}
