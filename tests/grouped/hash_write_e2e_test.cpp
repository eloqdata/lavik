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

#include <cerrno>
#include <future>
#include <memory>
#include <optional>

#include "absl/cleanup/cleanup.h"
#include "lavik/storage/detail/grouped/hash.h"
#include "write_e2e_support.h"

namespace {
using namespace grouped_e2e;

std::vector<std::string> HashCommand(std::string key, char value = 'v') {
  std::vector<std::string> args{"HSET", std::move(key)};
  for (unsigned i = 0; i < 256; ++i) {
    args.push_back("field" + std::to_string(i));
    args.emplace_back(128, value);
  }
  return args;
}

struct HashDiskLayout {
  GroupedHashRoot root_;
  bool empty_tail_ = false;
  std::vector<GroupedRecordId> leaves_;
};

TEST(CompactHashWriteE2e, ColdUpdateKeepsCompactEncodingAndRecovers) {
  PrivateDisk disk;
  {
    Server server(disk, 1);
    Client client(server.port());
    ASSERT_EQ(
        client.Command({"HSET", "compact", "a", "old", "b", "keep"}).text_,
        "2");
    client.Durable();
    ASSERT_EQ(server.Wait(true), 0) << server.Log();
  }
  {
    Server server(disk, 1);
    Client client(server.port());
    // Update before any read warms the recovered payload; grow one value,
    // preserve an untouched field, and append a new field in the same edit.
    ASSERT_EQ(
        client.Command({"HSET", "compact", "a", "replacement", "new", "added"})
            .text_,
        "1");
    client.Durable();
    ASSERT_EQ(server.Wait(true), 0) << server.Log();
  }
  EXPECT_TRUE(disk.Auxiliaries("compact").empty());
  Server server(disk, 1);
  Client client(server.port());
  EXPECT_EQ(client.Command({"HLEN", "compact"}).text_, "3");
  EXPECT_EQ(client.Command({"HGET", "compact", "a"}).text_, "replacement");
  EXPECT_EQ(client.Command({"HGET", "compact", "b"}).text_, "keep");
  EXPECT_EQ(client.Command({"HGET", "compact", "new"}).text_, "added");
  ASSERT_EQ(server.Wait(true), 0) << server.Log();
}

TEST(GroupedHashWriteE2e, ConcurrentLocalAndExecWritesRecover) {
  PrivateDisk disk;
  disk.PreserveOnFailure();
  constexpr unsigned kWriters = 8;
  constexpr unsigned kUpdates = 64;
  const std::string large_member(17000, 'm');
  {
    // Stress shared commit batches and EXEC coordinators on different workers.
    // The gated tests below separately establish dependency-wait ordering.
    Server server(disk, 3, {}, {}, false, 2, "1G", {}, {}, 100);
    server.PreserveOnFailure();
    std::vector<std::future<void>> writers;
    for (unsigned writer = 0; writer < kWriters; ++writer) {
      writers.push_back(std::async(std::launch::async, [&, writer] {
        Client client(server.port());
        const auto hash = "wake-hash-" + std::to_string(writer);
        const auto set = "wake-set-" + std::to_string(writer);
        Check(client.Command(HashCommand(hash)).text_ == "256", "seed Hash");
        Check(client.Command({"SADD", set, large_member}).text_ == "1",
              "seed Set");
        for (unsigned i = 0; i < kUpdates; ++i) {
          const auto value = std::to_string(i);
          if (i % 8 == 0) {
            Check(client.Command({"MULTI"}).text_ == "OK", "begin EXEC");
            Check(client.Command({"HSET", hash, "counter", "exec-" + value})
                          .text_ == "QUEUED",
                  "queue Hash update");
            Check(client.Command({"SADD", set, "exec-" + value}).text_ ==
                      "QUEUED",
                  "queue Set update");
            Check(client.Command({"EXEC"}).kind_ == '*', "finish EXEC");
          }
          Check(client.Command({"HSET", hash, "counter", value}).kind_ == ':',
                "standalone Hash successor");
          Check(client.Command({"SADD", set, value}).kind_ == ':',
                "standalone Set successor");
          if (i % 8 == 0)
            Check(client.Command({"SREM", set, "exec-" + value}).text_ == "1",
                  "remove EXEC member");
          if (i != 0)
            Check(client.Command({"SREM", set, std::to_string(i - 1)}).text_ ==
                      "1",
                  "Set removal successor");
        }
        client.Durable();
      }));
    }
    for (auto& writer : writers) writer.get();
    ASSERT_EQ(server.Wait(true), 0) << server.Log();
  }
  Server recovered(disk, 2);
  Client client(recovered.port());
  for (unsigned writer = 0; writer < kWriters; ++writer) {
    const auto hash = "wake-hash-" + std::to_string(writer);
    const auto set = "wake-set-" + std::to_string(writer);
    EXPECT_EQ(client.Command({"HLEN", hash}).text_, "257");
    EXPECT_EQ(client.Command({"HGET", hash, "counter"}).text_,
              std::to_string(kUpdates - 1));
    EXPECT_EQ(client.Command({"SCARD", set}).text_, "2");
    EXPECT_EQ(client.Command({"SISMEMBER", set, large_member}).text_, "1");
    EXPECT_EQ(
        client.Command({"SISMEMBER", set, std::to_string(kUpdates - 1)}).text_,
        "1");
  }
}

std::uint64_t StatsCounter(Client& client, const std::string& name) {
  const auto info = client.Command({"INFO", "STATS"}).text_;
  const auto at = info.find(name + ":");
  Check(at != std::string::npos, "missing counter " + name);
  return std::stoull(info.substr(at + name.size() + 1));
}

TEST(GroupedHashWriteE2e, TransactionCommandsShareCommitBatches) {
#if !LAVIK_TEST_FAULTS_AVAILABLE
  GTEST_SKIP() << "requires a deterministic commit queue pause";
#endif
  constexpr unsigned kUpdates = 300;
  const std::string large(17000, 'm');
  PrivateDisk disk;
  disk.PreserveOnFailure();
  const auto check = [&](Client& client) {
    for (const std::string id : {"exec", "eval"}) {
      SCOPED_TRACE(id);
      EXPECT_EQ(client.Command({"HLEN", "hash-" + id}).text_,
                std::to_string(256 + kUpdates));
      EXPECT_EQ(client.Command({"SCARD", "set-" + id}).text_,
                std::to_string(1 + kUpdates));
      const auto list = client.Command({"LRANGE", "list-" + id, "1", "-1"});
      ASSERT_EQ(list.items_.size(), kUpdates);
      for (unsigned i = 0; i < kUpdates; ++i)
        ASSERT_EQ(list.items_[i].text_, std::to_string(i));
    }
  };
  const std::filesystem::path pause = disk.path() + ".pause";
  absl::Cleanup release = [&] { std::filesystem::remove(pause); };
  {
    ScopedEnvironment gate("LAVIK_TX_COMMIT_TEST_GATE", disk.path().c_str());
    Server server(disk, 3, {}, {}, false, 2);
    Client client(server.port());
    for (const std::string id : {"exec", "eval"}) {
      Check(client.Command(HashCommand("hash-" + id)).text_ == "256", "Hash");
      Check(client.Command({"SADD", "set-" + id, large}).text_ == "1", "Set");
      Check(client.Command({"RPUSH", "list-" + id, large}).text_ == "1",
            "List");
    }
    client.Durable();
    const auto commits = StatsCounter(client, "tx_commit_batch_transactions");
    const auto batches = StatsCounter(client, "tx_commit_batches");
    // No commit can finish while the queues are held, so neither transaction
    // waits for one of its commands. The keys belong to different workers, so
    // the decision of the transaction depends on batches of its own worker and
    // of others.
    std::ofstream(pause).close();
    ASSERT_EQ(client.Command({"MULTI"}).text_, "OK");
    for (unsigned i = 0; i < kUpdates; ++i) {
      const auto value = std::to_string(i);
      ASSERT_EQ(client.Command({"HSET", "hash-exec", "n" + value, value}).text_,
                "QUEUED");
      ASSERT_EQ(client.Command({"SADD", "set-exec", value}).text_, "QUEUED");
      ASSERT_EQ(client.Command({"RPUSH", "list-exec", value}).text_, "QUEUED");
    }
    ASSERT_EQ(client.Command({"EXEC"}).items_.size(), 3 * kUpdates);
    ASSERT_EQ(client
                  .Command({"EVAL",
                            "for i=0,ARGV[1]-1 do "
                            "redis.call('HSET',KEYS[1],'n'..i,i) "
                            "redis.call('SADD',KEYS[2],i) "
                            "redis.call('RPUSH',KEYS[3],i) end return 1",
                            "3", "hash-eval", "set-eval", "list-eval",
                            std::to_string(kUpdates)})
                  .text_,
              "1");
    EXPECT_EQ(StatsCounter(client, "storage_tx_commits_pending"),
              6 * kUpdates + 2);
    std::filesystem::remove(pause);
    client.Durable();
    EXPECT_EQ(StatsCounter(client, "tx_commit_batch_transactions") - commits,
              2);
    // The queues take many commits at once, which share the waits for the disk.
    EXPECT_LT(StatsCounter(client, "tx_commit_batches") - batches, 20);
    check(client);
    // The end of this scope kills the server.
  }
  Server recovered(disk, 2);
  Client client(recovered.port());
  check(client);
}

// Each worker's commit queue holds batches of transactions that another worker
// coordinates, and the reverse. The queues must not wait for each other.
TEST(GroupedHashWriteE2e, TransactionsAcrossWorkersKeepCommitting) {
  constexpr unsigned kWriters = 8;
  constexpr unsigned kUpdates = 40;
  constexpr unsigned kKeys = 8;
  const std::string large(17000, 'm');
  const auto key = [](unsigned writer, unsigned index) {
    return "cross-" + std::to_string(writer) + "-" +
           std::to_string(index % kKeys);
  };
  PrivateDisk disk;
  disk.PreserveOnFailure();
  {
    Server server(disk, 2);
    server.PreserveOnFailure();
    std::vector<std::future<void>> writers;
    for (unsigned writer = 0; writer < kWriters; ++writer) {
      writers.push_back(std::async(std::launch::async, [&, writer] {
        Client client(server.port());
        for (unsigned i = 0; i < kKeys; ++i)
          Check(
              client.Command({"HSET", key(writer, i), "large", large}).text_ ==
                  "1",
              "seed Hash");
        for (unsigned i = 0; i < kUpdates; ++i) {
          Check(client.Command({"MULTI"}).text_ == "OK", "begin EXEC");
          for (unsigned j = 0; j < 4; ++j)
            Check(client.Command({"HSET", key(writer, i + j), "last",
                                  std::to_string(i)})
                          .text_ == "QUEUED",
                  "queue Hash update");
          Check(client.Command({"EXEC"}).items_.size() == 4, "finish EXEC");
        }
        client.Durable();
      }));
    }
    for (auto& writer : writers) writer.get();
    ASSERT_EQ(server.Wait(true), 0) << server.Log();
  }
  Server recovered(disk, 2);
  Client client(recovered.port());
  for (unsigned writer = 0; writer < kWriters; ++writer)
    for (unsigned j = 0; j < 4; ++j)
      EXPECT_EQ(
          client.Command({"HGET", key(writer, kUpdates - 1 + j), "last"}).text_,
          std::to_string(kUpdates - 1));
}

HashDiskLayout InspectHashLayout(const PrivateDisk& disk,
                                 std::string_view key) {
  HashDiskLayout result;
  std::uint64_t root_sequence = 0;
  std::vector<RecordHeader> auxiliary;
  disk.VisitRecords([&](const ScannedBlock&, const RecordHeader& record,
                        std::string_view stored_key, std::string_view payload) {
    if (stored_key == key && record.grouped_ && !record.auxiliary_group_ &&
        record.mutation_sequence_ >= root_sequence) {
      Check(!record.external_ && !record.key_indirect_,
            "fixture root must be inline");
      auto root = DecodeGroupedHashRoot(payload);
      Check(root.ok(), "fixture grouped root is invalid");
      result.root_ = *root;
      root_sequence = record.mutation_sequence_;
    }
    if (stored_key == key && record.auxiliary_group_)
      auxiliary.push_back(record);
  });
  Check(root_sequence != 0, "fixture has no grouped Hash root");
  std::map<std::pair<std::uint64_t, unsigned>, RecordHeader> newest;
  for (const auto& record : auxiliary) {
    if (record.group_incarnation_ != result.root_.incarnation_ ||
        record.mutation_sequence_ > result.root_.revision_)
      continue;
    auto& winner = newest[{record.group_prefix_, record.group_prefix_bits_}];
    if (winner.mutation_sequence_ <= record.mutation_sequence_) winner = record;
  }
  for (const auto& [id, record] : newest)
    if (!record.group_retired_)
      result.leaves_.push_back(
          {id.first, static_cast<std::uint8_t>(id.second)});
  for (auto it = newest.rbegin(); it != newest.rend(); ++it) {
    if (!it->second.group_retired_) {
      result.empty_tail_ = it->second.logical_size_ == 0;
      break;
    }
  }
  return result;
}

// A late IX rejection must not carry its captured expiration into the next
// incarnation. Use a real native replica and a same-partition barrier so an
// expired stale PEXPIREAT cannot hide behind replication lag.
void CheckHashLikeRetryReplication(bool set) {
  PrivateDisk primary_disk, replica_disk;
  const std::string key = "collection{retry-ttl}";
  const std::string barrier = "barrier{retry-ttl}";
  const std::string a = set ? std::string(10000, 'a') : "a";
  const std::string b = set ? std::string(10000, 'b') : "b";
  {
    Server seed(primary_disk, 1);
    Client client(seed.port());
    const auto reply =
        set ? client.Command({"SADD", key, a, b, "keep"})
            : client.Command({"HSET", key, a, std::string(10000, 'a'), b,
                              std::string(10000, 'b'), "keep", "old"});
    ASSERT_EQ(reply.text_, "3");
    client.Durable();
    ASSERT_EQ(seed.Wait(true), 0) << seed.Log();
  }
  const auto layout = InspectHashLayout(primary_disk, key);
  const auto route = [&](std::string_view field) {
    const auto digest = ComputeDigest(field, layout.root_.seed_).value_;
    for (const auto id : layout.leaves_)
      if (id.ContainsHash(digest)) return id;
    throw std::runtime_error("missing TTL fixture route");
  };
  ASSERT_NE(route(a), route(b));
  const std::string gate = primary_disk.path() + ".replication-gate";
  std::ofstream(gate).put('1');
  std::ofstream(gate + ".arm").put('1');
  std::unique_ptr<Server> primary;
  {
    // Only the primary inherits the fault; replica replay uses its normal path.
    ScopedEnvironment pause_key("LAVIK_GROUP_REPLICATION_PAUSE_KEY",
                                key.c_str());
    ScopedEnvironment pause_file("LAVIK_GROUP_REPLICATION_PAUSE_FILE",
                                 gate.c_str());
    primary = std::make_unique<Server>(primary_disk, 1);
  }
  Server replica(replica_disk, 1);
  Client source(primary->port()), follower(replica.port());
  std::future<Reply> deleting, disjoint, rebuilding;
  absl::Cleanup release = [&] {
    ::unlink(gate.c_str());
    ::unlink((gate + ".arm").c_str());
  };
  ASSERT_EQ(follower
                .Command({"LAVIK.REPLICAOF", "127.0.0.1",
                          std::to_string(primary->port())})
                .text_,
            "OK");
  ASSERT_EQ(follower.Command({"READONLY"}).text_, "OK");
  auto await_barrier = [&](std::string_view expected) {
    for (unsigned i = 0; i < 600; ++i) {
      const auto reply = follower.Command({"GET", barrier});
      if (reply.kind_ == '$' && reply.text_ == expected) return true;
      std::this_thread::sleep_for(25ms);
    }
    return false;
  };
  ASSERT_EQ(source.Command({"SET", barrier, "before"}).text_, "OK");
  ASSERT_TRUE(await_barrier("before")) << primary->Log() << replica.Log();
  const auto expires = std::chrono::system_clock::now() + 10s;
  const auto expires_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                              expires.time_since_epoch())
                              .count();
  ASSERT_EQ(
      source.Command({"PEXPIREAT", key, std::to_string(expires_ms)}).text_,
      "1");
  deleting = std::async(std::launch::async, [&] {
    Client client(primary->port());
    return client.Command({set ? "SREM" : "HDEL", key, a});
  });
  bool paused = false;
  for (unsigned i = 0; i < 200; ++i) {
    paused = primary->Log().find(
                 "grouped replication prepared before publication") !=
             std::string::npos;
    if (paused) break;
    std::this_thread::sleep_for(25ms);
  }
  ASSERT_TRUE(paused) << primary->Log();
  // Each deletion alone stays above demotion. Their combined image drops
  // below the demotion threshold, so A must fail its final prepared admission.
  disjoint = std::async(std::launch::async, [&] {
    Client client(primary->port());
    return client.Command({set ? "SREM" : "HDEL", key, b});
  });
  ASSERT_EQ(disjoint.wait_for(3s), std::future_status::ready) << primary->Log();
  ASSERT_EQ(disjoint.get().text_, "1");
  ASSERT_LT(std::chrono::system_clock::now(), expires);
  rebuilding = std::async(std::launch::async, [&] {
    Client client(primary->port());
    Check(client.Command({"MULTI"}).text_ == "OK", "MULTI failed");
    Check(client.Command({"DEL", key}).text_ == "QUEUED", "DEL not queued");
    const auto write =
        set ? client.Command({"SADD", key, "keep", a})
            : client.Command({"HSET", key, "keep", "safe", a, "remove-me"});
    Check(write.text_ == "QUEUED", "recreation not queued");
    return client.Command({"EXEC"});
  });
  EXPECT_EQ(rebuilding.wait_for(100ms), std::future_status::timeout);
  // The queued key-X recreation wins when A releases IX. Make the old TTL
  // already expired so a leaked effect destroys the fresh non-expiring key.
  std::this_thread::sleep_until(expires + 50ms);
  ::unlink(gate.c_str());
  ASSERT_EQ(rebuilding.wait_for(5s), std::future_status::ready)
      << primary->Log();
  const auto rebuilt = rebuilding.get();
  ASSERT_EQ(rebuilt.items_.size(), 2) << rebuilt.text_ << primary->Log();
  EXPECT_EQ(rebuilt.items_[1].text_, "2");
  ASSERT_EQ(deleting.wait_for(5s), std::future_status::ready) << primary->Log();
  EXPECT_EQ(deleting.get().text_, "1");
  EXPECT_EQ(source.Command({set ? "SCARD" : "HLEN", key}).text_, "1");
  EXPECT_EQ(source.Command({set ? "SISMEMBER" : "HGET", key, "keep"}).text_,
            set ? "1" : "safe");
  EXPECT_EQ(source.Command({"PTTL", key}).text_, "-1");
  ASSERT_EQ(source.Command({"SET", barrier, "after"}).text_, "OK");
  ASSERT_TRUE(await_barrier("after")) << primary->Log() << replica.Log();
  EXPECT_EQ(follower.Command({set ? "SCARD" : "HLEN", key}).text_, "1")
      << replica.Log();
  EXPECT_EQ(follower.Command({set ? "SISMEMBER" : "HGET", key, "keep"}).text_,
            set ? "1" : "safe");
  EXPECT_EQ(follower.Command({"PTTL", key}).text_, "-1");

  // The successful IX path must still publish its current TTL. Re-promote,
  // then remove one large field while the other keeps the graph grouped.
  const auto expanded =
      set ? source.Command({"SADD", key, a, b})
          : source.Command({"HSET", key, a, std::string(10000, 'a'), b,
                            std::string(10000, 'b')});
  ASSERT_EQ(expanded.text_, "2");
  const auto new_expiry =
      std::chrono::duration_cast<std::chrono::milliseconds>(
          (std::chrono::system_clock::now() + 60s).time_since_epoch())
          .count();
  ASSERT_EQ(
      source.Command({"PEXPIREAT", key, std::to_string(new_expiry)}).text_,
      "1");
  ASSERT_EQ(source.Command({set ? "SREM" : "HDEL", key, b}).text_, "1");
  ASSERT_EQ(source.Command({"SET", barrier, "retained"}).text_, "OK");
  ASSERT_TRUE(await_barrier("retained")) << primary->Log() << replica.Log();
  EXPECT_EQ(source.Command({"PEXPIRETIME", key}).text_,
            std::to_string(new_expiry));
  EXPECT_EQ(follower.Command({"PEXPIRETIME", key}).text_,
            std::to_string(new_expiry));
  EXPECT_EQ(follower.Command({set ? "SCARD" : "HLEN", key}).text_, "2");
}

TEST(GroupedHashWriteE2e,
     IntentRetryDiscardsPreviousIncarnationReplicationTTL) {
#if !LAVIK_TEST_FAULTS_AVAILABLE
  GTEST_SKIP() << "requires a deterministic prepared replication pause";
#endif
  CheckHashLikeRetryReplication(false);
}

// A paused page operation must retain its group while other groups can publish
// a new root. Decode routes from the durable fixture, not the process seed.
void CheckHashLikeIntent(bool set, bool read) {
  PrivateDisk disk;
  const std::string key = set ? "set-intent" : "hash-intent";
  constexpr unsigned count = 1024;
  auto field = [](unsigned i) {
    return "field-" + std::to_string(i) + std::string(128, 'f');
  };
  {
    Server server(disk, 1);
    Client client(server.port());
    std::vector<std::string> seed{set ? "SADD" : "HSET", key};
    for (unsigned i = 0; i < count; ++i) {
      seed.push_back(field(i));
      if (!set) seed.push_back("0");
    }
    ASSERT_EQ(client.Command(seed).text_, std::to_string(count));
    client.Durable();
  }
  const auto layout = InspectHashLayout(disk, key);
  ASSERT_GT(layout.leaves_.size(), 2);
  const auto route = [&](const std::string& member) {
    const auto hash = ComputeDigest(member, layout.root_.seed_).value_;
    for (auto id : layout.leaves_)
      if (id.ContainsHash(hash)) return id;
    throw std::runtime_error("missing fixture Hash route");
  };
  auto a = field(read ? 0 : count);
  if (!read) {
    // A structural retry drops IX before acquiring key X, allowing the
    // queued remover to run before this insertion. This case tests ordinary
    // group-lock handoff, so choose a leaf with room under the persisted seed.
    std::map<std::uint64_t, std::size_t> entry_bytes;
    for (unsigned i = 0; i < count; ++i) {
      const auto member = field(i);
      entry_bytes[route(member).prefix_] += 8 + member.size() + (set ? 0 : 1);
    }
    unsigned candidate = count;
    for (; candidate < 2 * count; ++candidate) {
      a = field(candidate);
      if (kHashValueHeaderBytes + entry_bytes[route(a).prefix_] + 8 + a.size() +
              (set ? 0 : 1) <=
          kCollectionGroupTargetBytes)
        break;
    }
    ASSERT_LT(candidate, 2 * count);
  }
  unsigned other = 1;
  while (other < count && route(field(other)) == route(a)) ++other;
  ASSERT_LT(other, count);
  const auto b = field(other);
  const auto expected_count =
      count - 1 - (read ? 1 : 0) + (!read && !set ? 1 : 0);
  {
    const std::string gate = disk.path() + ".intent-gate";
    std::ofstream(gate).put('1');
    ScopedEnvironment pause_key("LAVIK_HASH_GROUP_PAUSE_KEY", key.c_str());
    ScopedEnvironment pause_field("LAVIK_HASH_GROUP_PAUSE_FIELD", a.c_str());
    ScopedEnvironment pause_file("LAVIK_HASH_GROUP_PAUSE_FILE", gate.c_str());
    const std::array<std::string_view, 1> crc{"--record-crc"};
    Server server(disk, 1, {}, {}, false, 2, "2G", {}, {}, 0, 20, crc);
    std::future<Reply> first, disjoint, conflicting;
    absl::Cleanup release = [&] { ::unlink(gate.c_str()); };
    first = std::async(std::launch::async, [&] {
      Client client(server.port());
      if (read)
        return client.Command({set ? "SMISMEMBER" : "HMGET", key, a, a});
      if (set) return client.Command({"SADD", key, a, a});
      return client.Command({"HSET", key, a, "1", a, "2"});
    });
    bool held = false;
    for (unsigned i = 0; i < 200; ++i) {
      held = server.Log().find("hash group locks held before page IO") !=
             std::string::npos;
      if (held) break;
      std::this_thread::sleep_for(25ms);
    }
    ASSERT_TRUE(held) << server.Log();
    disjoint = std::async(std::launch::async, [&] {
      Client client(server.port());
      return client.Command({set ? "SREM" : "HDEL", key, b});
    });
    ASSERT_EQ(disjoint.wait_for(3s), std::future_status::ready) << server.Log();
    ASSERT_EQ(disjoint.get().text_, "1");
    Client observer(server.port());
    EXPECT_EQ(observer.Command({set ? "SCARD" : "HLEN", key}).text_,
              std::to_string(count - 1));
    // Scan a different leaf while the first request still owns its group.
    const auto scan =
        observer.Command({set ? "SSCAN" : "HSCAN", key,
                          std::to_string(route(b).prefix_), "COUNT", "1"});
    EXPECT_EQ(scan.kind_, '*') << scan.text_;
    conflicting = std::async(std::launch::async, [&] {
      Client client(server.port());
      if (read || set) return client.Command({set ? "SREM" : "HDEL", key, a});
      return client.Command({"HINCRBY", key, a, "1"});
    });
    EXPECT_EQ(conflicting.wait_for(100ms), std::future_status::timeout);
    EXPECT_EQ(first.wait_for(0ms), std::future_status::timeout);
    ::unlink(gate.c_str());
    const auto result = first.get();
    if (read) {
      ASSERT_EQ(result.items_.size(), 2) << result.text_ << server.Log();
      EXPECT_EQ(result.items_[0].text_, set ? "1" : "0");
      EXPECT_EQ(result.items_[1].text_, set ? "1" : "0");
    } else {
      EXPECT_EQ(result.text_, "1") << server.Log();
    }
    ASSERT_EQ(conflicting.get().text_, read || set ? "1" : "3") << server.Log();
    EXPECT_EQ(observer.Command({set ? "SCARD" : "HLEN", key}).text_,
              std::to_string(expected_count));
    observer.Durable();
  }
  Server recovered(disk, 2);
  Client client(recovered.port());
  EXPECT_EQ(client.Command({set ? "SCARD" : "HLEN", key}).text_,
            std::to_string(expected_count));
  EXPECT_EQ(client.Command({set ? "SISMEMBER" : "HEXISTS", key, b}).text_, "0");
  if (!read && !set) {
    EXPECT_EQ(client.Command({"HGET", key, a}).text_, "3");
    EXPECT_EQ(client.Command({"HSETNX", key, a, "9"}).text_, "0");
    EXPECT_EQ(client.Command({"HINCRBYFLOAT", key, a, "0.5"}).text_, "3.5");
    EXPECT_EQ(client.Command({"HSTRLEN", key, a}).text_, "3");
  } else {
    EXPECT_EQ(client.Command({set ? "SISMEMBER" : "HEXISTS", key, a}).text_,
              "0");
  }
}

void CheckHashLikeLastDeletion(bool set) {
  PrivateDisk disk;
  const std::string key = "intent-final-delete";
  const std::string a(18000, 'a'), b(18000, 'b');
  {
    Server server(disk, 1);
    Client client(server.port());
    const auto seed =
        set ? std::vector<std::string>{"SADD", key, a, b}
            : std::vector<std::string>{"HSET", key, a, "0", b, "0"};
    ASSERT_EQ(client.Command(seed).text_, "2");
    client.Durable();
  }
  ASSERT_GT(InspectHashLayout(disk, key).root_.group_count_, 1);
  {
    const std::string gate = disk.path() + ".delete-gate";
    std::ofstream(gate).put('1');
    ScopedEnvironment pause_key("LAVIK_HASH_GROUP_PAUSE_KEY", key.c_str());
    ScopedEnvironment pause_field("LAVIK_HASH_GROUP_PAUSE_FIELD", a.c_str());
    ScopedEnvironment pause_file("LAVIK_HASH_GROUP_PAUSE_FILE", gate.c_str());
    Server server(disk, 1);
    std::future<Reply> first, other;
    absl::Cleanup release = [&] { ::unlink(gate.c_str()); };
    first = std::async(std::launch::async, [&] {
      Client client(server.port());
      return client.Command({set ? "SREM" : "HDEL", key, a});
    });
    bool held = false;
    for (unsigned i = 0; i < 200; ++i) {
      held = server.Log().find("hash group locks held before page IO") !=
             std::string::npos;
      if (held) break;
      std::this_thread::sleep_for(25ms);
    }
    ASSERT_TRUE(held) << server.Log();
    other = std::async(std::launch::async, [&] {
      Client client(server.port());
      return client.Command({set ? "SREM" : "HDEL", key, b});
    });
    ASSERT_EQ(other.wait_for(3s), std::future_status::ready) << server.Log();
    ASSERT_EQ(other.get().text_, "1");
    ::unlink(gate.c_str());
    ASSERT_EQ(first.wait_for(5s), std::future_status::ready) << server.Log();
    EXPECT_EQ(first.get().text_, "1") << server.Log();
    Client client(server.port());
    EXPECT_EQ(client.Command({"EXISTS", key}).text_, "0");
    client.Durable();
  }
  Server recovered(disk, 1);
  Client client(recovered.port());
  EXPECT_EQ(client.Command({"EXISTS", key}).text_, "0");
}

TEST(GroupedHashWriteE2e, ConcurrentFinalDeletionRetriesUnderKeyX) {
#if !LAVIK_TEST_FAULTS_AVAILABLE
  GTEST_SKIP() << "requires a deterministic group-lock pause";
#endif
  CheckHashLikeLastDeletion(false);
}

TEST(GroupedHashWriteE2e, StructuralRetryReleasesGroupsBeforeTakingKeyX) {
#if !LAVIK_TEST_FAULTS_AVAILABLE
  GTEST_SKIP() << "requires a deterministic group-lock pause";
#endif
  PrivateDisk disk;
  const std::string key = "hash-structural-retry";
  const std::string field = "field0";
  const std::string large(70000, 'x');
  {
    Server server(disk, 1);
    Client client(server.port());
    ASSERT_EQ(client.Command(HashCommand(key)).text_, "256");
    client.Durable();
  }
  {
    const std::string gate = disk.path() + ".structural-gate";
    std::ofstream(gate).put('1');
    ScopedEnvironment pause_key("LAVIK_HASH_GROUP_PAUSE_KEY", key.c_str());
    ScopedEnvironment pause_field("LAVIK_HASH_GROUP_PAUSE_FIELD",
                                  field.c_str());
    ScopedEnvironment pause_file("LAVIK_HASH_GROUP_PAUSE_FILE", gate.c_str());
    Server server(disk, 1);
    std::future<Reply> first, conflict;
    absl::Cleanup release = [&] { ::unlink(gate.c_str()); };
    first = std::async(std::launch::async, [&] {
      Client client(server.port());
      return client.Command({"HSET", key, field, large});
    });
    bool held = false;
    for (unsigned i = 0; i < 200; ++i) {
      held = server.Log().find("hash group locks held before page IO") !=
             std::string::npos;
      if (held) break;
      std::this_thread::sleep_for(25ms);
    }
    ASSERT_TRUE(held) << server.Log();
    conflict = std::async(std::launch::async, [&] {
      Client client(server.port());
      return client.Command({"HDEL", key, field});
    });
    EXPECT_EQ(conflict.wait_for(100ms), std::future_status::timeout);
    ::unlink(gate.c_str());
    ASSERT_EQ(conflict.wait_for(5s), std::future_status::ready) << server.Log();
    EXPECT_EQ(conflict.get().text_, "1");
    ASSERT_EQ(first.wait_for(5s), std::future_status::ready) << server.Log();
    // The waiting IX delete runs before the released writer can get key X.
    // Re-execution must observe that deletion and report an insertion.
    EXPECT_EQ(first.get().text_, "1") << server.Log();
    Client client(server.port());
    EXPECT_EQ(client.Command({"HLEN", key}).text_, "256");
    EXPECT_EQ(client.Command({"HGET", key, field}).text_, large);
    client.Durable();
  }
  Server recovered(disk, 1);
  Client client(recovered.port());
  EXPECT_EQ(client.Command({"HLEN", key}).text_, "256");
  EXPECT_EQ(client.Command({"HGET", key, field}).text_, large);
}

TEST(GroupedSetIntentE2e, RetryDiscardsPreviousIncarnationReplicationTTL) {
#if !LAVIK_TEST_FAULTS_AVAILABLE
  GTEST_SKIP() << "requires a deterministic prepared replication pause";
#endif
  CheckHashLikeRetryReplication(true);
}

// Observe the sampled leaf rather than seeding the RNG. The test stays
// deterministic for every draw and proves disjoint IO can finish while the
// selected payload is still paused and its conflicting command is waiting.
void CheckHashLikeSampling(bool set, bool pop) {
  PrivateDisk disk;
  const std::string key = "hash-like-sampling";
  constexpr unsigned count = 1024;
  auto field = [](unsigned i) {
    return "sample-" + std::to_string(i) + std::string(128, 'f');
  };
  {
    Server server(disk, 1);
    Client client(server.port());
    std::vector<std::string> seed{set ? "SADD" : "HSET", key};
    for (unsigned i = 0; i < count; ++i) {
      seed.push_back(field(i));
      if (!set) seed.push_back("old");
    }
    ASSERT_EQ(client.Command(seed).text_, std::to_string(count));
    client.Durable();
  }
  const auto layout = InspectHashLayout(disk, key);
  ASSERT_GT(layout.leaves_.size(), 2);
  std::string removed, sampled;
  {
    const std::string gate = disk.path() + ".sample-gate";
    std::ofstream(gate).put('1');
    ScopedEnvironment pause_key("LAVIK_HASH_SAMPLE_PAUSE_KEY", key.c_str());
    ScopedEnvironment pause_file("LAVIK_HASH_SAMPLE_PAUSE_FILE", gate.c_str());
    Server server(disk, 1);
    std::future<Reply> first, disjoint, conflict;
    absl::Cleanup release = [&] { ::unlink(gate.c_str()); };
    first = std::async(std::launch::async, [&] {
      Client client(server.port());
      if (pop) return client.Command({"SPOP", key, "1"});
      if (set) return client.Command({"SRANDMEMBER", key, "1"});
      return client.Command({"HRANDFIELD", key, "1", "WITHVALUES"});
    });
    bool held = false;
    for (unsigned i = 0; i < 200; ++i) {
      held = server.Log().find("hash sample groups held before page IO") !=
             std::string::npos;
      if (held) break;
      std::this_thread::sleep_for(25ms);
    }
    ASSERT_TRUE(held) << server.Log();
    const auto log = server.Log();
    const std::string prefix_marker = "hash sample group held prefix=";
    const auto offset = log.find(prefix_marker);
    ASSERT_NE(offset, std::string::npos);
    const auto bits = log.find(" bits=", offset);
    ASSERT_NE(bits, std::string::npos);
    const GroupedRecordId selected{
        std::stoull(log.substr(offset + prefix_marker.size())),
        static_cast<std::uint8_t>(std::stoul(log.substr(bits + 6)))};
    std::string same;
    for (unsigned i = 0; i < count && (same.empty() || removed.empty()); ++i) {
      auto name = field(i);
      const auto hash = ComputeDigest(name, layout.root_.seed_).value_;
      if (selected.ContainsHash(hash))
        same = name;
      else
        removed = name;
    }
    ASSERT_FALSE(same.empty());
    ASSERT_FALSE(removed.empty());
    disjoint = std::async(std::launch::async, [&] {
      Client client(server.port());
      return client.Command({set ? "SREM" : "HDEL", key, removed});
    });
    ASSERT_EQ(disjoint.wait_for(3s), std::future_status::ready) << server.Log();
    ASSERT_EQ(disjoint.get().text_, "1");
    conflict = std::async(std::launch::async, [&] {
      Client client(server.port());
      if (pop) return client.Command({"SISMEMBER", key, same});
      if (set) return client.Command({"SREM", key, same});
      return client.Command({"HSET", key, same, "new"});
    });
    EXPECT_EQ(conflict.wait_for(100ms), std::future_status::timeout);
    ::unlink(gate.c_str());
    ASSERT_EQ(first.wait_for(5s), std::future_status::ready) << server.Log();
    const auto reply = first.get();
    ASSERT_EQ(reply.kind_, '*') << reply.text_ << server.Log();
    ASSERT_EQ(reply.items_.size(), set ? 1 : 2);
    sampled = reply.items_[0].text_;
    EXPECT_TRUE(selected.ContainsHash(
        ComputeDigest(sampled, layout.root_.seed_).value_));
    if (!set) EXPECT_EQ(reply.items_[1].text_, "old");
    ASSERT_EQ(conflict.wait_for(5s), std::future_status::ready) << server.Log();
    const auto conflicting = conflict.get();
    EXPECT_EQ(conflicting.kind_, ':') << conflicting.text_;
    EXPECT_EQ(conflicting.text_,
              pop ? (sampled == same ? "0" : "1") : (set ? "1" : "0"));
    Client client(server.port());
    EXPECT_EQ(client.Command({set ? "SCARD" : "HLEN", key}).text_,
              std::to_string(count - (set ? 2 : 1)));
    if (pop) EXPECT_EQ(client.Command({"SISMEMBER", key, sampled}).text_, "0");
    client.Durable();
  }
  Server recovered(disk, 2);
  Client client(recovered.port());
  EXPECT_EQ(client.Command({set ? "SCARD" : "HLEN", key}).text_,
            std::to_string(count - (set ? 2 : 1)));
  EXPECT_EQ(client.Command({set ? "SISMEMBER" : "HEXISTS", key, removed}).text_,
            "0");
  if (pop) EXPECT_EQ(client.Command({"SISMEMBER", key, sampled}).text_, "0");
}

TEST(GroupedHashSetSamplingE2e, HashReadProtectsSelectedLeaves) {
#if !LAVIK_TEST_FAULTS_AVAILABLE
  GTEST_SKIP() << "requires a deterministic group-lock pause";
#endif
  CheckHashLikeSampling(false, false);
}

TEST(GroupedHashSetSamplingE2e, SetReadProtectsSelectedLeaves) {
#if !LAVIK_TEST_FAULTS_AVAILABLE
  GTEST_SKIP() << "requires a deterministic group-lock pause";
#endif
  CheckHashLikeSampling(true, false);
}

TEST(GroupedHashSetSamplingE2e, SetPopMergesWithDisjointDeletionAndRecovers) {
#if !LAVIK_TEST_FAULTS_AVAILABLE
  GTEST_SKIP() << "requires a deterministic group-lock pause";
#endif
  CheckHashLikeSampling(true, true);
}

TEST(GroupedHashSetSamplingE2e, ChangedRankViewFallsBackAfterGroupWait) {
#if !LAVIK_TEST_FAULTS_AVAILABLE
  GTEST_SKIP() << "requires a deterministic group-lock pause";
#endif
  PrivateDisk disk;
  const std::string key = "hash-sample-rank-wait";
  constexpr unsigned count = 1024;
  auto field = [](unsigned i) {
    return "rank-" + std::to_string(i) + std::string(128, 'f');
  };
  {
    Server server(disk, 1);
    Client client(server.port());
    std::vector<std::string> seed{"HSET", key};
    for (unsigned i = 0; i < count; ++i)
      seed.insert(seed.end(), {field(i), "old"});
    ASSERT_EQ(client.Command(seed).text_, std::to_string(count));
    client.Durable();
  }
  const auto layout = InspectHashLayout(disk, key);
  ASSERT_GT(layout.leaves_.size(), 2);
  const auto first_leaf =
      *std::min_element(layout.leaves_.begin(), layout.leaves_.end());
  std::string blocked, removed;
  for (unsigned i = 0; i < count && (blocked.empty() || removed.empty()); ++i) {
    const auto name = field(i);
    if (first_leaf.ContainsHash(ComputeDigest(name, layout.root_.seed_).value_))
      blocked = name;
    else
      removed = name;
  }
  ASSERT_FALSE(blocked.empty());
  ASSERT_FALSE(removed.empty());
  const std::string gate = disk.path() + ".rank-gate";
  std::ofstream(gate).put('1');
  ScopedEnvironment pause_key("LAVIK_HASH_GROUP_PAUSE_KEY", key.c_str());
  ScopedEnvironment pause_field("LAVIK_HASH_GROUP_PAUSE_FIELD",
                                blocked.c_str());
  ScopedEnvironment pause_file("LAVIK_HASH_GROUP_PAUSE_FILE", gate.c_str());
  Server server(disk, 1);
  std::future<Reply> writer, reader, disjoint;
  absl::Cleanup release = [&] { ::unlink(gate.c_str()); };
  writer = std::async(std::launch::async, [&] {
    Client client(server.port());
    return client.Command({"HSET", key, blocked, "new"});
  });
  bool held = false;
  for (unsigned i = 0; i < 200; ++i) {
    held = server.Log().find("hash group locks held before page IO") !=
           std::string::npos;
    if (held) break;
    std::this_thread::sleep_for(25ms);
  }
  ASSERT_TRUE(held) << server.Log();
  reader = std::async(std::launch::async, [&] {
    Client client(server.port());
    // Selecting every rank guarantees a wait on the first group, with no
    // earlier group held that could accidentally serialize the disjoint edit.
    return client.Command(
        {"HRANDFIELD", key, std::to_string(count), "WITHVALUES"});
  });
  EXPECT_EQ(reader.wait_for(100ms), std::future_status::timeout);
  disjoint = std::async(std::launch::async, [&] {
    Client client(server.port());
    return client.Command({"HDEL", key, removed});
  });
  ASSERT_EQ(disjoint.wait_for(3s), std::future_status::ready) << server.Log();
  ASSERT_EQ(disjoint.get().text_, "1");
  ::unlink(gate.c_str());
  ASSERT_EQ(writer.wait_for(5s), std::future_status::ready) << server.Log();
  ASSERT_EQ(writer.get().text_, "0");
  ASSERT_EQ(reader.wait_for(5s), std::future_status::ready) << server.Log();
  const auto reply = reader.get();
  ASSERT_EQ(reply.kind_, '*') << reply.text_;
  ASSERT_EQ(reply.items_.size(), 2 * (count - 1));
  std::set<std::string> seen;
  for (std::size_t i = 0; i < reply.items_.size(); i += 2) {
    const auto& name = reply.items_[i].text_;
    EXPECT_NE(name, removed);
    EXPECT_TRUE(seen.insert(name).second);
    EXPECT_EQ(reply.items_[i + 1].text_, name == blocked ? "new" : "old");
  }
  EXPECT_TRUE(seen.contains(blocked));
}

TEST(GroupedSetIntentE2e, WritesMergeDisjointCountsAndWakeConflicts) {
#if !LAVIK_TEST_FAULTS_AVAILABLE
  GTEST_SKIP() << "requires a deterministic group-lock pause";
#endif
  CheckHashLikeIntent(true, false);
}

TEST(GroupedSetIntentE2e, ReadsProtectOnlyRequestedLeaves) {
#if !LAVIK_TEST_FAULTS_AVAILABLE
  GTEST_SKIP() << "requires a deterministic group-lock pause";
#endif
  CheckHashLikeIntent(true, true);
}

TEST(GroupedSetIntentE2e, ConcurrentFinalDeletionRetriesUnderKeyX) {
#if !LAVIK_TEST_FAULTS_AVAILABLE
  GTEST_SKIP() << "requires a deterministic group-lock pause";
#endif
  CheckHashLikeLastDeletion(true);
}

TEST(GroupedHashWriteE2e, IntentWritesMergeDisjointCountsAndWakeConflicts) {
#if !LAVIK_TEST_FAULTS_AVAILABLE
  GTEST_SKIP() << "requires a deterministic group-lock pause";
#endif
  CheckHashLikeIntent(false, false);
}

TEST(GroupedHashWriteE2e, IntentReadsProtectOnlyRequestedLeaves) {
#if !LAVIK_TEST_FAULTS_AVAILABLE
  GTEST_SKIP() << "requires a deterministic group-lock pause";
#endif
  CheckHashLikeIntent(false, true);
}

TEST(GroupedHashWriteE2e,
     DemotesBelowStrictGroupPayloadThresholdAfterRecovery) {
  PrivateDisk disk;
  {
    Server server(disk);
    Client client(server.port());
    ASSERT_EQ(
        client.Command({"HSET", "demote-hash", "f", std::string(17000, 'a')})
            .text_,
        "1");
    client.Durable();
    ASSERT_EQ(server.Wait(true), 0) << server.Log();
  }
  ASSERT_EQ(disk.LatestRootGrouped("demote-hash"), true);
  // Include the group envelope, inner header, entry framing and field byte.
  constexpr auto boundary_value_bytes = kCollectionDemotionBytes -
                                        kHashGroupHeaderBytes -
                                        kHashValueHeaderBytes - 9;
  {
    Server server(disk);
    Client client(server.port());
    ASSERT_EQ(client
                  .Command({"HSET", "demote-hash", "f",
                            std::string(boundary_value_bytes, 'b')})
                  .text_,
              "0");
    client.Durable();
    ASSERT_EQ(server.Wait(true), 0) << server.Log();
  }
  ASSERT_EQ(disk.LatestRootGrouped("demote-hash"), true);
  {
    Server server(disk);
    Client client(server.port());
    ASSERT_EQ(client.Command({"MULTI"}).text_, "OK");
    ASSERT_EQ(client
                  .Command({"HSET", "demote-hash", "f",
                            std::string(boundary_value_bytes - 1, 'c')})
                  .text_,
              "QUEUED");
    const auto executed = client.Command({"EXEC"});
    ASSERT_EQ(executed.items_.size(), 1);
    ASSERT_EQ(executed.items_[0].text_, "0");
    ASSERT_EQ(client.Command({"HGET", "demote-hash", "f"}).text_,
              std::string(boundary_value_bytes - 1, 'c'));
    client.Durable();
    ASSERT_EQ(server.Wait(true), 0) << server.Log();
  }
  ASSERT_EQ(disk.LatestRootGrouped("demote-hash"), false);
  Server recovered(disk);
  Client client(recovered.port());
  EXPECT_EQ(client.Command({"HGET", "demote-hash", "f"}).text_,
            std::string(boundary_value_bytes - 1, 'c'));
}

TEST(GroupedHashWriteE2e, BatchedFieldsPreserveOrderAcrossGrowthAndRecovery) {
  PrivateDisk disk;
  std::map<std::string, std::string> expected;
  auto field = [](unsigned i) {
    // Exercise short strings that move with vector growth, heap strings and
    // binary identities that must compare by their complete byte sequence.
    if (i % 3 == 0) return "f" + std::to_string(i);
    if (i % 3 == 1) return std::string(80, 'f') + std::to_string(i);
    return std::string("f\0", 2) + std::to_string(i);
  };
  auto verify = [&](Client& client) {
    EXPECT_EQ(client.Command({"HLEN", "batched"}).text_,
              std::to_string(expected.size()));
    std::vector<std::string> read{"HMGET", "batched"};
    for (const auto& [name, value] : expected) read.push_back(name);
    const auto reply = client.Command(read);
    ASSERT_EQ(reply.items_.size(), expected.size());
    std::size_t i = 0;
    for (const auto& [name, value] : expected) {
      EXPECT_EQ(reply.items_[i++].text_, value) << name;
    }
  };
  {
    Server server(disk, 1);
    Client client(server.port()), watcher(server.port());
    ASSERT_EQ(client
                  .Command({"HSET", "batched", field(0), "first", field(0),
                            "last", field(1), "keep"})
                  .text_,
              "2");
    expected[field(0)] = "last";
    expected[field(1)] = "keep";
    // The first update starts compact; subsequent batches span prefix groups.
    // Repeat both an existing and a new field after hundreds of appends.
    for (unsigned batch = 0; batch < 4; ++batch) {
      const unsigned begin = 2 + batch * 512;
      std::vector<std::string> write{"HSET", "batched", field(0), "early"};
      for (unsigned i = begin; i < begin + 512; ++i) {
        write.push_back(field(i));
        write.emplace_back(128, 'a' + batch);
        expected[field(i)] = write.back();
      }
      write.insert(write.end(), {field(0), "updated", field(begin), "last"});
      expected[field(0)] = "updated";
      expected[field(begin)] = "last";
      if (batch == 0) {
        // A missing key takes unlocked creation's periodic Yield while the
        // index is live; duplicate fields must still resolve after resumption.
        auto create = write;
        create[1] = "fresh-batched";
        ASSERT_EQ(client.Command(create).text_, "513");
        EXPECT_EQ(client.Command({"HGET", "fresh-batched", field(0)}).text_,
                  "updated");
        EXPECT_EQ(client.Command({"HGET", "fresh-batched", field(begin)}).text_,
                  "last");
      }
      ASSERT_EQ(client.Command(write).text_, "512");
      ASSERT_EQ(client.Command(write).text_, "0");
      verify(client);
    }
    EXPECT_EQ(client.Command({"HSETNX", "batched", field(0), "ignored"}).text_,
              "0");
    EXPECT_EQ(client.Command({"HSETNX", "batched", "nx", "inserted"}).text_,
              "1");
    expected["nx"] = "inserted";
    ASSERT_EQ(watcher.Command({"WATCH", "batched"}).text_, "OK");
    ASSERT_EQ(client.Command({"MULTI"}).text_, "OK");
    ASSERT_EQ(client
                  .Command({"HSET", "batched", field(0), "transient", "tx",
                            "first", field(0), "updated", "tx", "last"})
                  .text_,
              "QUEUED");
    const auto committed = client.Command({"EXEC"});
    ASSERT_EQ(committed.items_.size(), 1);
    EXPECT_EQ(committed.items_[0].text_, "1");
    expected["tx"] = "last";
    ASSERT_EQ(watcher.Command({"MULTI"}).text_, "OK");
    ASSERT_EQ(watcher.Command({"HLEN", "batched"}).text_, "QUEUED");
    EXPECT_EQ(watcher.Command({"EXEC"}).text_, "-1");
    verify(client);
    client.Durable();
    ASSERT_EQ(server.Wait(true), 0) << server.Log();
  }
  ASSERT_FALSE(disk.Auxiliaries("batched").empty());
  Server recovered(disk, 1);
  Client client(recovered.port());
  verify(client);
  EXPECT_EQ(client.Command({"HLEN", "fresh-batched"}).text_, "513");
  EXPECT_EQ(client.Command({"HGET", "fresh-batched", field(0)}).text_,
            "updated");
  EXPECT_EQ(client.Command({"HGET", "fresh-batched", field(2)}).text_, "last");
}

TEST(HashReplaceE2e, SemanticsTtlBinaryFieldsAndUnchangedStandardCommands) {
  PrivateDisk disk;
  Server server(disk);
  Client client(server.port());
  EXPECT_EQ(client.Command({"LAVIK.HREPLACE", "missing", "f", "v"}).text_,
            "-1");
  EXPECT_EQ(client.Command({"EXISTS", "missing"}).text_, "0");
  EXPECT_EQ(client.Command({"SET", "string", "value"}).text_, "OK");
  EXPECT_TRUE(client.Command({"LAVIK.HREPLACE", "string", "f", "v"})
                  .text_.starts_with("WRONGTYPE"));
  EXPECT_EQ(client.Command({"GET", "string"}).text_, "value");
  EXPECT_EQ(client.Command({"HSET", "hash", "a", "1", "b", "2"}).text_, "2");
  EXPECT_EQ(client.Command({"HMSET", "hash", "a", "3"}).text_, "OK");
  EXPECT_EQ(client.Command({"HGET", "hash", "b"}).text_, "2");
  EXPECT_EQ(client.Command({"EXPIRE", "hash", "3600"}).text_, "1");
  const auto expiry = client.Command({"PEXPIRETIME", "hash"}).text_;
  const std::string binary("f\0x", 3), value("v\0y", 3);
  EXPECT_EQ(client
                .Command({"lavik.hreplace", "hash", "a", "first", "a", "last",
                          binary, value})
                .text_,
            "OK");
  EXPECT_EQ(client.Command({"HLEN", "hash"}).text_, "2");
  EXPECT_EQ(client.Command({"HGET", "hash", "a"}).text_, "last");
  EXPECT_EQ(client.Command({"HGET", "hash", "b"}).text_, "-1");
  EXPECT_EQ(client.Command({"HGET", "hash", binary}).text_, value);
  EXPECT_EQ(client.Command({"PEXPIRETIME", "hash"}).text_, expiry);
  EXPECT_EQ(client.Command({"LAVIK.HREPLACE", "hash", "odd"}).kind_, '-');
  EXPECT_EQ(client.Command({"LAVIK.HREPLACE", "hash", "a", "v", "odd"}).kind_,
            '-');
  EXPECT_EQ(client.Command({"HLEN", "hash"}).text_, "2");
  EXPECT_EQ(client.Command({"PEXPIREAT", "hash", "1"}).text_, "1");
  EXPECT_EQ(client.Command({"LAVIK.HREPLACE", "hash", "f", "v"}).text_, "-1");
  EXPECT_EQ(client.Command({"EXISTS", "hash"}).text_, "0");
}

TEST(HashReplaceE2e, DifferentRequestSizesPreserveLastDuplicateAfterRecovery) {
  PrivateDisk disk;
  std::map<std::string, std::map<std::string, std::string>> expected;
  {
    Server server(disk);
    Client client(server.port());
    // Cover different argument counts, including duplicate empty/binary fields
    // and values that do and do not fit the string implementation's SSO buffer.
    for (unsigned count : {1, 15, 16, 17, 65}) {
      const auto key = "replace-" + std::to_string(count);
      ASSERT_EQ(client.Command({"HSET", key, "old-field", "old"}).text_, "1");
      std::vector<std::string> args{"LAVIK.HREPLACE", key};
      for (unsigned i = 0; i < count; ++i) {
        std::string field =
            i % 3 == 0 ? "" : std::string("f\0", 2) + std::to_string(i % 7);
        std::string value = i % 4 == 0 ? "" : std::string(i * 3, 'v');
        expected[key][field] = value;
        args.push_back(std::move(field));
        args.push_back(std::move(value));
      }
      ASSERT_EQ(client.Command(args).text_, "OK");
      EXPECT_EQ(client.Command({"HLEN", key}).text_,
                std::to_string(expected[key].size()));
      EXPECT_EQ(client.Command({"HEXISTS", key, "old-field"}).text_, "0");
      for (const auto& [field, value] : expected[key])
        EXPECT_EQ(client.Command({"HGET", key, field}).text_, value);
    }
    client.Durable();
    ASSERT_EQ(server.Wait(true), 0) << server.Log();
  }
  Server recovered(disk, 3);
  Client client(recovered.port());
  for (const auto& [key, fields] : expected) {
    EXPECT_EQ(client.Command({"HLEN", key}).text_,
              std::to_string(fields.size()));
    EXPECT_EQ(client.Command({"HEXISTS", key, "old-field"}).text_, "0");
    for (const auto& [field, value] : fields)
      EXPECT_EQ(client.Command({"HGET", key, field}).text_, value);
  }
}

TEST(HashReplaceE2e, PromotionUsesFinalDeduplicatedBytes) {
  PrivateDisk disk;
  constexpr std::size_t boundary =
      kCollectionPromotionBytes - kHashValueHeaderBytes - 9;
  {
    Server server(disk);
    Client client(server.port());
    for (const std::size_t size : {boundary - 1, boundary, boundary + 1}) {
      const auto key = "boundary-" + std::to_string(size);
      ASSERT_EQ(client.Command({"HSET", key, "old", "old"}).text_, "1");
      // Only the final duplicate participates in promotion. The overwritten
      // large value must neither force grouping nor leak into the after-image.
      ASSERT_EQ(
          client
              .Command({"LAVIK.HREPLACE", key, "x", std::string(32 * 1024, 'd'),
                        "x", std::string(size, 'v')})
              .text_,
          "OK");
      EXPECT_EQ(client.Command({"HLEN", key}).text_, "1");
      EXPECT_EQ(client.Command({"HGET", key, "x"}).text_,
                std::string(size, 'v'));
    }
    client.Durable();
    ASSERT_EQ(server.Wait(true), 0) << server.Log();
  }
  for (const std::size_t size : {boundary - 1, boundary, boundary + 1}) {
    const auto key = "boundary-" + std::to_string(size);
    EXPECT_EQ(disk.Auxiliaries(key).empty(), size < boundary);
  }
  Server recovered(disk, 3);
  Client client(recovered.port());
  for (const std::size_t size : {boundary - 1, boundary, boundary + 1}) {
    const auto key = "boundary-" + std::to_string(size);
    EXPECT_EQ(client.Command({"HLEN", key}).text_, "1");
    EXPECT_EQ(client.Command({"HGET", key, "x"}).text_, std::string(size, 'v'));
    EXPECT_EQ(client.Command({"HEXISTS", key, "old"}).text_, "0");
  }
}

TEST(HashReadOwnershipE2e, FullReadsPreserveCompactAndGroupedValues) {
  PrivateDisk disk;
  std::map<std::string, std::map<std::string, std::string>> hashes;
  for (const unsigned count : {10u, 256u}) {
    auto& fields = hashes["hash-" + std::to_string(count)];
    fields[""] = "";
    fields[std::string("binary\0field", 12)] = std::string("v\0x", 3);
    fields[std::string(80, 'f')] = std::string(128, 'l');
    for (unsigned i = 0; i < count; ++i)
      fields["field" + std::to_string(i)] = std::string(128, 'a' + i % 26);
  }
  auto check_reads = [&](Client& client, bool resp3) {
    ASSERT_EQ(client.Command({"HELLO", resp3 ? "3" : "2"}).kind_,
              resp3 ? '%' : '*');
    for (const auto& [key, fields] : hashes) {
      // Alternating full reads must not consume persistent/staged data. The
      // returned strings survive destruction of each private decoded snapshot.
      for (unsigned repeat = 0; repeat < 3; ++repeat) {
        const auto all = client.Command({"HGETALL", key});
        ASSERT_EQ(all.kind_, resp3 ? '%' : '*');
        ASSERT_EQ(all.items_.size(), fields.size() * 2);
        std::map<std::string, std::string> actual;
        for (std::size_t i = 0; i < all.items_.size(); i += 2)
          actual.emplace(all.items_[i].text_, all.items_[i + 1].text_);
        EXPECT_EQ(actual, fields);
        const auto keys = client.Command({"HKEYS", key});
        const auto values = client.Command({"HVALS", key});
        ASSERT_EQ(keys.kind_, '*');
        ASSERT_EQ(values.kind_, '*');
        ASSERT_EQ(keys.items_.size(), fields.size());
        ASSERT_EQ(values.items_.size(), fields.size());
        std::set<std::string> actual_keys, expected_keys;
        std::multiset<std::string> actual_values, expected_values;
        for (const auto& item : keys.items_) actual_keys.insert(item.text_);
        for (const auto& item : values.items_) actual_values.insert(item.text_);
        for (const auto& [field, value] : fields) {
          expected_keys.insert(field);
          expected_values.insert(value);
        }
        EXPECT_EQ(actual_keys, expected_keys);
        EXPECT_EQ(actual_values, expected_values);
      }
      EXPECT_EQ(client.Command({"HLEN", key}).text_,
                std::to_string(fields.size()));
      // HMGET still uses optional owned values: missing fields must remain
      // null, while duplicate lookups and present empty strings stay distinct.
      const auto some =
          client.Command({"HMGET", key, std::string("binary\0field", 12),
                          "missing", std::string("binary\0field", 12), ""});
      ASSERT_EQ(some.kind_, '*');
      ASSERT_EQ(some.items_.size(), 4U);
      EXPECT_EQ(some.items_[0].text_, std::string("v\0x", 3));
      EXPECT_EQ(some.items_[1].kind_, resp3 ? '_' : '$');
      EXPECT_EQ(some.items_[1].text_, resp3 ? "" : "-1");
      EXPECT_EQ(some.items_[2].text_, std::string("v\0x", 3));
      EXPECT_EQ(some.items_[3].kind_, '$');
      EXPECT_TRUE(some.items_[3].text_.empty());
    }
    for (const auto* command : {"HGETALL", "HKEYS", "HVALS"}) {
      const auto missing = client.Command({command, "missing"});
      EXPECT_EQ(missing.kind_,
                resp3 && std::string_view(command) == "HGETALL" ? '%' : '*');
      EXPECT_TRUE(missing.items_.empty());
      const auto wrong_type = client.Command({command, "string"});
      EXPECT_EQ(wrong_type.kind_, '-');
      EXPECT_TRUE(wrong_type.text_.starts_with("WRONGTYPE"));
    }
  };
  {
    Server server(disk, 3);
    Client client(server.port()), watcher(server.port());
    ASSERT_EQ(client.Command({"SET", "string", "unchanged"}).text_, "OK");
    for (const auto& [key, fields] : hashes) {
      std::vector<std::string> args{"HSET", key};
      for (const auto& [field, value] : fields) {
        args.push_back(field);
        args.push_back(value);
      }
      ASSERT_EQ(client.Command(args).text_, std::to_string(fields.size()));
      ASSERT_EQ(watcher.Command({"WATCH", key}).text_, "OK");
    }
    for (const bool resp3 : {false, true}) check_reads(client, resp3);
    ASSERT_EQ(watcher.Command({"MULTI"}).text_, "OK");
    for (const auto& [key, fields] : hashes) {
      ASSERT_EQ(watcher.Command({"HGETALL", key}).text_, "QUEUED");
      ASSERT_EQ(watcher.Command({"HKEYS", key}).text_, "QUEUED");
      ASSERT_EQ(watcher.Command({"HVALS", key}).text_, "QUEUED");
    }
    const auto replies = watcher.Command({"EXEC"});
    ASSERT_EQ(replies.items_.size(), hashes.size() * 3);
    std::size_t position = 0;
    for (const auto& [key, fields] : hashes) {
      EXPECT_EQ(replies.items_[position++].items_.size(), fields.size() * 2);
      EXPECT_EQ(replies.items_[position++].items_.size(), fields.size());
      EXPECT_EQ(replies.items_[position++].items_.size(), fields.size());
    }
    EXPECT_EQ(client.Command({"GET", "string"}).text_, "unchanged");
    client.Durable();
    ASSERT_EQ(server.Wait(true), 0) << server.Log();
  }
  // Cold recovery and a different worker layout exercise disk-backed reads,
  // not just the append buffers observed immediately after HSET.
  EXPECT_EQ(disk.LatestRootGrouped("hash-10"), false);
  EXPECT_EQ(disk.LatestRootGrouped("hash-256"), true);
  Server recovered(disk, 2);
  Client client(recovered.port());
  for (const bool resp3 : {false, true}) check_reads(client, resp3);
  EXPECT_EQ(client.Command({"GET", "string"}).text_, "unchanged");
}

void ExpectFullCollectionReply(const Reply& reply, std::string_view command,
                               const std::map<std::string, std::string>& fields,
                               bool resp3) {
  const bool pairs = command == "HGETALL";
  char expected_kind = '*';
  if (resp3 && pairs) expected_kind = '%';
  if (resp3 && command == "SMEMBERS") expected_kind = '~';
  ASSERT_EQ(reply.kind_, expected_kind) << reply.text_;
  ASSERT_EQ(reply.items_.size(), fields.size() * (pairs ? 2 : 1));
  for (const auto& item : reply.items_) EXPECT_EQ(item.kind_, '$');
  if (pairs) {
    std::map<std::string, std::string> actual;
    for (std::size_t i = 0; i < reply.items_.size(); i += 2)
      actual.emplace(reply.items_[i].text_, reply.items_[i + 1].text_);
    EXPECT_EQ(actual, fields);
  } else {
    std::multiset<std::string> actual, expected;
    for (const auto& item : reply.items_) actual.insert(item.text_);
    for (const auto& [field, value] : fields)
      expected.insert(command == "HVALS" ? value : field);
    EXPECT_EQ(actual, expected);
  }
}

TEST(CollectionReadOwnershipE2e,
     FullRepliesSurviveExecAndLuaReplacingTheirSource) {
  PrivateDisk disk;
  Server server(disk, 3);
  Client client(server.port());
  ASSERT_EQ(client.Command({"SET", "wrong-type", "unchanged"}).text_, "OK");
  for (const unsigned count : {10u, 256u}) {
    // Long fields put both the Hash and Set above the grouped threshold in
    // the large case. Empty/binary fields and repeated values catch projection
    // mixups without assuming a stable iteration order.
    std::map<std::string, std::string> fields{
        {"", ""}, {std::string("f\0\r\n", 4), std::string("v\0\r\n", 4)}};
    for (unsigned i = 0; i < count; ++i)
      fields[std::string(128, 'f') + std::to_string(i)] =
          std::string(128, 'a' + i % 3);
    for (const bool resp3 : {false, true}) {
      ASSERT_EQ(client.Command({"HELLO", resp3 ? "3" : "2"}).kind_,
                resp3 ? '%' : '*');
      for (const auto* command : {"HGETALL", "HKEYS", "HVALS", "SMEMBERS"}) {
        SCOPED_TRACE(std::to_string(count) + " " + command +
                     (resp3 ? " RESP3" : " RESP2"));
        const bool set = std::string_view(command) == "SMEMBERS";
        const std::string key =
            std::string(set ? "set-" : "hash-") + std::to_string(count);
        std::vector<std::string> seed{set ? "SADD" : "HSET", key};
        for (const auto& [field, value] : fields) {
          seed.push_back(field);
          if (!set) seed.push_back(value);
        }
        auto seed_key = [&] {
          ASSERT_EQ(client.Command({"DEL", key}).kind_, ':');
          ASSERT_EQ(client.Command(seed).text_, std::to_string(fields.size()));
        };
        ASSERT_NO_FATAL_FAILURE(seed_key());
        ExpectFullCollectionReply(client.Command({command, key}), command,
                                  fields, resp3);
        ExpectFullCollectionReply(client.Command({command, "missing"}), command,
                                  {}, resp3);
        const auto wrong_type = client.Command({command, "wrong-type"});
        EXPECT_EQ(wrong_type.kind_, '-');
        EXPECT_TRUE(wrong_type.text_.starts_with("WRONGTYPE"));

        ASSERT_EQ(client.Command({"MULTI"}).text_, "OK");
        ASSERT_EQ(client.Command({command, key}).text_, "QUEUED");
        ASSERT_EQ(client.Command({"DEL", key}).text_, "QUEUED");
        ASSERT_EQ(client.Command({"SET", key, "after-exec"}).text_, "QUEUED");
        const auto exec = client.Command({"EXEC"});
        ASSERT_EQ(exec.kind_, '*');
        ASSERT_EQ(exec.items_.size(), 3U);
        // EXEC runs the replacement before draining its earlier read reply.
        ExpectFullCollectionReply(exec.items_[0], command, fields, resp3);
        EXPECT_EQ(exec.items_[1].text_, "1");
        EXPECT_EQ(exec.items_[2].text_, "OK");
        EXPECT_EQ(client.Command({"GET", key}).text_, "after-exec");

        ASSERT_NO_FATAL_FAILURE(seed_key());
        const auto lua = client.Command(
            {"EVAL",
             "redis.setresp(tonumber(ARGV[2])); "
             "local reply=redis.call(ARGV[1],KEYS[1]); "
             "redis.call('DEL',KEYS[1]); "
             "redis.call('SET',KEYS[1],'after-lua'); return reply",
             "1", key, command, resp3 ? "3" : "2"});
        ExpectFullCollectionReply(lua, command, fields, resp3);
        EXPECT_EQ(client.Command({"GET", key}).text_, "after-lua");

        ASSERT_NO_FATAL_FAILURE(seed_key());
        ASSERT_EQ(client.Command({"PEXPIRE", key, "-1"}).text_, "1");
        ExpectFullCollectionReply(client.Command({command, key}), command, {},
                                  resp3);
        // Preserve one source of each size/type for on-disk layout assertions.
        ASSERT_NO_FATAL_FAILURE(seed_key());
      }
    }
  }
  client.Durable();
  ASSERT_EQ(server.Wait(true), 0) << server.Log();
  for (const auto* type : {"hash-", "set-"}) {
    EXPECT_EQ(disk.LatestRootGrouped(std::string(type) + "10"), false);
    EXPECT_EQ(disk.LatestRootGrouped(std::string(type) + "256"), true);
  }
}

TEST(HashReplaceE2e, WatchExecAndLua) {
  PrivateDisk disk;
  Server server(disk);
  Client writer(server.port()), watcher(server.port());
  ASSERT_EQ(writer.Command({"HSET", "hash", "a", "1", "b", "2"}).text_, "2");
  ASSERT_EQ(watcher.Command({"WATCH", "hash"}).text_, "OK");
  ASSERT_EQ(
      writer.Command({"LAVIK.HREPLACE", "hash", "a", "1", "b", "2"}).text_,
      "OK");
  ASSERT_EQ(watcher.Command({"MULTI"}).text_, "OK");
  ASSERT_EQ(watcher.Command({"HLEN", "hash"}).text_, "QUEUED");
  EXPECT_EQ(watcher.Command({"EXEC"}).text_, "-1");
  ASSERT_EQ(writer.Command({"MULTI"}).text_, "OK");
  ASSERT_EQ(writer.Command({"LAVIK.HREPLACE", "hash", "c", "3"}).text_,
            "QUEUED");
  ASSERT_EQ(writer.Command({"HMSET", "hash", "d", "4"}).text_, "QUEUED");
  auto result = writer.Command({"EXEC"});
  ASSERT_EQ(result.items_.size(), 2);
  EXPECT_EQ(result.items_[0].text_, "OK");
  EXPECT_EQ(result.items_[1].text_, "OK");
  EXPECT_EQ(writer.Command({"HLEN", "hash"}).text_, "2");
  EXPECT_EQ(writer.Command({"HGET", "hash", "a"}).text_, "-1");
  EXPECT_EQ(writer
                .Command({"EVAL",
                          "return redis.call('LAVIK.HREPLACE',KEYS[1],'e','5')",
                          "1", "hash"})
                .text_,
            "OK");
  EXPECT_EQ(writer.Command({"HLEN", "hash"}).text_, "1");
  EXPECT_EQ(writer.Command({"HGET", "hash", "e"}).text_, "5");
}

TEST(HashReplaceE2e, GroupedReplacementDemotionExtentsAndColdRecovery) {
  PrivateDisk disk;
  const std::string huge(9 * 1024 * 1024, 'x');
  {
    Server server(disk);
    Client client(server.port());
    ASSERT_EQ(client.Command(HashCommand("hash")).text_, "256");
    auto replacement = HashCommand("hash", 'r');
    replacement[0] = "LAVIK.HREPLACE";
    ASSERT_EQ(client.Command(replacement).text_, "OK");
    client.Durable();
    ASSERT_EQ(client.Command({"LAVIK.HREPLACE", "hash", "only", huge}).text_,
              "OK");
    EXPECT_EQ(client.Command({"HLEN", "hash"}).text_, "1");
    EXPECT_EQ(client.Command({"HGET", "hash", "only"}).text_, huge);
    EXPECT_EQ(client.Command({"HGET", "hash", "field0"}).text_, "-1");
    client.Durable();
    ASSERT_EQ(server.Wait(true), 0) << server.Log();
  }
  {
    Server server(disk);
    Client client(server.port());
    EXPECT_EQ(client.Command({"HLEN", "hash"}).text_, "1");
    EXPECT_EQ(client.Command({"HGET", "hash", "only"}).text_, huge);
    ASSERT_EQ(client.Command({"LAVIK.HREPLACE", "hash", "small", "v"}).text_,
              "OK");
    EXPECT_EQ(client.Command({"HGET", "hash", "only"}).text_, "-1");
    EXPECT_EQ(client.Command({"DEFRAG", "RESUME"}).kind_, '+');
    client.Durable();
    ASSERT_EQ(server.Wait(true), 0) << server.Log();
  }
  Server recovered(disk, 3);
  Client client(recovered.port());
  EXPECT_EQ(client.Command({"HGET", "hash", "small"}).text_, "v");
  EXPECT_EQ(client.Command({"HLEN", "hash"}).text_, "1");
  EXPECT_EQ(client.Command({"HSET", "hash", "new", "field"}).text_, "1");
}

TEST(HashReplaceE2e, AuxiliaryOomPreservesOldHashInsideExec) {
#if !LAVIK_TEST_FAULTS_AVAILABLE
  GTEST_SKIP() << "requires Debug/fault server";
#endif
  PrivateDisk disk;
  {
    Server server(disk);
    Client client(server.port());
    ASSERT_EQ(client.Command(HashCommand("hash")).text_, "256");
    client.Durable();
    ASSERT_EQ(server.Wait(true), 0) << server.Log();
  }
  {
    Server server(disk, 2, {}, "hash");
    Client client(server.port());
    auto replacement = HashCommand("hash", 'r');
    replacement[0] = "LAVIK.HREPLACE";
    ASSERT_EQ(client.Command({"MULTI"}).text_, "OK");
    ASSERT_EQ(client.Command(replacement).text_, "QUEUED");
    ASSERT_EQ(client.Command({"SET", "after", "survives"}).text_, "QUEUED");
    auto result = client.Command({"EXEC"});
    ASSERT_EQ(result.items_.size(), 2);
    EXPECT_TRUE(result.items_[0].text_.starts_with("OOM"));
    EXPECT_EQ(result.items_[1].text_, "OK");
    EXPECT_EQ(client.Command({"HGET", "hash", "field0"}).text_,
              std::string(128, 'v'));
    client.Durable();
    ASSERT_EQ(server.Wait(true), 0) << server.Log();
  }
  Server recovered(disk);
  Client client(recovered.port());
  EXPECT_EQ(client.Command({"HLEN", "hash"}).text_, "256");
  EXPECT_EQ(client.Command({"HGET", "hash", "field0"}).text_,
            std::string(128, 'v'));
  EXPECT_EQ(client.Command({"GET", "after"}).text_, "survives");
}

TEST(GroupedHashWriteE2e, PromotionAndPointUpdateOnlyRewriteOneGroup) {
  PrivateDisk disk;
  {
    Server server(disk);
    Client client(server.port());
    ASSERT_EQ(client.Command(HashCommand("hash")).text_, "256");
    client.Durable();
    ASSERT_EQ(server.Wait(true), 0) << server.Log();
  }
  const auto before = disk.Auxiliaries("hash");
  ASSERT_FALSE(before.empty());
  EXPECT_GT(before.rbegin()->second.size(), 1);
  {
    Server server(disk, 3);
    Client client(server.port());
    EXPECT_EQ(
        client.Command({"HSET", "hash", "field0", std::string(128, 'u')}).text_,
        "0");
    client.Durable();
    ASSERT_EQ(server.Wait(true), 0) << server.Log();
  }
  const auto after = disk.Auxiliaries("hash");
  ASSERT_FALSE(after.empty());
  EXPECT_GT(after.rbegin()->first, before.rbegin()->first);
  EXPECT_EQ(after.rbegin()->second.size(), 1);
  Server recovered(disk);
  Client client(recovered.port());
  EXPECT_EQ(client.Command({"HGET", "hash", "field0"}).text_,
            std::string(128, 'u'));
  EXPECT_EQ(client.Command({"HGET", "hash", "field1"}).text_,
            std::string(128, 'v'));
  EXPECT_EQ(client.Command({"HGET", "hash", "absent"}).text_, "-1");
  EXPECT_EQ(client.Command({"HEXISTS", "hash", "field1"}).text_, "1");
  EXPECT_EQ(client.Command({"HEXISTS", "hash", "absent"}).text_, "0");
  EXPECT_EQ(client.Command({"HSTRLEN", "hash", "field1"}).text_, "128");
  EXPECT_EQ(client.Command({"HLEN", "hash"}).text_, "256");
  for (const auto& field : {"field1", "absent"}) {
    const auto reply = client.Command({"HMGET", "hash", field});
    ASSERT_EQ(reply.items_.size(), 1);
    EXPECT_EQ(reply.items_[0].text_, field == std::string_view("field1")
                                         ? std::string(128, 'v')
                                         : "-1");
  }
  EXPECT_EQ(client.Command({"HSET", "hash", "empty", ""}).text_, "1");
  EXPECT_EQ(client.Command({"HGET", "hash", "empty"}).text_, "");
  EXPECT_EQ(client.Command({"HEXISTS", "hash", "empty"}).text_, "1");
  EXPECT_EQ(client.Command({"HSTRLEN", "hash", "empty"}).text_, "0");
  EXPECT_EQ(client.Command({"HSTRLEN", "hash", "absent"}).text_, "0");
}

TEST(GroupedHashWriteE2e,
     MultiFieldReadsPreserveOrderAndDuplicatesAfterRecovery) {
  PrivateDisk disk;
  const std::string binary_field("f\0x", 3);
  const std::string binary_value("v\0x", 3);
  const std::string large_value(200000, 'L');
  const std::string member_prefix(128, 'm');
  {
    Server server(disk);
    Client client(server.port());
    ASSERT_EQ(client.Command(HashCommand("hash")).text_, "256");
    ASSERT_EQ(client
                  .Command({"HSET", "hash", "empty", "", binary_field,
                            binary_value, "large", large_value})
                  .text_,
              "3");
    std::vector<std::string> add{"SADD", "set", "", binary_field};
    for (unsigned i = 0; i < 256; ++i)
      add.push_back(member_prefix + std::to_string(i));
    ASSERT_EQ(client.Command(add).text_, "258");
    client.Durable();
    ASSERT_EQ(server.Wait(true), 0) << server.Log();
  }
  ASSERT_GT(InspectHashLayout(disk, "hash").root_.group_count_, 1);
  ASSERT_GT(InspectHashLayout(disk, "set").root_.group_count_, 1);
  Server recovered(disk, 3);
  Client client(recovered.port());
  std::vector<std::string> query{"HMGET", "hash",       "large",
                                 "empty", binary_field, "absent",
                                 "large", binary_field, "empty"};
  std::vector<std::string> expected{
      large_value, "", binary_value, "-1", large_value, binary_value, ""};
  // Reverse command order crosses every group and includes many requests in
  // the same group; duplicate operands must occupy independent result slots.
  for (int i = 255; i >= 0; --i) {
    query.push_back("field" + std::to_string(i));
    expected.emplace_back(128, 'v');
    if (i % 5 == 0) {
      query.push_back("field" + std::to_string(i));
      expected.emplace_back(128, 'v');
    }
  }
  auto reply = client.Command(query);
  ASSERT_EQ(reply.items_.size(), expected.size());
  for (std::size_t i = 0; i < expected.size(); ++i)
    EXPECT_EQ(reply.items_[i].text_, expected[i]) << i;
  reply = client.Command({"HMGET", "hash", "absent", "missing", "absent"});
  ASSERT_EQ(reply.items_.size(), 3);
  for (const auto& item : reply.items_) EXPECT_EQ(item.text_, "-1");

  query = {"SMISMEMBER", "set", "absent", "", binary_field, "", "absent"};
  expected = {"0", "1", "1", "1", "0"};
  for (int i = 255; i >= 0; --i) {
    query.push_back(member_prefix + std::to_string(i));
    expected.push_back("1");
  }
  reply = client.Command(query);
  ASSERT_EQ(reply.items_.size(), expected.size());
  for (std::size_t i = 0; i < expected.size(); ++i)
    EXPECT_EQ(reply.items_[i].text_, expected[i]) << i;
}

TEST(GroupedHashWriteE2e, ConditionalIncrementDeleteAndNewIncarnation) {
  PrivateDisk disk;
  {
    Server server(disk);
    Client client(server.port());
    ASSERT_EQ(client.Command(HashCommand("hash")).text_, "256");
    EXPECT_EQ(client.Command({"HSETNX", "hash", "field0", "wrong"}).text_, "0");
    EXPECT_EQ(client.Command({"HINCRBY", "hash", "counter", "2"}).text_, "2");
    EXPECT_EQ(client.Command({"HINCRBY", "hash", "counter", "3"}).text_, "5");
    std::vector<std::string> erase{"HDEL", "hash", "counter"};
    for (unsigned i = 0; i < 256; ++i)
      erase.push_back("field" + std::to_string(i));
    EXPECT_EQ(client.Command(erase).text_, "257");
    EXPECT_EQ(client.Command({"EXISTS", "hash"}).text_, "0");
    EXPECT_EQ(client.Command(HashCommand("hash", 'n')).text_, "256");
    client.Durable();
    ASSERT_EQ(server.Wait(true), 0) << server.Log();
  }
  Server recovered(disk, 3);
  Client client(recovered.port());
  EXPECT_EQ(client.Command({"HGET", "hash", "field0"}).text_,
            std::string(128, 'n'));
  EXPECT_EQ(client.Command({"HEXISTS", "hash", "counter"}).text_, "0");
  EXPECT_EQ(client.Command({"HLEN", "hash"}).text_, "256");
}

TEST(GroupedHashWriteE2e,
     FailedAuxiliaryBatchCannotReappearAfterLaterExecWrite) {
#if !LAVIK_TEST_FAULTS_AVAILABLE
  GTEST_SKIP() << "requires Debug/fault auxiliary hook";
#endif
  PrivateDisk disk;
  {
    Server server(disk);
    Client client(server.port());
    ASSERT_EQ(client.Command(HashCommand("hash")).text_, "256");
    client.Durable();
    ASSERT_EQ(server.Wait(true), 0) << server.Log();
  }
  {
    Server server(disk, 2, {}, "hash");
    Client client(server.port());
    EXPECT_EQ(client.Command({"MULTI"}).text_, "OK");
    EXPECT_EQ(client.Command(HashCommand("hash", 'x')).text_, "QUEUED");
    EXPECT_EQ(
        client.Command({"HSET", "hash", "field255", std::string(128, 's')})
            .text_,
        "QUEUED");
    auto reply = client.Command({"EXEC"});
    ASSERT_EQ(reply.kind_, '*');
    ASSERT_EQ(reply.items_.size(), 2);
    EXPECT_EQ(reply.items_[0].kind_, '-');
    EXPECT_EQ(reply.items_[1].text_, "0");
    EXPECT_EQ(client.Command({"HGET", "hash", "field0"}).text_,
              std::string(128, 'v'));
    client.Durable();
    ASSERT_EQ(server.Wait(true), 0) << server.Log();
  }
  Server recovered(disk, 3);
  Client client(recovered.port());
  EXPECT_EQ(client.Command({"HGET", "hash", "field0"}).text_,
            std::string(128, 'v'));
  EXPECT_EQ(client.Command({"HGET", "hash", "field255"}).text_,
            std::string(128, 's'));
}

// Keys above the index's inline limit are read from disk while a scan or an
// expiration pass runs, and the record can move during that read. Holding the
// reader just before it makes the move deterministic.
class LongKeyMoveE2e : public ::testing::Test {
 protected:
  static constexpr int kFillers = 1500;

  void SetUp() override {
#if !LAVIK_TEST_FAULTS_AVAILABLE
    GTEST_SKIP() << "requires the key load pauses";
#endif
  }
  void TearDown() override { ::unlink(gate_.c_str()); }

  // Seals the block that holds the key before the test moves it. The values
  // stay below the grouped threshold, so no transaction cleaner is involved.
  void Fill(Client& client) {
    const std::string value(8000, 'f');
    for (int i = 0; i < kFillers; ++i) {
      ASSERT_EQ(
          client.Command({"SET", "filler:" + std::to_string(i), value}).text_,
          "OK");
    }
  }

  void WaitUntilHeld(const Server& server, const char* variable) {
    for (unsigned i = 0; i < 400; ++i) {
      if (server.Log().find(variable) != std::string::npos) return;
      std::this_thread::sleep_for(25ms);
    }
    FAIL() << server.Log();
  }

  // Replaces the key's record. With `reclaim`, nothing live stays in its old
  // block, so defrag frees the block before the held read starts.
  void Move(Client& client, bool reclaim) {
    ASSERT_EQ(client.Command({"SET", key_, "after"}).text_, "OK");
    if (!reclaim) return;
    ASSERT_EQ(client.Command({"CONFIG", "SET", "defrag-paused", "no"}).text_,
              "OK");
    for (int round = 0; round < 3; ++round) {
      ASSERT_NO_FATAL_FAILURE(Fill(client));
      std::this_thread::sleep_for(500ms);
    }
  }

  PrivateDisk disk_;
  const std::string gate_ = disk_.path() + ".key-load-gate";
  const std::string key_ = std::string(3000, 'k');
};

TEST_F(LongKeyMoveE2e, ScanReturnsAKeyThatMovesDuringItsRead) {
  constexpr const char* kPause = "LAVIK_SCAN_BEFORE_KEY_LOAD_HOLD_FILE";
  ScopedEnvironment hold(kPause, gate_.c_str());
  for (const bool reclaim : {false, true}) {
    SCOPED_TRACE(reclaim);
    Server server(disk_);
    Client writer(server.port());
    ASSERT_EQ(writer.Command({"SET", key_, "before"}).text_, "OK");
    ASSERT_NO_FATAL_FAILURE(Fill(writer));
    std::ofstream(gate_).put('1');
    auto scan = std::async(std::launch::async, [&] {
      Client client(server.port());
      std::size_t found = 0;
      std::string cursor = "0";
      do {
        const auto reply = client.Command({"SCAN", cursor, "COUNT", "1000"});
        Check(reply.items_.size() == 2, reply.text_);
        for (const auto& key : reply.items_[1].items_)
          found += key.text_ == key_;
        cursor = reply.items_[0].text_;
      } while (cursor != "0");
      return found;
    });
    WaitUntilHeld(server, kPause);
    if (!HasFatalFailure()) Move(writer, reclaim);
    ::unlink(gate_.c_str());
    EXPECT_EQ(scan.get(), 1u);
  }
}

TEST_F(LongKeyMoveE2e, ExpirationKeepsRunningAfterAKeyMovesDuringItsRead) {
  constexpr const char* kPause = "LAVIK_EXPIRY_BEFORE_KEY_LOAD_HOLD_FILE";
  ScopedEnvironment hold(kPause, gate_.c_str());
  Server server(disk_, 1);
  Client client(server.port());
  // One pass over the empty maps then takes well under a second.
  ASSERT_EQ(
      client.Command({"CONFIG", "SET", "active-expiration-interval-ms", "1"})
          .text_,
      "OK");
  std::ofstream(gate_).put('1');
  ASSERT_EQ(client.Command({"SET", key_, "before", "PX", "300"}).text_, "OK");
  ASSERT_NO_FATAL_FAILURE(Fill(client));
  ASSERT_NO_FATAL_FAILURE(WaitUntilHeld(server, kPause));
  ASSERT_NO_FATAL_FAILURE(Move(client, true));
  ::unlink(gate_.c_str());
  ASSERT_EQ(client.Command({"SET", "later", "v", "PX", "1"}).text_, "OK");
  // The fillers and the replaced key.
  const auto kept = std::to_string(kFillers + 1);
  std::string keys;
  for (unsigned i = 0; i < 800 && keys != kept; ++i) {
    std::this_thread::sleep_for(25ms);
    keys = client.Command({"DBSIZE"}).text_;
  }
  EXPECT_EQ(keys, kept) << server.Log();
}

TEST(StorageReadFallbackE2e, LongKeysAndIndivisibleGroupsWithoutOverflow) {
#if !LAVIK_TEST_FAULTS_AVAILABLE
  GTEST_SKIP() << "requires read buffer allocation failure injection";
#endif
  PrivateDisk disk;
  const std::string long_key(64 * 1024 + 7, 'k');
  const std::string hash_value(64 * 1024 + 17, 'h');
  const std::string list_value(96 * 1024 + 29, 'l');
  const std::string compact_value(9 * 1024, 'c');
  // Four KiB of usable I/O space also exercises oversized compact reads in
  // remote admission and MGET waves. CRC must validate the assembled image.
  const std::array<std::string_view, 3> options{"--storage-read-buffer-kb",
                                                "12", "--record-crc"};
  {
    Server server(disk, 2, {}, {}, false, 2, "1G", {}, {}, 0, 20, options);
    Client client(server.port());
    ASSERT_EQ(client.Command({"SET", long_key, "long-key-value"}).text_, "OK");
    ASSERT_EQ(
        client.Command({"HSET", "large-field", "field", hash_value}).text_,
        "1");
    ASSERT_EQ(
        client.Command({"RPUSH", "large-item", "before", list_value, "after"})
            .text_,
        "3");
    ASSERT_EQ(client.Command({"SET", "{same}compact", compact_value}).text_,
              "OK");
    ASSERT_EQ(client.Command({"SET", "{same}small", "small"}).text_, "OK");
    client.Durable();
    ASSERT_EQ(server.Wait(true), 0) << server.Log();
  }
  // Prove these are large records, not the already-supported extent fallback.
  bool key_record = false, hash_record = false, list_record = false;
  disk.VisitRecords(
      [&](const ScannedBlock& block, const RecordHeader& record,
          std::string_view key, std::string_view payload) {
        if (record.external_ || record.payload_bytes_ <= 24 * 1024) return;
        EXPECT_FALSE(record.no_crc_);
        if (block.kind_ == BlockKind::kIndirectKeys && payload == long_key)
          key_record = true;
        if (record.auxiliary_group_ && key == "large-field") hash_record = true;
        if (record.auxiliary_group_ && key == "large-item") list_record = true;
      },
      true);
  ASSERT_TRUE(key_record);
  ASSERT_TRUE(hash_record);
  ASSERT_TRUE(list_record);

  ScopedEnvironment fault("LAVIK_FAIL_READ_BUFFER_ALLOCATION", "1");
  Server recovered(disk, 3, {}, {}, false, 2, "1G", {}, {}, 0, 20, options);
  Client client(recovered.port());
  EXPECT_EQ(client.Command({"GET", long_key}).text_, "long-key-value");
  EXPECT_EQ(client.Command({"HGET", "large-field", "field"}).text_, hash_value);
  const auto list = client.Command({"LRANGE", "large-item", "0", "-1"});
  ASSERT_EQ(list.kind_, '*');
  ASSERT_EQ(list.items_.size(), 3);
  EXPECT_EQ(list.items_[0].text_, "before");
  EXPECT_EQ(list.items_[1].text_, list_value);
  EXPECT_EQ(list.items_[2].text_, "after");
  EXPECT_EQ(client.Command({"GET", "{same}compact"}).text_, compact_value);
  // A small record may occupy a wave's slot before the oversized candidate
  // falls back. Retrying before submitting/draining that wave would deadlock.
  const auto batch = client.Command(
      {"MGET", "{same}small", "{same}compact", "{same}small", long_key});
  ASSERT_EQ(batch.kind_, '*');
  ASSERT_EQ(batch.items_.size(), 4);
  EXPECT_EQ(batch.items_[0].text_, "small");
  EXPECT_EQ(batch.items_[1].text_, compact_value);
  EXPECT_EQ(batch.items_[2].text_, "small");
  EXPECT_EQ(batch.items_[3].text_, "long-key-value");
  ASSERT_EQ(recovered.Wait(true), 0) << recovered.Log();
}

TEST(GroupedHashWriteE2e, OversizedFieldSplitsIntoExtentBackedLeaf) {
  PrivateDisk disk;
  const std::string large(9 * 1024 * 1024, 'L');
  {
    Server server(disk);
    Client client(server.port());
    ASSERT_EQ(client.Command(HashCommand("hash")).text_, "256");
    ASSERT_EQ(client.Command({"HSET", "hash", "field0", large}).text_, "0");
    EXPECT_EQ(client.Command({"HSTRLEN", "hash", "field0"}).text_,
              std::to_string(large.size()));
    EXPECT_EQ(client.Command({"HSET", "hash", "field1", "neighbor"}).text_,
              "0");
    EXPECT_EQ(client.Command({"HGET", "hash", "field0"}).text_, large);
    client.Durable();
    ASSERT_EQ(server.Wait(true), 0) << server.Log();
  }
  Server recovered(disk, 3);
  Client client(recovered.port());
  EXPECT_EQ(client.Command({"HGET", "hash", "field0"}).text_, large);
  EXPECT_EQ(client.Command({"HGET", "hash", "field1"}).text_, "neighbor");
  EXPECT_EQ(client.Command({"HLEN", "hash"}).text_, "256");
  const auto all = client.Command({"HGETALL", "hash"});
  ASSERT_EQ(all.kind_, '*');
  ASSERT_EQ(all.items_.size(), 512);
  std::map<std::string, std::string> expected, actual;
  for (unsigned i = 0; i < 256; ++i)
    expected.emplace("field" + std::to_string(i), std::string(128, 'v'));
  expected["field0"] = large;
  expected["field1"] = "neighbor";
  for (std::size_t i = 0; i < all.items_.size(); i += 2)
    actual.emplace(all.items_[i].text_, all.items_[i + 1].text_);
  EXPECT_EQ(actual, expected);
}

// An update that keeps the page layout appends all its pages and the root
// together. This batch can need the room that smaller appends leave for commit
// records in a transaction block.
TEST(GroupedHashWriteE2e, LargeUpdateBatchesUseTheWholeBlock) {
  PrivateDisk disk;
  // With this value, the root and the only page of the Hash fill a block. One
  // more byte, and they are written one after the other.
  constexpr std::size_t kLargestBatchValue =
      kStorageBlockBytes - kBlockHeaderBytes -
      AlignRecord(RecordHeaderBytes(1, false, true) + kGroupedHashRootBytes) -
      RecordHeaderBytes(1, false, true, false, true) - kHashGroupHeaderBytes -
      kHashValueHeaderBytes - 2 * sizeof(std::uint32_t) - 1;
  const std::map<std::string, std::size_t> hashes{
      {"a", 8'000'000},
      {"b", kLargestBatchValue},
      {"c", kLargestBatchValue + 1}};
  // Eight pages, and one page in each index of a Sorted Set.
  const auto fields = [](char value) {
    std::vector<std::string> args{"HSET", "fields"};
    for (unsigned i = 0; i < 8; ++i) {
      args.push_back("field" + std::to_string(i));
      args.emplace_back(1'000'000, value);
    }
    return args;
  };
  const std::string member(4'000'000, 'm');
  const auto verify = [&](Client& client) {
    for (const auto& [key, bytes] : hashes)
      EXPECT_TRUE(client.Command({"HGET", key, "f"}).text_ ==
                  std::string(bytes, 'n'))
          << bytes;
    const auto expected = fields('n');
    for (std::size_t i = 2; i < expected.size(); i += 2)
      EXPECT_TRUE(client.Command({"HGET", "fields", expected[i]}).text_ ==
                  expected[i + 1])
          << expected[i];
    EXPECT_EQ(client.Command({"ZSCORE", "zset", member}).text_, "2");
  };
  {
    Server server(disk);
    Client client(server.port());
    for (const auto& [key, bytes] : hashes) {
      ASSERT_EQ(
          client.Command({"HSET", key, "f", std::string(bytes, 'o')}).text_,
          "1");
      ASSERT_EQ(
          client.Command({"HSET", key, "f", std::string(bytes, 'n')}).text_,
          "0")
          << bytes;
    }
    ASSERT_EQ(client.Command(fields('o')).text_, "8");
    ASSERT_EQ(client.Command(fields('n')).text_, "0");
    ASSERT_EQ(client.Command({"ZADD", "zset", "1", member}).text_, "1");
    ASSERT_EQ(client.Command({"ZADD", "zset", "2", member}).text_, "0");
    verify(client);
    client.Durable();
    ASSERT_EQ(server.Wait(true), 0) << server.Log();
  }
  Server recovered(disk, 3);
  Client client(recovered.port());
  verify(client);
}

TEST(GroupedHashWriteE2e, SetUsesSameGroupedLifecycleWithSetType) {
  PrivateDisk disk;
  const std::string prefix(128, 'm');
  {
    Server server(disk);
    Client client(server.port());
    std::vector<std::string> insert{"SADD", "set"};
    for (unsigned i = 0; i < 256; ++i)
      insert.push_back(prefix + std::to_string(i));
    ASSERT_EQ(client.Command(insert).text_, "256");
    EXPECT_EQ(client.Command({"SREM", "set", prefix + "0"}).text_, "1");
    EXPECT_EQ(client.Command({"SADD", "set", "new"}).text_, "1");
    EXPECT_EQ(client.Command({"SMEMBERS", "set"}).items_.size(), 256);
    client.Durable();
    ASSERT_EQ(server.Wait(true), 0) << server.Log();
  }
  ASSERT_FALSE(disk.Auxiliaries("set").empty());
  Server recovered(disk, 3);
  Client client(recovered.port());
  EXPECT_EQ(client.Command({"TYPE", "set"}).text_, "set");
  EXPECT_EQ(client.Command({"SCARD", "set"}).text_, "256");
  EXPECT_EQ(client.Command({"SISMEMBER", "set", prefix + "0"}).text_, "0");
  EXPECT_EQ(client.Command({"SISMEMBER", "set", "new"}).text_, "1");
  EXPECT_EQ(client.Command({"SISMEMBER", "set", prefix + "255"}).text_, "1");
  const auto members = client.Command({"SMEMBERS", "set"});
  ASSERT_EQ(members.kind_, '*');
  std::set<std::string> expected{"new"}, actual;
  for (unsigned i = 1; i < 256; ++i)
    expected.insert(prefix + std::to_string(i));
  ASSERT_EQ(members.items_.size(), expected.size());
  for (const auto& member : members.items_) actual.insert(member.text_);
  EXPECT_EQ(actual, expected);
  for (const auto& member : {prefix + "0", prefix + "255"}) {
    const auto reply = client.Command({"SMISMEMBER", "set", member});
    ASSERT_EQ(reply.items_.size(), 1);
    EXPECT_EQ(reply.items_[0].text_, member == prefix + "0" ? "0" : "1");
  }
}

// A restart gives the process a new digest seed while grouped roots keep the
// one they were written with. The deletes shrink the value to its compact form
// in the middle of the scan, so the cursor crosses from one seed to the other.
TEST(GroupedHashWriteE2e, ScanCursorSurvivesDemotionAfterRestart) {
  PrivateDisk disk;
  constexpr unsigned kOld = 2000, kKept = 60;
  {
    Server server(disk);
    Client client(server.port());
    std::vector<std::string> hset{"HSET", "hash"}, sadd{"SADD", "set"};
    for (unsigned i = 0; i < kOld + kKept; ++i) {
      const auto member =
          i < kOld ? "old:" + std::to_string(i) : "new:" + std::to_string(i);
      hset.insert(hset.end(), {member, "v"});
      sadd.push_back(member);
    }
    const auto total = std::to_string(kOld + kKept);
    ASSERT_EQ(client.Command(hset).text_, total);
    ASSERT_EQ(client.Command(sadd).text_, total);
    client.Durable();
    // Without a shutdown checkpoint, the next process draws its own seed.
  }
  Server recovered(disk, 3);
  Client client(recovered.port());
  for (const bool hash : {true, false}) {
    const std::string key = hash ? "hash" : "set";
    std::string cursor = "0";
    unsigned calls = 0;
    do {
      const auto reply = client.Command({hash ? "HSCAN" : "SSCAN", key, cursor,
                                         "MATCH", "old:*", "COUNT", "100"});
      ASSERT_EQ(reply.items_.size(), 2U) << reply.text_ << recovered.Log();
      std::vector<std::string> remove{hash ? "HDEL" : "SREM", key};
      const auto& found = reply.items_[1].items_;
      for (std::size_t i = 0; i < found.size(); i += hash ? 2 : 1)
        remove.push_back(found[i].text_);
      if (remove.size() > 2) {
        ASSERT_EQ(client.Command(remove).text_,
                  std::to_string(remove.size() - 2));
      }
      cursor = reply.items_[0].text_;
      ASSERT_LT(++calls, 1024U);
    } while (cursor != "0");
    // Only the members the pattern excludes are left.
    EXPECT_EQ(client.Command({hash ? "HLEN" : "SCARD", key}).text_,
              std::to_string(kKept));
  }
}

// Neither scan observes the intermediate compact encoding. The cursor must
// still cover every survivor, even if the next promotion splits differently.
TEST(GroupedHashWriteE2e, ScanSurvivesDemotionAndRepromotionBetweenCalls) {
  for (const bool hash : {true, false}) {
    PrivateDisk disk;
    const std::string key = hash ? "hash" : "set";
    const std::string put = hash ? "HSET" : "SADD";
    const std::string del = hash ? "HDEL" : "SREM";
    const std::string scan = hash ? "HSCAN" : "SSCAN";
    std::set<std::string> kept;
    std::vector<std::string> initial{put, key}, remove{del, key},
        grow{put, key};
    for (int i = 0; i < 80; ++i) {
      initial.push_back("keep:" + std::to_string(i));
      kept.insert(initial.back());
      if (hash) initial.push_back("v");
    }
    for (int i = 0; i < 240; ++i) {
      auto field = std::string(80, 'x') + std::to_string(i);
      initial.push_back(field);
      remove.push_back(field);
      // Use much shorter replacements to re-promote with wider leaves.
      // The old cursor can now be in the middle of the first leaf.
      grow.push_back(std::string(23, 'y') + std::to_string(i));
      if (hash) {
        initial.push_back("v");
        grow.push_back("v");
      }
    }
    {
      Server server(disk);
      Client client(server.port());
      ASSERT_EQ(client.Command(initial).text_, "320");
      client.Durable();
      // A cold boot changes the process seed while retaining the root seed.
    }
    const auto before = InspectHashLayout(disk, key);
    ASSERT_GT(before.leaves_.size(), 1U);
    {
      Server server(disk);
      Client client(server.port());
      auto page = client.Command({scan, key, "0", "COUNT", "1"});
      ASSERT_EQ(page.items_.size(), 2U);
      auto cursor = page.items_[0].text_;
      ASSERT_EQ(cursor, std::to_string(before.leaves_[1].prefix_));
      std::set<std::string> seen;
      auto collect = [&] {
        const auto& items = page.items_[1].items_;
        for (std::size_t i = 0; i < items.size(); i += hash ? 2 : 1)
          if (items[i].text_.starts_with("keep:")) seen.insert(items[i].text_);
      };
      collect();
      ASSERT_EQ(client.Command(remove).text_, "240");
      // Exercise both compact splice directions before the next promotion.
      std::vector<std::string> add{put, key, "temporary"};
      if (hash) add.push_back("v");
      ASSERT_EQ(client.Command(add).text_, "1");
      ASSERT_EQ(client.Command({del, key, "temporary"}).text_, "1");
      client.Durable();
      ASSERT_EQ(disk.LatestRootGrouped(key), false);
      ASSERT_EQ(client.Command(grow).text_, "240");
      // A compact scan would return all survivors and hide a failed promotion.
      client.Durable();
      ASSERT_EQ(disk.LatestRootGrouped(key), true);
      while (cursor != "0") {
        page = client.Command(
            {scan, key, cursor, "MATCH", "keep:*", "COUNT", "1"});
        ASSERT_EQ(page.items_.size(), 2U);
        collect();
        auto next = page.items_[0].text_;
        if (next != "0") ASSERT_GT(std::stoull(next), std::stoull(cursor));
        cursor = next;
      }
      EXPECT_EQ(seen, kept);
      EXPECT_EQ(InspectHashLayout(disk, key).root_.seed_, before.root_.seed_);
      remove.resize(2);
      for (std::size_t i = 2; i < grow.size(); i += hash ? 2 : 1)
        remove.push_back(grow[i]);
      ASSERT_EQ(client.Command(remove).text_, "240");
      client.Durable();
      ASSERT_EQ(server.Wait(true), 0) << server.Log();
    }
    ASSERT_EQ(disk.LatestRootGrouped(key), false);
    {
      Server server(disk);
      Client client(server.port());
      ASSERT_EQ(client.Command(grow).text_, "240");
      client.Durable();
      ASSERT_EQ(disk.LatestRootGrouped(key), true);
      ASSERT_EQ(server.Wait(true), 0) << server.Log();
    }
    EXPECT_EQ(InspectHashLayout(disk, key).root_.seed_, before.root_.seed_);
  }
}

TEST(GroupedHashWriteE2e, BatchedMembersSurviveGrowthAndDuplicateLookup) {
  PrivateDisk disk;
  std::vector<std::string> members;
  for (unsigned i = 0; i < 1024; ++i)
    members.push_back(i % 2 == 0 ? "s" + std::to_string(i)
                                 : std::string(1024, 'm') + std::to_string(i));
  {
    Server server(disk);
    Client client(server.port());
    for (unsigned batch = 0; batch < 2; ++batch) {
      std::vector<std::string> args{"SADD", "position-set"};
      const unsigned begin = batch * 512;
      for (unsigned i = begin; i < begin + 512; ++i) args.push_back(members[i]);
      // Resolve early SSO and heap members after the vector has grown. The
      // second batch also indexes members decoded from the existing groups.
      args.insert(args.end(),
                  {members[0], members[1], members[begin], members[begin + 1]});
      ASSERT_EQ(client.Command(args).text_, "512");
      EXPECT_EQ(client.Command(args).text_, "0");
    }
    EXPECT_EQ(client.Command({"SCARD", "position-set"}).text_, "1024");
    client.Durable();
    ASSERT_EQ(server.Wait(true), 0) << server.Log();
  }
  Server recovered(disk, 3);
  Client client(recovered.port());
  std::vector<std::string> args{"SMISMEMBER", "position-set"};
  args.insert(args.end(), members.begin(), members.end());
  const auto reply = client.Command(args);
  ASSERT_EQ(reply.items_.size(), members.size());
  for (const auto& item : reply.items_) EXPECT_EQ(item.text_, "1");
}

// Files control the child worker without blocking it. Log markers are emitted
// only after AsyncNotification has registered the actual successor coroutine.
class DependencyGate {
 public:
  explicit DependencyGate(const PrivateDisk& disk)
      : base_(disk.path() + ".dependency"),
        fault_("LAVIK_GROUPED_DEPENDENCY_GATE", base_.c_str()) {}
  ~DependencyGate() {
    for (const auto* suffix : {"arm", "fail", "notify", "release"})
      ::unlink((base_ + "." + suffix).c_str());
  }
  void Signal(std::string_view suffix) const {
    std::ofstream file(base_ + "." + std::string(suffix));
    Check(file.good(), "create dependency gate signal");
  }
  bool WaitForLog(const Server& server, std::string_view marker) const {
    const auto until = std::chrono::steady_clock::now() + 5s;
    while (std::chrono::steady_clock::now() < until) {
      if (server.Log().find(marker) != std::string::npos) return true;
      if (!server.Running()) return false;
      std::this_thread::sleep_for(1ms);
    }
    return false;
  }

 private:
  std::string base_;
  ScopedEnvironment fault_;
};

void CheckLocalDependencyWakeup(bool hash, bool fail) {
  SCOPED_TRACE(hash ? "Hash" : "Set");
  PrivateDisk disk;
  disk.PreserveOnFailure();
  DependencyGate gate(disk);
  // Destroy the server before the future on ANY assertion/exception path.
  // Killing the child releases the socket, so a missed wake cannot hang the
  // test in std::async's joining destructor (nor wait for the gate timeout).
  std::future<Reply> successor;
  // Even an idle periodic flush notifies on exit. Put its interval beyond the
  // bounded test lifetime so it cannot rescue a missing terminal notification.
  // CommitTxWrites still explicitly requests all data and decision flushes.
  Server server(disk, 2, {}, {}, false, 2, "1G", {}, {}, 0, 3'600'000);
  server.PreserveOnFailure();
  Client client(server.port());
  const std::string key = "dependency";
  const std::string large_member(17000, 'm');
  ASSERT_EQ(
      client
          .Command(hash ? HashCommand(key)
                        : std::vector<std::string>{"SADD", key, large_member})
          .kind_,
      ':');
  client.Durable();
  const auto seed = client.Command({"DUMP", key});
  ASSERT_EQ(seed.kind_, '$');
  if (fail) gate.Signal("fail");
  gate.Signal("arm");
  const auto predecessor =
      hash ? std::vector<std::string>{"HSET", key, "counter", "predecessor"}
           : std::vector<std::string>{"SADD", key, "predecessor"};
  ASSERT_EQ(client.Command(predecessor).text_, "1");
  ASSERT_TRUE(gate.WaitForLog(server, "grouped dependency decision held txid="))
      << server.Log();
  const auto log = server.Log();
  const std::string prefix = "grouped dependency decision held txid=";
  const auto start = log.find(prefix) + prefix.size();
  const auto txid =
      log.substr(start, log.find_first_not_of("0123456789", start) - start);
  const auto registered = "grouped dependency waiter registered txid=" + txid;
  // RESTORE is one of the commands that commit before they reply.
  successor = std::async(
      std::launch::async, [key, value = seed.text_, port = server.port()] {
        return Client(port).Command({"RESTORE", key, "0", value, "REPLACE"});
      });
  ASSERT_TRUE(gate.WaitForLog(server, registered + " probed=false"))
      << server.Log();
  EXPECT_EQ(successor.wait_for(0s), std::future_status::timeout);
  gate.Signal("notify");
  // A real wake while kPending must run the loop and register again. Waiting
  // for this marker, rather than sleeping, proves the early wake was handled.
  ASSERT_TRUE(gate.WaitForLog(server, registered + " probed=true"))
      << server.Log();
  EXPECT_EQ(successor.wait_for(0s), std::future_status::timeout);
  gate.Signal("release");
  ASSERT_EQ(successor.wait_for(5s), std::future_status::ready) << server.Log();
  const auto reply = successor.get();
  if (fail) {
    EXPECT_EQ(reply.kind_, '-');
    EXPECT_NE(server.Log().find("injected grouped commit failure"),
              std::string::npos);
  } else {
    EXPECT_EQ(reply.text_, "OK");
    client.Durable();
    EXPECT_EQ(client.Command({hash ? "HLEN" : "SCARD", key}).text_,
              hash ? "256" : "1");
  }
}

TEST(GroupedHashWriteE2e, LocalSuccessorWaitsUntilCommitDecision) {
#if !LAVIK_TEST_FAULTS_AVAILABLE
  GTEST_SKIP() << "requires grouped dependency gate";
#endif
  for (const bool hash : {true, false}) CheckLocalDependencyWakeup(hash, false);
}

TEST(GroupedHashWriteE2e, LocalSuccessorWakesOnCommitFailure) {
#if !LAVIK_TEST_FAULTS_AVAILABLE
  GTEST_SKIP() << "requires grouped dependency gate";
#endif
  for (const bool hash : {true, false}) CheckLocalDependencyWakeup(hash, true);
}

void CheckLocalPipeline(bool hash, bool fail, bool exec) {
  SCOPED_TRACE(hash ? "Hash" : "Set");
  PrivateDisk disk;
  disk.PreserveOnFailure();
  const std::string key = "pipeline", large_member(17000, 'm');
  {
    DependencyGate gate(disk);
    std::future<void> settled;
    Server server(disk, 2, {}, {}, false, 2, "1G", {}, {}, 0, 50);
    server.PreserveOnFailure();
    Client client(server.port());
    ASSERT_EQ(
        client
            .Command(hash ? HashCommand(key)
                          : std::vector<std::string>{"SADD", key, large_member})
            .kind_,
        ':');
    client.Durable();
    if (fail) gate.Signal("fail");
    gate.Signal("arm");
    ASSERT_EQ(
        client
            .Command(
                hash ? std::vector<std::string>{"HSET", key, "counter", "first"}
                     : std::vector<std::string>{"SADD", key, "first"})
            .text_,
        "1");
    ASSERT_TRUE(
        gate.WaitForLog(server, "grouped dependency decision held txid="))
        << server.Log();
    // The predecessor is held deterministically, so replies prove staging did
    // not await disk.
    const auto second =
        hash ? std::vector<std::string>{"HSET", key, "counter", "second"}
             : std::vector<std::string>{"SADD", key, "second"};
    const auto removal = hash ? std::vector<std::string>{"HDEL", key, "field0"}
                              : std::vector<std::string>{"SREM", key, "first"};
    if (exec) {
      ASSERT_EQ(client.Command({"MULTI"}).text_, "OK");
      ASSERT_EQ(client.Command(second).text_, "QUEUED");
      ASSERT_EQ(client.Command(removal).text_, "QUEUED");
      const auto replies = client.Command({"EXEC"});
      ASSERT_EQ(replies.items_.size(), 2);
      EXPECT_EQ(replies.items_[0].text_, hash ? "0" : "1");
      EXPECT_EQ(replies.items_[1].text_, "1");
    } else {
      ASSERT_EQ(client.Command(second).text_, hash ? "0" : "1");
      ASSERT_EQ(client.Command(removal).text_, "1");
    }
    EXPECT_EQ(
        client
            .Command(hash
                         ? std::vector<std::string>{"HGET", key, "counter"}
                         : std::vector<std::string>{"SISMEMBER", key, "second"})
            .text_,
        hash ? "second" : "1");
    EXPECT_EQ(client.Command({"SET", "unrelated", "ready"}).text_, "OK");
    EXPECT_EQ(client.Command({"GET", "unrelated"}).text_, "ready");
    EXPECT_EQ(client.Command({"INFO", "STATS"})
                  .text_.find("storage_durability_pending:0\r\n"),
              std::string::npos);
    gate.Signal("notify");
    ASSERT_TRUE(gate.WaitForLog(
        server, "grouped dependency premature notification sent"))
        << server.Log();
    EXPECT_EQ(client.Command({"INFO", "STATS"})
                  .text_.find("storage_durability_pending:0\r\n"),
              std::string::npos);
    if (!fail)
      settled = std::async(std::launch::async, [port = server.port()] {
        Client observer(port);
        observer.Durable();
      });
    gate.Signal("release");
    if (fail) {
      ASSERT_EQ(server.Wait(true), 1) << server.Log();
      EXPECT_NE(server.Log().find("injected grouped commit failure"),
                std::string::npos);
    } else {
      ASSERT_EQ(settled.wait_for(5s), std::future_status::ready)
          << server.Log();
      settled.get();
      ASSERT_EQ(server.Wait(true), 0) << server.Log();
    }
  }
  Server recovered(disk, 3);
  Client client(recovered.port());
  if (hash) {
    EXPECT_EQ(client.Command({"HLEN", key}).text_, "256");
    const auto value = client.Command({"HGET", key, "counter"});
    if (fail)
      EXPECT_EQ(value.text_, "-1");
    else
      EXPECT_EQ(value.text_, "second");
    EXPECT_EQ(client.Command({"HEXISTS", key, "field0"}).text_,
              fail ? "1" : "0");
  } else {
    EXPECT_EQ(client.Command({"SCARD", key}).text_, fail ? "1" : "2");
    EXPECT_EQ(client.Command({"SISMEMBER", key, "second"}).text_,
              fail ? "0" : "1");
    EXPECT_EQ(client.Command({"SISMEMBER", key, large_member}).text_, "1");
  }
}

TEST(GroupedHashWriteE2e, OrdinarySuccessorsStageBeforePredecessorDecision) {
#if !LAVIK_TEST_FAULTS_AVAILABLE
  GTEST_SKIP() << "requires grouped dependency gate";
#endif
  for (const bool hash : {true, false}) CheckLocalPipeline(hash, false, false);
}

TEST(GroupedHashWriteE2e, FailedPredecessorPreventsSuccessorCommitAndRecovery) {
#if !LAVIK_TEST_FAULTS_AVAILABLE
  GTEST_SKIP() << "requires grouped dependency gate";
#endif
  for (const bool hash : {true, false}) CheckLocalPipeline(hash, true, false);
}

TEST(GroupedHashWriteE2e, ExecSuccessorsStageBeforePredecessorDecision) {
#if !LAVIK_TEST_FAULTS_AVAILABLE
  GTEST_SKIP() << "requires grouped dependency gate";
#endif
  for (const bool hash : {true, false})
    for (const bool fail : {false, true}) CheckLocalPipeline(hash, fail, true);
}

TEST(GroupedHashWriteE2e, OrderedTypesPipelineAndRecoverOrAbortTogether) {
#if !LAVIK_TEST_FAULTS_AVAILABLE
  GTEST_SKIP() << "requires grouped dependency gate";
#endif
  for (const std::string kind : {"list", "zset", "stream", "string"}) {
    for (const bool fail : {false, true}) {
      SCOPED_TRACE(kind + (fail ? " failure" : " success"));
      PrivateDisk disk;
      disk.PreserveOnFailure();
      const std::string key = "ordered-pipeline", large(17000, 'a');
      std::vector<std::string> seed, first, second;
      if (kind == "list") {
        seed = {"RPUSH", key, large, large};
        first = {"LSET", key, "0", std::string(17000, 'b')};
        second = {"LSET", key, "1", std::string(17000, 'c')};
      } else if (kind == "zset") {
        seed = {"ZADD", key, "1", large};
        first = {"ZADD", key, "2", "first"};
        second = {"ZADD", key, "3", "second"};
      } else if (kind == "stream") {
        seed = {"XADD", key, "1-0", "f", large};
        first = {"XADD", key, "2-0", "f", "first"};
        second = {"XADD", key, "3-0", "f", "second"};
      } else {
        seed = {"SET", key, std::string(32768, 'a')};
        first = {"SETRANGE", key, "0", "b"};
        second = {"SET", key, std::string(32768, 'c')};
      }
      auto read = [&](Client& client, bool changed) {
        if (kind == "list") {
          EXPECT_EQ(client.Command({"LINDEX", key, "0"}).text_,
                    std::string(17000, changed ? 'b' : 'a'));
          EXPECT_EQ(client.Command({"LINDEX", key, "1"}).text_,
                    std::string(17000, changed ? 'c' : 'a'));
        } else if (kind == "zset") {
          EXPECT_EQ(client.Command({"ZCARD", key}).text_, changed ? "3" : "1");
          EXPECT_EQ(client.Command({"ZSCORE", key, "second"}).text_,
                    changed ? "3" : "-1");
        } else if (kind == "stream") {
          EXPECT_EQ(client.Command({"XLEN", key}).text_, changed ? "3" : "1");
        } else {
          EXPECT_EQ(client.Command({"GET", key}).text_,
                    std::string(32768, changed ? 'c' : 'a'));
        }
      };
      {
        DependencyGate gate(disk);
        std::future<void> settled;
        Server server(disk, 2, {}, {}, false, 2, "1G", {}, {}, 0, 50);
        server.PreserveOnFailure();
        Client client(server.port());
        ASSERT_NE(client.Command(seed).kind_, '-');
        client.Durable();
        if (fail) gate.Signal("fail");
        gate.Signal("arm");
        ASSERT_NE(client.Command(first).kind_, '-');
        ASSERT_TRUE(
            gate.WaitForLog(server, "grouped dependency decision held txid="))
            << server.Log();
        ASSERT_NE(client.Command(second).kind_, '-');
        read(client, true);
        EXPECT_EQ(client.Command({"INFO", "STATS"})
                      .text_.find("storage_durability_pending:0\r\n"),
                  std::string::npos);
        if (!fail)
          settled = std::async(std::launch::async, [port = server.port()] {
            Client observer(port);
            observer.Durable();
          });
        gate.Signal("release");
        if (fail) {
          ASSERT_EQ(server.Wait(true), 1) << server.Log();
        } else {
          ASSERT_EQ(settled.wait_for(5s), std::future_status::ready)
              << server.Log();
          settled.get();
          ASSERT_EQ(server.Wait(true), 0) << server.Log();
        }
      }
      Server recovered(disk, 3);
      Client client(recovered.port());
      read(client, !fail);
    }
  }
}

TEST(GroupedHashWriteE2e, MultiKeyMetadataDependenciesFailClosedWithTheWriter) {
#if !LAVIK_TEST_FAULTS_AVAILABLE
  GTEST_SKIP() << "requires grouped dependency gate";
#endif
  for (const bool fail : {false, true}) {
    SCOPED_TRACE(fail ? "failure" : "success");
    PrivateDisk disk;
    disk.PreserveOnFailure();
    {
      DependencyGate gate(disk);
      std::future<void> settled;
      Server server(disk, 1, {}, {}, false, 2, "1G", {}, {}, 0, 50);
      server.PreserveOnFailure();
      Client client(server.port());
      ASSERT_EQ(client.Command(HashCommand("a")).text_, "256");
      ASSERT_EQ(client.Command(HashCommand("b")).text_, "256");
      client.Durable();
      if (fail) gate.Signal("fail");
      gate.Signal("arm");
      ASSERT_EQ(client.Command({"HSET", "a", "counter", "a-new"}).text_, "1");
      ASSERT_TRUE(
          gate.WaitForLog(server, "grouped dependency decision held txid="))
          << server.Log();
      ASSERT_EQ(client.Command({"HSET", "b", "counter", "b-new"}).text_, "1");
      // Unlike per-command auxiliary batches, root-only metadata updates can
      // collect both still-pending predecessors without a synchronous commit.
      ASSERT_EQ(client.Command({"MULTI"}).text_, "OK");
      ASSERT_EQ(client.Command({"PEXPIRE", "a", "600000"}).text_, "QUEUED");
      ASSERT_EQ(client.Command({"PEXPIRE", "b", "600000"}).text_, "QUEUED");
      const auto reply = client.Command({"EXEC"});
      ASSERT_EQ(reply.items_.size(), 2);
      ASSERT_EQ(reply.items_[0].text_, "1");
      ASSERT_EQ(reply.items_[1].text_, "1");
      if (!fail)
        settled = std::async(std::launch::async, [port = server.port()] {
          Client observer(port);
          observer.Durable();
        });
      gate.Signal("release");
      if (fail) {
        ASSERT_EQ(server.Wait(true), 1) << server.Log();
      } else {
        ASSERT_EQ(settled.wait_for(5s), std::future_status::ready)
            << server.Log();
        settled.get();
        ASSERT_EQ(server.Wait(true), 0) << server.Log();
      }
    }
    Server recovered(disk, 2);
    Client client(recovered.port());
    EXPECT_EQ(client.Command({"HGET", "a", "counter"}).text_,
              fail ? "-1" : "a-new");
    EXPECT_EQ(client.Command({"HGET", "b", "counter"}).text_,
              fail ? "-1" : "b-new");
    if (fail) {
      EXPECT_EQ(client.Command({"PTTL", "a"}).text_, "-1");
      EXPECT_EQ(client.Command({"PTTL", "b"}).text_, "-1");
    } else {
      EXPECT_GT(std::stoll(client.Command({"PTTL", "a"}).text_), 0);
      EXPECT_GT(std::stoll(client.Command({"PTTL", "b"}).text_), 0);
    }
  }
}

TEST(GroupedHashWriteE2e,
     FailedExecCommandRollsBackWithoutLeakingDependencies) {
#if !LAVIK_TEST_FAULTS_AVAILABLE
  GTEST_SKIP() << "requires grouped dependency and auxiliary-write faults";
#endif
  for (const bool fail : {false, true}) {
    SCOPED_TRACE(fail ? "fail-stop" : "commit");
    PrivateDisk disk;
    disk.PreserveOnFailure();
    {
      Server seed(disk, 1);
      Client client(seed.port());
      ASSERT_EQ(client.Command(HashCommand("a")).text_, "256");
      ASSERT_EQ(client.Command(HashCommand("b")).text_, "256");
      client.Durable();
      ASSERT_EQ(seed.Wait(true), 0) << seed.Log();
    }
    {
      DependencyGate gate(disk);
      std::future<void> settled;
      Server server(disk, 1, {}, "b", false, 2, "1G", {}, {}, 0, 50);
      server.PreserveOnFailure();
      Client client(server.port());
      if (fail) gate.Signal("fail");
      gate.Signal("arm");
      // This changes one group, whereas the EXEC replacement below fails on
      // its second auxiliary group before publishing any replacement root.
      ASSERT_EQ(
          client.Command({"HSET", "b", "field0", std::string(128, 'p')}).text_,
          "0");
      ASSERT_TRUE(
          gate.WaitForLog(server, "grouped dependency decision held txid="))
          << server.Log();
      ASSERT_EQ(client.Command({"MULTI"}).text_, "OK");
      ASSERT_EQ(client.Command({"PEXPIRE", "a", "600000"}).text_, "QUEUED");
      ASSERT_EQ(client.Command(HashCommand("b", 'w')).text_, "QUEUED");
      ASSERT_EQ(
          client.Command({"HSET", "a", "field0", std::string(128, 'a')}).text_,
          "QUEUED");
      const auto reply = client.Command({"EXEC"});
      ASSERT_EQ(reply.items_.size(), 3) << reply.text_ << server.Log();
      EXPECT_EQ(reply.items_[0].text_, "1");
      EXPECT_EQ(reply.items_[1].kind_, '-');
      EXPECT_EQ(reply.items_[2].text_, "0");
      if (!fail)
        settled = std::async(std::launch::async, [port = server.port()] {
          Client observer(port);
          observer.Durable();
        });
      gate.Signal("release");
      if (fail) {
        ASSERT_EQ(server.Wait(true), 1) << server.Log();
      } else {
        ASSERT_EQ(settled.wait_for(5s), std::future_status::ready)
            << server.Log();
        settled.get();
        ASSERT_EQ(server.Wait(true), 0) << server.Log();
      }
    }
    // A command-local rollback preserves the other EXEC effects on success.
    // A terminal background failure instead fences all remaining commits.
    Server recovered(disk, 2);
    Client client(recovered.port());
    EXPECT_EQ(client.Command({"HGET", "a", "field0"}).text_,
              std::string(128, fail ? 'v' : 'a'));
    if (fail)
      EXPECT_EQ(client.Command({"PTTL", "a"}).text_, "-1");
    else
      EXPECT_GT(std::stoll(client.Command({"PTTL", "a"}).text_), 0);
    EXPECT_EQ(client.Command({"HGET", "b", "field0"}).text_,
              std::string(128, fail ? 'v' : 'p'));
  }
}

TEST(HashReplaceE2e, ColdReplacementDoesNotLoadOldPayload) {
#if !LAVIK_TEST_FAULTS_AVAILABLE
  GTEST_SKIP() << "requires payload read fault hook";
#endif
  for (const bool grouped : {false, true}) {
    SCOPED_TRACE(grouped ? "grouped" : "compact");
    PrivateDisk disk;
    {
      Server server(disk);
      Client client(server.port());
      auto seed = grouped
                      ? HashCommand("hash")
                      : std::vector<std::string>{"HSET", "hash", "old", "v"};
      ASSERT_NE(client.Command(seed).kind_, '-');
      client.Durable();
      ASSERT_EQ(server.Wait(true), 0) << server.Log();
    }
    {
      std::unique_ptr<Server> server;
      {
        ScopedEnvironment fault("LAVIK_FAIL_VALUE_READ_KEY", "hash");
        server = std::make_unique<Server>(disk);
      }
      Client client(server->port());
      EXPECT_NE(client.Command({"HMSET", "hash", "old", "changed"})
                    .text_.find("injected value payload read failure"),
                std::string::npos);
      ASSERT_EQ(
          client.Command({"LAVIK.HREPLACE", "hash", "new", "image"}).text_,
          "OK");
      EXPECT_EQ(client.Command({"HLEN", "hash"}).text_, "1");
      client.Durable();
      ASSERT_EQ(server->Wait(true), 0) << server->Log();
    }
    Server recovered(disk);
    Client client(recovered.port());
    EXPECT_EQ(client.Command({"HLEN", "hash"}).text_, "1");
    EXPECT_EQ(client.Command({"HGET", "hash", "new"}).text_, "image");
  }
}

std::uint64_t MemoryInfoField(Client& client, std::string_view field) {
  const auto info = client.Command({"INFO", "memory"}).text_;
  const auto prefix = std::string(field) + ":";
  const auto at = info.find(prefix);
  Check(at != std::string::npos, "missing memory metric");
  return std::stoull(info.substr(at + prefix.size()));
}

bool AwaitSourceLog(const Server& server, std::string_view marker) {
  const auto deadline = std::chrono::steady_clock::now() + 30s;
  do {
    if (server.Log().find(marker) != std::string::npos) return true;
    std::this_thread::sleep_for(10ms);
  } while (std::chrono::steady_clock::now() < deadline);
  return false;
}

// Split send/read so the fixture can inspect other keys while one command
// awaits disk I/O. No timing guess is needed to start the concurrent work:
// the production Debug hook announces that the state mutex is already free.
class PendingHashWrite {
 public:
  explicit PendingHashWrite(std::uint16_t port) {
    fd_ = ::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
    Check(fd_ >= 0, "pending Hash socket failed");
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_port = htons(port);
    address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    if (::connect(fd_, reinterpret_cast<sockaddr*>(&address),
                  sizeof(address)) != 0) {
      ::close(fd_);
      fd_ = -1;
      throw std::runtime_error("pending Hash connect failed");
    }
    const timeval timeout{.tv_sec = 15, .tv_usec = 0};
    ::setsockopt(fd_, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout));
  }
  ~PendingHashWrite() {
    if (fd_ >= 0) ::close(fd_);
  }
  void Send(const std::vector<std::string>& args) {
    std::string wire = "*" + std::to_string(args.size()) + "\r\n";
    for (const auto& arg : args)
      wire += "$" + std::to_string(arg.size()) + "\r\n" + arg + "\r\n";
    std::string_view remaining(wire);
    while (!remaining.empty()) {
      const auto sent =
          ::send(fd_, remaining.data(), remaining.size(), MSG_NOSIGNAL);
      if (sent < 0 && errno == EINTR) continue;
      Check(sent > 0, "pending Hash send failed");
      remaining.remove_prefix(sent);
    }
  }
  bool HasReply() {
    char byte;
    ssize_t received;
    do {
      received = ::recv(fd_, &byte, 1, MSG_PEEK | MSG_DONTWAIT);
    } while (received < 0 && errno == EINTR);
    if (received < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) return false;
    Check(received > 0, "pending Hash connection ended early");
    return true;
  }
  std::string ReadStatus() {
    std::string line;
    while (!line.ends_with("\r\n")) {
      char byte;
      const auto received = ::recv(fd_, &byte, 1, 0);
      if (received < 0 && errno == EINTR) continue;
      Check(received > 0, "pending Hash response ended early");
      line += byte;
      Check(line.size() < 4096, "unexpected pending Hash response");
    }
    return line;
  }

 private:
  int fd_ = -1;
};

std::vector<std::string> SmallHashCommand(const std::string& key) {
  std::vector<std::string> command{"HSET", key};
  for (unsigned i = 0; i < 10; ++i) {
    command.push_back("field" + std::to_string(i));
    command.emplace_back(128, 'v');
  }
  return command;
}

TEST(GroupedHashWriteE2e, ColdCompactWritesReleaseStateButKeepTheKeyLocked) {
#if !LAVIK_TEST_FAULTS_AVAILABLE
  GTEST_SKIP() << "requires Debug/fault compact Hash write pause hook";
#endif
  for (const auto* verb : {"HSET", "HMSET"}) {
    SCOPED_TRACE(verb);
    PrivateDisk disk;
    const std::string key = "compact-cold";
    {
      Server server(disk, 1);
      Client client(server.port());
      ASSERT_EQ(client.Command(SmallHashCommand(key)).text_, "10");
      ASSERT_EQ(client.Command({"HSET", "other-hash", "seed", "keep"}).text_,
                "1");
      ASSERT_EQ(client.Command({"SET", "other-string", "before"}).text_, "OK");
      client.Durable();
      ASSERT_EQ(server.Wait(true), 0) << server.Log();
    }
    ASSERT_TRUE(disk.Auxiliaries(key).empty());
    {
      ScopedEnvironment paused_key("LAVIK_COMPACT_HASH_WRITE_PAUSE_KEY",
                                   key.c_str());
      ScopedEnvironment pause_ms("LAVIK_COMPACT_HASH_WRITE_PAUSE_MS", "3000");
      // One worker makes all three keys share the same WorkerStore mutex.
      // No value read precedes A after restart, so A loads the old disk value.
      Server server(disk, 1);
      Client client(server.port());
      PendingHashWrite first(server.port()), second(server.port());
      first.Send({verb, key, "field0", "first"});
      ASSERT_TRUE(
          AwaitSourceLog(server, "compact hash write pause armed key=" + key))
          << server.Log();
      second.Send({"HSET", key, "second", "second"});
      EXPECT_EQ(client.Command({"SET", "other-string", "after"}).text_, "OK");
      EXPECT_EQ(
          client.Command({"HSET", "other-hash", "new", "independent"}).text_,
          "1");
      EXPECT_EQ(client.Command({"GET", "other-string"}).text_, "after");
      EXPECT_EQ(client.Command({"HGET", "other-hash", "new"}).text_,
                "independent");
      // Success after A resumed would not prove independence. Check the
      // explicit completion marker as well as both still-pending responses.
      EXPECT_EQ(
          server.Log().find("compact hash write pause complete key=" + key),
          std::string::npos)
          << server.Log();
      EXPECT_FALSE(first.HasReply());
      EXPECT_FALSE(second.HasReply());
      EXPECT_EQ(first.ReadStatus(),
                std::string_view(verb) == "HSET" ? ":0\r\n" : "+OK\r\n");
      EXPECT_EQ(second.ReadStatus(), ":1\r\n");
      EXPECT_EQ(client.Command({"HGET", key, "field0"}).text_, "first");
      EXPECT_EQ(client.Command({"HGET", key, "second"}).text_, "second");
      EXPECT_EQ(client.Command({"HLEN", key}).text_, "11");
      client.Durable();
      ASSERT_EQ(server.Wait(true), 0) << server.Log();
    }
    Server recovered(disk, 1);
    Client client(recovered.port());
    EXPECT_EQ(client.Command({"HGET", key, "field0"}).text_, "first");
    EXPECT_EQ(client.Command({"HGET", key, "second"}).text_, "second");
    for (unsigned i = 1; i < 10; ++i)
      EXPECT_EQ(
          client.Command({"HGET", key, "field" + std::to_string(i)}).text_,
          std::string(128, 'v'));
    EXPECT_EQ(client.Command({"HGET", "other-hash", "seed"}).text_, "keep");
    ASSERT_EQ(recovered.Wait(true), 0) << recovered.Log();
  }
}

TEST(GroupedHashWriteE2e,
     ColdCompactNoopWatchHmsetTtlAndPromotionKeepSemantics) {
  PrivateDisk disk;
  const std::string key = "compact-semantics";
  {
    Server server(disk, 1);
    Client client(server.port());
    ASSERT_EQ(client.Command(SmallHashCommand(key)).text_, "10");
    ASSERT_EQ(client.Command({"EXPIRE", key, "600"}).text_, "1");
    client.Durable();
    ASSERT_EQ(server.Wait(true), 0) << server.Log();
  }
  ASSERT_TRUE(disk.Auxiliaries(key).empty());
  {
    Server server(disk, 1);
    Client client(server.port()), watcher(server.port());
    const auto ttl = std::stoll(client.Command({"PTTL", key}).text_);
    ASSERT_GT(ttl, 0);
    ASSERT_EQ(watcher.Command({"WATCH", key}).text_, "OK");
    ASSERT_EQ(
        client.Command({"HSET", key, "field0", std::string(128, 'v')}).text_,
        "0");
    ASSERT_EQ(watcher.Command({"MULTI"}).text_, "OK");
    ASSERT_EQ(watcher.Command({"HGET", key, "field0"}).text_, "QUEUED");
    const auto aborted = watcher.Command({"EXEC"});
    // Redis dirties WATCH for a successful HSET even when bytes do not change.
    EXPECT_EQ(aborted.kind_, '*');
    EXPECT_EQ(aborted.text_, "-1");
    ASSERT_EQ(
        client.Command({"HMSET", key, "field0", "changed", "extra", "kept"})
            .text_,
        "OK");
    EXPECT_EQ(client.Command({"HGET", key, "field0"}).text_, "changed");
    EXPECT_EQ(client.Command({"HLEN", key}).text_, "11");
    const auto after_hmset = std::stoll(client.Command({"PTTL", key}).text_);
    EXPECT_GT(after_hmset, 0);
    EXPECT_LE(after_hmset, ttl);
    // This starts compact but must rejoin the existing locked promotion path.
    ASSERT_EQ(client.Command(HashCommand(key, 'p')).text_, "246");
    EXPECT_EQ(client.Command({"HLEN", key}).text_, "257");
    EXPECT_EQ(client.Command({"HGET", key, "extra"}).text_, "kept");
    const auto after_promotion =
        std::stoll(client.Command({"PTTL", key}).text_);
    EXPECT_GT(after_promotion, 0);
    EXPECT_LE(after_promotion, after_hmset);
    client.Durable();
    ASSERT_EQ(server.Wait(true), 0) << server.Log();
  }
  ASSERT_FALSE(disk.Auxiliaries(key).empty());
  Server recovered(disk, 1);
  Client client(recovered.port());
  EXPECT_EQ(client.Command({"HLEN", key}).text_, "257");
  EXPECT_EQ(client.Command({"HGET", key, "field255"}).text_,
            std::string(128, 'p'));
  EXPECT_EQ(client.Command({"HGET", key, "extra"}).text_, "kept");
  EXPECT_GT(std::stoll(client.Command({"PTTL", key}).text_), 0);
  ASSERT_EQ(recovered.Wait(true), 0) << recovered.Log();
}

TEST(GroupedHashWriteE2e, PublicationHandoffOomFailsClosedAndRecoversOldGraph) {
#if !LAVIK_TEST_FAULTS_AVAILABLE
  GTEST_SKIP() << "requires handoff rejection after grouped root staging";
#endif
  const std::string old_value(20 * 1024, 'o');
  const std::string new_value(20 * 1024, 'n');
  // The deadline must still be in the future when storage selects the grouped
  // metadata path. An elapsed deadline takes the tombstone path instead and
  // never reaches the publication-handoff fault this test is exercising.
  constexpr auto expiration_ttl = 5000ms;
  const std::string expiration_ms = std::to_string(expiration_ttl.count());
  struct Case {
    std::vector<std::string> initial_, mutation_, read_;
    std::string expected_;
  };
  const std::vector<Case> cases{{{"HSET", "handoff", "field", old_value},
                                 {"HSET", "handoff", "field", new_value},
                                 {"HGET", "handoff", "field"},
                                 old_value},
                                {{"SADD", "handoff", old_value},
                                 {"SADD", "handoff", new_value},
                                 {"SCARD", "handoff"},
                                 "1"},
                                {{"RPUSH", "handoff", old_value},
                                 {"LSET", "handoff", "0", new_value},
                                 {"LINDEX", "handoff", "0"},
                                 old_value},
                                {{"ZADD", "handoff", "1", old_value},
                                 {"ZADD", "handoff", "2", old_value},
                                 {"ZSCORE", "handoff", old_value},
                                 "1"},
                                {{"HSET", "handoff", "field", old_value},
                                 {"PEXPIRE", "handoff", expiration_ms},
                                 {"HGET", "handoff", "field"},
                                 old_value}};
  for (const auto& test : cases) {
    SCOPED_TRACE(test.mutation_.front());
    PrivateDisk disk;
    {
      Server server(disk, 1);
      Client client(server.port());
      ASSERT_NE(client.Command(test.initial_).kind_, '-');
      client.Durable();
      ASSERT_EQ(server.Wait(true), 0) << server.Log();
    }
    ASSERT_FALSE(disk.Auxiliaries("handoff").empty());
    {
      std::unique_ptr<Server> server;
      {
        ScopedEnvironment fault("LAVIK_FAIL_GROUP_HANDOFF_KEY", "handoff");
        server = std::make_unique<Server>(disk, 1);
      }
      Client client(server->port());
      const auto failed = client.Command(test.mutation_);
      ASSERT_EQ(failed.kind_, '-') << failed.text_;
      EXPECT_NE(failed.text_.find("OOM"), std::string::npos);
      EXPECT_EQ(client.Command(test.read_).kind_, '-');
      EXPECT_EQ(client.Command({"TYPE", "handoff"}).kind_, '-');
      if (test.mutation_.front() == "PEXPIRE") {
        // A failed published root must remain unreadable even after its
        // tentative TTL elapses; expiry must not hide the failed decision.
        std::this_thread::sleep_for(expiration_ttl + 100ms);
        EXPECT_EQ(client.Command(test.read_).kind_, '-');
        EXPECT_EQ(client.Command({"TYPE", "handoff"}).kind_, '-');
      }
      // The fixture terminates this fail-stopped child without committing its
      // undecided root. Recovery must select the preceding complete graph.
    }
    Server recovered(disk, 3);
    Client client(recovered.port());
    EXPECT_EQ(client.Command(test.read_).text_, test.expected_);
    EXPECT_EQ(client.Command({"PTTL", "handoff"}).text_, "-1");
    EXPECT_EQ(client.Command({"SET", "after-recovery", "ok"}).text_, "OK");
    client.Durable();
    EXPECT_EQ(recovered.Wait(true), 0) << recovered.Log();
  }
}

class GroupedHashWriteCrashE2e : public testing::TestWithParam<const char*> {};

TEST_P(GroupedHashWriteCrashE2e, UncommittedOuterNeverPublishesPartialHash) {
#if !LAVIK_TEST_FAULTS_AVAILABLE
  GTEST_SKIP() << "requires Debug/fault crash hook";
#endif
  PrivateDisk disk;
  {
    Server server(disk);
    Client client(server.port());
    ASSERT_EQ(client.Command(HashCommand("hash")).text_, "256");
    client.Durable();
    ASSERT_EQ(server.Wait(true), 0) << server.Log();
  }
  {
    Server server(disk, 2, GetParam());
    Client client(server.port());
    EXPECT_EQ(client.Command({"MULTI"}).text_, "OK");
    if (std::string_view(GetParam()) == "group-extents-durable-before-record") {
      EXPECT_EQ(client
                    .Command({"HSET", "hash", "field0",
                              std::string(9 * 1024 * 1024, 'X')})
                    .text_,
                "QUEUED");
    } else {
      EXPECT_EQ(client.Command(HashCommand("hash", 'x')).text_, "QUEUED");
    }
    EXPECT_THROW(client.Command({"EXEC"}), std::runtime_error);
    EXPECT_EQ(server.Wait(), 86) << server.Log();
  }
  Server recovered(disk, 3);
  Client client(recovered.port());
  EXPECT_EQ(client.Command({"HLEN", "hash"}).text_, "256");
  for (unsigned i = 0; i < 256; ++i) {
    EXPECT_EQ(
        client.Command({"HGET", "hash", "field" + std::to_string(i)}).text_,
        std::string(128, 'v'));
  }
}

TEST_P(GroupedHashWriteCrashE2e, ReplacementNeverRevivesPartialOrOldFields) {
#if !LAVIK_TEST_FAULTS_AVAILABLE
  GTEST_SKIP() << "requires Debug/fault crash hook";
#endif
  PrivateDisk disk;
  {
    Server server(disk);
    Client client(server.port());
    ASSERT_EQ(client.Command(HashCommand("hash")).text_, "256");
    client.Durable();
    ASSERT_EQ(server.Wait(true), 0) << server.Log();
  }
  {
    Server server(disk, 2, GetParam());
    Client client(server.port());
    auto replacement = HashCommand("hash", 'r');
    replacement[0] = "LAVIK.HREPLACE";
    if (std::string_view(GetParam()) == "group-extents-durable-before-record")
      replacement = {"LAVIK.HREPLACE", "hash", "only",
                     std::string(9 * 1024 * 1024, 'r')};
    ASSERT_EQ(client.Command({"MULTI"}).text_, "OK");
    ASSERT_EQ(client.Command(replacement).text_, "QUEUED");
    EXPECT_THROW(client.Command({"EXEC"}), std::runtime_error);
    EXPECT_EQ(server.Wait(), 86) << server.Log();
  }
  Server recovered(disk, 3);
  Client client(recovered.port());
  EXPECT_EQ(client.Command({"HLEN", "hash"}).text_, "256");
  EXPECT_EQ(client.Command({"HGET", "hash", "only"}).text_, "-1");
  for (unsigned i = 0; i < 256; ++i)
    EXPECT_EQ(
        client.Command({"HGET", "hash", "field" + std::to_string(i)}).text_,
        std::string(128, 'v'));
}

INSTANTIATE_TEST_SUITE_P(
    BatchWindows, GroupedHashWriteCrashE2e,
    testing::Values("group-batch-before-root",
                    "group-root-staged-before-batch-decision",
                    "group-batch-durable-before-outer-decision",
                    "group-extents-durable-before-record"));

}  // namespace

int main(int argc, char** argv) {
  testing::InitGoogleTest(&argc, argv);
  // Discovery lists cases without starting a server or entering a fixture.
  if (GTEST_FLAG_GET(list_tests)) return RUN_ALL_TESTS();
  if (argc != 2) return 2;
  grouped_e2e::server_binary = argv[1];
  return RUN_ALL_TESTS();
}
