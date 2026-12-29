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

#include "lavik/replication_command.h"

#include <gtest/gtest.h>

#include <array>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <span>
#include <string>
#include <utility>
#include <vector>

#include "lavik/command.h"
#include "lavik/memory.h"

namespace {

class CaptureMemoryScope {
 public:
  CaptureMemoryScope() : previous_(lavik::CurrentMemoryAccountingShard()) {
    EXPECT_TRUE(lavik::InitMemoryLimit(1024ULL * 1024 * 1024, 1).ok());
    lavik::BindMemoryAccountingShard(0);
  }
  ~CaptureMemoryScope() {
    EXPECT_TRUE(lavik::InitMemoryLimit(1024ULL * 1024 * 1024, 1).ok());
    lavik::BindMemoryAccountingShard(previous_ == 0 ? lavik::kMaxMemoryWorkers
                                                    : previous_ - 1);
  }

 private:
  unsigned previous_;
};

std::string ReadCommandSource(lavik::ReplicationCommandPayloadSource& source,
                              std::uint64_t offset, std::size_t count) {
  std::string encoded(count, '\0');
  auto task = source.Read(offset, std::as_writable_bytes(std::span(encoded)));
  // This in-memory source never suspends. Detect any future asynchronous
  // dependency instead of resuming a coroutine owned by another operation.
  auto handle = std::move(task).ReleaseHandle();
  handle.resume();
  EXPECT_TRUE(handle.done());
  if (handle.done()) EXPECT_TRUE(handle.promise().value_.ok());
  handle.destroy();
  return encoded;
}

std::string ReadCommandSource(lavik::ReplicationCommandPayloadSource& source) {
  return ReadCommandSource(source, 0, source.size());
}

TEST(ReplicationCommandTest, CaptureChargeFollowsMovedEffects) {
  CaptureMemoryScope memory;
  const auto baseline = lavik::WorkerMemoryAccountingBytes(0);
  {
    lavik::CapturedReplicationCommands pending;
    {
      lavik::ReplicationCommandCapture capture;
      ASSERT_TRUE(capture.ReserveAdditionalCommands(2).ok());
      capture.Record(0, {"DEL", "destination"});
      capture.Record(0, {"SADD", "destination", std::string(2048, 'v')});
      auto effects = capture.Take();
      pending = std::move(effects.commands_);
    }
    ASSERT_EQ(pending.size(), 2);
    ASSERT_NE(pending[0].retained_charge_, nullptr);
    EXPECT_NE(pending[0].retained_charge_, pending[1].retained_charge_);
    EXPECT_GE(lavik::WorkerMemoryAccountingBytes(0) - baseline, 2048);
    EXPECT_EQ(pending[1].args_.back(), std::string(2048, 'v'));
  }
  EXPECT_EQ(lavik::WorkerMemoryAccountingBytes(0), baseline);
}

TEST(ReplicationCommandTest, CaptureCountOverflowPreservesEarlierEffects) {
  CaptureMemoryScope memory;
  const auto baseline = lavik::WorkerMemoryAccountingBytes(0);
  {
    lavik::ReplicationCommandCapture capture;
    ASSERT_TRUE(capture.ReserveAdditionalCommands(1).ok());
    capture.Record(0, {"SET", "prefix", "kept"});
    const auto charged = lavik::WorkerMemoryAccountingBytes(0);
    EXPECT_EQ(
        capture
            .ReserveAdditionalCommands(std::numeric_limits<std::size_t>::max())
            .code(),
        absl::StatusCode::kResourceExhausted);
    EXPECT_EQ(lavik::WorkerMemoryAccountingBytes(0), charged);
    auto effects = capture.Take();
    ASSERT_EQ(effects.commands_.size(), 1);
    EXPECT_EQ(effects.commands_[0].args_,
              (std::vector<std::string>{"SET", "prefix", "kept"}));
  }
  EXPECT_EQ(lavik::WorkerMemoryAccountingBytes(0), baseline);
}

TEST(ReplicationCommandTest, AdmittedCaptureAccountsAboveSoftBudget) {
  CaptureMemoryScope memory;
  const auto baseline = lavik::WorkerMemoryAccountingBytes(0);
  {
    lavik::RetainedMemoryCharge occupied;
    occupied.Account(lavik::CurrentMemoryAccountingShard(),
                     1024ULL * 1024 * 1024);
    ASSERT_TRUE(lavik::WouldExceedMemoryLimit(0));
    const auto before = lavik::WorkerMemoryAccountingBytes(0);
    {
      lavik::ReplicationCommandCapture capture;
      std::vector<std::string> args{"SET", "key", std::string(2048, 'v')};
      ASSERT_TRUE(capture.ReserveAdditionalCommands(1).ok());
      capture.Record(0, std::move(args));
      EXPECT_GE(lavik::WorkerMemoryAccountingBytes(0) - before, 2048);
      auto effects = capture.Take();
      ASSERT_EQ(effects.commands_.size(), 1);
      EXPECT_EQ(effects.commands_[0].args_.back(), std::string(2048, 'v'));
    }
    EXPECT_EQ(lavik::WorkerMemoryAccountingBytes(0), before);
  }
  EXPECT_EQ(lavik::WorkerMemoryAccountingBytes(0), baseline);
}

TEST(ReplicationCommandTest, AcceptedCommandChargesSpareCapacityOnce) {
  CaptureMemoryScope memory;
  const auto baseline = lavik::WorkerMemoryAccountingBytes(0);
  {
    lavik::storage::ReplicationCommandAppend command;
    command.args_ = {"SET", "key", "value"};
    command.args_.reserve(64);
    command.args_.back().reserve(4096);
    lavik::storage::AccountReplicationCommand(&command);
    const auto charged = lavik::WorkerMemoryAccountingBytes(0);
    const auto capacity = command.args_.capacity() * sizeof(std::string) +
                          command.args_.back().capacity() + 1;
    EXPECT_GE(charged - baseline, static_cast<std::int64_t>(capacity));
    lavik::storage::AccountReplicationCommand(&command);
    EXPECT_EQ(lavik::WorkerMemoryAccountingBytes(0), charged);
  }
  EXPECT_EQ(lavik::WorkerMemoryAccountingBytes(0), baseline);
}

TEST(ReplicationCommandTest, CopiedCaptureOwnsItsAllocationCharge) {
  CaptureMemoryScope memory;
  const auto baseline = lavik::WorkerMemoryAccountingBytes(0);
  {
    lavik::CapturedReplicationCommand original{
        0, {"SET", "key", std::string(2048, 'v')}};
    const auto before_copy = lavik::WorkerMemoryAccountingBytes(0);
    {
      auto copied = original;
      EXPECT_NE(copied.retained_charge_, original.retained_charge_);
      EXPECT_GE(lavik::WorkerMemoryAccountingBytes(0) - before_copy, 2048);
      EXPECT_EQ(copied.args_, original.args_);
    }
    EXPECT_EQ(lavik::WorkerMemoryAccountingBytes(0), before_copy);
  }
  EXPECT_EQ(lavik::WorkerMemoryAccountingBytes(0), baseline);
}

TEST(ReplicationCommandTest, UnusedCapturePreparationDoesNotBurdenNextCommand) {
  CaptureMemoryScope memory;
  const auto baseline = lavik::WorkerMemoryAccountingBytes(0);
  lavik::ReplicationCommandCapture capture;
  ASSERT_TRUE(capture.ReserveAdditionalCommands(2).ok());
  capture.MarkHandled();
  ASSERT_GT(lavik::WorkerMemoryAccountingBytes(0), baseline);
  capture.ReleaseUnusedPreparation();
  EXPECT_EQ(lavik::WorkerMemoryAccountingBytes(0), baseline);
  auto empty = capture.Take();
  EXPECT_TRUE(empty.handled_);
  EXPECT_TRUE(empty.commands_.empty());

  ASSERT_TRUE(capture.ReserveAdditionalCommands(1).ok());
  capture.Record(0, {"SET", "kept", "value"});
  const auto charged = lavik::WorkerMemoryAccountingBytes(0);
  capture.ReleaseUnusedPreparation();
  EXPECT_EQ(lavik::WorkerMemoryAccountingBytes(0), charged);
  EXPECT_EQ(capture.Take().commands_.size(), 1);
}

TEST(ReplicationCommandTest, SetAlreadyCarriesFinalExpirationSemantics) {
  std::vector<std::string> plain{"SET", "key", "value"};
  lavik::AppendReplicationExpirationEffect(&plain, 0, 0, "key", true, 0);
  EXPECT_EQ(plain, (std::vector<std::string>{"SET", "key", "value"}));

  std::vector<std::string> expiring{"SET", "key", "value", "PXAT", "123456"};
  lavik::AppendReplicationExpirationEffect(&expiring, 0, 0, "key", true,
                                           123456);
  EXPECT_EQ(expiring, (std::vector<std::string>{"SET", "key", "value", "PXAT",
                                                "123456"}));
}

TEST(ReplicationCommandTest, NumericAfterImageEncodesCommittedTtlInSet) {
  std::vector<std::string> persistent{"SET", "counter", "1", "KEEPTTL"};
  auto timed = persistent;
  lavik::AppendReplicationExpirationEffect(&persistent, 0, 0, "counter", true,
                                           0);
  lavik::AppendReplicationExpirationEffect(&timed, 0, 0, "counter", true, 100);
  EXPECT_EQ(persistent, (std::vector<std::string>{"SET", "counter", "1"}));
  EXPECT_EQ(timed,
            (std::vector<std::string>{"SET", "counter", "1", "PXAT", "100"}));
}

TEST(ReplicationCommandTest, CompanionMustMatchDatabaseKeyAndAbsoluteDeadline) {
  const std::vector<std::string> mset{"mset", "a", "value", "b", "a"};
  for (const auto key : {"a", "b"}) {
    auto args = mset;
    lavik::AppendReplicationExpirationEffect(&args, 2, 2, key, true, 0);
    EXPECT_EQ(args, mset);
  }
  for (const auto& [db, key] :
       std::vector<std::pair<unsigned, std::string>>{{1, "a"}, {2, "value"}}) {
    auto args = mset;
    lavik::AppendReplicationExpirationEffect(&args, 2, db, key, true, 0);
    EXPECT_EQ(args.front(), lavik::kReplicatedExecCommand);
    EXPECT_EQ(args.back(), key);
  }
  for (auto args : std::vector<std::vector<std::string>>{
           {"PEXPIREAT", "k", "101"},
           {"RESTORE", "k", "100", "payload", "REPLACE"}}) {
    lavik::AppendReplicationExpirationEffect(&args, 2, 2, "k", true, 100);
    EXPECT_EQ(args.front(), lavik::kReplicatedExecCommand);
    EXPECT_EQ(args.back(), "100");
  }
}

TEST(ReplicationCommandTest, TransactionNeedsPersistenceFromFirstPredecessor) {
  using Effect = lavik::storage::TxShardWrites::ExpirationEffect;
  const auto original = lavik::EncodeReplicationCommandEffects(
      {{2, {"HSET", "k", "a", "1"}}, {2, {"HSET", "k", "b", "2"}}});
  for (bool first_persistent : {false, true}) {
    for (bool fullsync : {false, true}) {
      std::array<lavik::storage::TxShardWrites, 1> shards;
      auto& effects = shards.front().expiration_effects_;
      effects.push_back(Effect{.key_ = "k",
                               .db_id_ = 2,
                               .exists_ = true,
                               .persistent_predecessor_ = first_persistent});
      effects.push_back(Effect{.key_ = "k",
                               .db_id_ = 2,
                               .exists_ = true,
                               .persistent_predecessor_ = true,
                               .fullsync_capture_ = fullsync});
      auto args = original;
      lavik::AppendTransactionExpirationEffects(args, 2, shards);
      if (!first_persistent) {
        // The delete makes the replayed key persistent.
        EXPECT_EQ(args, lavik::EncodeReplicationCommandEffects(
                            {{2, {"DEL", "k"}},
                             {2, {"HSET", "k", "a", "1"}},
                             {2, {"HSET", "k", "b", "2"}}}));
      } else if (!fullsync) {
        EXPECT_EQ(args, original);
      } else {
        EXPECT_EQ(args[1], "3");
        EXPECT_EQ(args[args.size() - 2], "PERSIST");
      }
    }
  }
}

TEST(ReplicationCommandTest, CreatedKeyIsDeletedFirst) {
  std::vector<std::string> args{"HSET", "k", "a", "1"};
  EXPECT_TRUE(lavik::PrependReplicationDelete(&args, 2, "k"));
  EXPECT_EQ(args, lavik::EncodeReplicationCommandEffects(
                      {{2, {"DEL", "k"}}, {2, {"HSET", "k", "a", "1"}}}));

  EXPECT_TRUE(lavik::PrependReplicationDelete(&args, 2, "other"));
  EXPECT_EQ(args, lavik::EncodeReplicationCommandEffects(
                      {{2, {"DEL", "other"}},
                       {2, {"DEL", "k"}},
                       {2, {"HSET", "k", "a", "1"}}}));

  for (const auto& replacement : std::vector<std::vector<std::string>>{
           {"SET", "k", "v"},
           {"set", "k", "v", "PXAT", "100"},
           {"MSET", "k", "v"},
           {"RESTORE", "k", "100", "payload", "REPLACE", "ABSTTL"}}) {
    args = replacement;
    EXPECT_FALSE(lavik::PrependReplicationDelete(&args, 2, "k"));
    EXPECT_EQ(args, replacement);
  }
}

TEST(ReplicationCommandTest, TransactionDeletesOnlyKeysThatItCreatesInPlace) {
  using Effect = lavik::storage::TxShardWrites::ExpirationEffect;
  const std::vector<std::string> write{"HSET", "k", "a", "1"};
  const auto publish = [](lavik::CapturedReplicationCommands commands,
                          const std::vector<Effect>& effects) {
    std::array<lavik::storage::TxShardWrites, 1> shards;
    for (const Effect& effect : effects)
      shards.front().expiration_effects_.push_back(effect);
    auto args = lavik::EncodeReplicationCommandEffects(std::move(commands));
    lavik::AppendTransactionExpirationEffects(args, 2, shards);
    return args;
  };
  const Effect absent{.key_ = "k", .db_id_ = 2, .exists_ = true};
  const Effect removed{.key_ = "k", .db_id_ = 2, .exists_ = false};
  const Effect timed{
      .key_ = "k", .expire_at_ms_ = 100, .db_id_ = 2, .exists_ = true};

  EXPECT_EQ(
      publish({{2, write}, {2, {"PEXPIREAT", "k", "100"}}}, {absent, timed}),
      lavik::EncodeReplicationCommandEffects(
          {{2, {"DEL", "k"}}, {2, write}, {2, {"PEXPIREAT", "k", "100"}}}));
  // An expired key was removed without a command of its own.
  EXPECT_EQ(
      publish({{2, write}}, {removed, absent}),
      lavik::EncodeReplicationCommandEffects({{2, {"DEL", "k"}}, {2, write}}));
  // The write kept the deadline of a live key.
  EXPECT_EQ(publish({{2, write}}, {timed}),
            lavik::EncodeReplicationCommandEffects(
                {{2, write}, {2, {"PEXPIREAT", "k", "100"}}}));
  // The replica holds the value that an earlier command stored.
  for (const auto& earlier : std::vector<std::vector<std::string>>{
           {"SET", "k", "v"}, {"DEL", "k"}, {"RENAME", "source", "k"}}) {
    const auto args = publish({{2, earlier}, {2, write}}, {absent, absent});
    EXPECT_EQ(args[4], earlier[0]);
  }
  EXPECT_EQ(publish({{3, {"COPY", "source", "k", "DB", "2"}}, {2, write}},
                    {absent, absent})[4],
            "COPY");
  EXPECT_EQ(
      publish({{3, {"COPY", "source", "k", "DB", "3", "REPLACE", "db", "2"}},
               {2, write}},
              {absent, absent})[4],
      "COPY");
  // Neither the options of COPY nor a key of another database are this key.
  for (const lavik::CapturedReplicationCommand& earlier :
       lavik::CapturedReplicationCommands{
           {2, {"COPY", "source", "other", "DB", "k", "REPLACE"}},
           {2, {"COPY", "source", "k", "DB", "3", "REPLACE"}},
           {3, {"COPY", "k", "other", "REPLACE"}},
           {3, {"RENAME", "source", "k"}}}) {
    const auto args = publish({earlier, {2, write}}, {absent});
    EXPECT_EQ(args[4], "DEL") << earlier.args_[0];
    EXPECT_EQ(args[5], "k");
  }
}

TEST(ReplicationCommandTest, TransferInvalidatesPredecessorUntilExplicitReset) {
  const auto original = lavik::EncodeReplicationCommandEffects(
      {{0, {"COPY", "source", "k", "REPLACE"}}, {1, {"PERSIST", "k"}}});
  std::array<lavik::storage::TxShardWrites, 1> shards;
  for (std::uint8_t db : {0, 1}) {
    shards.front().expiration_effects_.push_back(
        {.key_ = "k",
         .db_id_ = db,
         .exists_ = true,
         .persistent_predecessor_ = true});
  }
  auto args = original;
  lavik::AppendTransactionExpirationEffects(args, 0, shards);
  auto expected = original;
  expected[1] = "3";
  expected.insert(expected.end(), {"0", "2", "PERSIST", "k"});
  EXPECT_EQ(args, expected);
}

TEST(ReplicationCommandTest, OnlyKeyArgumentsSuppressTheInitialDelete) {
  for (const auto& earlier : std::vector<std::vector<std::string>>{
           {"FUNCTION", "FLUSH"},
           {"LMOVE", "source", "dest", "LEFT", "RIGHT"}}) {
    const std::string& key = earlier.back();
    const std::vector<std::string> add{"SADD", key, "new"};
    std::array<lavik::storage::TxShardWrites, 1> shards;
    shards.front().expiration_effects_.push_back(
        {.key_ = key, .db_id_ = 0, .exists_ = true});
    auto args =
        lavik::EncodeReplicationCommandEffects({{0, earlier}, {0, add}});
    lavik::AppendTransactionExpirationEffects(args, 0, shards);
    EXPECT_EQ(args, lavik::EncodeReplicationCommandEffects(
                        {{0, {"DEL", key}}, {0, earlier}, {0, add}}));
  }
}

TEST(ReplicationCommandTest, TimedKeyMayExpireBetweenSourceAndReplay) {
  const auto original = lavik::EncodeReplicationCommandEffects(
      {{0, {"PEXPIREAT", "k", "123"}}, {0, {"HSET", "k", "field", "v"}}});
  std::array<lavik::storage::TxShardWrites, 1> shards;
  shards.front().expiration_effects_.push_back(
      {.key_ = "k", .expire_at_ms_ = 123, .exists_ = true});
  auto args = original;
  lavik::AppendTransactionExpirationEffects(args, 0, shards);
  EXPECT_EQ(args[1], "3");
  EXPECT_EQ(args[args.size() - 3], "PEXPIREAT");
  EXPECT_EQ(args.back(), "123");
}

TEST(ReplicationCommandTest, OtherWritesStillReceiveExpirationEffect) {
  std::vector<std::string> persistent{"HSET", "key", "field", "value"};
  lavik::AppendReplicationExpirationEffect(&persistent, 2, 2, "key", true, 0);
  EXPECT_EQ(persistent,
            (std::vector<std::string>{
                std::string(lavik::kReplicatedExecCommand), "2", "2", "4",
                "HSET", "key", "field", "value", "2", "2", "PERSIST", "key"}));

  std::vector<std::string> expiring{"HSET", "key", "field", "value"};
  lavik::AppendReplicationExpirationEffect(&expiring, 3, 3, "key", true,
                                           123456);
  EXPECT_EQ(expiring, (std::vector<std::string>{
                          std::string(lavik::kReplicatedExecCommand), "2", "3",
                          "4", "HSET", "key", "field", "value", "3", "3",
                          "PEXPIREAT", "key", "123456"}));
}

TEST(ReplicationCommandTest,
     ClassifiesOnlyCompletePublishEffectsAsPartitionless) {
  EXPECT_TRUE(lavik::IsPublishOnlyReplicationCommand(
      {0, {"pUbLiSh", "channel", "message"}}));
  EXPECT_TRUE(lavik::IsPublishOnlyReplicationCommand(
      {0, lavik::EncodeReplicationCommandEffects(
              {{0, {"PUBLISH", "first", "SET"}},
               {15, {"publish", "second", "__LAVIK_EXEC_V1"}}})}));

  // A PUBLISH child does not exempt the storage effects beside it, regardless
  // of their position in the envelope. TTL wrappers must retain their source
  // sequence for every child.
  EXPECT_FALSE(lavik::IsPublishOnlyReplicationCommand(
      {0, lavik::EncodeReplicationCommandEffects(
              {{0, {"PUBLISH", "channel", "message"}},
               {0, {"SET", "key", "value"}}})}));
  EXPECT_FALSE(lavik::IsPublishOnlyReplicationCommand(
      {0, lavik::EncodeReplicationCommandEffects(
              {{0, {"SET", "key", "value"}},
               {0, {"PUBLISH", "channel", "message"}}})}));
  for (const std::uint64_t deadline : {0ULL, 123456ULL}) {
    std::vector<std::string> args{"HSET", "key", "field", "value"};
    lavik::AppendReplicationExpirationEffect(&args, 0, 0, "key", true,
                                             deadline);
    EXPECT_FALSE(lavik::IsPublishOnlyReplicationCommand({0, std::move(args)}));
  }
  EXPECT_FALSE(
      lavik::IsPublishOnlyReplicationCommand({0, {"FUNCTION", "FLUSH"}}));
}

TEST(ReplicationCommandTest,
     MalformedPublishEnvelopesCannotBypassPartitionReset) {
  const auto valid = lavik::EncodeReplicationCommandEffects(
      {{0, {"PUBLISH", "channel", "message"}}});
  for (std::size_t size = 0; size < valid.size(); ++size) {
    SCOPED_TRACE(size);
    auto truncated = valid;
    truncated.resize(size);
    EXPECT_FALSE(lavik::IsPublishOnlyReplicationCommand({0, truncated}));
  }
  const std::vector<std::pair<std::size_t, std::string>> corruptions{
      {1, "0"},
      {1, "2"},
      {1, "-1"},
      {1, "1suffix"},
      {1, "18446744073709551616"},
      {2, "16"},
      {2, "-1"},
      {2, "0suffix"},
      {3, "2"},
      {3, "4"},
      {3, "3suffix"},
      {4, "__LAVIK_EXEC_V1"}};
  for (const auto& [index, value] : corruptions) {
    SCOPED_TRACE(value);
    auto malformed = valid;
    malformed[index] = value;
    EXPECT_FALSE(lavik::IsPublishOnlyReplicationCommand({0, malformed}));
  }
  auto trailing = valid;
  trailing.push_back("extra");
  EXPECT_FALSE(lavik::IsPublishOnlyReplicationCommand({0, trailing}));
  EXPECT_FALSE(lavik::IsPublishOnlyReplicationCommand({16, valid}));
  EXPECT_FALSE(
      lavik::IsPublishOnlyReplicationCommand({0, {"PUBLISH", "channel"}}));
  EXPECT_FALSE(lavik::IsPublishOnlyReplicationCommand(
      {0, {"PUBLISH", "channel", "message", "extra"}}));
}

TEST(ReplicationCommandTest, StagingBudgetIncludesShortArgumentOwners) {
  // A fixed staging budget is allocator-independent, but high-arity commands
  // must still pay for each owned std::string element rather than only their
  // encoded length fields.
  std::vector<std::string> args(1024);
  const auto bytes = lavik::storage::ReplicationCommandStagingBytes(args);
  ASSERT_TRUE(bytes.has_value());
  EXPECT_GE(*bytes, args.size() * sizeof(std::string));
}

TEST(ReplicationCommandTest, PackedStagingBudgetMatchesOwnedArguments) {
  const std::vector<std::string> args{"SET", "key", std::string(1024, 'v')};
  EXPECT_EQ(lavik::storage::ReplicationCommandStagingBytes(args),
            lavik::storage::ReplicationCommandStagingBytes(3, 1030));
  const auto maximum = std::numeric_limits<std::size_t>::max();
  EXPECT_FALSE(lavik::storage::ReplicationCommandStagingBytes(maximum, 0));
  EXPECT_FALSE(lavik::storage::ReplicationCommandStagingBytes(3, maximum));
}

TEST(ReplicationCommandTest, TransactionEnvelopeRoundTripsCanonicalBitmap) {
  auto encoded = lavik::EncodeReplicationTransactionEnvelope(
      lavik::ReplicationTransactionEnvelope{
          .id_ = 0x8877665544332211ULL,
          .payload_flow_ = 3,
          .participants_ = {7, 0, 3},
      });
  ASSERT_TRUE(encoded.ok()) << encoded.status();
  EXPECT_TRUE(lavik::IsReplicationTransactionEnvelope(*encoded));
  auto decoded = lavik::DecodeReplicationTransactionEnvelope(*encoded);
  ASSERT_TRUE(decoded.ok()) << decoded.status();
  EXPECT_EQ(decoded->id_, 0x8877665544332211ULL);
  EXPECT_EQ(decoded->payload_flow_, 3U);
  EXPECT_EQ(decoded->participants_, (std::vector<unsigned>{0, 3, 7}));

  std::string noncanonical = *encoded;
  noncanonical.push_back('\0');
  noncanonical[14] = 2;
  EXPECT_FALSE(lavik::DecodeReplicationTransactionEnvelope(noncanonical).ok());
}

TEST(ReplicationCommandTest, SmallCommandsKeepLegacyWireEncoding) {
  std::vector<std::string_view> args{"SET", "key", "value"};
  auto source = lavik::ReplicationCommandPayloadSource::Create(15, args);
  ASSERT_TRUE(source.ok()) << source.status();

  std::string encoded("LRC1\x01\x0f\x03\0", 8);
  encoded.append("\x03\0\0\0\x03\0\0\0\x05\0\0\0", 12);
  encoded.append("SETkeyvalue");
  EXPECT_EQ(ReadCommandSource(*source), encoded);
  auto decoded = lavik::DecodeReplicationCommand(encoded);
  ASSERT_TRUE(decoded.ok()) << decoded.status();
  EXPECT_EQ(decoded->db_id_, 15);
  EXPECT_EQ(decoded->args_, (std::vector<std::string>{"SET", "key", "value"}));
}

TEST(ReplicationCommandTest, ReusesCodecCapacityAndKeepsItCharged) {
  CaptureMemoryScope memory;
  const auto baseline = lavik::WorkerMemoryAccountingBytes(0);
  {
    lavik::ReplicationCommandPayloadSource source;
    std::vector<std::string> first{"SET", "first", std::string(1024, 'a')};
    ASSERT_TRUE(source.Reset(1, first).ok());
    const auto warmed = lavik::WorkerMemoryAccountingBytes(0);
    ASSERT_GT(warmed, baseline);
    auto decoded = lavik::DecodeReplicationCommand(ReadCommandSource(source));
    ASSERT_TRUE(decoded.ok());
    EXPECT_EQ(decoded->args_, first);
    source.ClearForReuse();
    EXPECT_EQ(source.size(), 0U);
    EXPECT_EQ(lavik::WorkerMemoryAccountingBytes(0), warmed);
    first.clear();  // No borrowed view survives the completed append.

    const std::vector<std::string_view> second{"SET", "second", ""};
    for (unsigned i = 0; i < 100; ++i) {
      ASSERT_TRUE(source.Reset(2, second).ok());
      decoded = lavik::DecodeReplicationCommand(ReadCommandSource(source));
      ASSERT_TRUE(decoded.ok());
      EXPECT_EQ(decoded->db_id_, 2);
      EXPECT_EQ(decoded->args_,
                (std::vector<std::string>{"SET", "second", ""}));
      source.ClearForReuse();
      EXPECT_EQ(lavik::WorkerMemoryAccountingBytes(0), warmed);
    }
    auto moved = std::move(source);
    moved.ClearForReuse(0);
    EXPECT_EQ(lavik::WorkerMemoryAccountingBytes(0), baseline);
  }
  EXPECT_EQ(lavik::WorkerMemoryAccountingBytes(0), baseline);
}

TEST(ReplicationCommandTest, ReleasesOversizedCodecCapacityAfterUse) {
  CaptureMemoryScope memory;
  const auto baseline = lavik::WorkerMemoryAccountingBytes(0);
  lavik::ReplicationCommandPayloadSource source;
  const std::vector<std::string_view> wide(65536, "x");
  ASSERT_TRUE(source.Reset(15, wide).ok());
  EXPECT_GT(lavik::WorkerMemoryAccountingBytes(0) - baseline,
            lavik::ReplicationCommandPayloadSource::kMaxRetainedMetadataBytes);
  auto decoded = lavik::DecodeReplicationCommand(ReadCommandSource(source));
  ASSERT_TRUE(decoded.ok());
  EXPECT_EQ(decoded->args_.size(), wide.size());
  source.ClearForReuse();
  EXPECT_EQ(source.size(), 0U);
  EXPECT_EQ(lavik::WorkerMemoryAccountingBytes(0), baseline);

  const std::vector<std::string> small{"GET", "key"};
  ASSERT_TRUE(source.Reset(0, small).ok());
  decoded = lavik::DecodeReplicationCommand(ReadCommandSource(source));
  ASSERT_TRUE(decoded.ok());
  EXPECT_EQ(decoded->args_, small);
}

TEST(ReplicationCommandTest, FailedResetLeavesEmptyAccountedScratch) {
  CaptureMemoryScope memory;
  lavik::ReplicationCommandPayloadSource source;
  const std::vector<std::string> args{"SET", "key", "value"};
  ASSERT_TRUE(source.Reset(0, args).ok());
  const auto warmed = lavik::WorkerMemoryAccountingBytes(0);
  EXPECT_FALSE(source.Reset(16, args).ok());
  EXPECT_EQ(source.size(), 0U);
  EXPECT_TRUE(ReadCommandSource(source).empty());
  EXPECT_EQ(lavik::WorkerMemoryAccountingBytes(0), warmed);
  const std::vector<std::string_view> empty;
  EXPECT_FALSE(source.Reset(0, empty).ok());
  EXPECT_EQ(source.size(), 0U);
  ASSERT_TRUE(source.Reset(0, args).ok());
  auto decoded = lavik::DecodeReplicationCommand(ReadCommandSource(source));
  ASSERT_TRUE(decoded.ok());
  EXPECT_EQ(decoded->args_, args);
}

TEST(ReplicationCommandTest, LegacyArgumentBoundaryKeepsLegacyWireEncoding) {
  constexpr auto count = std::numeric_limits<std::uint16_t>::max();
  std::vector<std::string_view> args(count, "x");
  auto source = lavik::ReplicationCommandPayloadSource::Create(15, args);
  ASSERT_TRUE(source.ok()) << source.status();
  EXPECT_EQ(source->size(), 8U + 5U * count);

  // Independent wire construction also covers the legacy count boundary: every
  // argument has one payload byte and a little-endian uint32 length.
  std::string encoded("LRC1\x01\x0f\xff\xff", 8);
  for (std::size_t i = 0; i < count; ++i) encoded.append("\x01\0\0\0", 4);
  encoded.append(count, 'x');
  EXPECT_EQ(ReadCommandSource(*source), encoded);
  auto decoded = lavik::DecodeReplicationCommand(encoded);
  ASSERT_TRUE(decoded.ok()) << decoded.status();
  EXPECT_EQ(decoded->db_id_, 15);
  EXPECT_EQ(decoded->args_, std::vector<std::string>(count, "x"));
  encoded.resize(8);
  EXPECT_FALSE(lavik::DecodeReplicationCommand(encoded).ok());
}

TEST(ReplicationCommandTest, WideArgumentCountRoundTrips) {
  constexpr std::size_t count = 65536;
  std::vector<std::string> args(count, "x");
  auto source = lavik::ReplicationCommandPayloadSource::Create(15, args);
  ASSERT_TRUE(source.ok()) << source.status();
  EXPECT_EQ(source->size(), 10U + 5U * count);

  // The independently constructed count crosses both legacy count bytes.
  std::string expected("LRC1\x02\x0f\0\0\x01\0", 10);
  for (std::size_t i = 0; i < count; ++i) expected.append("\x01\0\0\0", 4);
  expected.append(count, 'x');
  const auto encoded = ReadCommandSource(*source);
  EXPECT_EQ(encoded, expected);
  auto decoded = lavik::DecodeReplicationCommand(encoded);
  ASSERT_TRUE(decoded.ok()) << decoded.status();
  EXPECT_EQ(decoded->db_id_, 15);
  EXPECT_EQ(decoded->args_, args);
}

TEST(ReplicationCommandTest, DecodesIndependentWideFormatWithSmallCount) {
  // Readers accept V2 independently of the writer's small-command V1 choice.
  std::string encoded("LRC1\x02\x0f\x02\0\0\0", 10);
  encoded.append("\x03\0\0\0\x03\0\0\0", 8);
  encoded.append("DELkey");
  auto decoded = lavik::DecodeReplicationCommand(encoded);
  ASSERT_TRUE(decoded.ok()) << decoded.status();
  EXPECT_EQ(decoded->db_id_, 15);
  EXPECT_EQ(decoded->args_, (std::vector<std::string>{"DEL", "key"}));
}

TEST(ReplicationCommandTest, RejectsMalformedWideFormat) {
  std::string valid("LRC1\x02\x0f\x02\0\0\0", 10);
  valid.append("\x03\0\0\0\x03\0\0\0", 8);
  valid.append("DELkey");
  // Exercise every truncation boundary, including the four-byte count,
  // length table and argument payload, before testing complete corruptions.
  for (std::size_t size = 0; size < valid.size(); ++size) {
    SCOPED_TRACE(size);
    EXPECT_EQ(
        lavik::DecodeReplicationCommand(valid.substr(0, size)).status().code(),
        absl::StatusCode::kInvalidArgument);
  }

  const std::vector<std::string> invalid_counts{
      std::string("LRC1\x02\0\0\0\0\0", 10),
      std::string("LRC1\x02\0\0\0\0\x80", 10),
      std::string("LRC1\x02\0\xff\xff\xff\xff", 10)};
  for (const auto& encoded : invalid_counts) {
    const auto decoded = lavik::DecodeReplicationCommand(encoded);
    EXPECT_EQ(decoded.status().code(), absl::StatusCode::kInvalidArgument);
    EXPECT_EQ(decoded.status().message(),
              "replication command argument count is out of range");
  }
  auto unsupported_version = valid;
  unsupported_version[4] = 3;
  EXPECT_FALSE(lavik::DecodeReplicationCommand(unsupported_version).ok());
  auto invalid_db = valid;
  invalid_db[5] = 16;
  EXPECT_FALSE(lavik::DecodeReplicationCommand(invalid_db).ok());
  auto oversized_argument = valid;
  oversized_argument.replace(10, 4, "\x01\0\0\x40", 4);
  EXPECT_FALSE(lavik::DecodeReplicationCommand(oversized_argument).ok());
  EXPECT_FALSE(lavik::DecodeReplicationCommand(valid + "extra").ok());
}

TEST(ReplicationCommandTest, StreamsLegacyEncodingBeyondOneGiB) {
  std::string one_mebibyte(1024 * 1024, 'x');
  one_mebibyte.front() = 'a';
  one_mebibyte.back() = 'z';
  std::vector<std::string_view> args(1024, one_mebibyte);
  constexpr std::size_t kHeaderBytes = 8 + 1024 * sizeof(std::uint32_t);
  // Reused views exercise the former aggregate limit without allocating a
  // gigabyte. Reads still visit the actual source bytes at large offsets.
  auto source = lavik::ReplicationCommandPayloadSource::Create(0, args);
  ASSERT_TRUE(source.ok()) << source.status();
  EXPECT_EQ(source->size(),
            lavik::kMaxNativeReplicationArgumentBytes + kHeaderBytes);
  EXPECT_EQ(ReadCommandSource(
                *source, lavik::kMaxNativeReplicationArgumentBytes - 8, 16),
            std::string(16, 'x'));
  EXPECT_EQ(
      ReadCommandSource(*source, source->size() - one_mebibyte.size() - 1, 3),
      "zax");
  EXPECT_EQ(ReadCommandSource(*source, source->size() - 2, 2), "xz");
}

TEST(ReplicationCommandTest, StreamsWideEncodingBeyondOneGiB) {
  constexpr std::size_t count = 65536;
  constexpr std::size_t payload_bytes = 16 * 1024;
  constexpr std::size_t header_bytes = 10 + count * sizeof(std::uint32_t);
  std::string payload(payload_bytes, 'x');
  payload.front() = 'a';
  payload.back() = 'z';
  std::vector<std::string_view> args(count, payload);
  auto source = lavik::ReplicationCommandPayloadSource::Create(0, args);
  ASSERT_TRUE(source.ok()) << source.status();
  EXPECT_EQ(source->size(),
            lavik::kMaxNativeReplicationArgumentBytes + header_bytes);
  EXPECT_EQ(ReadCommandSource(
                *source, lavik::kMaxNativeReplicationArgumentBytes - 8, 16),
            std::string(16, 'x'));
  EXPECT_EQ(ReadCommandSource(*source, source->size() - payload_bytes - 1, 3),
            "zax");
  EXPECT_EQ(ReadCommandSource(*source, source->size() - 2, 2), "xz");
}

TEST(ReplicationCommandTest, PreservesArgumentAndCountBounds) {
  const std::vector<std::string_view> empty;
  EXPECT_EQ(
      lavik::ReplicationCommandPayloadSource::Create(0, empty).status().code(),
      absl::StatusCode::kInvalidArgument);
  // Validate the argument-length bound before looking for payload bytes, so
  // the test needs only a header rather than an oversized allocation.
  std::string encoded("LRC1\x02\0\x01\0\0\0", 10);
  encoded.append("\0\0\0\x40", 4);
  EXPECT_EQ(lavik::DecodeReplicationCommand(encoded).status().message(),
            "truncated replication command payload");
  encoded[10] = 1;
  EXPECT_EQ(lavik::DecodeReplicationCommand(encoded).status().message(),
            "invalid replication command argument length");
}

}  // namespace
