/*
 * Copyright (C) 2026 EloqData Inc.
 * SPDX-License-Identifier: Apache-2.0
 */

#include <gtest/gtest.h>

#include <ranges>
#include <string>

#include "../src/embedded/reply_builder.h"
#include "hash_command.h"
#include "lavik/memory.h"
#include "lavik/resp.h"
#include "lavik/storage/detail/hash_codec.h"

namespace lavik {
namespace {

class CompactHashReplyTest : public testing::Test {
 protected:
  void SetUp() override {
    previous_shard_ = CurrentMemoryAccountingShard();
    ASSERT_TRUE(InitMemoryLimit(1024ULL * 1024 * 1024, 1).ok());
    BindMemoryAccountingShard(0);
  }
  void TearDown() override {
    BindMemoryAccountingShard(previous_shard_ == 0 ? kMaxMemoryWorkers
                                                   : previous_shard_ - 1);
  }
  unsigned previous_shard_ = 0;
};

storage::CompactReadResult View(const std::string& bytes, std::size_t count) {
  return std::optional<storage::CompactValueView>{
      {.encoded_ = bytes, .logical_size_ = count}};
}

CommandRequest HashRequest(CommandKind kind, std::string_view field = {}) {
  CommandRequest request;
  request.kind_ = kind;
  if (kind == CommandKind::kHGet) request.args_ = {"HGET", "key", field};
  if (kind == CommandKind::kSIsMember)
    request.args_ = {"SISMEMBER", "key", field};
  if (kind == CommandKind::kSMIsMember)
    request.args_ = {"SMISMEMBER", "key", field};
  return request;
}

TEST_F(CompactHashReplyTest, HGetOwnsBinaryReplyWithoutRetainingHashResult) {
  const std::string field("f\0x", 3);
  const std::string value = std::string(4096, '\0') + "\r\n";
  storage::HashValue hash;
  hash.entries_ = {{.field_ = "", .value_ = ""},
                   {.field_ = field, .value_ = value}};
  auto encoded = storage::EncodeHashValue(hash);
  ASSERT_TRUE(encoded.ok());
  const auto request = HashRequest(CommandKind::kHGet, field);
  for (const auto version : {RespVersion::k2, RespVersion::k3}) {
    auto source = *encoded;
    ReplyBuilder builder(version);
    builder.Reserve(source.size());
    // The reply already fits. Admitting even one owned result slot would fail.
    ASSERT_TRUE(InitMemoryLimit(1, 1).ok());
    auto reply = TryExecuteCompactHashRead(request, View(source, 2), builder);
    ASSERT_TRUE(InitMemoryLimit(1024ULL * 1024 * 1024, 1).ok());
    ASSERT_TRUE(reply);
    source.assign(source.size(), 'x');
    EXPECT_EQ(reply->encoded_, "$4098\r\n" + value + "\r\n");

    builder.Reset();
    reply = TryExecuteCompactHashRead(HashRequest(CommandKind::kHGet, ""),
                                      View(*encoded, 2), builder);
    ASSERT_TRUE(reply);
    EXPECT_EQ(reply->encoded_, "$0\r\n\r\n");
    for (const auto& input :
         {View(*encoded, 2), storage::CompactReadResult(std::nullopt)}) {
      builder.Reset();
      reply = TryExecuteCompactHashRead(
          HashRequest(CommandKind::kHGet, "absent"), input, builder);
      ASSERT_TRUE(reply);
      EXPECT_EQ(reply->encoded_,
                version == RespVersion::k2 ? "$-1\r\n" : "_\r\n");
    }
  }

  DBReply result;
  EmbeddedReplyBuilder builder(result);
  auto reply = TryExecuteCompactHashRead(request, View(*encoded, 2), builder);
  ASSERT_TRUE(reply);
  ASSERT_TRUE(builder.status().ok());
  EXPECT_TRUE(reply->encoded_.empty());
  encoded->assign(encoded->size(), 'x');
  EXPECT_EQ(result.AsString(), value);
  ASSERT_TRUE(TryExecuteCompactHashRead(request, std::nullopt, builder));
  EXPECT_TRUE(result.IsNull());
}

TEST_F(CompactHashReplyTest, SetCardinalityAndMembershipUseIntegerReplies) {
  const std::string binary("a\0b", 3);
  storage::HashValue set;
  set.entries_ = {{.field_ = "", .value_ = ""},
                  {.field_ = binary, .value_ = ""}};
  auto encoded = storage::EncodeHashValue(set);
  ASSERT_TRUE(encoded.ok());
  const auto input = View(*encoded, 2);
  const auto card = HashRequest(CommandKind::kSCard);
  const auto member = HashRequest(CommandKind::kSIsMember, binary);
  auto batch = HashRequest(CommandKind::kSMIsMember, binary);
  for (auto field : {"a", "", "a"}) batch.args_.push_back(field);
  for (auto version : {RespVersion::k2, RespVersion::k3}) {
    const auto check = [&](const CommandRequest& request,
                           const storage::CompactReadResult& view,
                           std::string_view expected) {
      ReplyBuilder builder(version);
      auto reply = TryExecuteCompactHashRead(request, view, builder);
      ASSERT_TRUE(reply);
      EXPECT_EQ(reply->encoded_, expected);
    };
    // SCARD receives only index metadata, with no encoded bytes.
    check(card, View("", 2), ":2\r\n");
    check(card, std::nullopt, ":0\r\n");
    check(member, input, ":1\r\n");
    check(member, std::nullopt, ":0\r\n");
    check(HashRequest(CommandKind::kSIsMember, "a"), input, ":0\r\n");
    check(batch, input, "*4\r\n:1\r\n:0\r\n:1\r\n:0\r\n");
    check(batch, std::nullopt, "*4\r\n:0\r\n:0\r\n:0\r\n:0\r\n");
  }
  DBReply result;
  EmbeddedReplyBuilder builder(result);
  ASSERT_TRUE(TryExecuteCompactHashRead(batch, input, builder));
  ASSERT_TRUE(builder.status().ok());
  ASSERT_EQ(result.AsArray().size(), 4);
  for (std::size_t i = 0; i < 4; ++i)
    EXPECT_EQ(result.AsArray()[i].AsInteger(), i % 2 == 0);
}

TEST_F(CompactHashReplyTest, SetMembershipAdmitsOnlyLargerLookupPlans) {
  storage::HashValue set;
  set.entries_ = {{.field_ = "member", .value_ = ""}};
  auto encoded = storage::EncodeHashValue(set);
  ASSERT_TRUE(encoded.ok());
  const auto input = View(*encoded, 1);
  auto batch = HashRequest(CommandKind::kSMIsMember, "member");
  for (int i = 1; i < 8; ++i) batch.args_.push_back("member");
  ReplyBuilder builder;
  builder.Reserve(128);
  const auto before = GetWorkerMemoryStats(0).admission_pending_bytes_;
  ASSERT_TRUE(InitMemoryLimit(1, 1).ok());
  auto small = TryExecuteCompactHashRead(batch, input, builder);
  EXPECT_TRUE(small &&
              small->encoded_ ==
                  "*8\r\n:1\r\n:1\r\n:1\r\n:1\r\n:1\r\n:1\r\n:1\r\n:1\r\n");
  builder.Reset();
  batch.args_.push_back("absent");
  auto rejected = TryExecuteCompactHashRead(batch, input, builder);
  ASSERT_TRUE(InitMemoryLimit(1024ULL * 1024 * 1024, 1).ok());
  ASSERT_TRUE(rejected);
  EXPECT_TRUE(rejected->encoded_.starts_with("-OOM "));
  builder.Reset();
  auto large = TryExecuteCompactHashRead(batch, input, builder);
  ASSERT_TRUE(large);
  EXPECT_EQ(large->encoded_,
            "*9\r\n:1\r\n:1\r\n:1\r\n:1\r\n:1\r\n:1\r\n:1\r\n:1\r\n:0\r\n");
  EXPECT_EQ(GetWorkerMemoryStats(0).admission_pending_bytes_, before);
}

TEST_F(CompactHashReplyTest, SMembersOwnsSetRepliesAcrossInlineBoundary) {
  const auto request = HashRequest(CommandKind::kSMembers);
  for (const std::size_t count : {0, 1, 32, 33}) {
    storage::HashValue set;
    for (std::size_t i = 0; i < count; ++i)
      set.entries_.push_back({.field_ = std::string(i, '\0'), .value_ = ""});
    std::string source;
    storage::CompactReadResult input = std::nullopt;
    if (count) {
      auto encoded = storage::EncodeHashValue(set);
      ASSERT_TRUE(encoded.ok());
      source = std::move(*encoded);
      input = View(source, count);
    }
    ReplyBuilder resp2, resp3(RespVersion::k3);
    DBReply result;
    EmbeddedReplyBuilder embedded(result);
    ASSERT_TRUE(TryExecuteCompactHashRead(request, input, resp2));
    ASSERT_TRUE(TryExecuteCompactHashRead(request, input, resp3));
    ASSERT_TRUE(TryExecuteCompactHashRead(request, input, embedded));
    ASSERT_TRUE(embedded.status().ok());
    source.assign(source.size(), 'x');
    ASSERT_EQ(result.AsSet().size(), count);
    std::string expected = std::to_string(count) + "\r\n";
    for (std::size_t i = 0; i < count; ++i) {
      const auto& member = set.entries_[i].field_;
      EXPECT_EQ(result.AsSet()[i].AsString(), member);
      expected +=
          "$" + std::to_string(member.size()) + "\r\n" + member + "\r\n";
    }
    EXPECT_EQ(resp2.View(), "*" + expected);
    EXPECT_EQ(resp3.View(), "~" + expected);
  }
}

TEST_F(CompactHashReplyTest, MatchesOwnedProjectionAndOwnsReplyBytes) {
  for (const auto version : {RespVersion::k2, RespVersion::k3}) {
    // Exercise both sides of each inline projection boundary, as well as
    // binary/empty components and an indivisible value larger than a page.
    for (const std::size_t count : {1, 8, 16, 17, 32, 33}) {
      storage::HashValue hash;
      for (std::size_t i = 0; i < count; ++i)
        hash.entries_.push_back(
            {.field_ = i == 0 ? "" : std::string("f\0", 2) + std::to_string(i),
             .value_ =
                 i % 3 == 0 ? "" : std::string(i == 1 ? 9000 : 128, '\xff')});
      auto encoded = storage::EncodeHashValue(hash);
      ASSERT_TRUE(encoded.ok()) << encoded.status();
      for (const auto kind :
           {CommandKind::kHGetAll, CommandKind::kHKeys, CommandKind::kHVals}) {
        auto source = *encoded;
        auto input = View(source, count);
        storage::HashOperation op{
            .kind_ = kind == CommandKind::kHGetAll
                         ? storage::HashOperationKind::kGetAll
                     : kind == CommandKind::kHKeys
                         ? storage::HashOperationKind::kKeys
                         : storage::HashOperationKind::kValues,
            .packed_output_ = true};
        auto owned =
            storage::ReadCompactHash(input, op, storage::ValueType::kHash);
        ASSERT_TRUE(owned.ok()) << owned.status();
        ReplyBuilder expected(version);
        if (kind == CommandKind::kHGetAll)
          expected.AppendMapHeader(count);
        else
          expected.AppendArrayHeader(count);
        expected.AppendBulkStrings(
            std::views::iota(std::size_t{0}, owned->value_count()),
            [&owned](std::size_t i) noexcept { return owned->value_view(i); });
        ReplyBuilder actual(version);
        auto reply =
            TryExecuteCompactHashRead(HashRequest(kind), input, actual);
        ASSERT_TRUE(reply.has_value());
        source.assign(source.size(), 'x');
        EXPECT_EQ(reply->encoded_, expected.View());
        EXPECT_EQ(actual.View(), expected.View());
      }
    }
  }
}

TEST_F(CompactHashReplyTest, EmbeddedProjectionOwnsDataAndSkipsEncoding) {
  DBReply result;
  EmbeddedReplyBuilder builder(result);
  for (const std::size_t count : {1, 17, 33}) {
    storage::HashValue hash;
    for (std::size_t i = 0; i < count; ++i) {
      hash.entries_.push_back(
          {.field_ = std::to_string(i), .value_ = std::string(i, '\0')});
    }
    auto encoded = storage::EncodeHashValue(hash);
    ASSERT_TRUE(encoded.ok());
    auto reply = TryExecuteCompactHashRead(HashRequest(CommandKind::kHGetAll),
                                           View(*encoded, count), builder);
    ASSERT_TRUE(reply);
    ASSERT_TRUE(builder.status().ok()) << builder.status();
    EXPECT_TRUE(reply->encoded_.empty());
    EXPECT_TRUE(builder.View().empty());
    encoded->assign(encoded->size(), 'x');
    ASSERT_EQ(result.AsMap().size(), count);
    for (std::size_t i = 0; i < count; ++i) {
      const auto& [field, value] = result.AsMap()[i];
      EXPECT_EQ(field.AsString(), hash.entries_[i].field_);
      EXPECT_EQ(value.AsString(), hash.entries_[i].value_);
    }
  }
}

TEST_F(CompactHashReplyTest, MissingKeysKeepProtocolContainerShape) {
  for (const auto version : {RespVersion::k2, RespVersion::k3}) {
    for (const auto kind :
         {CommandKind::kHGetAll, CommandKind::kHKeys, CommandKind::kHVals}) {
      ReplyBuilder builder(version);
      auto reply =
          TryExecuteCompactHashRead(HashRequest(kind), std::nullopt, builder);
      ASSERT_TRUE(reply);
      EXPECT_EQ(reply->encoded_,
                kind == CommandKind::kHGetAll && version == RespVersion::k3
                    ? "%0\r\n"
                    : "*0\r\n");
    }
  }
}

TEST_F(CompactHashReplyTest, ValidatesTraversedEntriesBeforeWritingReply) {
  storage::HashValue hash;
  hash.entries_ = {{.field_ = "first", .value_ = "one"},
                   {.field_ = "last", .value_ = "two"}};
  auto encoded = storage::EncodeHashValue(hash);
  ASSERT_TRUE(encoded.ok());
  auto broken = *encoded;
  // Corrupt the second field's declared length while retaining a valid outer
  // envelope. HKEYS must also reject a malformed value it would not emit.
  broken[storage::kHashValueHeaderBytes + 8 + 5 + 3] = '\xff';
  // HGET checks the count and traversed entries, stopping at the match.
  ReplyBuilder point;
  auto first = TryExecuteCompactHashRead(
      HashRequest(CommandKind::kHGet, "first"), View(broken, 2), point);
  ASSERT_TRUE(first);
  EXPECT_EQ(first->encoded_, "$3\r\none\r\n");
  for (const auto kind :
       {CommandKind::kHGet, CommandKind::kHGetAll, CommandKind::kHKeys,
        CommandKind::kHVals, CommandKind::kSIsMember, CommandKind::kSMIsMember,
        CommandKind::kSMembers}) {
    for (const auto& source : {broken, *encoded + "x"}) {
      ReplyBuilder builder;
      auto reply = TryExecuteCompactHashRead(HashRequest(kind), View(source, 2),
                                             builder);
      ASSERT_TRUE(reply);
      EXPECT_TRUE(reply->encoded_.starts_with("-ERR ")) << reply->encoded_;
    }
    ReplyBuilder builder;
    auto reply = TryExecuteCompactHashRead(HashRequest(kind), View(*encoded, 1),
                                           builder);
    ASSERT_TRUE(reply);
    EXPECT_TRUE(reply->encoded_.starts_with("-ERR ")) << reply->encoded_;
  }
}

TEST_F(CompactHashReplyTest,
       PreservesStorageErrorsAndLeavesOtherCommandsAlone) {
  for (const auto& status :
       {absl::InternalError("read failed"),
        absl::ResourceExhaustedError("OOM read buffer"),
        absl::InvalidArgumentError("WRONGTYPE expected Hash")}) {
    for (const auto kind : {CommandKind::kHGet, CommandKind::kHGetAll,
                            CommandKind::kSCard, CommandKind::kSIsMember,
                            CommandKind::kSMIsMember, CommandKind::kSMembers}) {
      ReplyBuilder builder;
      auto reply =
          TryExecuteCompactHashRead(HashRequest(kind), status, builder);
      ASSERT_TRUE(reply);
      EXPECT_EQ(reply->encoded_,
                status.message().starts_with("OOM ") ||
                        status.message().starts_with("WRONGTYPE ")
                    ? "-" + std::string(status.message()) + "\r\n"
                    : "-ERR " + std::string(status.message()) + "\r\n");
    }
  }
  ReplyBuilder builder;
  builder.AppendSimpleString("prefix");
  EXPECT_FALSE(TryExecuteCompactHashRead(
      HashRequest(CommandKind::kHSet), absl::InternalError("must not consume"),
      builder));
  EXPECT_EQ(builder.View(), "+prefix\r\n");
}

}  // namespace
}  // namespace lavik
