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

#include "lavik/resp.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <cstdint>
#include <cstring>
#include <forward_list>
#include <limits>
#include <ranges>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "lavik/memory.h"
#include "lavik/resp_buffer_budget.h"

namespace lavik {
namespace {

bool ArgumentsAreInline(const CommandArgsHandle& handle) {
  const auto& args = handle.Get();
  const auto storage = reinterpret_cast<std::uintptr_t>(&args);
  const auto data = reinterpret_cast<std::uintptr_t>(args.args.data());
  return data >= storage && data < storage + sizeof(args);
}

bool ArgumentBytesAreInline(const CommandArgsHandle& handle) {
  const auto& args = handle.Get();
  const auto storage = reinterpret_cast<std::uintptr_t>(&args);
  const auto data = reinterpret_cast<std::uintptr_t>(args.bytes.data());
  return data >= storage && data < storage + sizeof(args);
}

TEST(RespParserTest, PackedArgumentsShareInlineBytesBeyondStringSso) {
  const std::string key(24, 'k');
  const std::string value(40, 'v');
  const std::string wire =
      "*7\r\n$4\r\nMSET\r\n"
      "$24\r\n" +
      key + "\r\n$40\r\n" + value + "\r\n" + "$24\r\n" + key + "\r\n$40\r\n" +
      value + "\r\n" + "$24\r\n" + key + "\r\n$40\r\n" + value + "\r\n";
  auto parsed = ParseRespCommand(wire);
  ASSERT_EQ(parsed.state_, RespParseState::kOk);
  const auto& args = parsed.command_.args_;
  ASSERT_EQ(args.size(), 7);
  EXPECT_TRUE(ArgumentsAreInline(args));
  EXPECT_TRUE(ArgumentBytesAreInline(args));
  const auto& storage = args.Get();
  std::size_t offset = 0;
  for (std::size_t i = 0; i != args.size(); ++i) {
    EXPECT_EQ(storage.args[i].offset, offset);
    EXPECT_EQ(args[i].data(), storage.bytes.data() + offset);
    EXPECT_EQ(storage.args[i].length, args[i].size());
    if (i != 0) EXPECT_EQ(args[i], i % 2 == 0 ? value : key);
    offset += args[i].size();
  }
  EXPECT_EQ(storage.bytes.size(), offset);
}

TEST(RespParserTest, PackedBytesSpillAtInlineBoundaryAndReleaseOnReturn) {
  CommandArgsStorage storage;
  RespCommandParser parser(kDefaultClientQueryBufferLimit, &storage);
  for (const std::size_t length : {255, 256, 257, 1024}) {
    std::string value(length, '\0');
    for (std::size_t i = 0; i != length; ++i) value[i] = i % 251;
    const auto wire =
        "*1\r\n$" + std::to_string(length) + "\r\n" + value + "\r\n";
    auto parsed = parser.Parse(wire);
    ASSERT_EQ(parsed.state_, RespParseState::kOk);
    EXPECT_EQ(parsed.command_.args_[0], value);
    EXPECT_TRUE(ArgumentsAreInline(parsed.command_.args_));
    EXPECT_EQ(ArgumentBytesAreInline(parsed.command_.args_), length <= 256);
    const auto* slot = &parsed.command_.args_.Get();
    parsed.command_.args_.Reset();
    auto empty = CommandArgsHandle::TryBorrow(storage);
    EXPECT_EQ(&empty.Get(), slot);
    EXPECT_TRUE(empty.empty());
    EXPECT_TRUE(empty.Get().bytes.empty());
    EXPECT_TRUE(ArgumentsAreInline(empty));
    EXPECT_TRUE(ArgumentBytesAreInline(empty));
  }
}

TEST(RespParserTest, ConnectionRetainsOnlyItsOwnEmbeddedByteBuffer) {
  ASSERT_TRUE(InitMemoryLimit(1024ULL * 1024 * 1024, 1).ok());
  BindMemoryAccountingShard(0);
  RespBufferBudget budget;
  budget.SetLimit(1024 * 1024);
  ConnectionArgsStorage slot;
  RespCommandParser parser(kDefaultClientQueryBufferLimit, &slot);
  const std::string prefix = "*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1024\r\n";
  const std::string value(1024, '\0');
  const auto wire = prefix + value + "\r\n";
  const auto baseline = GetWorkerMemoryStats(0).retained_bytes_;
  auto first = parser.Parse(wire);
  ASSERT_EQ(first.state_, RespParseState::kOk);
  auto pipeline = parser.Parse(wire);
  ASSERT_EQ(pipeline.state_, RespParseState::kOk);
  const auto* allocation = slot.bytes.data();
  EXPECT_NE(pipeline.command_.args_.Get().bytes.data(), allocation);
  EXPECT_TRUE(budget.Admit(slot));
  const auto charge = AllocatorUsableSizeForRequest(slot.bytes.capacity());
  EXPECT_EQ(GetWorkerMemoryStats(0).retained_bytes_, baseline + charge);
  first.command_.args_.Reset();
  ASSERT_EQ(parser.Parse(prefix + value.substr(0, 100)).state_,
            RespParseState::kNeedMoreData);
  auto next = parser.Parse(value.substr(100) + "\r\n");
  ASSERT_EQ(next.state_, RespParseState::kOk);
  EXPECT_FALSE(budget.Admit(slot));
  EXPECT_EQ(slot.bytes.data(), allocation);
  EXPECT_EQ(next.command_.args_[2], value);
  EXPECT_EQ(pipeline.command_.args_[2], value);
  EXPECT_EQ(GetWorkerMemoryStats(0).retained_bytes_, baseline + charge);
  next.command_.args_.Reset();
  // A large request may also keep its capacity when admission succeeds.
  const std::string big(8192, 'b');
  auto large = parser.Parse("*1\r\n$8192\r\n" + big + "\r\n");
  ASSERT_EQ(large.state_, RespParseState::kOk);
  EXPECT_FALSE(budget.Admit(slot));
  EXPECT_EQ(large.command_.args_[0], big);
  large.command_.args_.Reset();
  EXPECT_GE(slot.bytes.capacity(), big.size());
  EXPECT_GT(GetWorkerMemoryStats(0).retained_bytes_, baseline + charge);
  budget.Release(slot);
  EXPECT_EQ(GetWorkerMemoryStats(0).retained_bytes_, baseline);
}

TEST(RespParserTest, PeakDemandShrinksIdleAndSmallButKeepsHotBuffers) {
  ASSERT_TRUE(InitMemoryLimit(1024ULL * 1024 * 1024, 1).ok());
  BindMemoryAccountingShard(0);
  RespBufferBudget budget;
  budget.SetLimit(1024 * 1024);
  ConnectionArgsStorage idle, small, hot;
  auto use = [&](ConnectionArgsStorage& slot, std::size_t bytes) {
    auto handle = CommandArgsHandle::TryBorrow(slot);
    slot.bytes.resize(bytes);
    return budget.Admit(slot);
  };
  constexpr auto window = RespBufferBudget::kWindow;
  const auto baseline = GetWorkerMemoryStats(0).retained_bytes_;
  EXPECT_TRUE(use(idle, 16384));
  EXPECT_FALSE(use(small, 16384));
  EXPECT_FALSE(use(hot, 16384));
  auto now = RespBufferBudget::Clock::now();
  budget.Review(now + window);
  EXPECT_FALSE(use(small, 1024));
  EXPECT_FALSE(use(hot, 8192));
  EXPECT_FALSE(use(hot, 16));  // The window keeps the peak, not the last use.
  budget.Review(now + 2 * window);
  EXPECT_EQ(idle.bytes.capacity(), CommandArgs::kInlineBytes);
  EXPECT_EQ(small.bytes.capacity(), CommandArgs::kInlineBytes);
  EXPECT_EQ(hot.bytes.capacity(), 16384u);
  EXPECT_FALSE(use(small, 1024));
  EXPECT_EQ(small.bytes.capacity(), 1024u);
  budget.Release(small);
  EXPECT_EQ(budget.Review(now + 3 * window),
            RespBufferBudget::Clock::duration::zero());
  EXPECT_EQ(GetWorkerMemoryStats(0).retained_bytes_, baseline);
  EXPECT_TRUE(use(idle, 16384));  // An empty worker restarts on new demand.
  budget.Release(idle);
}

TEST(RespParserTest, TrimmingPreservesBorrowedPayloadUntilHandleReturns) {
  ASSERT_TRUE(InitMemoryLimit(1024ULL * 1024 * 1024, 1).ok());
  BindMemoryAccountingShard(0);
  RespBufferBudget budget;
  budget.SetLimit(1024 * 1024);
  ConnectionArgsStorage slot;
  auto handle = CommandArgsHandle::TryBorrow(slot);
  slot.bytes.resize(8192, 'x');
  EXPECT_TRUE(budget.Admit(slot));
  const auto now = RespBufferBudget::Clock::now();
  budget.Review(now + RespBufferBudget::kWindow);
  budget.Review(now + 2 * RespBufferBudget::kWindow);
  EXPECT_EQ(slot.bytes.size(), 8192u);
  EXPECT_EQ(slot.bytes.back(), 'x');
  handle.Reset();
  EXPECT_EQ(slot.bytes.capacity(), CommandArgs::kInlineBytes);
}

TEST(RespParserTest, LimitsEachMaintenancePassAndUnlinksClosedConnections) {
  ASSERT_TRUE(InitMemoryLimit(1024ULL * 1024 * 1024, 1).ok());
  BindMemoryAccountingShard(0);
  RespBufferBudget budget;
  budget.SetLimit(1024 * 1024);
  std::vector<ConnectionArgsStorage> slots(RespBufferBudget::kReviewBatch + 2);
  const auto baseline = GetWorkerMemoryStats(0).retained_bytes_;
  for (auto& slot : slots) {
    auto handle = CommandArgsHandle::TryBorrow(slot);
    slot.bytes.resize(8192);
    EXPECT_EQ(budget.Admit(slot), &slot == &slots.front());
  }
  budget.Release(slots.back());
  slots.pop_back();
  const auto due = RespBufferBudget::Clock::now() + RespBufferBudget::kWindow;
  budget.Review(due);
  budget.Review(due);
  budget.Review(due + RespBufferBudget::kWindow);
  EXPECT_EQ(slots.front().bytes.capacity(), CommandArgs::kInlineBytes);
  EXPECT_EQ(slots.back().bytes.capacity(), 8192u);
  budget.Review(due + RespBufferBudget::kWindow);
  EXPECT_EQ(GetWorkerMemoryStats(0).retained_bytes_, baseline);
}

TEST(RespParserTest, FailedMemoryAdmissionPreservesHotBuffersOnReview) {
  ASSERT_TRUE(InitMemoryLimit(12 * 1024, 1).ok());
  BindMemoryAccountingShard(0);
  RespBufferBudget budget;
  budget.SetLimit(1024 * 1024);
  ConnectionArgsStorage cached, rejected;
  const auto baseline = GetWorkerMemoryStats(0).retained_bytes_;
  auto handle = CommandArgsHandle::TryBorrow(cached);
  cached.bytes.resize(8192);
  EXPECT_TRUE(budget.Admit(cached));
  handle.Reset();
  handle = CommandArgsHandle::TryBorrow(rejected);
  rejected.bytes.resize(8192);
  EXPECT_FALSE(budget.Admit(rejected));
  EXPECT_EQ(rejected.bytes.size(), 8192u);
  handle.Reset();
  EXPECT_EQ(rejected.bytes.capacity(), CommandArgs::kInlineBytes);
  ASSERT_TRUE(InitMemoryLimit(1, 1).ok());
  ASSERT_TRUE(WouldExceedMemoryLimit(0));
  budget.Review(RespBufferBudget::Clock::now() + RespBufferBudget::kWindow);
  EXPECT_EQ(cached.bytes.capacity(), 8192u);
  budget.Release(cached);
  EXPECT_EQ(GetWorkerMemoryStats(0).retained_bytes_, baseline);
  EXPECT_TRUE(InitMemoryLimit(1024ULL * 1024 * 1024, 1).ok());
}

TEST(RespParserTest, CacheCapDeniesRetentionWithoutRejectingOrEvicting) {
  ASSERT_TRUE(InitMemoryLimit(1024ULL * 1024 * 1024, 1).ok());
  BindMemoryAccountingShard(0);
  ConnectionArgsStorage hot, other;
  RespBufferBudget budget;
  const auto baseline = GetWorkerMemoryStats(0).retained_bytes_;
  auto fill = [&](ConnectionArgsStorage& slot) {
    auto handle = CommandArgsHandle::TryBorrow(slot);
    slot.bytes.resize(1024, 'v');
    const bool start = budget.Admit(slot);
    EXPECT_EQ(slot.bytes.back(), 'v');
    return start;
  };
  budget.SetLimit(0);
  EXPECT_FALSE(fill(other));
  EXPECT_EQ(other.bytes.capacity(), CommandArgs::kInlineBytes);
  budget.SetLimit(AllocatorUsableSizeForRequest(1024));
  EXPECT_TRUE(fill(hot));
  EXPECT_FALSE(fill(other));
  EXPECT_EQ(other.bytes.capacity(), CommandArgs::kInlineBytes);
  budget.Review(RespBufferBudget::Clock::now() + RespBufferBudget::kWindow);
  EXPECT_EQ(hot.bytes.capacity(), 1024u);
  budget.Release(hot);
  EXPECT_FALSE(fill(other));  // The existing maintenance task is still active.
  EXPECT_EQ(other.bytes.capacity(), 1024u);
  budget.Release(other);
  EXPECT_EQ(GetWorkerMemoryStats(0).retained_bytes_, baseline);
}

TEST(RespParserTest, FailedMemoryAdmissionReturnsOverflowOnRelease) {
  ASSERT_TRUE(InitMemoryLimit(1, 1).ok());
  BindMemoryAccountingShard(0);
  RespBufferBudget budget;
  budget.SetLimit(1024 * 1024);
  ConnectionArgsStorage slot;
  auto handle = CommandArgsHandle::TryBorrow(slot);
  slot.bytes.resize(1024);
  EXPECT_FALSE(budget.Admit(slot));
  EXPECT_EQ(slot.bytes.size(), 1024u);
  handle.Reset();
  EXPECT_EQ(slot.bytes.capacity(), CommandArgs::kInlineBytes);
  EXPECT_TRUE(InitMemoryLimit(1024ULL * 1024 * 1024, 1).ok());
}

TEST(RespParserTest, PackedGrowthPreservesEarlierEmptyBinaryAndVerbatimArgs) {
  const std::string payload(2048, 'x');
  const std::string binary("a\0b\r\nc", 6);
  const std::string wire = "*5\r\n$4\r\nECHO\r\n$0\r\n\r\n$6\r\n" + binary +
                           "\r\n=7\r\ntxt:one\r\n$2048\r\n" + payload + "\r\n";
  RespCommandParser parser;
  RespParseResult parsed;
  // Small fragments force repeated byte-buffer growth after earlier offsets
  // have been recorded; a dangling cached view would corrupt those arguments.
  std::size_t pos = 0;
  while (pos < wire.size()) {
    const auto available = std::min<std::size_t>(17, wire.size() - pos);
    parsed = parser.Parse(std::string_view(wire).substr(pos, available));
    ASSERT_NE(parsed.state_, RespParseState::kError) << parsed.status_;
    ASSERT_GT(parsed.consumed_, 0);
    pos += parsed.consumed_;
  }
  ASSERT_EQ(parsed.state_, RespParseState::kOk);
  EXPECT_EQ(parsed.command_.args_,
            (CommandArgs{"ECHO", "", binary, "one", payload}));
}

TEST(RespParserTest, KeepsSmallArgumentArraysInline) {
  for (const std::string_view wire :
       {"*2\r\n$3\r\nGET\r\n$3\r\nkey\r\n",
        "*3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$5\r\nvalue\r\n",
        "MGET a b c d e f g\r\n"}) {
    auto parsed = ParseRespCommand(wire);
    ASSERT_EQ(parsed.state_, RespParseState::kOk);
    EXPECT_EQ(parsed.consumed_, wire.size());
    EXPECT_TRUE(ArgumentsAreInline(parsed.command_.args_));
    EXPECT_TRUE(ArgumentBytesAreInline(parsed.command_.args_));
  }
}

TEST(RespParserTest, ReleasesOverflowArrayOnClearAndReusesParser) {
  RespCommandParser parser;
  auto large = parser.Parse("MGET a b c d e f g h\r\n");
  ASSERT_EQ(large.state_, RespParseState::kOk);
  ASSERT_EQ(large.command_.args_.size(), 9);
  EXPECT_FALSE(ArgumentsAreInline(large.command_.args_));

  large.command_.args_.clear();
  EXPECT_TRUE(large.command_.args_.empty());
  EXPECT_TRUE(ArgumentsAreInline(large.command_.args_));

  // Reset an incomplete array that has already spilled, then parse a new
  // command. Abandoned elements must not leak into the next result.
  auto partial = parser.Parse(
      "*10\r\n+a\r\n+b\r\n+c\r\n+d\r\n+e\r\n+f\r\n+g\r\n+h\r\n+i\r\n");
  ASSERT_EQ(partial.state_, RespParseState::kNeedMoreData);
  parser.Reset();
  auto small = parser.Parse("GET key\r\n");
  ASSERT_EQ(small.state_, RespParseState::kOk);
  EXPECT_EQ(small.command_.args_, (CommandArgs{"GET", "key"}));
  EXPECT_TRUE(ArgumentsAreInline(small.command_.args_));
}

TEST(RespParserTest, ParsesIntoEmbeddedStorageAndClearsItAfterRelease) {
  CommandArgsStorage storage;
  const auto* arguments = &storage;
  RespCommandParser parser(kDefaultClientQueryBufferLimit, &storage);
  for (unsigned round = 0; round != 3; ++round) {
    auto partial = parser.Parse("*3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$5\r\nva");
    ASSERT_EQ(partial.state_, RespParseState::kNeedMoreData);
    ASSERT_EQ(arguments->size(), 3);
    EXPECT_EQ(arguments->back(), "va");
    const auto* array = arguments->args.data();
    const auto* value = arguments->back().data();
    auto parsed = parser.Parse("lue\r\n");
    ASSERT_EQ(parsed.state_, RespParseState::kOk);
    EXPECT_EQ(&parsed.command_.args_.Get(), arguments);
    EXPECT_EQ(parsed.command_.args_.Get().args.data(), array);
    EXPECT_EQ(parsed.command_.args_.back().data(), value);
    EXPECT_EQ(parsed.command_.args_.back(), "value");
    // The result releases its slot at the end of each iteration. Subsequent
    // parsing must reuse that exact slot, including its inline byte storage.
  }
  EXPECT_TRUE(arguments->empty());
}

TEST(RespParserTest, LiveResultsKeepEmbeddedStorageOccupiedAcrossHandoffs) {
  CommandArgsStorage storage;
  RespCommand first;
  RespCommand second;
  {
    RespCommandParser parser(kDefaultClientQueryBufferLimit, &storage);
    auto parsed = parser.Parse("GET first\r\n");
    ASSERT_EQ(parsed.state_, RespParseState::kOk);
    EXPECT_EQ(&parsed.command_.args_.Get(), &storage);
    first = std::move(parsed.command_);
    EXPECT_FALSE(CommandArgsHandle::TryBorrow(storage).HasStorage());

    parsed = parser.Parse("GET second\r\n");
    ASSERT_EQ(parsed.state_, RespParseState::kOk);
    second = std::move(parsed.command_);
    EXPECT_NE(&second.args_.Get(), &storage);
    // Resetting a partial independent command must not clear either completed
    // result, particularly the embedded object still held by the first handle.
    parsed = parser.Parse("*20\r\n$10000\r\npartial");
    ASSERT_EQ(parsed.state_, RespParseState::kNeedMoreData);
    parser.Reset();
    EXPECT_FALSE(CommandArgsHandle::TryBorrow(storage).HasStorage());
  }
  EXPECT_EQ(first.args_, (CommandArgs{"GET", "first"}));
  EXPECT_EQ(second.args_, (CommandArgs{"GET", "second"}));
  first.args_.Reset();
  auto available = CommandArgsHandle::TryBorrow(storage);
  ASSERT_TRUE(available.HasStorage());
  EXPECT_TRUE(available.empty());
  EXPECT_EQ(&available.Get(), &storage);
  EXPECT_EQ(second.args_, (CommandArgs{"GET", "second"}));
}

TEST(RespParserTest, ResetClearsPartialEmbeddedStorageIncludingOverflowHeaps) {
  CommandArgsStorage storage;
  RespCommandParser parser(kDefaultClientQueryBufferLimit, &storage);
  auto parsed = parser.Parse("*20\r\n$10000\r\n" + std::string(1024, 'x'));
  ASSERT_EQ(parsed.state_, RespParseState::kNeedMoreData);
  ASSERT_GT(storage.args.capacity(), 8);
  ASSERT_GT(storage.bytes.capacity(), 256);
  parser.Reset();
  auto available = CommandArgsHandle::TryBorrow(storage);
  ASSERT_TRUE(available.HasStorage());
  EXPECT_TRUE(available.empty());
  EXPECT_TRUE(available.Get().bytes.empty());
  EXPECT_TRUE(ArgumentsAreInline(available));
  EXPECT_TRUE(ArgumentBytesAreInline(available));
}

TEST(RespParserTest, AdditionalCommandOwnsStorageBeyondConnectionLifetime) {
  RespCommand independent;
  {
    CommandArgsStorage storage;
    RespCommandParser parser(kDefaultClientQueryBufferLimit, &storage);
    auto first = parser.Parse("GET first\r\n");
    auto second = parser.Parse("GET second\r\n");
    ASSERT_EQ(first.state_, RespParseState::kOk);
    ASSERT_EQ(second.state_, RespParseState::kOk);
    EXPECT_EQ(&first.command_.args_.Get(), &storage);
    EXPECT_NE(&second.command_.args_.Get(), &storage);
    independent = std::move(second.command_);
    first.command_.args_.Reset();
    // Later commands reuse the now-free embedded object without affecting the
    // independent command, even before that command has completed.
    auto third = parser.Parse("GET third\r\n");
    ASSERT_EQ(third.state_, RespParseState::kOk);
    EXPECT_EQ(&third.command_.args_.Get(), &storage);
    EXPECT_EQ(independent.args_[1], "second");
  }
  EXPECT_EQ(independent.args_, (CommandArgs{"GET", "second"}));
}

TEST(RespParserTest, PartialPipelineCommandKeepsItsStorageAfterFirstCompletes) {
  CommandArgsStorage storage;
  RespCommandParser parser(kDefaultClientQueryBufferLimit, &storage);
  auto first = parser.Parse("GET first\r\n");
  ASSERT_EQ(first.state_, RespParseState::kOk);
  EXPECT_EQ(&first.command_.args_.Get(), &storage);
  auto partial = parser.Parse("*3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$5\r\nva");
  ASSERT_EQ(partial.state_, RespParseState::kNeedMoreData);

  // A read batch can return the first complete command while retaining the
  // second command's prefix. Finishing the first must not change where that
  // prefix lives when the next socket read resumes parsing.
  first.command_.args_.Reset();
  auto second = parser.Parse("lue\r\n");
  ASSERT_EQ(second.state_, RespParseState::kOk);
  EXPECT_NE(&second.command_.args_.Get(), &storage);
  EXPECT_EQ(second.command_.args_, (CommandArgs{"SET", "key", "value"}));
  auto third = parser.Parse("GET third\r\n");
  ASSERT_EQ(third.state_, RespParseState::kOk);
  EXPECT_EQ(&third.command_.args_.Get(), &storage);
  EXPECT_EQ(second.command_.args_[2], "value");
}

TEST(RespParserTest, AcceptsMoreThan1024ArrayElements) {
  constexpr std::size_t kArgumentCount = 1025;
  std::string request = "*" + std::to_string(kArgumentCount) + "\r\n";
  for (std::size_t i = 0; i < kArgumentCount; ++i) {
    request.append("$0\r\n\r\n");
  }

  RespParseResult result = ParseRespCommand(request);

  EXPECT_EQ(result.state_, RespParseState::kOk);
  EXPECT_EQ(result.consumed_, request.size());
  ASSERT_EQ(result.command_.args_.size(), kArgumentCount);
  // The first element beyond the Valkey-compatible initial capacity grows the
  // index geometrically; an exact 1025-slot allocation would make subsequent
  // arguments repeatedly reallocate and move the whole vector.
  EXPECT_GE(result.command_.args_.capacity(), 2048);
  EXPECT_EQ(result.command_.args_.front(), "");
  EXPECT_EQ(result.command_.args_.back(), "");
}

TEST(RespParserTest, ParsingDoesNotConsumeMaxmemoryAdmission) {
  ASSERT_TRUE(InitMemoryLimit(/*configured_max_bytes=*/1,
                              /*worker_count=*/1)
                  .ok());
  BindMemoryAccountingShard(0);
  std::string request = "*1\r\n$48000\r\n";
  request.append(48000, 'x');
  request.append("\r\n");

  RespCommandParser parser;
  RespParseResult parsed = parser.Parse(request);
  ASSERT_EQ(parsed.state_, RespParseState::kOk);
  ASSERT_EQ(parsed.command_.args_.size(), 1);
  EXPECT_EQ(parsed.command_.args_[0].size(), 48000);

  // Restore fallback accounting for unrelated tests on this runner thread.
  ASSERT_TRUE(InitMemoryLimit(1024ULL * 1024 * 1024, 1).ok());
  BindMemoryAccountingShard(1);
}

TEST(RespParserTest, DoesNotAllocateDeclaredBulkBeforePayloadArrives) {
  ASSERT_TRUE(InitMemoryLimit(1024ULL * 1024 * 1024, 1).ok());
  BindMemoryAccountingShard(0);
  const std::int64_t before = WorkerMemoryAccountingBytes(0);

  RespCommandParser parser;
  RespParseResult parsed = parser.Parse("*1\r\n$536870912\r\n");

  EXPECT_EQ(parsed.state_, RespParseState::kNeedMoreData);
  const std::int64_t after = WorkerMemoryAccountingBytes(0);
  ASSERT_GE(after, before);
  EXPECT_LT(after - before, 1024 * 1024);
  BindMemoryAccountingShard(1);
}

TEST(RespParserTest, EnforcesConfiguredQueryBufferLimitAcrossFragments) {
  const std::string request = "*2\r\n$3\r\nSET\r\n$5\r\nvalue\r\n";
  RespCommandParser parser(request.size() - 1);

  RespParseResult first = parser.Parse(request.substr(0, 12));
  ASSERT_EQ(first.state_, RespParseState::kNeedMoreData);
  RespParseResult second = parser.Parse(request.substr(12));

  EXPECT_EQ(second.state_, RespParseState::kError);
  EXPECT_EQ(second.status_.code(), absl::StatusCode::kResourceExhausted);
  EXPECT_EQ(second.status_.message(),
            "client request exceeds the query buffer limit");
}

TEST(RespParserTest, BulkRunsResumeAtEverySplitAcrossMixedArguments) {
  const std::string binary("a\r\n\0b", 5);
  const std::string large(257, 'v');
  const std::string request =
      "*10\r\n$3\r\nCMD\r\n$0\r\n\r\n$5\r\n" + binary + "\r\n$257\r\n" + large +
      "\r\n+str\r\n$1\r\nx\r\n=5\r\ntxt:y\r\n#t\r\n$1\r\nz\r\n$0\r\n\r\n";
  const auto pipeline = request + "*1\r\n$4\r\nPING\r\n";
  const CommandArgs expected{"CMD", "",  binary, large, "str",
                             "x",   "y", "1",    "z",   ""};
  CommandArgsStorage storage;
  for (std::size_t cut = 0; cut < request.size(); ++cut) {
    SCOPED_TRACE(cut);
    RespCommandParser parser(request.size(), &storage);
    auto first = parser.Parse(std::string_view(pipeline).substr(0, cut));
    ASSERT_EQ(first.state_, RespParseState::kNeedMoreData);
    ASSERT_LE(first.consumed_, cut);
    auto rest =
        parser.Parse(std::string_view(pipeline).substr(first.consumed_));
    ASSERT_EQ(rest.state_, RespParseState::kOk) << rest.status_;
    EXPECT_EQ(first.consumed_ + rest.consumed_, request.size());
    EXPECT_EQ(rest.command_.args_, expected);
    EXPECT_EQ(&rest.command_.args_.Get(), &storage);
    EXPECT_TRUE(parser.idle());
  }
}

TEST(RespParserTest, BulkRunKeepsErrorOffsetsAfterCompletePrefix) {
  const std::string prefix = "*3\r\n$3\r\nSET\r\n$1\r\nk\r\n";
  const std::string request = prefix + "$10\r\n0123456789\r\n";
  // A header CRLF and a contiguous payload are charged as units. The
  // incremental terminator reports the first byte that exceeds the limit.
  for (auto [budget, consumed] : {std::pair{0u, 1u},
                                  {2u, 3u},
                                  {3u, 5u},
                                  {9u, 15u},
                                  {15u, 16u},
                                  {16u, 17u}}) {
    SCOPED_TRACE(budget);
    RespCommandParser parser(prefix.size() + budget);
    auto parsed = parser.Parse(request);
    ASSERT_EQ(parsed.state_, RespParseState::kError);
    EXPECT_TRUE(absl::IsResourceExhausted(parsed.status_));
    EXPECT_EQ(parsed.consumed_, prefix.size() + consumed);
  }
  RespCommandParser parser;
  auto malformed = parser.Parse(prefix + "$1\r\nv\rX");
  EXPECT_EQ(malformed.status_.code(), absl::StatusCode::kInvalidArgument);
  EXPECT_EQ(malformed.consumed_, prefix.size() + 6);
  parser.Reset();
  auto huge = parser.Parse(prefix + "$536870913\r\n");
  EXPECT_EQ(huge.status_.code(), absl::StatusCode::kOutOfRange);
  EXPECT_EQ(huge.consumed_, prefix.size() + 12);
}

TEST(RespParserTest, BulkRunResumesAfterDirectReadIntoMiddleArgument) {
  const std::string prefix = "*4\r\n$3\r\nSET\r\n$1\r\nk\r\n$32768\r\nxyz";
  const std::string suffix = "\r\n$2\r\nNX\r\n";
  const std::string tail(32765, 'a');
  RespCommandParser parser(prefix.size() + tail.size() + suffix.size());
  auto first = parser.Parse(prefix);
  ASSERT_EQ(first.state_, RespParseState::kNeedMoreData);
  EXPECT_EQ(first.consumed_, prefix.size());
  ASSERT_EQ(parser.BulkReadReservationSize(), tail.size());
  ASSERT_TRUE(parser.PrepareBulkRead(tail.size()).ok());
  auto window = parser.BulkReadBuffer();
  ASSERT_EQ(window.size(), tail.size());
  std::memcpy(window.data(), tail.data(), tail.size());
  ASSERT_TRUE(parser.CommitBulkRead(tail.size()).ok());
  auto rest = parser.Parse(suffix);
  ASSERT_EQ(rest.state_, RespParseState::kOk) << rest.status_;
  EXPECT_EQ(rest.consumed_, suffix.size());
  EXPECT_EQ(rest.command_.args_, (CommandArgs{"SET", "k", "xyz" + tail, "NX"}));
}

TEST(RespParserTest, ResumesAtEverySplitOfAMultidigitLength) {
  const std::string header = "*1\r\n$1024\r\n";
  const std::string value(1024, 'v');
  const std::string wire = header + value + "\r\n";
  for (std::size_t split = 5; split <= header.size(); ++split) {
    SCOPED_TRACE(split);
    RespCommandParser parser;
    auto first = parser.Parse(std::string_view(wire).substr(0, split));
    ASSERT_EQ(first.state_, RespParseState::kNeedMoreData);
    // A trailing CR stays in the input until its LF arrives.
    ASSERT_EQ(first.consumed_, split - (wire[split - 1] == '\r'));
    auto rest = parser.Parse(std::string_view(wire).substr(first.consumed_));
    ASSERT_EQ(rest.state_, RespParseState::kOk) << rest.status_;
    EXPECT_EQ(first.consumed_ + rest.consumed_, wire.size());
    EXPECT_EQ(rest.command_.args_, (CommandArgs{value}));
  }
}

TEST(RespParserTest, ReportsConsumedOffsetInsideMultidigitLength) {
  constexpr std::string_view header = "*1\r\n$1024\r\n";
  for (std::size_t limit = 5; limit < header.size(); ++limit) {
    RespCommandParser parser(limit);
    auto result = parser.Parse(header);
    EXPECT_EQ(result.status_.code(), absl::StatusCode::kResourceExhausted)
        << limit;
    // Digits are consumed individually and the final CRLF is consumed together.
    EXPECT_EQ(result.consumed_, limit < 9 ? limit + 1 : header.size()) << limit;
  }
}

TEST(RespParserTest, ReportsConsumedOffsetAtBulkFramingLimits) {
  constexpr std::string_view request = "*1\r\n$1\r\nx\r\n";
  // The length parser consumes the digit, then CRLF as a pair. The payload
  // terminator consumes each byte independently on a query-limit error.
  for (auto [limit, consumed] :
       {std::pair{5u, 6u}, {6u, 8u}, {7u, 8u}, {9u, 10u}, {10u, 11u}}) {
    RespCommandParser parser(limit);
    const auto parsed = parser.Parse(request);
    EXPECT_EQ(parsed.state_, RespParseState::kError) << limit;
    EXPECT_EQ(parsed.status_.code(), absl::StatusCode::kResourceExhausted);
    EXPECT_EQ(parsed.consumed_, consumed) << limit;
  }
}

TEST(RespParserTest, AcceptsCommandExactlyAtConfiguredQueryBufferLimit) {
  const std::string request = "*1\r\n$4\r\nPING\r\n";
  RespCommandParser parser(request.size());

  RespParseResult parsed = parser.Parse(request);

  ASSERT_EQ(parsed.state_, RespParseState::kOk) << parsed.status_.message();
  EXPECT_EQ(parsed.command_.args_, (CommandArgs{"PING"}));
}

TEST(RespParserTest, AppliesLowerRuntimeLimitToIncompleteCommand) {
  RespCommandParser parser(1024);
  RespParseResult partial = parser.Parse("*1\r\n$20\r\n123456789012345");
  ASSERT_EQ(partial.state_, RespParseState::kNeedMoreData);

  parser.SetQueryBufferLimit(16);
  RespParseResult rejected = parser.Parse("6");

  EXPECT_EQ(rejected.state_, RespParseState::kError);
  EXPECT_EQ(rejected.status_.code(), absl::StatusCode::kResourceExhausted);
}

TEST(RespParserTest, DirectBulkReadsRequirePayloadAndValidateWindows) {
  RespCommandParser parser;
  EXPECT_EQ(parser.BulkReadReservationSize(), 0);
  EXPECT_TRUE(parser.BulkReadBuffer().empty());
  EXPECT_EQ(parser.CommitBulkRead(0).code(),
            absl::StatusCode::kInvalidArgument);
  ASSERT_EQ(parser.Parse("*1\r\n$536870912\r\n").state_,
            RespParseState::kNeedMoreData);
  EXPECT_EQ(parser.BulkReadReservationSize(), 0);
  EXPECT_EQ(parser.PrepareBulkRead(1).code(),
            absl::StatusCode::kInvalidArgument);
  ASSERT_EQ(parser.Parse("x").state_, RespParseState::kNeedMoreData);
  const auto reservation = parser.BulkReadReservationSize();
  EXPECT_EQ(reservation, 1024 * 1024);
  EXPECT_EQ(parser.PrepareBulkRead(0).code(),
            absl::StatusCode::kInvalidArgument);
  EXPECT_EQ(parser.PrepareBulkRead(reservation + 1).code(),
            absl::StatusCode::kInvalidArgument);
  ASSERT_TRUE(parser.PrepareBulkRead(reservation).ok());
  EXPECT_EQ(parser.BulkReadReservationSize(), 0);
  EXPECT_EQ(parser.PrepareBulkRead(1).code(),
            absl::StatusCode::kInvalidArgument);
  auto window = parser.BulkReadBuffer();
  EXPECT_EQ(window.size(), 256 * 1024);
  EXPECT_EQ(parser.CommitBulkRead(window.size() + 1).code(),
            absl::StatusCode::kInvalidArgument);
  ASSERT_TRUE(parser.CommitBulkRead(0).ok());
  EXPECT_EQ(parser.BulkReadBuffer().data(), window.data());
  window[0] = 'y';
  ASSERT_TRUE(parser.CommitBulkRead(1).ok());
  EXPECT_EQ(parser.BulkReadBuffer().data(), window.data() + 1);
  parser.Reset();
  ASSERT_EQ(parser.Parse("*1\r\n$32767\r\nx").state_,
            RespParseState::kNeedMoreData);
  EXPECT_EQ(parser.BulkReadReservationSize(), 0);
}

TEST(RespParserTest, DirectBulkReadsUseBoundedWindowsForMultiMegabytePayloads) {
  std::string body(2 * 1024 * 1024 + 13, '\0');
  for (std::size_t i = 0; i < body.size(); ++i) body[i] = i % 251;
  const std::string header = "*1\r\n$" + std::to_string(body.size()) + "\r\n";
  RespCommandParser parser(header.size() + body.size() + 2);
  ASSERT_EQ(parser.Parse(header + body.substr(0, 1)).state_,
            RespParseState::kNeedMoreData);
  std::size_t position = 1, reservations = 0;
  while (position < body.size()) {
    if (parser.BulkReadBuffer().empty()) {
      const auto bytes = parser.BulkReadReservationSize();
      ASSERT_GT(bytes, 0);
      ASSERT_LE(bytes, 1024 * 1024);
      ASSERT_TRUE(parser.PrepareBulkRead(bytes).ok());
      ++reservations;
    }
    const auto window = parser.BulkReadBuffer();
    ASSERT_FALSE(window.empty());
    ASSERT_LE(window.size(), 256 * 1024);
    ASSERT_LE(window.size(), body.size() - position);
    std::memcpy(window.data(), body.data() + position, window.size());
    ASSERT_TRUE(parser.CommitBulkRead(window.size()).ok());
    position += window.size();
  }
  EXPECT_EQ(reservations, 3);
  EXPECT_TRUE(parser.BulkReadBuffer().empty());
  EXPECT_EQ(parser.BulkReadReservationSize(), 0);
  EXPECT_EQ(parser.CommitBulkRead(0).code(),
            absl::StatusCode::kInvalidArgument);
  auto parsed = parser.Parse("\r\n");
  ASSERT_EQ(parsed.state_, RespParseState::kOk) << parsed.status_;
  ASSERT_EQ(parsed.command_.args_.size(), 1);
  EXPECT_EQ(parsed.command_.args_[0], body);
  EXPECT_TRUE(parser.idle());
}

TEST(RespParserTest, LargeMiddleArgumentSurvivesRepeatedGrowth) {
  // Binary bytes with CRLF pairs, some of which cross commits and growths.
  std::string body(5 * 1024 * 1024 + 7, '\0');
  for (std::size_t i = 0; i < body.size(); ++i) body[i] = i * 31 % 251;
  for (std::size_t i = 4095; i + 1 < body.size(); i += 4096)
    body.replace(i, 2, "\r\n");
  const std::string header =
      "*4\r\n$3\r\nSET\r\n$1\r\nk\r\n$" + std::to_string(body.size()) + "\r\n";
  RespCommandParser parser;
  ASSERT_EQ(parser.Parse(header + body.substr(0, 1)).state_,
            RespParseState::kNeedMoreData);
  constexpr std::array<std::size_t, 5> commits{1, 4095, 4096, 65537, 1 << 20};
  std::size_t position = 1;
  for (std::size_t round = 0;; ++round) {
    if (parser.BulkReadBuffer().empty()) {
      const auto bytes = parser.BulkReadReservationSize();
      if (bytes == 0) break;  // The short rest goes through Parse.
      ASSERT_TRUE(parser.PrepareBulkRead(bytes).ok());
    }
    const auto window = parser.BulkReadBuffer();
    ASSERT_FALSE(window.empty());
    const auto count = std::min(window.size(), commits[round % commits.size()]);
    std::memcpy(window.data(), body.data() + position, count);
    ASSERT_TRUE(parser.CommitBulkRead(count).ok());
    position += count;
  }
  ASSERT_GT(position, 4 * 1024 * 1024);
  auto parsed = parser.Parse(body.substr(position) + "\r\n$2\r\nNX\r\n");
  ASSERT_EQ(parsed.state_, RespParseState::kOk) << parsed.status_;
  const auto& args = parsed.command_.args_;
  ASSERT_EQ(args.size(), 4);
  EXPECT_EQ(args[0], "SET");
  EXPECT_EQ(args[1], "k");
  EXPECT_TRUE(args[2] == body);
  EXPECT_EQ(args[3], "NX");
}

TEST(CommandArgsTest, ResizeLastKeepsBytesAndGrowthPolicy) {
  const auto fill = [](std::span<char> bytes, std::size_t from) {
    for (std::size_t i = from; i < bytes.size(); ++i) bytes[i] = i % 251;
  };
  CommandArgsStorage args;
  args.push_back("first");
  args.push_back("");
  std::size_t length = 0;
  // Inline, inline to heap, within capacity, by the growth factor, and to a
  // size beyond it.
  for (const std::size_t next :
       {100, 251, 252, 400, 1000, 5000, 5001, 1 << 21}) {
    SCOPED_TRACE(next);
    const auto capacity = args.bytes.capacity();
    const auto* data = args.bytes.data();
    args.ResizeLast(next);
    const auto size = next + 5;
    if (size <= capacity) {
      EXPECT_EQ(args.bytes.data(), data);
      EXPECT_EQ(args.bytes.capacity(), capacity);
    } else {
      EXPECT_EQ(args.bytes.capacity(), std::max(size, 2 * capacity));
    }
    ASSERT_EQ(args.bytes.size(), size);
    ASSERT_EQ(args.size(), 2);
    EXPECT_EQ(args[0], "first");
    ASSERT_EQ(args[1].size(), next);
    for (std::size_t i = 0; i < length; ++i)
      ASSERT_EQ(args[1][i], static_cast<char>(i % 251)) << i;
    // As with InlinedVector::resize, new bytes are zero.
    EXPECT_EQ(args[1].find_first_not_of('\0', length), std::string_view::npos);
    fill(args.MutableLast(), length);
    length = next;
  }
  const auto capacity = args.bytes.capacity();
  args.ResizeLast(3);
  EXPECT_EQ(args.bytes.capacity(), capacity);
  EXPECT_EQ(args[1], std::string_view("\0\1\2", 3));
  EXPECT_THROW(args.ResizeLast(args.bytes.max_size()), std::length_error);
  EXPECT_EQ(args[0], "first");
  EXPECT_EQ(args[1], std::string_view("\0\1\2", 3));
}

TEST(RespParserTest, DirectBulkReadsAllowPartialCommitsAndParseFallback) {
  std::string body(48000, '\0');
  for (std::size_t i = 0; i < body.size(); ++i) body[i] = i % 251;
  RespCommandParser parser;
  ASSERT_EQ(parser.Parse("*1\r\n$48000\r\n" + body.substr(0, 19)).state_,
            RespParseState::kNeedMoreData);
  ASSERT_TRUE(parser.PrepareBulkRead(512).ok());
  auto window = parser.BulkReadBuffer();
  std::memcpy(window.data(), body.data() + 19, 7);
  ASSERT_TRUE(parser.CommitBulkRead(7).ok());
  ASSERT_EQ(parser.BulkReadBuffer().size(), 505);
  auto partial = parser.Parse(std::string_view(body).substr(26, 100));
  ASSERT_EQ(partial.state_, RespParseState::kNeedMoreData);
  EXPECT_TRUE(partial.command_.args_.empty());
  EXPECT_EQ(parser.BulkReadBuffer().data(), window.data() + 107);
  EXPECT_EQ(parser.BulkReadBuffer().size(), 405);
  // The same call fills the remaining prepared tail, then appends beyond it.
  auto parsed = parser.Parse(body.substr(126) + "\r\n");
  ASSERT_EQ(parsed.state_, RespParseState::kOk) << parsed.status_;
  ASSERT_EQ(parsed.command_.args_.size(), 1);
  EXPECT_EQ(parsed.command_.args_[0], body);
  EXPECT_TRUE(parser.BulkReadBuffer().empty());
}

TEST(RespParserTest, DirectBulkReadsPreserveMultipleArgumentsAndPipelining) {
  RespCommandParser parser;
  const std::string first(32768, 'a'),
      second = "txt:" + std::string(48000, 'b');
  ASSERT_EQ(parser.Parse("*2\r\n$32768\r\na").state_,
            RespParseState::kNeedMoreData);
  for (const auto* body : {&first, &second}) {
    ASSERT_EQ(parser.BulkReadReservationSize(), body->size() - 1);
    ASSERT_TRUE(parser.PrepareBulkRead(body->size() - 1).ok());
    auto window = parser.BulkReadBuffer();
    ASSERT_EQ(window.size(), body->size() - 1);
    std::memcpy(window.data(), body->data() + 1, window.size());
    ASSERT_TRUE(parser.CommitBulkRead(window.size()).ok());
    ASSERT_EQ(parser.Parse("\r").state_, RespParseState::kNeedMoreData);
    if (body == &first)
      ASSERT_EQ(parser.Parse("\n=48004\r\nt").state_,
                RespParseState::kNeedMoreData);
  }
  const std::string pipeline = "\n*1\r\n$4\r\nPING\r\n";
  auto parsed = parser.Parse(pipeline);
  ASSERT_EQ(parsed.state_, RespParseState::kOk) << parsed.status_;
  EXPECT_EQ(parsed.consumed_, 1);
  EXPECT_EQ(parsed.command_.args_, (CommandArgs{first, second.substr(4)}));
  auto next = parser.Parse(std::string_view(pipeline).substr(parsed.consumed_));
  ASSERT_EQ(next.state_, RespParseState::kOk);
  EXPECT_EQ(next.command_.args_, (CommandArgs{"PING"}));
}

TEST(RespParserTest, DirectBulkReadsHonorQueryLimitsAtPreparationAndCommit) {
  const std::string prefix = "*1\r\n$48000\r\nx";
  RespCommandParser parser(prefix.size() + 10);
  ASSERT_EQ(parser.Parse(prefix).state_, RespParseState::kNeedMoreData);
  EXPECT_EQ(parser.BulkReadReservationSize(), 10);
  EXPECT_EQ(parser.PrepareBulkRead(11).code(),
            absl::StatusCode::kInvalidArgument);
  ASSERT_TRUE(parser.PrepareBulkRead(10).ok());
  auto window = parser.BulkReadBuffer();
  std::memset(window.data(), 'y', window.size());
  ASSERT_TRUE(parser.CommitBulkRead(3).ok());
  parser.SetQueryBufferLimit(prefix.size() + 5);
  // A runtime change preserves the prepaid storage across a suspended read.
  EXPECT_EQ(parser.BulkReadBuffer().size(), 7);
  EXPECT_EQ(parser.CommitBulkRead(3).code(),
            absl::StatusCode::kResourceExhausted);
  EXPECT_EQ(parser.BulkReadBuffer().data(), window.data() + 3);
  ASSERT_TRUE(parser.CommitBulkRead(2).ok());
  parser.SetQueryBufferLimit(prefix.size() + 4);
  EXPECT_EQ(parser.CommitBulkRead(1).code(),
            absl::StatusCode::kResourceExhausted);
  EXPECT_EQ(parser.BulkReadBuffer().data(), window.data() + 5);
  auto fallback = parser.Parse("z");
  EXPECT_EQ(fallback.state_, RespParseState::kError);
  EXPECT_EQ(fallback.status_.code(), absl::StatusCode::kResourceExhausted);
}

TEST(RespParserTest, DirectBulkResetDiscardsUnwrittenBody) {
  RespCommandParser parser;
  ASSERT_EQ(parser.Parse("*1\r\n$48000\r\nx").state_,
            RespParseState::kNeedMoreData);
  ASSERT_TRUE(parser.PrepareBulkRead(47999).ok());
  parser.BulkReadBuffer()[0] = 'y';
  ASSERT_TRUE(parser.CommitBulkRead(1).ok());
  parser.Reset();
  EXPECT_TRUE(parser.idle());
  EXPECT_EQ(parser.BulkReadReservationSize(), 0);
  EXPECT_TRUE(parser.BulkReadBuffer().empty());
  EXPECT_EQ(parser.CommitBulkRead(1).code(),
            absl::StatusCode::kInvalidArgument);
  auto parsed = parser.Parse("*1\r\n$4\r\nPING\r\n");
  ASSERT_EQ(parsed.state_, RespParseState::kOk);
  EXPECT_EQ(parsed.command_.args_, (CommandArgs{"PING"}));
}

TEST(RespParserTest, DirectBulkReadsRetainTerminatorAndVerbatimValidation) {
  for (const char type : {'$', '='}) {
    RespCommandParser parser;
    ASSERT_EQ(
        parser.Parse("*1\r\n" + std::string(1, type) + "48000\r\nx").state_,
        RespParseState::kNeedMoreData);
    ASSERT_TRUE(parser.PrepareBulkRead(47999).ok());
    auto window = parser.BulkReadBuffer();
    std::memset(window.data(), 'x', window.size());
    ASSERT_TRUE(parser.CommitBulkRead(window.size()).ok());
    const auto parsed = parser.Parse(type == '$' ? "\rx" : "\r\n");
    EXPECT_EQ(parsed.state_, RespParseState::kError);
    EXPECT_EQ(parsed.status_.code(), absl::StatusCode::kInvalidArgument);
    EXPECT_TRUE(parsed.command_.args_.empty());
  }
}

TEST(RespParserTest, RejectsArrayLengthsAboveValkeyLimit) {
  const auto too_many =
      static_cast<unsigned long long>(std::numeric_limits<int>::max()) + 1;
  const std::string request = "*" + std::to_string(too_many) + "\r\n";

  RespParseResult result = ParseRespCommand(request);

  EXPECT_EQ(result.state_, RespParseState::kError);
  EXPECT_EQ(result.status_.code(), absl::StatusCode::kInvalidArgument);
  EXPECT_EQ(result.status_.message(), "invalid RESP array length");
}

TEST(RespParserTest, DoesNotEagerlyAllocateDeclaredArrayLength) {
  const std::string request =
      "*" + std::to_string(std::numeric_limits<int>::max()) + "\r\n";

  RespParseResult result = ParseRespCommand(request);

  EXPECT_EQ(result.state_, RespParseState::kNeedMoreData);
  EXPECT_TRUE(result.command_.args_.empty());
}

TEST(RespParserTest, IncrementallyParsesEveryByteExactlyOnce) {
  const std::string request =
      "*4\r\n$3\r\nSET\r\n$3\r\nkey\r\n$11\r\nhello world\r\n$2\r\nNX\r\n";
  RespCommandParser parser;
  std::string pending;
  RespParseResult completed;
  std::size_t largest_pending = 0;

  for (char byte : request) {
    pending.push_back(byte);
    while (!pending.empty()) {
      RespParseResult parsed = parser.Parse(pending);
      ASSERT_NE(parsed.state_, RespParseState::kError)
          << parsed.status_.message();
      pending.erase(0, parsed.consumed_);
      largest_pending = std::max(largest_pending, pending.size());
      if (parsed.state_ == RespParseState::kOk) {
        completed = std::move(parsed);
        break;
      }
      if (parsed.consumed_ == 0) break;
    }
  }

  EXPECT_TRUE(pending.empty());
  EXPECT_TRUE(parser.idle());
  EXPECT_LE(largest_pending, 1);
  EXPECT_EQ(completed.state_, RespParseState::kOk);
  EXPECT_EQ(completed.command_.args_,
            (CommandArgs{"SET", "key", "hello world", "NX"}));
}

TEST(RespParserTest, ReturnsPipelinedCommandsInWireOrder) {
  const std::string first = "*1\r\n$4\r\nPING\r\n";
  const std::string second = "*2\r\n$3\r\nGET\r\n$3\r\nkey\r\n";
  RespCommandParser parser;

  RespParseResult one = parser.Parse(first + second);
  ASSERT_EQ(one.state_, RespParseState::kOk);
  EXPECT_EQ(one.command_.args_, (CommandArgs{"PING"}));

  RespParseResult two =
      parser.Parse(std::string_view(first + second).substr(one.consumed_));
  ASSERT_EQ(two.state_, RespParseState::kOk);
  EXPECT_EQ(two.command_.args_, (CommandArgs{"GET", "key"}));
  EXPECT_TRUE(parser.idle());
}

TEST(RespParserTest, ConsumesFillerAndEmptyArraysAcrossFragments) {
  RespCommandParser parser;
  RespParseResult skipped = parser.Parse("\r\n*0\r");
  EXPECT_EQ(skipped.state_, RespParseState::kNeedMoreData);
  EXPECT_EQ(skipped.consumed_, 4);

  RespParseResult parsed = parser.Parse("\r\n*1\r\n$4\r\nPING\r\n");
  ASSERT_EQ(parsed.state_, RespParseState::kOk);
  EXPECT_EQ(parsed.command_.args_, (CommandArgs{"PING"}));
}

TEST(RespParserTest, RejectsSplitMalformedBulkTerminator) {
  RespCommandParser parser;
  RespParseResult partial = parser.Parse("*1\r\n$3\r\nGET\r");
  EXPECT_EQ(partial.state_, RespParseState::kNeedMoreData);

  RespParseResult malformed = parser.Parse("x");
  EXPECT_EQ(malformed.state_, RespParseState::kError);
  EXPECT_EQ(malformed.status_.message(),
            "malformed RESP bulk string terminator");
}

TEST(RespParserTest, AcceptsInlineCommandsQuotesAndEscapesIncrementally) {
  RespCommandParser parser;
  RespParseResult first = parser.Parse("SET inline \"hello\\x20");
  ASSERT_EQ(first.state_, RespParseState::kNeedMoreData);
  RespParseResult second = parser.Parse("world\" NX\r\n");
  ASSERT_EQ(second.state_, RespParseState::kOk) << second.status_.message();
  EXPECT_EQ(second.command_.args_,
            (CommandArgs{"SET", "inline", "hello world", "NX"}));
}

TEST(RespParserTest, AcceptsResp3ScalarAndVerbatimArguments) {
  const std::string request =
      "*6\r\n+SET\r\n$3\r\nkey\r\n=9\r\ntxt:value\r\n:42\r\n"
      ",1.5\r\n#t\r\n";
  RespParseResult parsed = ParseRespCommand(request);
  ASSERT_EQ(parsed.state_, RespParseState::kOk) << parsed.status_.message();
  EXPECT_EQ(parsed.command_.args_,
            (CommandArgs{"SET", "key", "value", "42", "1.5", "1"}));
}

TEST(FormatDoubleTest, MatchesRedisSpelling) {
  constexpr std::pair<double, std::string_view> kNumbers[] = {
      {0.0, "0"},
      {-0.0, "-0"},
      {100000, "100000"},
      {0.00001, "0.00001"},
      {1.5e-9, "1.5e-9"},
      {-1234567.891, "-1234567.891"},
      {4611686018427387904.0, "4611686018427387904"},
      {9223372036854775808.0, "9223372036854776000"},
      {-1180591620717411303424.0, "-1180591620717411300000"},
      {1e21, "1e+21"},
      {std::numeric_limits<double>::max(), "1.7976931348623157e+308"},
      {std::numeric_limits<double>::denorm_min(), "5e-324"},
      {std::numeric_limits<double>::infinity(), "inf"},
      {-std::numeric_limits<double>::infinity(), "-inf"},
      {std::numeric_limits<double>::quiet_NaN(), "nan"},
  };
  for (const auto& [number, text] : kNumbers) {
    std::array<char, kMaximumFormattedDoubleBytes> buffer;
    EXPECT_EQ(FormatDoubleTo(number, buffer), text);
  }
}

TEST(ReplyBuilderTest, EncodesScalarAndCompositeReplies) {
  ReplyBuilder builder;

  EXPECT_EQ(builder.AppendSimpleString("OK"), "+OK\r\n");
  builder.Reset();
  EXPECT_EQ(builder.AppendInteger(-42), ":-42\r\n");
  builder.Reset();
  EXPECT_EQ(builder.AppendError("ERR failed"), "-ERR failed\r\n");
  builder.Reset();
  EXPECT_EQ(builder.AppendError("ERR ", "failed"), "-ERR failed\r\n");
  builder.Reset();
  EXPECT_EQ(builder.AppendError("ERR bad 'a\r\n+OK\nb'"),
            "-ERR bad 'a  +OK b'\r\n");
  builder.Reset();

  const char binary[] = {'a', '\0', 'b'};
  EXPECT_EQ(builder.AppendBulkString(std::string_view(binary, sizeof(binary))),
            std::string_view("$3\r\na\0b\r\n", 9));

  builder.Reset();
  builder.AppendArrayHeader(2);
  builder.AppendBulkString("first");
  builder.AppendNullBulkString();
  EXPECT_EQ(builder.View(), "*2\r\n$5\r\nfirst\r\n$-1\r\n");
}

TEST(ReplyBuilderTest, BulkScalarsPreservePrefixesAcrossGrowthAndReuse) {
  for (auto version : {RespVersion::k2, RespVersion::k3}) {
    ReplyBuilder builder(version);
    for (int reuse = 0; reuse < 2; ++reuse) {
      builder.Reset();
      builder.AppendArrayHeader(9);
      std::string expected = "*9\r\n";
      // The default empty view has no data pointer. Subsequent binary values
      // cross decimal framing widths and force both inline and heap growth.
      builder.AppendBulkString(std::string_view{});
      expected += "$0\r\n\r\n";
      for (std::size_t size : {1, 9, 10, 99, 100, 999, 1000, 65536}) {
        std::string value(size, '\0');
        for (std::size_t i = 0; i < size; ++i)
          value[i] = static_cast<char>(i % 256);
        expected += "$" + std::to_string(size) + "\r\n" + value + "\r\n";
        EXPECT_EQ(builder.AppendBulkString(value), expected);
      }
      EXPECT_EQ(builder.View(), expected);
      EXPECT_EQ(builder.version(), version);
      EXPECT_EQ(builder.outcome().result_, CommandResult::kSuccess);
    }
  }
}

TEST(ReplyBuilderTest, ReplyReplacementRetainsTimingUntilTheNextRequest) {
  ReplyBuilder builder(RespVersion::k3);
  builder.MarkExecutionStart(300);
  builder.ExcludeExecutionTicks(50);
  builder.AppendArrayHeader(2);
  builder.AppendError(CommandErrorReason::kStorage, "ERR stale reply");
  builder.ResetReply();
  EXPECT_EQ(builder.outcome().result_, CommandResult::kSuccess);
  EXPECT_EQ(builder.outcome().reason_, CommandErrorReason::kNone);
  EXPECT_EQ(builder.outcome().prefix_, CommandErrorPrefix::kNone);
  EXPECT_EQ(builder.AppendError(CommandErrorReason::kOom, "OOM no memory"),
            "-OOM no memory\r\n");
  EXPECT_EQ(builder.outcome().result_, CommandResult::kFailed);
  EXPECT_EQ(builder.outcome().reason_, CommandErrorReason::kOom);
  EXPECT_EQ(builder.outcome().prefix_, CommandErrorPrefix::kOom);
  EXPECT_EQ(builder.ExecutionTicks(100, 500), 150);
  EXPECT_EQ(builder.version(), RespVersion::k3);

  builder.Reset();
  EXPECT_EQ(builder.AppendSimpleString("OK"), "+OK\r\n");
  EXPECT_EQ(builder.outcome().result_, CommandResult::kSuccess);
  EXPECT_EQ(builder.ExecutionTicks(600, 650), 50);
}

TEST(ReplyBuilderTest, ErrorPrefixFollowsWireInsteadOfInternalReason) {
  ReplyBuilder builder;
  builder.AppendError(CommandErrorReason::kAuth, "ERR AUTH is unavailable");
  EXPECT_EQ(builder.outcome().prefix_, CommandErrorPrefix::kErr);
  builder.Reset();
  builder.AppendError(CommandErrorReason::kAuth, "WRONGPASS ",
                      "invalid credentials");
  EXPECT_EQ(builder.outcome().prefix_, CommandErrorPrefix::kWrongPass);
  builder.Reset();
  builder.AppendRejectedError(CommandErrorReason::kAuth,
                              "WRONGPASS invalid credentials");
  EXPECT_EQ(builder.outcome().result_, CommandResult::kRejected);
  EXPECT_EQ(builder.outcome().prefix_, CommandErrorPrefix::kWrongPass);
  builder.Reset();
  builder.AppendError("USER_DEFINED customer detail");
  EXPECT_EQ(builder.outcome().prefix_, CommandErrorPrefix::kOther);
}

TEST(ReplyBuilderTest, ReusesBoundedCapacityAndReleasesOversizedBuffer) {
  ReplyBuilder builder;
  builder.Reserve(4096);
  const std::size_t retained_capacity = builder.Capacity();
  builder.AppendError("ERR failed");
  builder.Reset();
  EXPECT_EQ(builder.Capacity(), retained_capacity);

  builder.Reserve(128 * 1024);
  ASSERT_GT(builder.Capacity(), 64 * 1024);
  builder.Reset();
  EXPECT_LE(builder.Capacity(), 64 * 1024);
}

TEST(ReplyBuilderTest, BulkElementsPreservePrefixAndBinaryPayloads) {
  const std::vector<std::string> values{"", std::string("a\0b\r\n", 5), "tail"};
  ReplyBuilder builder;
  builder.AppendArrayHeader(values.size());
  const char wire[] = "*3\r\n$0\r\n\r\n$5\r\na\0b\r\n\r\n$4\r\ntail\r\n";
  const std::string expected(wire, sizeof(wire) - 1);
  EXPECT_EQ(builder.AppendBulkStrings(values), expected);
  builder.AppendInteger(7);
  EXPECT_EQ(builder.View(), expected + ":7\r\n");
  EXPECT_EQ(values[1], std::string("a\0b\r\n", 5));
}

TEST(ReplyBuilderTest, BulkElementsDistinguishNullFromEmptyInBothProtocols) {
  const std::vector<std::optional<std::string>> values{
      std::nullopt, std::string{}, "value", std::nullopt};
  ReplyBuilder builder;
  builder.AppendMapHeader(2);
  EXPECT_EQ(builder.AppendBulkStrings(values),
            "*4\r\n$-1\r\n$0\r\n\r\n$5\r\nvalue\r\n$-1\r\n");
  builder.Reset();
  builder.SetVersion(RespVersion::k3);
  builder.AppendMapHeader(2);
  EXPECT_EQ(builder.AppendBulkStrings(values),
            "%2\r\n_\r\n$0\r\n\r\n$5\r\nvalue\r\n_\r\n");
}

TEST(ReplyBuilderTest, BulkViewsPreserveEmptyAndBorrowedBinaryValues) {
  const std::string payload("a\0b\r\n", 5);
  const std::array<std::string_view, 3> values{std::string_view{}, payload,
                                               "tail"};
  for (const auto version : {RespVersion::k2, RespVersion::k3}) {
    ReplyBuilder expected(version);
    ReplyBuilder builder(version);
    expected.AppendArrayHeader(values.size());
    builder.AppendArrayHeader(values.size());
    for (const auto value : values) expected.AppendBulkString(value);
    EXPECT_EQ(builder.AppendBulkStrings(values), expected.View());
    EXPECT_EQ(builder.AppendBulkStrings(std::span<const std::string_view>{}),
              expected.View());
  }
}

TEST(ReplyBuilderTest, ProjectedBulkElementsAcceptOwnedAndBorrowedMembers) {
  struct OwnedMember {
    std::string member_;
    OwnedMember(const OwnedMember&) = delete;
    OwnedMember& operator=(const OwnedMember&) = delete;
    explicit OwnedMember(std::string member) : member_(std::move(member)) {}
  };
  const std::array<OwnedMember, 3> members{OwnedMember(""),
                                           OwnedMember(std::string("a\0b", 3)),
                                           OwnedMember(std::string(4096, 'x'))};
  ReplyBuilder expected;
  ReplyBuilder builder;
  expected.AppendArrayHeader(members.size());
  builder.AppendArrayHeader(members.size());
  for (const auto& member : members) expected.AppendBulkString(member.member_);
  EXPECT_EQ(builder.AppendBulkStrings(members, &OwnedMember::member_),
            expected.View());

  // Non-contiguous forward ranges use the same encoder without materializing
  // a span or taking ownership of their source bytes.
  const std::forward_list<std::string_view> views{
      members[0].member_, members[1].member_, members[2].member_};
  builder.Reset();
  builder.Reserve(expected.View().size());
  builder.AppendArrayHeader(members.size());
  const auto* data = builder.View().data();
  std::size_t projections = 0;
  EXPECT_EQ(builder.AppendBulkStrings(views,
                                      [&](std::string_view value) noexcept {
                                        ++projections;
                                        return value;
                                      }),
            expected.View());
  EXPECT_EQ(projections, 2 * members.size());
  EXPECT_EQ(builder.View().data(), data);
}

TEST(ReplyBuilderTest, IndexedProjectionPreservesNullableBinaryViews) {
  const std::string binary("a\0b\r\n", 5);
  const std::array<std::optional<std::string_view>, 5> values{
      std::nullopt, std::string_view{}, binary, "tail", std::nullopt};
  const char resp2[] =
      "*5\r\n$-1\r\n$0\r\n\r\n$5\r\na\0b\r\n\r\n$4\r\ntail\r\n$-1\r\n";
  const char resp3[] =
      "*5\r\n_\r\n$0\r\n\r\n$5\r\na\0b\r\n\r\n$4\r\ntail\r\n_\r\n";
  for (const auto version : {RespVersion::k2, RespVersion::k3}) {
    ReplyBuilder builder(version);
    builder.AppendArrayHeader(values.size());
    std::size_t projections = 0;
    const auto project = [&](std::size_t index) noexcept {
      ++projections;
      return values[index];
    };
    const auto expected = version == RespVersion::k3
                              ? std::string_view(resp3, sizeof(resp3) - 1)
                              : std::string_view(resp2, sizeof(resp2) - 1);
    EXPECT_EQ(builder.AppendBulkStrings(
                  std::views::iota(std::size_t{0}, values.size()), project),
              expected);
    EXPECT_EQ(projections, 2 * values.size());
    const auto* data = builder.View().data();
    const auto capacity = builder.Capacity();
    EXPECT_EQ(builder.AppendBulkStrings(
                  std::views::iota(std::size_t{0}, std::size_t{0}), project),
              expected);
    EXPECT_EQ(projections, 2 * values.size());
    EXPECT_EQ(builder.View().data(), data);
    EXPECT_EQ(builder.Capacity(), capacity);
  }
}

TEST(ReplyBuilderTest, EmptyBulkElementsLeaveReplyAndCapacityUnchanged) {
  ReplyBuilder builder;
  builder.Reserve(4096);
  builder.AppendArrayHeader(0);
  const auto* data = builder.View().data();
  const auto capacity = builder.Capacity();
  EXPECT_EQ(builder.AppendBulkStrings(std::span<const std::string>{}),
            "*0\r\n");
  EXPECT_EQ(
      builder.AppendBulkStrings(std::span<const std::optional<std::string>>{}),
      "*0\r\n");
  EXPECT_EQ(builder.View().data(), data);
  EXPECT_EQ(builder.Capacity(), capacity);
}

TEST(ReplyBuilderTest, BulkElementsHandleDecimalBoundariesAndRetainedCapacity) {
  std::vector<std::string> values;
  ReplyBuilder expected;
  for (const std::size_t length : {0, 1, 9, 10, 99, 100, 999, 1000}) {
    values.emplace_back(length, static_cast<char>('a' + values.size()));
    expected.AppendBulkString(values.back());
  }
  ReplyBuilder builder;
  builder.Reserve(expected.View().size() + 32);
  builder.AppendArrayHeader(values.size());
  const auto* data = builder.View().data();
  const auto capacity = builder.Capacity();
  EXPECT_EQ(builder.AppendBulkStrings(values),
            std::string("*8\r\n") + std::string(expected.View()));
  EXPECT_EQ(builder.View().data(), data);
  EXPECT_EQ(builder.Capacity(), capacity);
}

TEST(ReplyBuilderTest, BulkElementsGrowForLargeRepliesAndAppendSeveralBatches) {
  std::string binary(256, '\0');
  for (std::size_t i = 0; i < binary.size(); ++i)
    binary[i] = static_cast<char>(i);
  const std::vector<std::string> values(4096, binary);
  ReplyBuilder expected;
  expected.AppendArrayHeader(values.size());
  for (const auto& value : values) expected.AppendBulkString(value);
  ReplyBuilder builder;
  builder.AppendArrayHeader(values.size());
  const auto split = std::span<const std::string>(values);
  builder.AppendBulkStrings(split.first(17));
  builder.AppendBulkStrings(split.subspan(17));
  EXPECT_EQ(builder.View(), expected.View());
  ASSERT_GT(builder.Capacity(), 64 * 1024);
  builder.Reset();
  EXPECT_TRUE(builder.View().empty());
  EXPECT_LE(builder.Capacity(), 64 * 1024);
}

TEST(ReplyBuilderTest, EncodesProtocolSpecificResp3Types) {
  ReplyBuilder builder(RespVersion::k3);
  builder.AppendNull();
  builder.AppendMapHeader(1);
  builder.AppendBulkString("key");
  builder.AppendBulkString("value");
  builder.AppendSetHeader(1);
  builder.AppendBulkString("member");
  builder.AppendPushHeader(2);
  builder.AppendBulkString("message");
  builder.AppendBulkString("payload");
  builder.AppendBoolean(true);
  builder.AppendDouble(1.5);
  builder.AppendDoubleText("2.50");
  builder.AppendBigNumber("12345678901234567890");
  builder.AppendVerbatimString("txt", "hello");
  EXPECT_EQ(builder.View(),
            "_\r\n%1\r\n$3\r\nkey\r\n$5\r\nvalue\r\n"
            "~1\r\n$6\r\nmember\r\n"
            ">2\r\n$7\r\nmessage\r\n$7\r\npayload\r\n"
            "#t\r\n,1.5\r\n,2.50\r\n"
            "(12345678901234567890\r\n=9\r\ntxt:hello\r\n");
}

TEST(ReplyBuilderTest, DegradesSemanticTypesToResp2) {
  ReplyBuilder builder;
  builder.AppendNull();
  builder.AppendMapHeader(1);
  builder.AppendSetHeader(2);
  builder.AppendPushHeader(3);
  builder.AppendBoolean(false);
  builder.AppendDouble(1.5);
  builder.AppendBigNumber("12345678901234567890");
  builder.AppendVerbatimString("txt", "hello");
  EXPECT_EQ(builder.View(),
            "$-1\r\n*2\r\n*2\r\n*3\r\n:0\r\n$3\r\n1.5\r\n"
            "$20\r\n12345678901234567890\r\n$5\r\nhello\r\n");
}

// The cluster error helpers emit Redis 7.2's texts verbatim: clients dispatch
// on the first token (MOVED/CROSSSLOT/CLUSTERDOWN/TRYAGAIN), so a drifted
// message is a protocol bug, not a cosmetic one.
TEST(ClusterErrorTest, MovedErrorCarriesSlotAndConcreteEndpoint) {
  ReplyBuilder builder;
  EXPECT_EQ(AppendMovedError(builder, 3998, "10.0.0.2", 6380),
            "-MOVED 3998 10.0.0.2:6380\r\n");
  builder.Reset();
  EXPECT_EQ(
      AppendMovedError(builder, 0, "192.168.1.1", 0),
      "-CLUSTERDOWN No reachable primary endpoint for this connection\r\n");
}

TEST(ClusterErrorTest, CrossSlotErrorIsVerbatim) {
  ReplyBuilder builder;
  EXPECT_EQ(AppendCrossSlotError(builder),
            "-CROSSSLOT Keys in request don't hash to the same slot\r\n");
}

TEST(ClusterErrorTest, ClusterDownUnboundErrorIsVerbatim) {
  ReplyBuilder builder;
  EXPECT_EQ(AppendClusterDownUnboundError(builder),
            "-CLUSTERDOWN Hash slot not served\r\n");
}

TEST(ClusterErrorTest, TryAgainErrorWrapsMessage) {
  ReplyBuilder builder;
  EXPECT_EQ(AppendTryAgainError(builder, "database flush is in progress"),
            "-TRYAGAIN database flush is in progress\r\n");
}

// The free-standing message builders feed paths without a ReplyBuilder (the
// blocking wait loop); both spellings must agree with the builder forms above.
TEST(ClusterErrorTest, MessageBuildersMatchBuilderForms) {
  EXPECT_EQ(ClusterMovedMessage(42, "10.0.0.9", 7379),
            "MOVED 42 10.0.0.9:7379");
  EXPECT_EQ(kClusterCrossSlotMessage,
            "CROSSSLOT Keys in request don't hash to the same slot");
  EXPECT_EQ(kClusterDownUnboundMessage, "CLUSTERDOWN Hash slot not served");
  EXPECT_EQ(ClusterTryAgainMessage("x"), "TRYAGAIN x");
  ReplyBuilder builder(RespVersion::k3);
  // Cluster errors are simple error lines with no RESP2/RESP3 divergence.
  EXPECT_EQ(AppendMovedError(builder, 42, "10.0.0.9", 7379),
            "-MOVED 42 10.0.0.9:7379\r\n");
  builder.Reset();
  EXPECT_EQ(AppendCrossSlotError(builder),
            "-CROSSSLOT Keys in request don't hash to the same slot\r\n");
}

}  // namespace
}  // namespace lavik
