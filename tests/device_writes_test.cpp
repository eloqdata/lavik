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
#include "lavik/storage/device_writes.h"

#include <gtest/gtest.h>

#include <chrono>
#include <optional>
#include <thread>

namespace lavik::storage {
namespace {

using Scope = PendingDeviceWrites::Scope;

TEST(PendingDeviceWritesTest, KeepsTheOldestStartInAnyCompletionOrder) {
  PendingDeviceWrites pending;
  EXPECT_EQ(pending.oldest_start_ns(), 0);
  std::optional<Scope> first(std::in_place, pending);
  const auto first_start = pending.oldest_start_ns();
  EXPECT_NE(first_start, 0);
  std::this_thread::sleep_for(std::chrono::milliseconds(1));
  std::optional<Scope> second(std::in_place, pending);
  std::this_thread::sleep_for(std::chrono::milliseconds(1));
  std::optional<Scope> third(std::in_place, pending);
  EXPECT_EQ(pending.oldest_start_ns(), first_start);

  second.reset();
  EXPECT_EQ(pending.oldest_start_ns(), first_start);
  first.reset();
  const auto third_start = pending.oldest_start_ns();
  EXPECT_GE(third_start, first_start + 2'000'000);
  second.emplace(pending);
  EXPECT_EQ(pending.oldest_start_ns(), third_start);
  third.reset();
  EXPECT_GT(pending.oldest_start_ns(), third_start);
  second.reset();
  EXPECT_EQ(pending.oldest_start_ns(), 0);
}

TEST(PendingDeviceWritesTest, ReportsTheOldestAgeOfAllWorkers) {
  EXPECT_EQ(OldestDeviceWriteMs(), 0);
  std::optional<Scope> old;
  // The worker ends while its request is still pending.
  std::thread([&] { old.emplace(PendingDeviceWrites::Local()); }).join();
  std::this_thread::sleep_for(std::chrono::milliseconds(30));
  {
    const auto before = std::chrono::steady_clock::now();
    Scope recent(PendingDeviceWrites::Local());
    EXPECT_GE(OldestDeviceWriteMs(), 30);
    old.reset();
    // Only the recent write is left. A busy machine can make it old as well, so
    // compare its age with the time that has really passed.
    const std::chrono::milliseconds age(OldestDeviceWriteMs());
    EXPECT_TRUE(age <= std::chrono::steady_clock::now() - before);
  }
  EXPECT_EQ(OldestDeviceWriteMs(), 0);
}

}  // namespace
}  // namespace lavik::storage
