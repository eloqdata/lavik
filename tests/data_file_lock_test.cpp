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

#include "lavik/storage/data_file_lock.h"

#include <fcntl.h>
#include <gtest/gtest.h>
#include <sys/file.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "lavik/storage/engine.h"
#include "support/process.h"

namespace lavik::storage {
namespace {

using namespace std::chrono_literals;

class DataFileLockTest : public testing::Test {
 protected:
  std::string Create(const char* name) {
    const auto path = directory_.path() / name;
    test::CreateDataFile(path, 128ULL * 1024 * 1024);
    return path;
  }

  test::TempDirectory directory_{"data-file-lock"};
};

TEST_F(DataFileLockTest, SecondOwnerFailsAfterItsWait) {
  const std::vector<std::string> paths{Create("a"), Create("b")};
  auto first = DataFileLocks::Acquire({paths[1]}, 0ms);
  ASSERT_TRUE(first.ok()) << first.status();

  const auto start = std::chrono::steady_clock::now();
  auto second = DataFileLocks::Acquire(paths, 50ms);
  ASSERT_TRUE(absl::IsFailedPrecondition(second.status())) << second.status();
  EXPECT_TRUE(second.status().message().contains(paths[1]));
  EXPECT_GE(std::chrono::steady_clock::now() - start, 50ms);

  // The failed attempt kept nothing, and the first owner is unaffected.
  EXPECT_TRUE(DataFileLocks::Acquire({paths[0]}, 0ms).ok());
  EXPECT_FALSE(DataFileLocks::Acquire({paths[1]}, 0ms).ok());
  first->reset();
  EXPECT_TRUE(DataFileLocks::Acquire(paths, 0ms).ok());
}

TEST_F(DataFileLockTest, WaitsForThePreviousOwner) {
  const std::string path = Create("a");
  auto first = DataFileLocks::Acquire({path}, 0ms);
  ASSERT_TRUE(first.ok()) << first.status();
  std::jthread release([&] {
    std::this_thread::sleep_for(100ms);
    first->reset();
  });
  auto second = DataFileLocks::Acquire({path}, 30s);
  EXPECT_TRUE(second.ok()) << second.status();
}

TEST_F(DataFileLockTest, WaitsForAWriterWithoutALock) {
  const std::string path = Create("a");
  const int reader = ::open(path.c_str(), O_RDONLY | O_CLOEXEC);
  ASSERT_GE(reader, 0);
  EXPECT_TRUE(DataFileLocks::Acquire({path}, 0ms).ok());
  const int writer = ::open(path.c_str(), O_WRONLY | O_CLOEXEC);
  ASSERT_GE(writer, 0);
  EXPECT_TRUE(absl::IsFailedPrecondition(
      DataFileLocks::Acquire({path}, 20ms).status()));
  ::close(writer);
  EXPECT_TRUE(DataFileLocks::Acquire({path}, 0ms).ok());
  ::close(reader);
}

// Nothing has the file open for writing here, so that only the lock itself can
// keep the second owner out.
TEST_F(DataFileLockTest, WaitsForALockWithoutAWriter) {
  const std::string path = Create("a");
  const int owner = ::open(path.c_str(), O_RDONLY | O_CLOEXEC);
  ASSERT_GE(owner, 0);
  ASSERT_EQ(::flock(owner, LOCK_EX | LOCK_NB), 0);
  EXPECT_TRUE(absl::IsFailedPrecondition(
      DataFileLocks::Acquire({path}, 20ms).status()));
  ASSERT_EQ(::flock(owner, LOCK_UN), 0);
  EXPECT_TRUE(DataFileLocks::Acquire({path}, 0ms).ok());
  ::close(owner);
}

TEST_F(DataFileLockTest, RejectsAliasesWithoutWaiting) {
  const std::string path = Create("a");
  const std::string alias = path + ".link";
  std::filesystem::create_symlink(path, alias);
  const auto start = std::chrono::steady_clock::now();
  EXPECT_TRUE(absl::IsFailedPrecondition(
      DataFileLocks::Acquire({path, alias}, 30s).status()));
  EXPECT_LT(std::chrono::steady_clock::now() - start, 10s);
  EXPECT_TRUE(
      absl::IsNotFound(DataFileLocks::Acquire({path + "x"}, 30s).status()));
}

TEST_F(DataFileLockTest, PrepareLocksBeforeItWrites) {
  StorageEngineOptions options;
  options.data_files_ = {Create("a")};
  options.data_file_lock_wait_ = 0ms;
  auto locks = DataFileLocks::Acquire(options.data_files_, 0ms);
  ASSERT_TRUE(locks.ok()) << locks.status();
  {
    StorageEngine blocked(options);
    EXPECT_TRUE(absl::IsFailedPrecondition(blocked.Prepare(1)));
  }
  // The device label would be the first write.
  std::array<char, kDirectIoAlignment> label{};
  std::ifstream(options.data_files_[0], std::ios::binary)
      .read(label.data(), label.size());
  EXPECT_TRUE(std::ranges::all_of(label, [](char c) { return c == 0; }));

  // A caller that already owns the files hands its locks to the engine.
  StorageEngineOptions owned = options;
  owned.data_file_locks_ = *std::move(locks);
  auto engine = std::make_unique<StorageEngine>(std::move(owned));
  auto prepared = engine->Prepare(1);
  EXPECT_TRUE(prepared.ok()) << prepared;
  EXPECT_FALSE(DataFileLocks::Acquire(options.data_files_, 0ms).ok());
  engine.reset();
  EXPECT_TRUE(DataFileLocks::Acquire(options.data_files_, 0ms).ok());
}

}  // namespace
}  // namespace lavik::storage
