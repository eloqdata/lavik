/*
 * Copyright (C) 2026 EloqData Inc.
 * SPDX-License-Identifier: Apache-2.0
 */

#include <latch>
#include <thread>

#include "../src/storage/engine/impl.h"
#include "gtest/gtest.h"

namespace lavik::storage {
namespace {

TEST(IndirectKeyRefsTest, ReadsAndAppendsShareThePhysicalRecordsPin) {
  auto registry = std::make_shared<IndirectKey>();
  LocalIndirectKeyIndex worker;
  std::vector<LocalIndirectKeyHandle> records{PinIndirectKey(worker, registry)};
  for (unsigned i = 0; i < 128; ++i) {
    auto read = records.front();
    auto append = PinIndirectKey(worker, registry);
    records.push_back(append);
    ASSERT_EQ(read.get(), append.get());
    ASSERT_EQ(registry.use_count(), 2);
  }
  records.clear();
  EXPECT_TRUE(worker.empty());
  EXPECT_EQ(registry.use_count(), 1);
}

TEST(IndirectKeyRefsTest, SuspendedReaderOutlivesLastRecordAcrossWorkers) {
  auto registry = std::make_shared<IndirectKey>();
  LocalIndirectKeyIndex owner;
  auto record = PinIndirectKey(owner, registry);

  std::latch reader_ready{1};
  std::latch resume_reader{1};
  std::thread remote([&] {
    LocalIndirectKeyIndex worker;
    auto source_record = PinIndirectKey(worker, registry);
    auto pending_read = source_record;
    source_record.reset();
    reader_ready.count_down();
    resume_reader.wait();
    EXPECT_EQ(pending_read->key_.get(), registry.get());
    pending_read.reset();
    EXPECT_TRUE(worker.empty());
  });
  reader_ready.wait();
  EXPECT_EQ(registry.use_count(), 3);
  record.reset();
  EXPECT_TRUE(owner.empty());
  EXPECT_EQ(registry.use_count(), 2);
  resume_reader.count_down();
  remote.join();
  EXPECT_EQ(registry.use_count(), 1);
}

}  // namespace
}  // namespace lavik::storage
