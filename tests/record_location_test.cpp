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

#include <array>
#include <atomic>
#include <latch>
#include <limits>
#include <thread>
#include <tuple>
#include <vector>

#include "../src/storage/engine/impl.h"
#include "gtest/gtest.h"

namespace lavik::storage {
namespace {

TEST(RecordIndexTest, BucketFloorSurvivesGrowthShrinkAndPopulationReplacement) {
  RecordIndex index;
  auto* states = index.read_states().data();
  EXPECT_EQ(index.allocated_bucket_count(), 0);
  ASSERT_TRUE(index.PreallocateForExpectedSize(0));
  EXPECT_EQ(index.allocated_bucket_count(), 0);

  // Admission must cover the larger first bucket array, even before the arena
  // or any entry has been allocated.
  ScanHashMap<RecordLocation, std::numeric_limits<std::uint32_t>::digits,
              RecordIndexEntryPolicy>
      owner_only;
  const auto digest = ComputeDigest("keep");
  EXPECT_EQ(index.RequiredAllocationBytes(digest, "keep", false, true),
            owner_only.RequiredAllocationBytes(digest, "keep", false, true) +
                31 * 64);
  ASSERT_NE(index.InsertNew(digest, "keep", RecordLocation{}), nullptr);
  ASSERT_EQ(index.allocated_bucket_count(), 32);
  for (unsigned i = 0; i < 400; ++i) {
    const auto key = "grow-" + std::to_string(i);
    ASSERT_NE(index.InsertNew(ComputeDigest(key), key, RecordLocation{}),
              nullptr);
  }
  for (unsigned step = 0; step < 1024 && index.Maintain(); ++step) {
  }
  ASSERT_FALSE(index.rehashing());
  EXPECT_EQ(index.allocated_bucket_count(), 64);
  for (unsigned i = 0; i < 400; ++i) {
    const auto key = "grow-" + std::to_string(i);
    ASSERT_TRUE(index.Erase(ComputeDigest(key), key));
  }
  for (unsigned step = 0; step < 1024 && index.Maintain(); ++step) {
  }
  EXPECT_FALSE(index.rehashing());
  EXPECT_EQ(index.allocated_bucket_count(), 32);
  EXPECT_NE(index.Find(digest, "keep"), nullptr);
  EXPECT_EQ(index.read_states().data(), states);

  auto detached = index.Detach();
  EXPECT_EQ(index.allocated_bucket_count(), 0);
  EXPECT_EQ(index.read_states().data(), states);
  RecordIndex moved(std::move(detached));
  EXPECT_EQ(moved.allocated_bucket_count(), 32);
  EXPECT_NE(moved.Find(digest, "keep"), nullptr);
  ASSERT_TRUE(index.PreallocateForExpectedSize(1));
  EXPECT_EQ(index.allocated_bucket_count(), 32);
  index.Clear();
  EXPECT_EQ(index.allocated_bucket_count(), 0);
  EXPECT_EQ(index.read_states().data(), states);
}

TEST(RecordIndexTest, ReadStatesAreClosedAndCacheLineIsolated) {
  // Worker startup keeps indexes in a vector: its allocator must preserve the
  // over-alignment as well as spacing within each fixed stripe array.
  std::vector<RecordIndex> indexes(2);
  for (const auto& index : indexes) {
    ASSERT_EQ(index.read_states().size(), 32);
    for (const auto& stripe : index.read_states()) {
      EXPECT_EQ(reinterpret_cast<std::uintptr_t>(&stripe) % 64, 0);
      EXPECT_EQ(stripe.state_.load(std::memory_order_relaxed),
                ScanHashMapReadState::kClosed);
    }
    EXPECT_EQ(sizeof(index.read_states()), 32 * 64);
    EXPECT_EQ(index.allocated_bucket_count(), 0);
  }
}

// Production only enables primary RecordIndex readers. This compact test map
// exercises the same protocol with directly inspectable payloads.
using ConcurrentIndex =
    ScanHashMap<std::uint64_t, 32,
                ScanHashMapInlineEntryPolicy<std::uint64_t, 0>, 32>;

std::shared_ptr<ScanHashMapEntryArena> ConcurrentArena() {
  auto arena = std::make_shared<ScanHashMapEntryArena>(63);
  EXPECT_TRUE(arena->PreallocateDirectory());
  return arena;
}

TEST(IndexReadersTest, LastReaderNotifiesOnceAndIntentSurvivesResizeScope) {
  ConcurrentIndex map(ConcurrentArena());
  ASSERT_NE(map.InsertNew(Digest{0}, "key", 1), nullptr);
  unsigned notifications = 0;
  map.SetReaderNotifier(&notifications, [](void* ctx) noexcept {
    ++*static_cast<unsigned*>(ctx);
  });
  map.EnableConcurrentReads();
  auto first = map.TryRead(Digest{0});
  auto last = map.TryRead(Digest{0});
  ASSERT_TRUE(first);
  ASSERT_TRUE(last);
  map.CloseReadIntent(0);
  {
    auto structural = map.CloseAllReaders();
    EXPECT_FALSE(structural.ready());
    first.Reset();
    EXPECT_EQ(notifications, 0);
    last.Reset();
    EXPECT_EQ(notifications, 1);
    EXPECT_TRUE(structural.ready());
  }
  EXPECT_FALSE(map.TryRead(Digest{0}));
  map.ReleaseReadIntent(0);
  EXPECT_TRUE(map.TryRead(Digest{0}));
  EXPECT_EQ(notifications, 1);
}

TEST(IndexReadersTest,
     StripeClosureAndNestedGlobalClosureDrainExistingReaders) {
  ConcurrentIndex map(ConcurrentArena());
  ASSERT_NE(map.InsertNew(Digest{0}, "external", 1), nullptr);
  ASSERT_NE(map.InsertNew(Digest{1}, "external", 2), nullptr);
  EXPECT_FALSE(map.TryRead(Digest{0}));
  map.EnableConcurrentReads();
  auto read = map.TryRead(Digest{0});
  ASSERT_TRUE(read);
  auto writer = map.CloseForValueUpdate(0);
  EXPECT_FALSE(writer.ready());
  EXPECT_FALSE(map.TryRead(Digest{0}));
  EXPECT_TRUE(map.TryRead(Digest{1}));
  auto all = map.CloseAllReaders();
  EXPECT_FALSE(all.ready());
  EXPECT_FALSE(map.TryRead(Digest{1}));
  auto moved = std::move(read);
  EXPECT_FALSE(read);
  moved.Reset();
  ASSERT_TRUE(writer.ready());
  ASSERT_TRUE(all.ready());
  all.Reset();
  EXPECT_FALSE(map.TryRead(Digest{0}));
  EXPECT_TRUE(map.TryRead(Digest{1}));
  map.InsertOrAssign(Digest{0}, "external", 3);
  writer.Reset();
  auto verified = map.TryRead(Digest{0});
  ASSERT_TRUE(verified);
  EXPECT_EQ(std::as_const(map).Find(Digest{0}, "external")->value_, 3);
}

TEST(IndexReadersTest, NestedStructuralScopesRetainClosureAndRecheckNextDrain) {
  ConcurrentIndex map(ConcurrentArena());
  ASSERT_NE(map.InsertNew(Digest{0}, "external", 1), nullptr);
  map.EnableConcurrentReads();
  auto reader = map.TryRead(Digest{0});
  ASSERT_TRUE(reader);
  auto outer = map.CloseAllReaders();
  auto inner = map.CloseAllReaders();
  EXPECT_FALSE(outer.ready());
  EXPECT_FALSE(inner.ready());
  reader.Reset();
  ASSERT_TRUE(outer.ready());
  ASSERT_TRUE(inner.ready());
  outer.Reset();
  // A suspended writer can outlive the scope that originally closed the map.
  EXPECT_FALSE(map.TryRead(Digest{0}));
  auto moved = std::move(inner);
  EXPECT_TRUE(moved.ready());
  moved.Reset();
  reader = map.TryRead(Digest{0});
  ASSERT_TRUE(reader);
  auto next = map.CloseAllReaders();
  EXPECT_FALSE(next.ready());  // A previous drain cannot authorize this scope.
  reader.Reset();
  EXPECT_TRUE(next.ready());
  next.Reset();
  EXPECT_TRUE(map.TryRead(Digest{0}));
}

TEST(IndexReadersTest, ExpansionCompletionKeepsEnclosingWriteClosed) {
  ConcurrentIndex map(ConcurrentArena());
  for (unsigned i = 0; i < 288; ++i)
    ASSERT_NE(map.InsertNew(Digest{i}, "external", i), nullptr);
  ASSERT_FALSE(map.rehashing());
  map.EnableConcurrentReads();
  {
    auto write = map.CloseForWrite(Digest{288});
    ASSERT_TRUE(write.ready());
    ASSERT_NE(map.InsertNew(Digest{288}, "external", 288), nullptr);
  }
  ASSERT_TRUE(map.rehashing());
  for (unsigned step = 0; step < 64 && map.rehashing(); ++step) {
    auto write = map.CloseForWrite(Digest{0});
    ASSERT_TRUE(write.ready());
    ASSERT_NE(map.Find(Digest{0}, "external"), nullptr);
    // Even Find's final migration must leave every stripe closed until the
    // enclosing mutation finishes, not just the stripe of the written key.
    EXPECT_FALSE(map.TryRead(Digest{1}));
    map.InsertOrAssign(Digest{0}, "external", step);
    EXPECT_TRUE(write.ready());
    EXPECT_FALSE(map.TryRead(Digest{1}));
  }
  ASSERT_FALSE(map.rehashing());
  EXPECT_TRUE(map.TryRead(Digest{1}));
  EXPECT_EQ(map.allocated_bucket_count(), 64);
}

TEST(IndexReadersTest, ShrinkWaitsForReadersAndOwnerFindResumesIt) {
  ConcurrentIndex map(ConcurrentArena());
  ASSERT_TRUE(map.PreallocateForExpectedSize(400));  // 64 buckets
  for (unsigned i = 0; i < 4; ++i)
    ASSERT_NE(map.InsertNew(Digest{i}, "external", i), nullptr);
  map.EnableConcurrentReads();
  auto read = map.TryRead(Digest{0});
  ASSERT_TRUE(read);
  const auto* pinned = std::as_const(map).Find(Digest{0}, "external");
  ASSERT_NE(pinned, nullptr);
  // Erasing another stripe is allowed; shrinking the shared table must wait.
  ASSERT_TRUE(map.Erase(Digest{1}, "external"));
  EXPECT_FALSE(map.rehashing());
  EXPECT_EQ(map.allocated_bucket_count(), 64);
  EXPECT_FALSE(map.Maintain());
  EXPECT_EQ(std::as_const(map).Find(Digest{0}, "external"), pinned);
  EXPECT_FALSE(map.TryRead(Digest{2}));
  read.Reset();
  EXPECT_NE(map.Find(Digest{2}, "external"), nullptr);
  EXPECT_TRUE(map.rehashing());
  EXPECT_FALSE(map.TryRead(Digest{0}));
  // A still-active ordinary writer must survive the end of global rehash.
  auto writer = map.CloseForValueUpdate(0);
  for (unsigned step = 0; step < 128 && map.Maintain(); ++step) {
  }
  ASSERT_FALSE(map.rehashing());
  EXPECT_EQ(map.allocated_bucket_count(), 32);
  EXPECT_FALSE(map.TryRead(Digest{0}));
  EXPECT_TRUE(map.TryRead(Digest{2}));
  writer.Reset();
  EXPECT_TRUE(map.TryRead(Digest{0}));
}

TEST(IndexReadersTest, SharedOverflowGrowthAndDetachRequireAllReadersToDrain) {
  ConcurrentIndex map(ConcurrentArena());
  // Twelve entries fill bucket zero without triggering table growth.
  for (unsigned i = 0; i < 12; ++i)
    ASSERT_NE(map.InsertNew(Digest{i * 32}, "external", i), nullptr);
  ASSERT_NE(map.InsertNew(Digest{1}, "external", 1), nullptr);
  map.EnableConcurrentReads();
  auto reader = map.TryRead(Digest{1});
  ASSERT_TRUE(reader);
  auto writer = map.CloseForWrite(Digest{12 * 32});
  EXPECT_FALSE(writer.ready());
  EXPECT_FALSE(map.TryRead(Digest{2}));
  reader.Reset();
  ASSERT_TRUE(writer.ready());
  ASSERT_NE(map.InsertNew(Digest{12 * 32}, "external", 12), nullptr);
  writer.Reset();
  reader = map.TryRead(Digest{1});
  ASSERT_TRUE(reader);
  auto detach = map.CloseAllReaders();
  EXPECT_FALSE(detach.ready());
  reader.Reset();
  ASSERT_TRUE(detach.ready());
  auto old = map.Detach();
  detach.Reset();
  EXPECT_FALSE(map.TryRead(Digest{1}));  // empty population
  EXPECT_FALSE(old.TryRead(Digest{1}));  // detached maps are private
  ASSERT_NE(map.InsertNew(Digest{1}, "external", 99), nullptr);
  EXPECT_TRUE(map.TryRead(Digest{1}));
  old.Clear();
}

TEST(IndexReadersTest, FullBucketUpdateDefersGlobalInsertionAdmission) {
  ConcurrentIndex map(ConcurrentArena());
  for (unsigned i = 0; i < 12; ++i)
    ASSERT_NE(map.InsertNew(Digest{i * 32}, "external", i), nullptr);
  ASSERT_NE(map.InsertNew(Digest{1}, "external", 1), nullptr);
  map.EnableConcurrentReads();
  auto other_reader = map.TryRead(Digest{1});
  ASSERT_TRUE(other_reader);
  auto update = map.CloseForLookupOrUpdate(Digest{0});
  ASSERT_TRUE(update.ready());
  EXPECT_FALSE(map.TryRead(Digest{0}));
  ASSERT_NE(map.Find(Digest{0}, "external"), nullptr);
  map.Find(Digest{0}, "external")->value_ = 99;
  EXPECT_TRUE(map.TryRead(Digest{2}));
  EXPECT_EQ(map.Find(Digest{12 * 32}, "external"), nullptr);
  ASSERT_TRUE(map.NeedsStructuralWrite(Digest{12 * 32}));
  auto insertion = map.CloseAllReaders();
  EXPECT_FALSE(insertion.ready());
  other_reader.Reset();
  ASSERT_TRUE(insertion.ready());
  ASSERT_NE(map.InsertNew(Digest{12 * 32}, "external", 12), nullptr);
  insertion.Reset();
  EXPECT_FALSE(map.TryRead(Digest{0}));
  update.Reset();
  EXPECT_TRUE(map.TryRead(Digest{0}));
  EXPECT_EQ(map.Find(Digest{0}, "external")->value_, 99);
}

TEST(IndexReadersTest, LookupUpdateRetainsGlobalClosureThroughRehash) {
  ConcurrentIndex map(ConcurrentArena());
  for (unsigned i = 0; i < 289; ++i)
    ASSERT_NE(map.InsertNew(Digest{i}, "external", i), nullptr);
  ASSERT_TRUE(map.rehashing());
  map.EnableConcurrentReads();
  for (unsigned step = 0; step < 64 && map.rehashing(); ++step) {
    auto update = map.CloseForLookupOrUpdate(Digest{0});
    ASSERT_TRUE(update.ready());
    ASSERT_NE(map.Find(Digest{0}, "external"), nullptr);
    EXPECT_FALSE(map.TryRead(Digest{1}));
  }
  EXPECT_FALSE(map.rehashing());
  EXPECT_TRUE(map.TryRead(Digest{1}));
}

TEST(IndexReadersTest, ConcurrentReadersNeverObservePartialEntryReplacement) {
  auto arena = ConcurrentArena();
  RecordIndex map(arena);
  const auto digest = ComputeDigest("live");
  ASSERT_NE(map.InsertNew(digest, "live", RecordLocation{}), nullptr);
  map.EnableConcurrentReads();
  std::atomic<bool> bad{false};
  std::latch ready(2);
  auto loop = [&](std::stop_token stop) {
    bool announced = false;
    while (!stop.stop_requested()) {
      auto read = map.TryRead(digest);
      if (!read) continue;
      const auto* entry = std::as_const(map).Find(digest, "live");
      if (entry == nullptr ||
          entry->value_.mutation_sequence() != entry->value_.logical_size())
        bad.store(true);
      if (!announced) {
        ready.count_down();
        announced = true;
      }
    }
  };
  std::jthread first(loop), second(loop);
  ready.wait();
  for (unsigned i = 1; i <= 2000; ++i) {
    auto write = map.CloseForWrite(digest);
    while (!write.ready()) std::this_thread::yield();
    auto* entry = map.Find(digest, "live");
    const RecordLocation next(1, i, 1, i % 2 == 0 ? 123 : 0, i,
                              RecordLocation{}.metadata_);
    RecordIndex::Entry* retired = nullptr;
    auto* replacement = map.ReplaceValue(entry, next, digest, &retired);
    if (replacement == nullptr) {
      bad.store(true);
      break;
    }
    map.DestroyDetached(retired);
  }
  first.request_stop();
  second.request_stop();
  first.join();
  second.join();
  EXPECT_FALSE(bad.load());
}

TEST(RecordLocationTest, PackedMetadataRoundTripsMaximumValues) {
  constexpr std::uint32_t offset =
      static_cast<std::uint32_t>(kStorageBlockBytes - kRecordAlignment);
  constexpr std::uint32_t length =
      static_cast<std::uint32_t>(kStorageBlockBytes - kBlockHeaderBytes);
  constexpr std::uint16_t owner = kMaxMemoryWorkers - 1;

  const RecordLocation::PackedMetadata packed =
      RecordLocation::PackedMetadata::Encode(
          offset, length, owner, true, true, true, true, true,
          RecordKind::kTombstone, ValueType::kNone);

  EXPECT_EQ(packed.record_offset(), offset);
  EXPECT_EQ(packed.total_disk_bytes(), length);
  EXPECT_EQ(packed.block_owner(), owner);
  EXPECT_TRUE(packed.external());
  EXPECT_TRUE(packed.key_indirect());
  EXPECT_TRUE(packed.shielding());
  EXPECT_TRUE(packed.unclaimed());
  EXPECT_TRUE(packed.tx_tagged());
  EXPECT_FALSE(packed.has_expiry());
  EXPECT_EQ(packed.kind(), RecordKind::kTombstone);
  EXPECT_EQ(packed.value_type(), ValueType::kNone);
}

TEST(RecordLocationTest, PackedMetadataKeepsValueTypeAndMutableFlags) {
  RecordLocation::PackedMetadata packed =
      RecordLocation::PackedMetadata::Encode(
          kBlockHeaderBytes, AlignRecord(123), 17, true, false, false, false,
          false, RecordKind::kValue, ValueType::kStream);

  EXPECT_EQ(packed.record_offset(), kBlockHeaderBytes);
  EXPECT_EQ(packed.total_disk_bytes(), AlignRecord(123));
  EXPECT_EQ(packed.block_owner(), 17);
  EXPECT_EQ(packed.kind(), RecordKind::kValue);
  EXPECT_EQ(packed.value_type(), ValueType::kStream);
  EXPECT_TRUE(packed.external());

  packed.set_shielding(true);
  packed.set_unclaimed(true);
  packed.set_tx_tagged(true);
  EXPECT_TRUE(packed.shielding());
  EXPECT_TRUE(packed.unclaimed());
  EXPECT_TRUE(packed.tx_tagged());
}

TEST(RecordLocationTest, DefaultLocationRetainsEmptyValueSemantics) {
  const RecordLocation location;
  EXPECT_EQ(location.record_offset(), 0);
  EXPECT_EQ(location.total_disk_bytes(), 0);
  EXPECT_EQ(location.block_owner(), 0);
  EXPECT_EQ(location.kind(), RecordKind::kValue);
  EXPECT_EQ(location.value_type(), ValueType::kNone);
  EXPECT_FALSE(location.grouped());
}

TEST(RecordLocationTest, GroupedRepresentationSurvivesIndexAndExpiryChanges) {
  RecordIndex index;
  BlockState state;
  state.Reset(7, 83);
  const auto digest = ComputeDigest("grouped-hash");
  for (bool external : {false, true}) {
    for (bool key_indirect : {false, true}) {
      for (std::uint64_t expiry : {0ULL, 123456789ULL, 0ULL}) {
        const RecordLocation location(
            17, 91, 83, expiry, 1200,
            RecordLocation::PackedMetadata::Encode(
                kBlockHeaderBytes, 256, 7, external, key_indirect, true, false,
                true, RecordKind::kValue, ValueType::kHash, false, true));
        auto* entry = index.Find(digest, "grouped-hash");
        if (entry == nullptr) {
          entry = index.InsertNew(digest, "grouped-hash", location);
        } else {
          RecordIndex::Entry* detached = nullptr;
          entry = index.ReplaceValue(entry, location, digest, &detached);
          if (detached != nullptr) index.DestroyDetached(detached);
        }
        ASSERT_NE(entry, nullptr);
        EXPECT_TRUE(entry->value_.grouped());
        // A replacement clears the fallback marker. Materialization must
        // never confuse that marker with the independent indirect-key bit.
        EXPECT_FALSE(entry->value_.checkpoint_winner());
        entry->value_.set_checkpoint_winner(true);
        entry->value_.set_tx_tagged(false);
        const auto restored = MaterializePublishedIndexLocation(*entry, state);
        EXPECT_TRUE(restored.grouped());
        EXPECT_EQ(restored.value_type(), ValueType::kHash);
        EXPECT_EQ(restored.external(), external);
        EXPECT_EQ(restored.key_indirect(), key_indirect);
        EXPECT_EQ(restored.expire_at_ms_, expiry);
        EXPECT_EQ(restored.mutation_sequence_, 91);
        EXPECT_EQ(restored.block_id(), 17);
        EXPECT_EQ(restored.block_owner(), 7);
        EXPECT_FALSE(restored.tx_tagged());
      }
    }
  }
}

TEST(RecordLocationTest, PackedBlockIdentityRoundTripsMaximumValues) {
  EXPECT_FALSE(RecordLocation::CanEncodeBlockIdentity(
      RecordLocation::kBlockIdMask + 1, 1));
  EXPECT_FALSE(RecordLocation::CanEncodeBlockIdentity(
      1, RecordLocation::kAllocationEpochMask + 1));

  const RecordLocation location(
      RecordLocation::kBlockIdMask, std::numeric_limits<std::uint64_t>::max(),
      RecordLocation::kAllocationEpochMask,
      std::numeric_limits<std::uint64_t>::max(),
      std::numeric_limits<std::uint32_t>::max(),
      RecordLocation::PackedMetadata::Encode(
          kBlockHeaderBytes, kRecordAlignment, kMaxMemoryWorkers - 1, false,
          false, false, false, false, RecordKind::kValue, ValueType::kString));

  EXPECT_EQ(location.block_id(), RecordLocation::kBlockIdMask);
  EXPECT_EQ(location.allocation_epoch(), RecordLocation::kAllocationEpochMask);
  EXPECT_EQ(location.mutation_sequence_,
            std::numeric_limits<std::uint64_t>::max());
  EXPECT_EQ(location.expire_at_ms_, std::numeric_limits<std::uint64_t>::max());
  EXPECT_EQ(location.logical_size_, std::numeric_limits<std::uint32_t>::max());
}

static_assert(sizeof(RecordLocation::PackedMetadata) == sizeof(std::uint64_t));
static_assert(RecordLocation::PackedMetadata::kReservedBits == 4);
static_assert(sizeof(RecordLocationCore) == 32);
static_assert(sizeof(RecordLocation) == 40);
static_assert(sizeof(RecordIndexValue) == 24);
static_assert(sizeof(RecordIndexPrefix) == 12);
static_assert(sizeof(RecordIndex::Entry) == 12);
static_assert(sizeof(RecordIndex::ExtendedEntry) == 18);

RecordLocation MaterializeForTest(const RecordIndex::Entry& entry,
                                  std::uint64_t allocation_epoch,
                                  std::uint16_t block_owner = 0) {
  return RecordIndexEntryPolicy::Load(entry.value_, entry.optional_extra(),
                                      allocation_epoch, block_owner);
}

TEST(RecordLocationTest, RemoteMaterializationRejectsReusedBlockByEpoch) {
  constexpr std::uint64_t block_id = 37;
  constexpr std::uint64_t old_epoch = 101;
  constexpr std::uint64_t new_epoch = 102;
  constexpr std::uint16_t remote_owner = 3;
  const auto metadata = RecordLocation::PackedMetadata::Encode(
      kBlockHeaderBytes, kRecordAlignment, remote_owner, false, false, false,
      false, false, RecordKind::kValue, ValueType::kString);

  RecordIndex old_index;
  RecordIndex::Entry* old_entry = old_index.InsertNew(
      ComputeDigest("old"), "old",
      RecordLocation(block_id, 1, old_epoch, 0, 7, metadata));
  RecordIndex new_index;
  const RecordIndex::Entry* new_entry = new_index.InsertNew(
      ComputeDigest("new"), "new",
      RecordLocation(block_id, 2, new_epoch, 0, 7, metadata));

  BlockState state;
  state.Reset(remote_owner, old_epoch);
  state.PublishDurableBytes(kStorageBlockBytes);
  state.allocated_ = true;

  std::atomic<bool> old_materialized{false};
  std::atomic<bool> block_reused{false};
  RecordLocation old_location;
  RecordLocation current_location;
  std::thread remote_reader([&] {
    old_location = MaterializePublishedIndexLocation(old_entry->value_, state);
    EXPECT_TRUE(state.IsDurable(old_location));
    old_materialized.store(true, std::memory_order_release);
    while (!block_reused.load(std::memory_order_acquire)) {
      std::this_thread::yield();
    }
    current_location = MaterializePublishedIndexLocation(*new_entry, state);
    EXPECT_FALSE(state.IsDurable(current_location));
  });

  while (!old_materialized.load(std::memory_order_acquire)) {
    std::this_thread::yield();
  }
  const bool retired = old_index.Erase(old_entry);
  state.Reset(kUnownedBlock);
  state.Reset(remote_owner, new_epoch);
  state.allocated_ = true;
  block_reused.store(true, std::memory_order_release);
  remote_reader.join();

  ASSERT_TRUE(retired);
  EXPECT_EQ(old_location.block_id(), current_location.block_id());
  EXPECT_EQ(old_location.block_owner(), current_location.block_owner());
  EXPECT_EQ(old_location.record_offset(), current_location.record_offset());
  EXPECT_NE(old_location.allocation_epoch(),
            current_location.allocation_epoch());
  EXPECT_FALSE(old_location.SamePhysicalRecord(current_location));

  // Physical-owner validation observes the same block and owner after reuse;
  // only the self-contained epoch prevents the old snapshot from being
  // accepted as the new allocation.
  const auto is_current_allocation = [&](const RecordLocation& location) {
    const std::uint16_t owner = state.owner_.load(std::memory_order_acquire);
    return owner == location.block_owner() &&
           state.allocation_epoch_ == location.allocation_epoch();
  };
  EXPECT_FALSE(is_current_allocation(old_location));
  EXPECT_TRUE(is_current_allocation(current_location));
}

TEST(RecordLocationTest, RecordIndexAllocatesExpirySubtypeOnlyWhenNeeded) {
  const auto metadata = RecordLocation::PackedMetadata::Encode(
      kBlockHeaderBytes, kRecordAlignment, 0, false, false, false, false, false,
      RecordKind::kValue, ValueType::kString);
  const Digest digest = ComputeDigest("key");
  RecordIndex index;

  RecordIndex::Entry* ordinary =
      index.InsertNew(digest, "key", RecordLocation(1, 2, 3, 0, 4, metadata));
  ASSERT_FALSE(ordinary->has_extra());
  EXPECT_EQ(MaterializeForTest(*ordinary, 3).expire_at_ms_, 0);
  {
    RecordIndex::KeyScratch test_scratch;
    EXPECT_EQ(ordinary->key(test_scratch), "key");
  }

  RecordIndex::Entry* replaced = nullptr;
  RecordIndex::Entry* expiring = index.ReplaceValue(
      ordinary, RecordLocation(5, 6, 7, 1234, 8, metadata), digest, &replaced);
  ASSERT_NE(replaced, nullptr);
  EXPECT_NE(expiring, ordinary);
  ASSERT_TRUE(expiring->has_extra());
  EXPECT_EQ(MaterializeForTest(*expiring, 7).expire_at_ms_, 1234);
  {
    RecordIndex::KeyScratch test_scratch;
    EXPECT_EQ(expiring->key(test_scratch), "key");
  }
  const std::uint32_t ordinary_hash = RecordIndex::AddressHash(*replaced);
  const std::uintptr_t ordinary_address =
      reinterpret_cast<std::uintptr_t>(replaced);
  index.DestroyDetached(replaced);
  // FLUSH may retain this raw address after a representation change.
  // FindAddress must reject it without touching the freed object.
  EXPECT_EQ(index.FindAddress(ordinary_address, ordinary_hash), nullptr);
  EXPECT_EQ(index.FindAddress(reinterpret_cast<std::uintptr_t>(expiring),
                              RecordIndex::AddressHash(*expiring)),
            expiring);
  EXPECT_TRUE(index.Contains(expiring, RecordIndex::AddressHash(*expiring)));

  replaced = nullptr;
  ordinary = index.ReplaceValue(
      expiring, RecordLocation(9, 10, 11, 0, 12, metadata), digest, &replaced);
  ASSERT_NE(replaced, nullptr);
  EXPECT_NE(ordinary, expiring);
  EXPECT_FALSE(ordinary->has_extra());
  EXPECT_EQ(MaterializeForTest(*ordinary, 11).expire_at_ms_, 0);
  {
    RecordIndex::KeyScratch test_scratch;
    EXPECT_EQ(ordinary->key(test_scratch), "key");
  }
  const std::uint32_t expiring_hash = RecordIndex::AddressHash(*replaced);
  const std::uintptr_t expiring_address =
      reinterpret_cast<std::uintptr_t>(replaced);
  index.DestroyDetached(replaced);
  EXPECT_EQ(index.FindAddress(expiring_address, expiring_hash), nullptr);
  const RecordIndex& const_index = index;
  EXPECT_EQ(const_index.FindAddress(reinterpret_cast<std::uintptr_t>(ordinary),
                                    RecordIndex::AddressHash(*ordinary)),
            ordinary);
  EXPECT_TRUE(index.Contains(ordinary, RecordIndex::AddressHash(*ordinary)));
}

TEST(RecordLocationTest, TxUndoLogRetargetsSharedHandleInConstantTime) {
  const auto metadata = RecordLocation::PackedMetadata::Encode(
      kBlockHeaderBytes, kRecordAlignment, 0, false, false, false, false, true,
      RecordKind::kValue, ValueType::kString);
  RecordIndex index;
  RecordIndex::Entry* expiring = index.InsertNew(
      ComputeDigest("key"), "key", RecordLocation(1, 2, 3, 1234, 4, metadata));
  RecordIndex::Entry* other = index.InsertNew(
      ComputeDigest("other"), "other", RecordLocation(5, 6, 7, 0, 8, metadata));

  TxUndoLog undo;
  const std::optional<std::uint32_t> key_handle = undo.Track(expiring);
  ASSERT_TRUE(key_handle.has_value());
  EXPECT_EQ(undo.Track(expiring), key_handle);
  EXPECT_NE(undo.Track(other), key_handle);

  RecordIndex::Entry* replaced = nullptr;
  RecordIndex::Entry* ordinary =
      index.ReplaceValue(expiring, RecordLocation(9, 10, 11, 0, 12, metadata),
                         ComputeDigest("key"), &replaced);
  ASSERT_EQ(replaced, expiring);
  undo.Replace(replaced, ordinary);
  index.DestroyDetached(replaced);

  EXPECT_EQ(undo.Current(*key_handle), ordinary);
  EXPECT_EQ(undo.Track(ordinary), key_handle);
}

TEST(RecordLocationTest, TxUndoPrefixRetargetDoesNotRequireAddressCache) {
  const auto metadata = RecordLocation::PackedMetadata::Encode(
      kBlockHeaderBytes, kRecordAlignment, 0, false, false, false, false, true,
      RecordKind::kValue, ValueType::kString);
  RecordIndex index;
  auto* first = index.InsertNew(ComputeDigest("key"), "key",
                                RecordLocation(1, 2, 3, 1234, 4, metadata));
  auto* other = index.InsertNew(ComputeDigest("other"), "other",
                                RecordLocation(5, 6, 7, 0, 8, metadata));
  TxUndoLog undo;
  const auto handle = undo.Track(first);
  const auto other_handle = undo.Track(other);
  ASSERT_TRUE(handle);
  ASSERT_TRUE(other_handle);
  undo.ReserveOneEntry();
  RecordIndex::Entry* detached = nullptr;
  auto* second =
      index.ReplaceValue(first, RecordLocation(9, 10, 11, 0, 12, metadata),
                         ComputeDigest("key"), &detached);
  ASSERT_EQ(detached, first);
  undo.NoAllocReplace(first, second);
  index.DestroyDetached(detached);
  ASSERT_TRUE(undo.CanTrack(second));
  // A compensating root can replace the physical Entry again before the
  // resumed outer command ever rebuilds its reverse-address cache.
  auto* third =
      index.ReplaceValue(second, RecordLocation(13, 14, 15, 5678, 16, metadata),
                         ComputeDigest("key"), &detached);
  ASSERT_EQ(detached, second);
  undo.Replace(second, third);
  index.DestroyDetached(detached);
  EXPECT_EQ(undo.Current(*handle), third);
  EXPECT_EQ(undo.Track(third), handle);
  EXPECT_EQ(undo.Current(*other_handle), other);
  EXPECT_EQ(undo.Track(other), other_handle);
}

TEST(RecordLocationTest, IndexKeyMatchingPreservesTailAndCollisionSemantics) {
  for (const bool expiring : {false, true}) {
    for (const std::size_t length :
         {0, 1, 63, 64, 127, 128, 2048, 2049, 8191, 8192}) {
      const bool complete = length <= kInlineKeyMaxBytes;
      const auto packed = RecordLocation::PackedMetadata::Encode(
          kBlockHeaderBytes, kRecordAlignment, 0, false, !complete, false,
          false, false, RecordKind::kValue, ValueType::kString);
      RecordIndex index;
      const std::string key(length, '\0');
      const Digest digest = ComputeDigest(key);
      auto* entry = index.InsertNew(
          digest, key, RecordLocation(1, 2, 3, expiring ? 1234 : 0, 4, packed));
      ASSERT_NE(entry, nullptr);
      EXPECT_EQ(entry->key_complete(), complete);
      EXPECT_EQ(index.Find(digest, key), entry);
      EXPECT_EQ(std::as_const(index).Find(digest, key), entry);
      // Force lookup into the same bucket/tag. Length must still match,
      // and complete keys must distinguish bytes even on a digest collision.
      EXPECT_EQ(index.Find(digest, key + "x"), nullptr);
      if (!key.empty()) {
        std::string collision = key;
        collision.back() = 'x';
        EXPECT_EQ(index.Find(digest, collision), complete ? nullptr : entry);
      }
      // Incomplete entries are candidates verified against disk by storage;
      // their stored digest remains necessary even with matching length/tag.
      if (!complete) {
        Digest other_digest = digest;
        other_digest.value_ ^= 1;
        EXPECT_EQ(index.Find(other_digest, key), nullptr);
      }
    }
  }
}

TEST(RecordLocationTest, VariableLogicalSizePreservesMetadataAndKeyTail) {
  constexpr std::uint16_t owner = kMaxMemoryWorkers - 1;
  constexpr std::uint64_t epoch = RecordLocation::kAllocationEpochMask;
  constexpr std::array<std::uint32_t, 8> sizes = {
      0,        255,
      256,      65535,
      65536,    16777215,
      16777216, static_cast<std::uint32_t>(RecordIndexValue::kLogicalSizeMask)};
  constexpr std::array<std::size_t, 8> key_sizes = {0,  1,  10,  16,
                                                    63, 64, 128, 2048};
  for (const auto size : sizes) {
    for (const auto inline_size : key_sizes) {
      for (unsigned flags = 0; flags < 256; ++flags) {
        const bool tombstone = (flags & 64) != 0;
        const auto type = tombstone ? ValueType::kNone
                                    : static_cast<ValueType>(1 + flags % 6);
        const std::uint64_t expiry = (flags & 32) ? kMaxExpireAtMs : 0;
        const bool indirect = flags & 16;
        const auto key_size =
            indirect ? kInlineKeyMaxBytes + 1 + inline_size : inline_size;
        const auto metadata = RecordLocation::PackedMetadata::Encode(
            kStorageBlockBytes - kRecordAlignment,
            kStorageBlockBytes - kBlockHeaderBytes, owner, flags & 1, indirect,
            flags & 2, flags & 4, flags & 8,
            tombstone ? RecordKind::kTombstone : RecordKind::kValue, type,
            expiry != 0, flags & 128);
        const RecordLocation expected(RecordLocation::kBlockIdMask, UINT64_MAX,
                                      epoch, expiry, size, metadata);
        const std::string key(key_size, '\xa5');
        const Digest digest = ComputeDigest(key);
        RecordIndex index;
        const auto* entry = index.InsertNew(digest, key, expected);
        ASSERT_NE(entry, nullptr);
        const auto actual = MaterializeForTest(*entry, epoch, owner);
        EXPECT_EQ(actual.block_id(), expected.block_id());
        EXPECT_EQ(actual.allocation_epoch(), epoch);
        EXPECT_EQ(actual.block_owner(), owner);
        EXPECT_EQ(actual.mutation_sequence_, expected.mutation_sequence_);
        EXPECT_EQ(actual.logical_size_, size);
        EXPECT_EQ(actual.record_offset(), expected.record_offset());
        EXPECT_EQ(actual.total_disk_bytes(), expected.total_disk_bytes());
        EXPECT_EQ(actual.expire_at_ms_, expiry);
        EXPECT_EQ(actual.has_expiry(), expiry != 0);
        EXPECT_EQ(actual.external(), expected.external());
        EXPECT_EQ(actual.key_indirect(), expected.key_indirect());
        EXPECT_EQ(actual.shielding(), expected.shielding());
        EXPECT_EQ(actual.unclaimed(), expected.unclaimed());
        EXPECT_EQ(actual.tx_tagged(), expected.tx_tagged());
        EXPECT_EQ(actual.grouped(), expected.grouped());
        EXPECT_EQ(actual.kind(), expected.kind());
        EXPECT_EQ(actual.value_type(), type);
        EXPECT_EQ(entry->logical_key_size(), key_size);
        EXPECT_EQ(entry->key_complete(), !indirect);
        if (indirect) {
          EXPECT_EQ(entry->external_key_digest(), digest);
        } else {
          {
            RecordIndex::KeyScratch test_scratch;
            EXPECT_EQ(entry->key(test_scratch), key);
          }
        }
        EXPECT_TRUE(entry->MatchesKey(digest, key));
      }
    }
  }
}

RecordLocation InlineStringLocation(std::string_view key, std::uint32_t size,
                                    bool tagged = false, bool expiry = false) {
  const bool indirect = key.size() > kInlineKeyMaxBytes;
  const auto header = RecordHeaderBytes(key.size(), indirect, tagged, expiry);
  const auto metadata = RecordLocation::PackedMetadata::Encode(
      kBlockHeaderBytes, AlignRecord(header + size), 0, false, indirect, false,
      false, tagged, RecordKind::kValue, ValueType::kString);
  return RecordLocation(1, 2, 3, expiry ? 999 : 0, size, metadata);
}

TEST(RecordIndexTest, InlineStringInfersSizeAcrossPaddingAndKeyEncodings) {
  for (const auto& key :
       {std::string{}, std::string("session:0000000100000000"),
        std::string(64, '0'), std::string(127, '\xff'), std::string(128, 'x'),
        std::string(2048, '0'), std::string(2049, '0')}) {
    const auto digest = ComputeDigest(key);
    for (bool expiry : {false, true}) {
      RecordIndex index;
      auto initial = InlineStringLocation(key, 0, false, expiry);
      initial.mutation_sequence_ = UINT64_MAX;
      auto* entry = index.InsertNew(digest, key, IndexUpdate(initial, true));
      ASSERT_NE(entry, nullptr);
      EXPECT_EQ(entry->value_.logical_size(), 0);
      const auto policy = RecordIndexEntryPolicy::ForStored(entry->value_);
      for (bool tagged : {false, true}) {
        for (unsigned size = 253; size <= 261; ++size) {
          auto value = InlineStringLocation(key, size, tagged, expiry);
          RecordIndex::Entry* old = nullptr;
          // Alternate online writes with updates that only have the entry.
          const auto update = size % 2 ? policy.BindKeySize(value, key.size())
                                       : IndexUpdate(value);
          ASSERT_EQ(index.ReplaceValue(entry, update, digest, &old), entry);
          ASSERT_EQ(old, nullptr);
          const auto matched = policy.Decode(entry->value_, key.size());
          EXPECT_EQ(matched.logical_size_, size);
          EXPECT_EQ(matched.sequence_, value.mutation_sequence_);
          EXPECT_EQ(entry->value_.logical_bytes(), 0);
          EXPECT_EQ(entry->value_.size_bytes(), 0);
          EXPECT_EQ(entry->value_.logical_size(), size);
          EXPECT_EQ(entry->logical_key_size(), key.size());
          EXPECT_TRUE(entry->value_.has_pin_slot());
          const auto decoded = MaterializeForTest(*entry, 3);
          EXPECT_EQ(decoded.logical_size_, size);
          EXPECT_EQ(decoded.total_disk_bytes(), value.total_disk_bytes());
          EXPECT_EQ(decoded.mutation_sequence_, 2);
          EXPECT_EQ(decoded.tx_tagged(), tagged);
          EXPECT_EQ(decoded.expire_at_ms_, value.expire_at_ms_);
        }
      }
    }
  }
}

TEST(RecordIndexTest, StringSizeRepresentationFollowsTypeChanges) {
  RecordIndex index;
  const std::string key = "session:00000000000000001";
  const auto digest = ComputeDigest(key);
  auto plain = InlineStringLocation(key, 1024);
  auto* entry = index.InsertNew(digest, key, plain);
  ASSERT_NE(entry, nullptr);
  const auto make = [](bool external, bool grouped, bool deleted) {
    const auto metadata = RecordLocation::PackedMetadata::Encode(
        kBlockHeaderBytes, 104, 0, external, false, false, false, false,
        deleted ? RecordKind::kTombstone : RecordKind::kValue,
        deleted ? ValueType::kNone : ValueType::kString, false, grouped);
    return RecordLocation(1, 3, 3, 0, deleted ? 0 : 70000, metadata);
  };
  const auto tombstone = make(false, false, true);
  const auto grouped = make(false, true, false);
  const auto external = make(true, false, false);
  for (const auto& value :
       {tombstone, plain, grouped, external, tombstone, plain}) {
    const bool old_explicit = entry->value_.logical_bytes() != 0;
    const bool removed = value.kind() == RecordKind::kTombstone;
    const bool explicit_size =
        removed ? old_explicit : value.grouped() || value.external();
    RecordIndex::Entry* old = nullptr;
    entry = index.ReplaceValue(entry, value, digest, &old);
    ASSERT_NE(entry, nullptr);
    EXPECT_EQ(old != nullptr, explicit_size != old_explicit);
    if (old) index.DestroyDetached(old);
    EXPECT_EQ(entry->value_.logical_bytes(), explicit_size ? 3 : 0);
    EXPECT_EQ(entry->CopyKey(), key);
    const auto actual = MaterializeForTest(*entry, 3);
    EXPECT_EQ(actual.logical_size_, value.logical_size_);
    EXPECT_EQ(actual.mutation_sequence_, value.mutation_sequence_);
    EXPECT_EQ(actual.kind(), value.kind());
  }
}

TEST(RecordIndexTest, LongRecordsRetainBothSizesAcrossReplacement) {
  const std::string key = "legacy";
  const auto digest = ComputeDigest(key);
  RecordIndex index;
  auto* entry = index.InsertNew(digest, key, InlineStringLocation(key, 1));
  ASSERT_NE(entry, nullptr);
  for (unsigned disk : {16368U, 16376U, 16384U, 8000000U, 16368U}) {
    const auto value =
        InlineStringLocation(key, disk - RecordHeaderBytes(key.size()) - 3);
    RecordIndex::Entry* old = nullptr;
    entry = index.ReplaceValue(entry, value, digest, &old);
    ASSERT_NE(entry, nullptr);
    if (old) index.DestroyDetached(old);
    EXPECT_EQ(entry->value_.size_bytes() == 0, disk < 16376);
    const auto decoded = MaterializeForTest(*entry, 3);
    EXPECT_EQ(decoded.total_disk_bytes(), disk);
    EXPECT_EQ(decoded.logical_size_, value.logical_size_);
    EXPECT_EQ(index.Find(digest, key), entry);
  }
}

TEST(RecordIndexTest, SmallSlotsOnlyPackKeysWhenTheClassChanges) {
  const auto layout = IndexBlockLayout::For(1, 171648);
  auto arena = std::make_shared<ScanHashMapEntryArena>(
      16, false, false, CurrentMemoryAccountingShard(), layout.page_tag());
  RecordIndex index(arena);
  for (auto [length, slot, encoding] :
       {std::tuple{3, 16, index_key::kRaw}, std::tuple{6, 16, index_key::kBcd},
        std::tuple{9, 24, index_key::kRaw}, std::tuple{16, 24, index_key::kBcd},
        std::tuple{22, 24, index_key::kBcd},
        std::tuple{23, 32, index_key::kBcd}}) {
    const std::string key(length, '0');
    const auto value = InlineStringLocation(key, 1024);
    auto* entry = index.InsertNew(ComputeDigest(key), key, value);
    ASSERT_NE(entry, nullptr);
    EXPECT_EQ(entry->encoding(), encoding);
    EXPECT_EQ(entry->CopyKey(), key);
    std::string next = key;
    next.back() = '1';
    auto* other = index.InsertNew(ComputeDigest(next), next, value);
    ASSERT_NE(other, nullptr);
    EXPECT_EQ(reinterpret_cast<std::uintptr_t>(other) -
                  reinterpret_cast<std::uintptr_t>(entry),
              slot);
  }
}

TEST(RecordIndexTest, ExpiringNineDigitKeysFitAdjacent24ByteSlots) {
  const auto layout = IndexBlockLayout::For(1, 171648);
  auto arena = std::make_shared<ScanHashMapEntryArena>(
      2, false, false, CurrentMemoryAccountingShard(), layout.page_tag());
  RecordIndex index(arena);
  const std::string key = "100000000";
  auto value = InlineStringLocation(key, 1024, false, true);
  value.expire_at_ms_ = 4102444800123ULL;
  auto* first = index.InsertNew(ComputeDigest(key), key, value);
  auto* second =
      index.InsertNew(ComputeDigest("100000001"), "100000001", value);
  ASSERT_NE(first, nullptr);
  ASSERT_NE(second, nullptr);
  EXPECT_EQ(first->encoding(), index_key::kBcd);
  EXPECT_EQ(reinterpret_cast<std::uintptr_t>(second) -
                reinterpret_cast<std::uintptr_t>(first),
            24);
  value.expire_at_ms_ = kMaxExpireAtMs;
  first->assign(value);
  EXPECT_EQ(first->CopyKey(), key);
  EXPECT_EQ(MaterializeForTest(*first, 3).expire_at_ms_, value.expire_at_ms_);
  EXPECT_EQ(second->CopyKey(), "100000001");
  EXPECT_EQ(MaterializeForTest(*second, 3).expire_at_ms_, 4102444800123ULL);
}

TEST(RecordIndexTest, ShortLogicalSizeDoesNotOverwriteAdjacentEntry) {
  const auto layout = IndexBlockLayout::For(4, 1U << 25);
  ASSERT_EQ(layout.extra_bytes_, 2);
  for (const auto expiry : {0ULL, 999ULL}) {
    auto arena = std::make_shared<ScanHashMapEntryArena>(
        2, false, false, CurrentMemoryAccountingShard(), layout.page_tag());
    RecordIndex first(arena);
    RecordIndex second(arena);
    const auto metadata = RecordLocation::PackedMetadata::Encode(
        kBlockHeaderBytes, 128, 0, false, false, false, false, false,
        RecordKind::kValue, ValueType::kHash, expiry != 0);
    const auto digest = ComputeDigest("");
    const RecordLocation value(1, 0x12345678, 1, expiry, 42, metadata);
    auto* a = first.InsertNew(digest, "", value);
    auto* b = second.InsertNew(digest, "", value);
    ASSERT_NE(a, nullptr);
    ASSERT_NE(b, nullptr);
    ASSERT_EQ(reinterpret_cast<std::uintptr_t>(b) -
                  reinterpret_cast<std::uintptr_t>(a),
              expiry ? 24 : 16);
    ASSERT_TRUE(first.Erase(digest, ""));
    a = first.InsertNew(digest, "", value);
    ASSERT_NE(a, nullptr);
    a->assign(value);
    EXPECT_EQ(a->value_.logical_size(), 42);
    EXPECT_EQ(b->value_.mutation_sequence(), value.mutation_sequence_);
  }
}

TEST(RecordIndexTest, NineteenByteBinaryKeyFitsOneDeviceStringSlot) {
  const auto layout = IndexBlockLayout::For(1, 171648);
  auto arena = std::make_shared<ScanHashMapEntryArena>(
      1, false, false, CurrentMemoryAccountingShard(), layout.page_tag());
  RecordIndex index(arena);
  // The seed fixes the only page at 32 B. The key length takes one byte.
  for (unsigned length : {12, 17, 18, 19, 20}) {
    const std::string key(length, '\xff');
    const auto value = InlineStringLocation(key, 1024);
    auto* entry = index.InsertNew(ComputeDigest(key), key, value);
    EXPECT_EQ(entry != nullptr, length <= 19);
    if (entry) EXPECT_EQ(entry->value_.logical_size(), 1024);
  }
}

TEST(RecordIndexTest, BlockWidthTracksDeviceCountAndLargestCapacity) {
  const auto metadata = RecordLocation::PackedMetadata::Encode(
      kBlockHeaderBytes, 128, 0, false, false, false, false, false,
      RecordKind::kValue, ValueType::kString);
  const auto digest = ComputeDigest("key");
  for (unsigned local = 0; local <= kLocalBlockIdBits; ++local) {
    for (unsigned device = 0; device <= 16; ++device) {
      const auto layout = IndexBlockLayout::For(1ULL << device, 1ULL << local);
      const auto bits = local + device;
      ASSERT_EQ(layout.extra_bytes_,
                (bits > 18) + (bits > 26) + (bits > 34) + (bits > 42));
      const auto last = MakeBlockId((1ULL << device) - 1, (1U << local) - 1);
      for (const auto expiry : {0ULL, 4102444800123ULL}) {
        auto arena = std::make_shared<ScanHashMapEntryArena>(
            2, false, false, CurrentMemoryAccountingShard(), layout.page_tag());
        RecordIndex index(arena);
        RecordLocation location(last, 0, 9, expiry, 1024, metadata);
        auto* entry =
            index.InsertNew(digest, "key", IndexUpdate(location, true));
        ASSERT_NE(entry, nullptr);
        ASSERT_EQ(entry->value_.sequence_extra(), 0);
        ASSERT_EQ(entry->value_.block_id(), last);
        for (const auto sequence : std::array<std::uint64_t, 8>{
                 1, 1ULL << 31, UINT32_MAX, 1ULL << 32, (1ULL << 32) + 31,
                 (1ULL << 62) - 1, 1ULL << 63, UINT64_MAX}) {
          const unsigned extra = sequence <= UINT32_MAX ? 0 : 4;
          const bool grows = extra > entry->value_.sequence_extra();
          location.mutation_sequence_ = sequence;
          RecordIndex::Entry* old = nullptr;
          auto* next = index.ReplaceValue(entry, IndexUpdate(location, true),
                                          digest, &old);
          ASSERT_NE(next, nullptr);
          ASSERT_EQ(old != nullptr, grows);
          if (old) index.DestroyDetached(old);
          entry = next;
          ASSERT_EQ(entry->value_.sequence_extra(), extra);
          // Exercise the writer's arena-bound decode across every device
          // split, including a widened sequence and an optional expiry.
          const auto decoded =
              RecordIndexEntryPolicy(*arena).Decode(entry->value_);
          EXPECT_EQ(decoded.block_id_, last);
          EXPECT_EQ(decoded.sequence_, sequence);
          EXPECT_EQ(decoded.logical_size_, 1024);
          EXPECT_EQ(index.Find(digest, "key"), entry);
          ASSERT_EQ(MaterializeForTest(*entry, 9).mutation_sequence_, sequence);
          for (const auto block : std::array<std::uint64_t, 2>{0, last}) {
            entry->assign(
                RecordLocation(block, sequence, 9, expiry, 1024, metadata));
            const auto actual = MaterializeForTest(*entry, 9);
            ASSERT_EQ(actual.block_id(), block);
            EXPECT_EQ(actual.mutation_sequence_, sequence);
            EXPECT_EQ(actual.record_offset(), kBlockHeaderBytes);
            EXPECT_EQ(actual.logical_size_, 1024);
            EXPECT_EQ(actual.expire_at_ms_, expiry);
            EXPECT_TRUE(entry->value_.has_pin_slot());
            EXPECT_FALSE(entry->value_.pin());
            EXPECT_EQ(index.Find(digest, "key"), entry);
          }
        }
        // Restoring an older version must clear high bits without moving
        // the logical size, pin or key during rollback.
        location.mutation_sequence_ = 7;
        entry->assign(location);
        EXPECT_EQ(entry->value_.sequence_extra(), 4);
        EXPECT_EQ(entry->value_.mutation_sequence(), 7);
        {
          RecordIndex::KeyScratch test_scratch;
          EXPECT_EQ(entry->key(test_scratch), "key");
        }
        EXPECT_EQ(entry->value_.logical_size(), 1024);
        EXPECT_EQ(MaterializeForTest(*entry, 9).expire_at_ms_, expiry);
      }
    }
  }
}

TEST(RecordIndexTest, BlockExtensionUpdatesPreserveAdjacentInlineKey) {
  const std::string key = "xy";
  const auto digest = ComputeDigest(key);
  const auto value = InlineStringLocation(key, 1024);
  // With neither an explicit logical size nor a sequence high word, the
  // key length immediately follows the last byte of the block extension.
  for (const auto& [devices, capacity] :
       {std::pair{6U, 228864U}, std::pair{4U, 1U << 25},
        std::pair{256U, 1U << 27}, std::pair{65536U, 1U << 27}}) {
    const auto layout = IndexBlockLayout::For(devices, capacity);
    auto arena = std::make_shared<ScanHashMapEntryArena>(
        2, false, false, CurrentMemoryAccountingShard(), layout.page_tag());
    RecordIndex index(arena);
    auto* entry = index.InsertNew(digest, key, value);
    ASSERT_NE(entry, nullptr);
    ASSERT_EQ(entry->value_.logical_bytes(), 0);
    const auto block = MakeBlockId(devices - 1, capacity - 1);
    for (auto id : std::array<std::uint64_t, 2>{block, 0}) {
      entry->assign(RecordLocation(id, 2, 3, 0, 1024, value.metadata_));
      const auto decoded = RecordIndexEntryPolicy(*arena).Decode(entry->value_);
      EXPECT_EQ(decoded.block_id_, id);
      EXPECT_EQ(decoded.logical_size_, 1024);
      EXPECT_EQ(entry->CopyKey(), key);
    }
  }
}

TEST(RecordIndexTest, DetachedEntriesRetainTheirOwnDeviceSplit) {
  // The same packed number represents two different physical addresses.
  const auto split = IndexBlockLayout::For(3, 171648);
  const auto single = IndexBlockLayout::For(1, 800000);
  const auto multi_id = MakeBlockId(2, 171647);
  const auto single_id = (2U << 18) | 171647U;
  ASSERT_EQ(split.Encode(multi_id), single.Encode(single_id));
  const auto digest = ComputeDigest("key");
  RecordIndex first(std::make_shared<ScanHashMapEntryArena>(
      2, false, false, CurrentMemoryAccountingShard(), split.page_tag()));
  const RecordLocation location(multi_id, 1, 2, 0, 32,
                                RecordLocation{}.metadata_);
  ASSERT_NE(first.InsertNew(digest, "key", location), nullptr);
  auto detached = first.Detach();
  RecordIndex second(std::make_shared<ScanHashMapEntryArena>(
      2, false, false, CurrentMemoryAccountingShard(), single.page_tag()));
  auto* current = second.InsertNew(
      digest, "key",
      RecordLocation(single_id, 1, 2, 0, 32, RecordLocation{}.metadata_));
  ASSERT_NE(current, nullptr);
  auto* old = detached.Find(digest, "key");
  ASSERT_NE(old, nullptr);
  EXPECT_EQ(old->value_.block_id(), multi_id);
  EXPECT_EQ(current->value_.block_id(), single_id);
  const RecordIndexValue copy(MaterializeForTest(*old, 2));
  EXPECT_EQ(copy.block_id(), multi_id);
  EXPECT_EQ(copy.logical_size(), 32);
}

TEST(RecordIndexTest, PackedPagesPreserveBytesAfterRehashAndReplacement) {
  const auto layout = IndexBlockLayout::For(6, 228864);
  auto arena = std::make_shared<ScanHashMapEntryArena>(
      1024, false, false, CurrentMemoryAccountingShard(), layout.page_tag());
  ASSERT_TRUE(arena->PreallocateDirectory());
  RecordIndex index(arena);
  RecordLocation value(1, 1, 3, 0, 65536, RecordLocation{}.metadata_);
  RecordIndex::KeyScratch scratch;
  const std::string raw(17, '\x91');
  const std::string odd = "00000000000000001";
  const std::string ascii = std::string("user\0", 5) + "000012345678";
  const auto add = [&](const std::string& k) {
    return index.InsertNew(ComputeDigest(k), k, value);
  };
  auto* a = add(odd);
  auto* b = add(ascii);
  auto* c = add(raw);
  ASSERT_NE(a, nullptr);
  ASSERT_NE(b, nullptr);
  ASSERT_NE(c, nullptr);
  EXPECT_EQ(a->encoding(), index_key::kBcd);
  EXPECT_EQ(b->encoding(), index_key::kAscii);
  EXPECT_EQ(c->encoding(), index_key::kRaw);
  EXPECT_EQ(arena->allocated_pages(), 3);
  EXPECT_EQ(arena->ResolveWithVariant(arena->HandleOf(b)).variant_,
            index_key::kAscii);
  for (int i = 0; i < 6000; ++i) {
    const auto k = "00000000000000000000" + std::to_string(i);
    ASSERT_NE(add(k), nullptr);
  }
  for (const auto& k : {odd, ascii, raw}) {
    const auto digest = ComputeDigest(k);
    const auto* entry = std::as_const(index).Find(digest, k);
    ASSERT_NE(entry, nullptr);
    EXPECT_EQ(entry->key(scratch), k);
    auto changed = k;
    for (size_t i = 0; i < k.size(); ++i) {
      changed[i] ^= 0x80;
      EXPECT_EQ(std::as_const(index).Find(digest, changed), nullptr);
      changed[i] ^= 0x80;
    }
  }
  // Widening the sequence changes which slot savings are possible.
  value.mutation_sequence_ = UINT64_MAX;
  RecordIndex::Entry* old = nullptr;
  auto* newer = index.ReplaceValue(b, value, ComputeDigest(ascii), &old);
  ASSERT_NE(newer, nullptr);
  ASSERT_EQ(old, b);
  EXPECT_EQ(newer->encoding(), index_key::kRaw);
  EXPECT_EQ(newer->key(scratch), ascii);
  EXPECT_EQ(old->key(scratch), ascii);
  index.DestroyDetached(old);
  ASSERT_TRUE(index.Erase(ComputeDigest(odd), odd));
  ASSERT_EQ(index.Find(ComputeDigest(odd), odd), nullptr);
}

TEST(RecordIndexTest, CodecBoundariesAndBinaryProbes) {
  const auto layout = IndexBlockLayout::For(6, 228864);
  auto arena = std::make_shared<ScanHashMapEntryArena>(
      1024, false, false, CurrentMemoryAccountingShard(), layout.page_tag());
  RecordIndex index(arena);
  const RecordLocation v(1, 1, 3, 0, 65536, RecordLocation{}.metadata_);
  RecordIndex::KeyScratch scratch;
  for (std::size_t n = 0; n <= 132; ++n) {
    for (char ch : {'0', 'a', char(0xff)}) {
      if (n == 0 && ch != '0') continue;
      std::string k(n, ch);
      // Exercise all seven ASCII bit planes and both BCD nibbles.
      for (std::size_t i = 1; i < n; ++i) {
        if (ch == '0') k[i] = '0' + (i * 7) % 10;
        if (ch == 'a') k[i] = (i * 59 + n) % 128;
      }
      auto digest = ComputeDigest(k);
      auto* e = index.InsertNew(digest, k, v);
      ASSERT_NE(e, nullptr);
      ASSERT_EQ(e->key(scratch), k);
      ASSERT_EQ(index.Find(digest, k), e);
      ASSERT_EQ(e->logical_key_size(), n);
      ASSERT_EQ(e->key_metadata_bytes(), n < 128 ? 1 : 2);
      if (ch == char(0xff) || n <= 7) EXPECT_EQ(e->encoding(), index_key::kRaw);
      if (((n >= 8 && n <= 14) || n >= 129) && ch == '0')
        EXPECT_EQ(e->encoding(), index_key::kBcd);
      if (n) {
        k.back() ^= 1;
        EXPECT_FALSE(e->MatchesKey(digest, k));
      }
    }
  }
}

TEST(RecordIndexTest, ReusedKeyStorageSurvivesEntryRemoval) {
  const auto layout = IndexBlockLayout::For(1, 131069);
  auto arena = std::make_shared<ScanHashMapEntryArena>(
      1024, false, false, CurrentMemoryAccountingShard(), layout.page_tag());
  RecordIndex index(arena);
  const RecordLocation value(1, 1, 3, 0, 256, RecordLocation{}.metadata_);
  std::string storage;
  // Mix compressed and raw keys in one loop as grouped undo does. The
  // copied bytes must remain valid after their index slot is released.
  for (const auto& key :
       {std::string(2048, '0'), std::string(80, '\xff'),
        std::string("session:00000000000000001"), std::string("k\0y", 3)}) {
    const auto digest = ComputeDigest(key);
    auto* entry = index.InsertNew(digest, key, value);
    ASSERT_NE(entry, nullptr);
    const auto view = entry->key(storage);
    EXPECT_EQ(view, key);
    EXPECT_EQ(view.data() == storage.data(),
              entry->encoding() != index_key::kRaw);
    entry->CopyKeyTo(storage);
    ASSERT_TRUE(index.Erase(digest, key));
    EXPECT_EQ(storage, key);
  }
  const std::string indirect(2049, '0');
  auto* entry = index.InsertNew(ComputeDigest(indirect), indirect, value);
  ASSERT_NE(entry, nullptr);
  ASSERT_FALSE(entry->key_complete());
  EXPECT_TRUE(entry->key(storage).empty());
  EXPECT_EQ(storage, std::string("k\0y", 3));
  entry->CopyKeyTo(storage);
  EXPECT_TRUE(storage.empty());
}

TEST(RecordIndexTest, PrefixBcdPreservesBinaryPrefixesAndLongSuffixes) {
  const auto layout = IndexBlockLayout::For(1, 131069);
  auto arena = std::make_shared<ScanHashMapEntryArena>(
      1024, false, false, CurrentMemoryAccountingShard(), layout.page_tag());
  RecordIndex index(arena);
  const RecordLocation v(1, 1, 3, 0, 256, RecordLocation{}.metadata_);
  RecordIndex::KeyScratch scratch;
  // A prefix size of 128 changes the inner varint width. A size of 256
  // catches accidental truncation to a byte even when the total fits.
  for (const unsigned prefix : {1, 4, 127, 128, 255, 256, 1025, 1536}) {
    for (const unsigned size : {2047, 2048}) {
      std::string k(prefix, '\0');
      k.back() = '\xff';
      k.append(size - prefix, '0');
      k.back() = '9';
      const auto digest = ComputeDigest(k);
      auto* entry = index.InsertNew(digest, k, v);
      ASSERT_NE(entry, nullptr);
      ASSERT_EQ(entry->encoding(), index_key::kPrefixBcd);
      EXPECT_EQ(entry->key(scratch), k);
      EXPECT_EQ(entry->CopyKey(), k);
      EXPECT_EQ(std::as_const(index).Find(digest, k), entry);
      // Force fingerprint matches on both sides of the split. Check that
      // high-bit data cannot masquerade as an unpacked decimal digit.
      for (auto i : {0U, prefix - 1, prefix, size - 1}) {
        k[i] ^= 0x80;
        EXPECT_EQ(index.Find(digest, k), nullptr);
        k[i] ^= 0x80;
      }
      EXPECT_TRUE(index.Erase(digest, k));
    }
  }
  const std::string long_key = "user" + std::string(2045, '0');
  const auto digest = ComputeDigest(long_key);
  auto* indirect = index.InsertNew(digest, long_key, v);
  ASSERT_NE(indirect, nullptr);
  EXPECT_FALSE(indirect->key_complete());
  EXPECT_EQ(indirect->encoding(), index_key::kRaw);
  EXPECT_EQ(indirect->external_key_digest(), digest);
  EXPECT_TRUE(indirect->key(scratch).empty());
}

TEST(RecordIndexTest, SuffixPackingChoosesSmallestSlotAcrossReplacement) {
  const auto layout = IndexBlockLayout::For(1, 131069);
  auto arena = std::make_shared<ScanHashMapEntryArena>(
      1024, false, false, CurrentMemoryAccountingShard(), layout.page_tag());
  RecordIndex index(arena);
  RecordLocation value(1, 1, 3, 0, 256, RecordLocation{}.metadata_);
  const std::string k = "user0000000000000000001";
  const auto digest = ComputeDigest(k);
  auto* entry = index.InsertNew(digest, k, value);
  ASSERT_NE(entry, nullptr);
  ASSERT_EQ(entry->encoding(), index_key::kPrefixBcd);
  EXPECT_EQ(entry->CopyKey(), k);
  EXPECT_EQ(entry->key_metadata_bytes(), 1);
  for (int i = 2; i < 5000; ++i) {
    const auto other = "user000000000000000000" + std::to_string(i);
    ASSERT_NE(index.InsertNew(ComputeDigest(other), other, value), nullptr);
  }
  while (index.Maintain()) {
  }
  EXPECT_EQ(std::as_const(index).Find(digest, k), entry);
  // Sequence growth takes the packed slot from 30 to 34 bytes. ASCII
  // and raw then require 40 and 42 bytes respectively.
  value.mutation_sequence_ = UINT64_MAX;
  RecordIndex::Entry* old = nullptr;
  auto* newer = index.ReplaceValue(entry, value, digest, &old);
  ASSERT_NE(newer, nullptr);
  ASSERT_EQ(old, entry);
  EXPECT_EQ(newer->encoding(), index_key::kAscii);
  EXPECT_EQ(newer->CopyKey(), k);
  EXPECT_EQ(old->CopyKey(), k);
  EXPECT_EQ(index.Find(digest, k), newer);
  index.DestroyDetached(old);
}

TEST(RecordIndexTest, PreparedLayoutMatchesAdmissionAndGuardsReplacement) {
  const auto layout = IndexBlockLayout::For(1, 131069);
  auto arena = std::make_shared<ScanHashMapEntryArena>(
      1024, false, false, CurrentMemoryAccountingShard(), layout.page_tag());
  RecordIndex index(arena);
  const RecordIndexEntryPolicy policy(*arena);
  RecordLocation value(1, 1, 3, 0, 256, RecordLocation{}.metadata_);
  const std::string key = "session:00000000000000001";
  const auto digest = ComputeDigest(key);
  const auto tail = policy.TailBytesFor(value);
  const auto plan = index.PrepareEntry(key, false, tail);
  ASSERT_TRUE(plan);
  EXPECT_EQ(index.RequiredAllocationBytes(digest, *plan, true),
            index.RequiredAllocationBytes(digest, key, false, true, tail));
  auto* entry = index.InsertPlanned(digest, *plan, value);
  ASSERT_NE(entry, nullptr);
  EXPECT_EQ(entry->encoding(), index_key::kAsciiPrefixBcd);
  EXPECT_EQ(entry->CopyKey(), key);

  // A wider sequence invalidates the admitted footprint. Reject it without
  // modifying the original entry, then retry with the actual value width.
  value.mutation_sequence_ = UINT64_MAX;
  RecordIndex::Entry* old = nullptr;
  EXPECT_EQ(index.ReplaceValue(entry, value, digest, &old, &*plan), nullptr);
  EXPECT_EQ(old, nullptr);
  EXPECT_EQ(index.Find(digest, key), entry);
  const auto wider = index.PrepareEntry(key, false, policy.TailBytesFor(value));
  ASSERT_TRUE(wider);
  auto* next = index.ReplaceValue(entry, value, digest, &old, &*wider);
  ASSERT_NE(next, nullptr);
  ASSERT_EQ(old, entry);
  index.DestroyDetached(old);
  EXPECT_EQ(index.Find(digest, key), next);
  EXPECT_EQ(next->CopyKey(), key);
}

TEST(RecordIndexTest, PackedAsciiPrefixRequiresAnAdditionalSlotSaving) {
  const auto layout = IndexBlockLayout::For(1, 131069);
  auto arena = std::make_shared<ScanHashMapEntryArena>(
      1024, false, false, CurrentMemoryAccountingShard(), layout.page_tag());
  RecordIndex index(arena);
  RecordLocation value(1, 1, 3, 0, 256, RecordLocation{}.metadata_);
  const std::string prefix = "session:";
  const auto add = [&](const std::string& k) {
    return index.InsertNew(ComputeDigest(k), k, value);
  };
  // With 15 fixed bytes, a raw prefix and 17 digits use 33 bytes.
  // Packing the prefix saves one byte and crosses the 40 -> 32 boundary.
  const std::string key = prefix + "00000000000000001";
  const auto digest = ComputeDigest(key);
  auto* entry = add(key);
  ASSERT_NE(entry, nullptr);
  EXPECT_EQ(entry->encoding(), index_key::kAsciiPrefixBcd);
  const auto resolved = arena->ResolveWithVariant(arena->HandleOf(entry));
  EXPECT_EQ(resolved.pointer_, entry);
  EXPECT_EQ(resolved.variant_, index_key::kAsciiPrefixBcd);

  // Prefer the simpler codecs when the extra packing saves no slot.
  for (auto [digits, expected] : {std::pair{10, index_key::kAscii},
                                  std::pair{15, index_key::kPrefixBcd}}) {
    auto* other = add(prefix + std::string(digits, '0'));
    ASSERT_NE(other, nullptr);
    EXPECT_EQ(other->encoding(), expected);
  }
  auto binary = key;
  binary[0] |= 0x80;
  auto* raw = add(binary);
  ASSERT_NE(raw, nullptr);
  EXPECT_EQ(raw->encoding(), index_key::kRaw);
  EXPECT_EQ(raw->CopyKey(), binary);

  // Rehashing must hash the original bytes. Widening the sequence makes
  // both mixed layouts fit the same class, so replacement can skip ASCII.
  for (int i = 2; i < 3000; ++i)
    ASSERT_NE(add(prefix + "0000000000000000" + std::to_string(i)), nullptr);
  while (index.Maintain()) {
  }
  ASSERT_EQ(std::as_const(index).Find(digest, key), entry);
  value.mutation_sequence_ = UINT64_MAX;
  RecordIndex::Entry* old = nullptr;
  auto* newer = index.ReplaceValue(entry, value, digest, &old);
  ASSERT_NE(newer, nullptr);
  ASSERT_EQ(old, entry);
  EXPECT_EQ(newer->encoding(), index_key::kPrefixBcd);
  EXPECT_EQ(newer->CopyKey(), key);
  EXPECT_EQ(old->CopyKey(), key);
  EXPECT_EQ(index.Find(digest, key), newer);
  index.DestroyDetached(old);
}

TEST(RecordIndexTest, PackedAsciiPrefixPreservesBoundariesAndBinaryProbes) {
  const auto layout = IndexBlockLayout::For(1, 131069);
  auto arena = std::make_shared<ScanHashMapEntryArena>(
      1, false, false, CurrentMemoryAccountingShard(), layout.page_tag());
  RecordIndex index(arena);
  const RecordLocation value(1, 1, 3, 0, 256, RecordLocation{}.metadata_);
  RecordIndex::KeyScratch scratch;
  // Exercise partial ASCII groups, both varint widths and both BCD tails.
  for (auto [prefix, digits] :
       {std::pair{9u, 15u}, std::pair{16u, 18u}, std::pair{127u, 41u},
        std::pair{128u, 42u}, std::pair{1536u, 512u}}) {
    SCOPED_TRACE(prefix);
    std::string key(prefix, '\0');
    for (unsigned i = 1; i < prefix; ++i) key[i] = (i * 59) % 128;
    key.back() = ':';
    for (unsigned i = 0; i < digits; ++i) key += '0' + i % 10;
    const auto digest = ComputeDigest(key);
    ASSERT_TRUE(index.CanAllocateEntry(key, false, 1));
    auto* entry = index.InsertNew(digest, key, value);
    ASSERT_NE(entry, nullptr);
    ASSERT_EQ(entry->encoding(), index_key::kAsciiPrefixBcd);
    EXPECT_EQ(entry->key(scratch), key);
    EXPECT_EQ(entry->CopyKey(), key);
    EXPECT_EQ(index.Find(digest, key), entry);
    EXPECT_FALSE(index.CanAllocateEntry("user6284781860667377211", false, 1));
    // Hold the digest constant to force comparison across the split.
    for (unsigned i : {0u, 7u, prefix - 1, prefix, prefix + digits - 1}) {
      key[i] ^= 0x80;
      EXPECT_EQ(index.Find(digest, key), nullptr);
      key[i] ^= 0x80;
    }
    ASSERT_TRUE(index.Erase(digest, key));
    EXPECT_EQ(arena->allocated_pages(), 0);
  }
}

TEST(RecordIndexTest, AdmissionAndPageReuseRespectKeyRepresentation) {
  const auto layout = IndexBlockLayout::For(6, 228864);
  auto arena = std::make_shared<ScanHashMapEntryArena>(
      1, false, false, CurrentMemoryAccountingShard(), layout.page_tag());
  ASSERT_TRUE(arena->PreallocateDirectory());
  RecordIndex index(arena);
  const RecordLocation value(1, 1, 3, 0, 65536, RecordLocation{}.metadata_);
  const auto tail =
      RecordIndexEntryPolicy(*arena).TailBytesFor(IndexUpdate(value, false));
  // All four keys fit a 32-byte slot. With one page ID, the next encoding
  // must wait for the old page to drain, even with free slots on that page.
  const std::string keys[] = {"0000000000123456", "user:000100000000",
                              "rawbinary", "user6284781860667377211"};
  for (unsigned i = 0; i < std::size(keys); ++i) {
    const auto& key = keys[i];
    const auto& other = keys[(i + 1) % std::size(keys)];
    const auto digest = ComputeDigest(key);
    ASSERT_TRUE(index.CanAllocateEntry(key, false, tail));
    auto* inserted = index.InsertNew(digest, key, value);
    ASSERT_NE(inserted, nullptr);
    EXPECT_EQ(index.Find(digest, key), inserted);
    EXPECT_TRUE(index.CanAllocateEntry(key, false, tail));
    EXPECT_FALSE(index.CanAllocateEntry(other, false, tail));
    EXPECT_EQ(index.RequiredAllocationBytes(digest, key, false, false, tail),
              0);
    // The shared span still has space, but a distinct page ID is required.
    EXPECT_EQ(index.InsertNew(ComputeDigest(other), other, value), nullptr);
    EXPECT_EQ(index.Find(digest, key), inserted);
    ASSERT_TRUE(index.Erase(digest, key));
    EXPECT_EQ(arena->allocated_pages(), 0);
  }
}

TEST(RecordIndexTest, InlineAndPrimaryEntriesShareOneTaggedPage) {
  const auto layout = IndexBlockLayout::For(2, 171648);
  auto arena = std::make_shared<ScanHashMapEntryArena>(
      1, false, false, CurrentMemoryAccountingShard(), layout.page_tag());
  ScanHashMap<std::uint64_t> ids(arena);
  RecordIndex index(arena);
  const std::string key(16, '\xff');
  const auto digest = ComputeDigest(key);
  // An unrelated inline map allocates the only page first. Its value and
  // key must remain independent of the primary index's storage encoding.
  auto* id = ids.InsertNew(digest, key, UINT64_MAX);
  ASSERT_NE(id, nullptr);
  const RecordLocation location(MakeBlockId(1, 171647), 1, 2, 0, 1024,
                                RecordLocation{}.metadata_);
  auto* entry = index.InsertNew(digest, key, location);
  ASSERT_NE(entry, nullptr);
  EXPECT_EQ(arena->allocated_pages(), 1);
  EXPECT_EQ(entry->value_.block_id(), location.block_id());
  {
    RecordIndex::KeyScratch test_scratch;
    EXPECT_EQ(entry->key(test_scratch), key);
  }
  EXPECT_EQ(ids.Find(digest, key), id);
  EXPECT_EQ(id->value(), UINT64_MAX);
  ASSERT_TRUE(ids.Erase(id));
  EXPECT_EQ(MaterializeForTest(*entry, 2).logical_size_, 1024);
}

TEST(RecordIndexTest, SequenceGrowthFailurePreservesOldVersion) {
  const auto layout = IndexBlockLayout::For(1, 171648);
  auto arena = std::make_shared<ScanHashMapEntryArena>(
      1, false, false, CurrentMemoryAccountingShard(), layout.page_tag());
  RecordIndex index(arena);
  const std::string key(17, 'k');
  const auto digest = ComputeDigest(key);
  const RecordIndexEntryPolicy policy(*arena);
  RecordLocation value(171647, UINT32_MAX, 1, 0, 1024,
                       RecordLocation{}.metadata_);
  // The 12-byte prefix, two size bytes, one length byte and the 17-byte
  // key fill a 32-byte slot. A second page is unavailable.
  auto* entry = index.InsertNew(digest, key, value);
  ASSERT_NE(entry, nullptr);
  EXPECT_TRUE(index.CanAllocateEntry(key, false, policy.TailBytesFor(value)));
  EXPECT_FALSE(
      index.CanAllocateEntry(key + "x", false, policy.TailBytesFor(value)));
  ++value.mutation_sequence_;
  EXPECT_FALSE(index.CanAllocateEntry(key, false, policy.TailBytesFor(value)));
  RecordIndex::Entry* old = nullptr;
  EXPECT_EQ(index.ReplaceValue(entry, value, digest, &old), nullptr);
  EXPECT_EQ(old, nullptr);
  ASSERT_EQ(index.Find(digest, key), entry);
  EXPECT_EQ(entry->value_.mutation_sequence(), UINT32_MAX);
  EXPECT_EQ(entry->value_.block_id(), 171647);
  EXPECT_EQ(entry->value_.logical_size(), 1024);
}

TEST(RecordIndexTest, SequenceAndPinSurviveBlockExtensionUpdates) {
  const auto layout = IndexBlockLayout::For(2, 171648);
  ASSERT_EQ(layout.extra_bytes_, 1);
  auto arena = std::make_shared<ScanHashMapEntryArena>(
      2, false, false, CurrentMemoryAccountingShard(), layout.page_tag());
  RecordIndex index(arena);
  const std::string key = "user:0000000001";
  auto digest = ComputeDigest(key);
  const auto block = MakeBlockId(1, 171647);
  const auto metadata = RecordLocation::PackedMetadata::Encode(
      kBlockHeaderBytes, 128, 0, false, false, false, false, false,
      RecordKind::kValue, ValueType::kString);
  RecordLocation value(block, UINT64_MAX, 3, 1234, 3, metadata);
  auto* entry = index.InsertNew(digest, key, IndexUpdate(value, true));
  ASSERT_NE(entry, nullptr);
  auto pin = PinnedString::Allocate(3);
  std::memcpy(pin.data(), "abc", 3);
  entry->value_.SetPin(std::move(pin));
  for (auto id : std::array<std::uint64_t, 2>{0, block}) {
    entry->assign(
        RecordLocation(id, 0x123456789abcdef0ULL, 3, 1234, 3, metadata));
    EXPECT_EQ(entry->value_.mutation_sequence(), 0x123456789abcdef0ULL);
    EXPECT_EQ(entry->value_.block_id(), id);
    EXPECT_EQ(entry->value_.logical_size(), 3);
    const auto stored = entry->value_.pin();
    EXPECT_EQ(stored.view(), "abc");
    {
      RecordIndex::KeyScratch test_scratch;
      EXPECT_EQ(entry->key(test_scratch), key);
    }
  }
}

TEST(RecordIndexTest, ShortBlockIdMovesSeventeenByteKeyInto32ByteClass) {
  const std::string key(17, 'k');
  const RecordLocation location(1, 2, 3, 0, 1024, RecordLocation{}.metadata_);
  for (auto layout : {IndexBlockLayout{}, IndexBlockLayout::For(1, 171648)}) {
    auto arena = std::make_shared<ScanHashMapEntryArena>(
        1, false, false, CurrentMemoryAccountingShard(), layout.page_tag());
    RecordIndex index(arena);
    // The live eleven-byte key fixes the only page at the 32-byte class.
    ASSERT_NE(
        index.InsertNew(ComputeDigest("abcdefghijk"), "abcdefghijk", location),
        nullptr);
    const auto tail = RecordIndexEntryPolicy(*arena).TailBytesFor(location);
    const bool fits = layout.extra_bytes_ == 0;
    EXPECT_EQ(index.CanAllocateEntry(key, false, tail), fits);
    EXPECT_EQ(index.InsertNew(ComputeDigest(key), key, location) != nullptr,
              fits);
    EXPECT_FALSE(index.CanAllocateEntry(key + "x", false, tail));
  }
}

TEST(RecordLocationTest, FixedIndexCopiesOwnTheirLogicalSize) {
  constexpr std::array<std::uint32_t, 8> sizes = {
      0,     255,      256,      65535,
      65536, 16777215, 16777216, RecordIndexPrefix::kLogicalSizeMask};
  std::vector<RecordIndexValue> original;
  for (const auto size : sizes) {
    RecordLocation value;
    value.logical_size_ = size;
    value.mutation_sequence_ = UINT64_MAX - size;
    original.emplace_back(value);
  }
  // Exercise both ordinary copy forms, then release the source allocation.
  // Reads from the copies must find the destination's own tail.
  auto copies = original;
  RecordIndexValue assigned;
  EXPECT_EQ(assigned.logical_size(), 0);
  EXPECT_EQ(assigned.logical_bytes(), 4);
  assigned = original.back();
  std::vector<RecordIndexValue>().swap(original);
  EXPECT_EQ(assigned.logical_size(), sizes.back());
  for (std::size_t i = 0; i < copies.size(); ++i) {
    const auto& prefix = copies[i];
    EXPECT_EQ(prefix.logical_bytes(), 4);
    EXPECT_FALSE(prefix.has_expiry());
    EXPECT_EQ(prefix.logical_size(), sizes[i]);
    EXPECT_EQ(prefix.mutation_sequence(), UINT64_MAX - sizes[i]);
  }
}

TEST(RecordLocationTest, VariableLogicalSizeGrowthAndShrinkPreserveKey) {
  const std::string key = "logical-size-key";
  const auto digest = ComputeDigest(key);
  const auto metadata = RecordLocation::PackedMetadata::Encode(
      kBlockHeaderBytes, kRecordAlignment, 0, false, false, false, false, false,
      RecordKind::kValue, ValueType::kHash);
  for (const std::uint64_t expiry : {0ULL, 4102444800123ULL}) {
    RecordIndex index;
    auto* entry = index.InsertNew(digest, key,
                                  RecordLocation(1, 2, 3, expiry, 0, metadata));
    ASSERT_NE(entry, nullptr);
    for (const std::uint32_t size :
         {255U, 256U, 65535U, 65536U, 16777215U, 16777216U, 0U}) {
      const unsigned old_width = entry->value_.logical_bytes();
      const auto old_address = reinterpret_cast<std::uintptr_t>(entry);
      RecordIndex::Entry* replaced = nullptr;
      auto* next = index.ReplaceValue(
          entry, RecordLocation(1, 4, 3, expiry, size, metadata), digest,
          &replaced);
      ASSERT_NE(next, nullptr);
      if (RecordIndexPrefix::LogicalBytesFor(size) > old_width) {
        EXPECT_EQ(replaced, entry);
        EXPECT_NE(next, entry);
        index.DestroyDetached(replaced);
        EXPECT_EQ(
            index.FindAddress(old_address, RecordIndex::AddressHash(digest)),
            nullptr);
      } else {
        EXPECT_EQ(replaced, nullptr);
        EXPECT_EQ(next, entry);
        EXPECT_EQ(next->value_.logical_bytes(), old_width);
      }
      entry = next;
      EXPECT_EQ(MaterializeForTest(*entry, 3).logical_size_, size);
      {
        RecordIndex::KeyScratch test_scratch;
        EXPECT_EQ(entry->key(test_scratch), key);
      }
      EXPECT_EQ(index.Find(digest, key), entry);
    }
  }
}

TEST(RecordIndexTest, OptionalPinSlotSurvivesSizeWritesAndNeverEntersMetadata) {
  const std::string key = "pinned";
  const auto digest = ComputeDigest(key);
  for (const auto expiry : {0ULL, 999ULL}) {
    for (const auto size : {0U, 256U, 65536U, 16777216U}) {
      RecordIndex index;
      const auto metadata = RecordLocation::PackedMetadata::Encode(
          kBlockHeaderBytes, kRecordAlignment, 0, false, false, false, false,
          false, RecordKind::kValue, ValueType::kString, expiry != 0);
      RecordLocation location(1, 2, 3, expiry, size, metadata);
      auto* entry = index.InsertNew(digest, key, location);
      ASSERT_NE(entry, nullptr);
      EXPECT_FALSE(entry->value_.has_pin_slot());
      RecordIndex::Entry* old = nullptr;
      entry =
          index.ReplaceValue(entry, IndexUpdate(location, true), digest, &old);
      ASSERT_NE(entry, nullptr);
      ASSERT_NE(old, nullptr);
      index.DestroyDetached(old);
      EXPECT_TRUE(entry->value_.has_pin_slot());
      EXPECT_FALSE(entry->value_.pin());
      EXPECT_FALSE(entry->value_.MaterializeMetadata(0).key_indirect());
      location.logical_size_ = 0;
      entry->assign(location);
      EXPECT_TRUE(entry->value_.has_pin_slot());
      EXPECT_FALSE(entry->value_.pin());

      // Updating the logical size must preserve even the first pin byte.
      location.logical_size_ = PinSlot::kInlineMax;
      entry->assign(location);
      auto pin = PinnedString::Allocate(location.logical_size_);
      const std::string value(PinSlot::kInlineMax, '\xff');
      std::memcpy(pin.data(), value.data(), value.size());
      entry->value_.SetPin(std::move(pin));
      entry->assign(location);
      const auto stored = entry->value_.pin();
      ASSERT_TRUE(stored.is_inline());
      EXPECT_EQ(stored.view(), value);
      EXPECT_FALSE(entry->value_.MaterializeMetadata(0).key_indirect());
      {
        RecordIndex::KeyScratch test_scratch;
        EXPECT_EQ(entry->key(test_scratch), key);
      }
      EXPECT_EQ(index.Find(digest, key), entry);
    }
  }
}

TEST(RecordIndexTest, AdmissionUsesLengthVarintAndDigestPayload) {
  // A one-page arena cannot switch size classes while an entry is live.
  // With a one-byte value size and length, a 78-byte key fits exactly in
  // 96 bytes. Both admission and insertion must agree with a 77-byte key.
  for (const std::size_t length : {78, 2049}) {
    auto arena = std::make_shared<ScanHashMapEntryArena>(1);
    RecordIndex index(arena);
    const bool indirect = length > kInlineKeyMaxBytes;
    const auto metadata = RecordLocation::PackedMetadata::Encode(
        kBlockHeaderBytes, kRecordAlignment, 0, false, indirect, false, false,
        false, RecordKind::kValue, ValueType::kHash);
    const RecordLocation location(1, 2, 3, 0, 1, metadata);
    const std::string seed(indirect ? length + 1 : length - 1, 'a');
    ASSERT_NE(index.InsertNew(ComputeDigest(seed), seed, location), nullptr);
    const std::string key(length, 'b');
    const auto digest = ComputeDigest(key);
    const auto tail = RecordIndexEntryPolicy(*arena).TailBytesFor(location);
    EXPECT_TRUE(index.CanAllocateEntry(key, false, tail));
    EXPECT_EQ(index.RequiredAllocationBytes(digest, key, false, true, tail), 0);
    auto* entry = index.InsertNew(digest, key, location);
    ASSERT_NE(entry, nullptr);
    EXPECT_EQ(index.Find(digest, key), entry);
  }
}

TEST(RecordLocationTest, LogicalWidthAdmissionFailureLeavesOldEntryUsable) {
  // 16 + 1 logical byte + 1 key-metadata byte + 14 key bytes fits the
  // 32-byte class. A second logical byte needs the 40-byte class, whose
  // first page cannot be allocated in this one-page arena.
  auto arena = std::make_shared<ScanHashMapEntryArena>(1);
  RecordIndex index(arena);
  const std::string key(14, '\xff');
  const auto digest = ComputeDigest(key);
  const auto metadata = RecordLocation::PackedMetadata::Encode(
      kBlockHeaderBytes, kRecordAlignment, 0, false, false, false, false, false,
      RecordKind::kValue, ValueType::kHash);
  auto* entry =
      index.InsertNew(digest, key, RecordLocation(1, 2, 3, 0, 255, metadata));
  ASSERT_NE(entry, nullptr);
  const RecordIndexEntryPolicy policy(*arena);
  EXPECT_TRUE(
      index.CanAllocateEntry(key, false, policy.TailBytesFor(2, 1, false)));
  EXPECT_FALSE(
      index.CanAllocateEntry(key, false, policy.TailBytesFor(4, 2, false)));

  RecordIndex::Entry* replaced = nullptr;
  EXPECT_EQ(index.ReplaceValue(entry, RecordLocation(1, 4, 3, 0, 256, metadata),
                               digest, &replaced),
            nullptr);
  EXPECT_EQ(replaced, nullptr);
  EXPECT_EQ(index.Find(digest, key), entry);
  EXPECT_EQ(entry->value_.logical_size(), 255);
  EXPECT_EQ(entry->value_.mutation_sequence(), 2);
  EXPECT_EQ(index.ReplaceValue(entry, RecordLocation(1, 4, 3, 0, 254, metadata),
                               digest, &replaced),
            entry);
  {
    RecordIndex::KeyScratch test_scratch;
    EXPECT_EQ(entry->key(test_scratch), key);
  }
  EXPECT_EQ(entry->value_.logical_size(), 254);
}

}  // namespace
}  // namespace lavik::storage
