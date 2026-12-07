/*
 * Copyright (C) 2026 EloqData Inc.
 * SPDX-License-Identifier: Apache-2.0
 */
#include "lavik/object_store/device_layout.h"

#include <set>

#include "gtest/gtest.h"

namespace lavik::object_store {
namespace {
using storage::DataBlockBegin;
using storage::DeviceIdForBlock;
using storage::LocalBlockId;
using storage::MakeBlockId;

TEST(DeviceLayout, EqualSharesUseEveryDataSlotInLabelOrder) {
  // These small geometries all reserve one block for metadata.
  auto layout = DeviceLayout::Create({{8, 5}, {2, 3}, {5, 4}});
  ASSERT_TRUE(layout.ok());
  const std::uint64_t expected[] = {2,
                                    5,
                                    8,
                                    2,
                                    5,
                                    8,
                                    storage::kInvalidBlockId,
                                    5,
                                    8,
                                    storage::kInvalidBlockId,
                                    storage::kInvalidBlockId,
                                    8};
  auto explicit_equal = DeviceLayout::Create({{2, 3, 7}, {5, 4, 7}, {8, 5, 7}});
  ASSERT_TRUE(explicit_equal.ok());
  EXPECT_EQ(layout->size(), 9u);
  for (unsigned i = 0; i < std::size(expected); ++i) {
    auto block = layout->ToLocal(i);
    if (expected[i] == storage::kInvalidBlockId) {
      EXPECT_FALSE(block);
      continue;
    }
    ASSERT_TRUE(block);
    EXPECT_EQ(DeviceIdForBlock(*block), expected[i]);
    EXPECT_EQ(explicit_equal->ToLocal(i), block);
    EXPECT_EQ(layout->ToRemote(*block), i);
  }
  EXPECT_FALSE(layout->ToLocal(std::size(expected)));
  EXPECT_FALSE(layout->ToLocal(UINT64_MAX));
  EXPECT_FALSE(layout->ToRemote(MakeBlockId(3, 1)));
  EXPECT_FALSE(layout->ToRemote(MakeBlockId(8, 0)));
  EXPECT_FALSE(layout->ToRemote(MakeBlockId(8, 5)));
}

TEST(DeviceLayout, AllPositionsSurviveEncodingAndRepartition) {
  auto source = DeviceLayout::Create({{3, 31}});
  auto target = DeviceLayout::Create({{7, 19, 3}, {8, 7}, {9, 7}});
  ASSERT_TRUE(source.ok());
  ASSERT_TRUE(target.ok());
  ASSERT_EQ(source->size(), target->size());
  auto loaded = DeviceLayout::Decode(target->Encode());
  ASSERT_TRUE(loaded.ok());
  EXPECT_EQ(loaded->Encode(), target->Encode());
  const unsigned first_two_rounds[] = {7, 7, 7, 8, 9, 7, 7, 7, 8, 9};
  for (unsigned i = 0; i < source->size(); ++i) {
    auto id = source->ToRemote(MakeBlockId(3, i + 1));
    ASSERT_TRUE(id);
    auto physical = loaded->ToLocal(*id);
    ASSERT_TRUE(physical);
    EXPECT_EQ(*id, i);
    if (i < std::size(first_two_rounds))
      EXPECT_EQ(DeviceIdForBlock(*physical), first_two_rounds[i]);
    EXPECT_EQ(target->ToRemote(*physical), id);
  }
}

TEST(DeviceLayout, PartialRoundsSparseIdsAndLargeRelativelyPrimeWeights) {
  for (unsigned a = 1; a <= 8; ++a) {
    for (unsigned b : {1u, 3u, 5u, UINT32_MAX}) {
      for (unsigned capacity = 2; capacity <= 18; ++capacity) {
        std::vector<LayoutDevice> disks{
            {12, capacity, a}, {2, 13, b}, {7, 17, 3}};
        auto layout = DeviceLayout::Create(disks);
        ASSERT_TRUE(layout.ok());
        std::set<std::uint64_t> seen;
        std::ranges::sort(disks, {}, &LayoutDevice::device_id);
        for (std::size_t i = 0; i < disks.size(); ++i) {
          const auto& d = disks[i];
          const auto first = DataBlockBegin(d.capacity_blocks);
          std::optional<std::uint64_t> previous;
          for (unsigned slot = first; slot < d.capacity_blocks; ++slot) {
            auto physical = MakeBlockId(d.device_id, slot);
            auto id = layout->ToRemote(physical);
            ASSERT_TRUE(id);
            ASSERT_TRUE(seen.insert(*id).second);
            if (previous) EXPECT_LT(*previous, *id);
            previous = *id;
            EXPECT_EQ(layout->NthRemoteId(i, slot - first), id);
            EXPECT_EQ(layout->ToLocal(*id), physical);
          }
          EXPECT_FALSE(layout->NthRemoteId(i, d.capacity_blocks - first));
        }
        EXPECT_EQ(seen.size(), layout->size());
      }
    }
  }
}

TEST(DeviceLayout, ShortDiskLeavesItsTurnsUnused) {
  auto full = DeviceLayout::Create({{0, 16, 3}, {1, 16}, {2, 16}});
  auto short_b = DeviceLayout::Create({{0, 16, 3}, {1, 2}, {2, 16}});
  ASSERT_TRUE(full.ok());
  ASSERT_TRUE(short_b.ok());
  // B only has B0. Its second-round ID 8 is a hole; A4 and C1 keep IDs 6 and 9.
  EXPECT_FALSE(short_b->ToLocal(8));
  for (auto id : {6u, 9u, 11u, 14u}) {
    auto physical = full->ToLocal(id);
    ASSERT_TRUE(physical);
    EXPECT_EQ(short_b->ToRemote(*physical), id);
    EXPECT_EQ(short_b->ToLocal(id), physical);
  }
}

TEST(DeviceLayout, RejectsUnrepresentableRound) {
  std::vector<LayoutDevice> disks{{0, storage::kLocalBlockIdLimit, 1}};
  for (unsigned i = 1; i <= 64; ++i) disks.push_back({i, 2, UINT32_MAX});
  EXPECT_FALSE(DeviceLayout::Create(std::move(disks)).ok());
}

TEST(DeviceLayout, RemoteIdsCanExceed32Bits) {
  std::vector<LayoutDevice> disks;
  for (unsigned id = 0; id < 40; ++id)
    disks.push_back({id, storage::kLocalBlockIdLimit});
  auto layout = DeviceLayout::Create(std::move(disks));
  ASSERT_TRUE(layout.ok());
  ASSERT_GT(layout->size(), UINT32_MAX);
  for (std::uint64_t id : {std::uint64_t{1} << 32, layout->size() - 1}) {
    auto physical = layout->ToLocal(id);
    ASSERT_TRUE(physical);
    EXPECT_EQ(layout->ToRemote(*physical), id);
  }
}

TEST(DeviceLayout, V2MapsWeightedSlotsInBothDirections) {
  const std::string encoded =
      "lavik-layout-v2\n2369135409\n7 15 3\n8 8 1\n9 9 1\n";
  auto layout = DeviceLayout::Decode(encoded);
  ASSERT_TRUE(layout.ok());
  EXPECT_EQ(layout->Encode(), encoded);
  // Each device reserves physical slot zero. The first two rounds address
  // A0 A1 A2 B0 C0, then A3 A4 A5 B1 C1, in data-slot coordinates.
  const std::uint64_t blocks[] = {MakeBlockId(7, 1), MakeBlockId(7, 2),
                                  MakeBlockId(7, 3), MakeBlockId(8, 1),
                                  MakeBlockId(9, 1), MakeBlockId(7, 4),
                                  MakeBlockId(7, 5), MakeBlockId(7, 6),
                                  MakeBlockId(8, 2), MakeBlockId(9, 2)};
  for (std::size_t id = 0; id < std::size(blocks); ++id) {
    EXPECT_EQ(layout->ToLocal(id), blocks[id]);
    EXPECT_EQ(layout->ToRemote(blocks[id]), id);
  }
}

TEST(DeviceLayout, RejectsInvalidGeometryAndCorruptMetadata) {
  EXPECT_FALSE(DeviceLayout::Create({}).ok());
  EXPECT_FALSE(DeviceLayout::Create({{1, 8, 0}}).ok());
  EXPECT_FALSE(DeviceLayout::Create({{1, 1}}).ok());
  EXPECT_FALSE(DeviceLayout::Create({{1, 8}, {1, 4}}).ok());
  EXPECT_FALSE(DeviceLayout::Create({{storage::kDeviceIdLimit, 8}}).ok());
  auto layout = DeviceLayout::Create({{4, storage::kLocalBlockIdLimit}});
  ASSERT_TRUE(layout.ok());
  EXPECT_EQ(layout->ToLocal(0),
            MakeBlockId(4, DataBlockBegin(storage::kLocalBlockIdLimit)));
  EXPECT_EQ(layout->ToRemote(MakeBlockId(4, storage::kLocalBlockIdLimit - 1)),
            layout->size() - 1);
  auto encoded = layout->Encode();
  encoded.pop_back();
  EXPECT_FALSE(DeviceLayout::Decode(encoded).ok());
  EXPECT_FALSE(DeviceLayout::Decode("old opaque layout").ok());
  EXPECT_FALSE(DeviceLayout::Decode(
                   "lavik-layout-v1\n2369135409\n7 15 3\n8 8 1\n9 9 1\n")
                   .ok());
}
}  // namespace
}  // namespace lavik::object_store
