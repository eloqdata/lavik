/*
 * Copyright (C) 2026 EloqData Inc.
 * SPDX-License-Identifier: Apache-2.0
 */
#include "lavik/object_store/device_layout.h"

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
  const std::uint64_t expected[] = {2, 5, 8, 2, 5, 8, 5, 8, 8};
  auto explicit_equal = DeviceLayout::Create({{2, 3, 7}, {5, 4, 7}, {8, 5, 7}});
  ASSERT_TRUE(explicit_equal.ok());
  EXPECT_EQ(layout->size(), std::size(expected));
  for (unsigned i = 0; i < std::size(expected); ++i) {
    auto block = layout->ToLocal(i + 1);
    ASSERT_TRUE(block);
    EXPECT_EQ(DeviceIdForBlock(*block), expected[i]);
    EXPECT_EQ(explicit_equal->ToLocal(i + 1), block);
    EXPECT_EQ(layout->ToRemote(*block), i + 1);
  }
  EXPECT_FALSE(layout->ToLocal(0));
  EXPECT_FALSE(layout->ToLocal(10));
  EXPECT_FALSE(layout->ToRemote(MakeBlockId(3, 1)));
  EXPECT_FALSE(layout->ToRemote(MakeBlockId(8, 0)));
  EXPECT_FALSE(layout->ToRemote(MakeBlockId(8, 5)));
}

TEST(DeviceLayout, AllPositionsSurviveEncodingAndRepartition) {
  auto source = DeviceLayout::Create({{3, 30}});
  auto target = DeviceLayout::Create({{7, 15, 3}, {8, 8}, {9, 9}});
  ASSERT_TRUE(source.ok());
  ASSERT_TRUE(target.ok());
  ASSERT_EQ(source->size(), target->size());
  auto loaded = DeviceLayout::Decode(target->Encode());
  ASSERT_TRUE(loaded.ok());
  EXPECT_EQ(loaded->Encode(), target->Encode());
  const unsigned first_round[] = {7, 8, 7, 9, 7};
  for (unsigned i = 0; i < source->size(); ++i) {
    auto id = source->ToRemote(MakeBlockId(3, i + 1));
    ASSERT_TRUE(id);
    auto physical = loaded->ToLocal(*id);
    ASSERT_TRUE(physical);
    if (i < 5) EXPECT_EQ(DeviceIdForBlock(*physical), first_round[i]);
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
        std::vector<bool> seen(layout->size() + 1);
        for (auto d : disks) {
          for (unsigned slot = DataBlockBegin(d.capacity_blocks);
               slot < d.capacity_blocks; ++slot) {
            auto physical = MakeBlockId(d.device_id, slot);
            auto id = layout->ToRemote(physical);
            ASSERT_TRUE(id);
            ASSERT_GE(*id, 1u);
            ASSERT_LE(*id, layout->size());
            ASSERT_FALSE(seen[*id]);
            seen[*id] = true;
            EXPECT_EQ(layout->ToLocal(*id), physical);
          }
        }
      }
    }
  }
}

TEST(DeviceLayout, RemoteIdsCanExceed32Bits) {
  std::vector<LayoutDevice> disks;
  for (unsigned id = 0; id < 40; ++id)
    disks.push_back({id, storage::kLocalBlockIdLimit});
  auto layout = DeviceLayout::Create(std::move(disks));
  ASSERT_TRUE(layout.ok());
  ASSERT_GT(layout->size(), UINT32_MAX);
  for (std::uint64_t id : {std::uint64_t{1} << 32, layout->size()}) {
    auto physical = layout->ToLocal(id);
    ASSERT_TRUE(physical);
    EXPECT_EQ(layout->ToRemote(*physical), id);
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
  EXPECT_EQ(layout->ToLocal(1),
            MakeBlockId(4, DataBlockBegin(storage::kLocalBlockIdLimit)));
  EXPECT_EQ(layout->ToRemote(MakeBlockId(4, storage::kLocalBlockIdLimit - 1)),
            layout->size());
  auto encoded = layout->Encode();
  encoded.pop_back();
  EXPECT_FALSE(DeviceLayout::Decode(encoded).ok());
  EXPECT_FALSE(DeviceLayout::Decode("old opaque layout").ok());
}
}  // namespace
}  // namespace lavik::object_store
