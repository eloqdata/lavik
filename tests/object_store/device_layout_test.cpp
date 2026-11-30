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
    auto block = layout->ToLocal(i);
    ASSERT_TRUE(block);
    EXPECT_EQ(DeviceIdForBlock(*block), expected[i]);
    EXPECT_EQ(explicit_equal->ToLocal(i), block);
    EXPECT_EQ(layout->ToRemote(*block), i);
  }
  EXPECT_FALSE(layout->ToLocal(layout->size()));
  EXPECT_FALSE(layout->ToLocal(UINT64_MAX));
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
  const unsigned first_two_rounds[] = {7, 8, 7, 9, 7, 7, 8, 7, 9, 7};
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
        std::vector<bool> seen(layout->size());
        for (auto d : disks) {
          for (unsigned slot = DataBlockBegin(d.capacity_blocks);
               slot < d.capacity_blocks; ++slot) {
            auto physical = MakeBlockId(d.device_id, slot);
            auto id = layout->ToRemote(physical);
            ASSERT_TRUE(id);
            ASSERT_LT(*id, layout->size());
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
  for (std::uint64_t id : {std::uint64_t{1} << 32, layout->size() - 1}) {
    auto physical = layout->ToLocal(id);
    ASSERT_TRUE(physical);
    EXPECT_EQ(layout->ToRemote(*physical), id);
  }
}

TEST(DeviceLayout, PublishedV1KeysKeepTheirOriginalNames) {
  const std::string old_bytes =
      "lavik-layout-v1\n2369135409\n7 15 3\n8 8 1\n9 9 1\n";
  auto old = DeviceLayout::Decode(old_bytes);
  auto current = DeviceLayout::Create({{7, 15, 3}, {8, 8}, {9, 9}});
  ASSERT_TRUE(old.ok());
  ASSERT_TRUE(current.ok());
  EXPECT_EQ(old->Encode(), old_bytes);
  EXPECT_EQ(current->first_remote_id(), 0u);
  EXPECT_EQ(old->first_remote_id(), 1u);
  EXPECT_FALSE(old->ToLocal(0));
  for (std::uint64_t id = 0; id < current->size(); ++id) {
    auto physical = current->ToLocal(id);
    ASSERT_TRUE(physical);
    EXPECT_EQ(old->ToLocal(id + 1), physical);
    EXPECT_EQ(old->ToRemote(*physical), id + 1);
  }
  auto mislabeled = current->Encode();
  ASSERT_TRUE(mislabeled.starts_with("lavik-layout-v2"));
  mislabeled.replace(0, sizeof("lavik-layout-v2") - 1, "lavik-layout-v1");
  EXPECT_FALSE(DeviceLayout::Decode(mislabeled).ok());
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
}
}  // namespace
}  // namespace lavik::object_store
