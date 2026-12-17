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

#include "lavik/storage/detail/grouped/collection.h"

#include <algorithm>
#include <bit>
#include <limits>
#include <map>
#include <string>
#include <type_traits>
#include <vector>

#include "../support/ordered_v1.h"
#include "gtest/gtest.h"
#include "member_directory_fixture.h"

namespace lavik::storage {
namespace {

OrderedGroupSnapshot Page(
    std::uint64_t id = 1, std::size_t count = 3,
    OrderedCollectionKind kind = OrderedCollectionKind::kList) {
  OrderedGroupSnapshot page{.kind_ = kind, .incarnation_ = 17, .id_ = id};
  for (std::size_t i = 0; i < count; ++i) {
    page.entries_.push_back({.value_ = "item-" + std::to_string(i),
                             .score_ = kind == OrderedCollectionKind::kList
                                           ? 0
                                           : static_cast<double>(i)});
  }
  return page;
}

OrderedCollectionRoot Root(const std::vector<OrderedGroupSnapshot>& pages,
                           std::uint64_t next_id) {
  OrderedCollectionRoot root{
      .kind_ = pages.front().kind_,
      .incarnation_ = pages.front().incarnation_,
      .first_group_ = pages.front().id_,
      .last_group_ = pages.back().id_,
      .next_group_id_ = next_id,
      .group_count_ = static_cast<std::uint32_t>(pages.size())};
  for (const auto& page : pages) root.item_count_ += page.entries_.size();
  if (root.kind_ == OrderedCollectionKind::kSortedSet) {
    root.revision_ = 1;
    root.member_index_ = grouped_test::MemberRoot(root);
  }
  return root;
}

std::vector<RecoveredOrderedGroup> Candidates(
    const std::vector<OrderedGroupSnapshot>& pages, std::uint64_t seq = 1,
    std::uint64_t txid = 0) {
  std::vector<RecoveredOrderedGroup> result;
  for (const auto& page : pages) {
    result.push_back(
        {{.incarnation_ = page.incarnation_,
          .id_ = page.id_,
          .previous_ = page.previous_,
          .next_ = page.next_,
          .sequence_ = seq,
          .lsn_ = seq,
          .item_count_ = page.entries_.size(),
          .record_token_ = page.id_,
          .retired_ = page.retired_,
          .min_score_ =
              page.entries_.empty() ? 0 : page.entries_.front().score_,
          .max_score_ =
              page.entries_.empty() ? 0 : page.entries_.back().score_},
         txid,
         0});
  }
  return result;
}

std::vector<LoadedOrderedGroup> Loaded(
    const std::vector<OrderedGroupSnapshot>& pages, std::uint64_t seq = 1) {
  std::vector<LoadedOrderedGroup> result;
  for (const auto& page : pages) result.push_back({seq, page});
  return result;
}

OrderedCollectionRoot StringRoot(std::uint64_t bytes) {
  const auto groups = (bytes + kStringGroupBytes - 1) / kStringGroupBytes;
  return {.kind_ = OrderedCollectionKind::kString,
          .incarnation_ = 17,
          .item_count_ = bytes,
          .first_group_ = 1,
          .last_group_ = groups,
          .next_group_id_ = groups + 1,
          .group_count_ = static_cast<std::uint32_t>(groups),
          .revision_ = 1};
}

std::vector<RecoveredOrderedGroup> StringCandidates(
    const OrderedCollectionRoot& root, std::uint64_t revision = 1) {
  std::vector<RecoveredOrderedGroup> records;
  for (std::uint64_t id = 1; id <= root.group_count_; ++id) {
    const auto bytes = std::min<std::uint64_t>(
        kStringGroupBytes, root.item_count_ - (id - 1) * kStringGroupBytes);
    records.push_back({{.incarnation_ = root.incarnation_,
                        .id_ = id,
                        .previous_ = id - 1,
                        .next_ = id == root.group_count_ ? 0 : id + 1,
                        .sequence_ = revision,
                        .lsn_ = revision,
                        .item_count_ = bytes,
                        .encoded_bytes_ = kOrderedGroupHeaderBytes + bytes,
                        .record_token_ = id}});
  }
  return records;
}

std::vector<OrderedCollectionEntry> Materialize(
    const OrderedGroupDirectory& directory,
    const std::vector<OrderedGroupSnapshot>& before,
    const std::vector<OrderedGroupSnapshot>& writes) {
  std::map<std::uint64_t, const OrderedGroupSnapshot*> pages;
  for (const auto& page : before) pages[page.id_] = &page;
  for (const auto& page : writes) pages[page.id_] = &page;
  std::vector<OrderedCollectionEntry> result;
  for (const auto& group : directory.groups()) {
    const auto& entries = pages.at(group.id_)->entries_;
    result.insert(result.end(), entries.begin(), entries.end());
  }
  return result;
}

TEST(GroupedCollectionTest, RootAndPageRoundTripBothKinds) {
  for (auto kind :
       {OrderedCollectionKind::kList, OrderedCollectionKind::kSortedSet}) {
    auto page = Page(1, 3, kind);
    auto root = Root({page}, 2);
    auto encoded_root = EncodeOrderedCollectionRoot(root);
    ASSERT_TRUE(encoded_root.ok()) << encoded_root.status();
    auto decoded_root = DecodeOrderedCollectionRoot(*encoded_root);
    ASSERT_TRUE(decoded_root.ok()) << decoded_root.status();
    EXPECT_EQ(*decoded_root, root);
    auto bytes = EncodeOrderedGroup(page);
    ASSERT_TRUE(bytes.ok()) << bytes.status();
    auto decoded = DecodeOrderedGroup(*bytes);
    ASSERT_TRUE(decoded.ok()) << decoded.status();
    EXPECT_EQ(decoded->entries_, page.entries_);
    EXPECT_EQ(decoded->kind_, kind);
    EXPECT_EQ(decoded->incarnation_, page.incarnation_);
    EXPECT_EQ(decoded->id_, 1);
    EXPECT_EQ(decoded->previous_, 0);
    EXPECT_EQ(decoded->next_, 0);
    EXPECT_FALSE(decoded->retired_);
  }
}

TEST(GroupedCollectionTest, ListRangeOwnsOnlySelectedValues) {
  auto page = Page();
  page.entries_ = {{.value_ = ""},
                   {.value_ = std::string("a\0b", 3)},
                   {.value_ = std::string(8192, 'x')}};
  auto encoded = EncodeOrderedGroup(page);
  ASSERT_TRUE(encoded.ok());
  for (std::size_t first = 0; first <= page.entries_.size(); ++first) {
    for (std::size_t count = 0; count <= page.entries_.size() - first;
         ++count) {
      auto values = DecodeOrderedListRange(*encoded, first, count);
      ASSERT_TRUE(values.ok()) << values.status();
      ASSERT_EQ(values->size(), count);
      for (std::size_t i = 0; i < count; ++i)
        EXPECT_EQ((*values)[i], page.entries_[first + i].value_);
    }
  }
  auto values = DecodeOrderedListRange(*encoded, 1, 1);
  ASSERT_TRUE(values.ok());
  encoded->assign(encoded->size(), '\xff');
  EXPECT_EQ(values->front(), page.entries_[1].value_);
}

TEST(GroupedCollectionTest, SortedSetViewsBorrowBinaryMembersAndKeepScores) {
  auto page = Page(1, 0, OrderedCollectionKind::kSortedSet);
  page.entries_ = {
      {"", -std::numeric_limits<double>::infinity()},
      {std::string("a\0b", 3), -0.0},
      {std::string("a\0c", 3), 0.0},
      {std::string(8192, 'z'), std::numeric_limits<double>::infinity()}};
  auto encoded = EncodeOrderedGroup(page);
  ASSERT_TRUE(encoded.ok());
  auto views = DecodeSortedSetGroupViews(*encoded);
  ASSERT_TRUE(views.ok()) << views.status();
  ASSERT_EQ(views->size(), page.entries_.size());
  std::size_t offset = kOrderedGroupHeaderBytes;
  for (std::size_t i = 0; i < views->size(); ++i) {
    EXPECT_EQ((*views)[i].value_, page.entries_[i].value_);
    EXPECT_EQ((*views)[i].value_.data(), encoded->data() + offset);
    EXPECT_EQ(std::bit_cast<std::uint64_t>((*views)[i].score_),
              std::bit_cast<std::uint64_t>(page.entries_[i].score_));
    offset += (*views)[i].value_.size();
  }
}

TEST(GroupedCollectionTest, SortedSetDecodersShareCorruptionChecks) {
  auto page = Page(1, 3, OrderedCollectionKind::kSortedSet);
  auto encoded = EncodeOrderedGroup(page);
  ASSERT_TRUE(encoded.ok());
  // All three entry points share corrupt inputs; the encoded owner always
  // verifies uniqueness, while full decode and borrowed views offer both
  // policies.
  for (std::size_t i = 0; i < encoded->size(); ++i) {
    for (const unsigned mask : {1u, 0x80u, 0xffu}) {
      auto bad = *encoded;
      bad[i] ^= static_cast<char>(mask);
      SCOPED_TRACE(testing::Message() << i << ":" << mask);
      const auto encoded_page = DecodeEncodedSortedSetGroup(bad);
      for (auto validation : {SortedSetMemberValidation::kVerifyUnique,
                              SortedSetMemberValidation::kTrustStored}) {
        auto owned = DecodeOrderedGroup(bad, validation);
        auto views = DecodeSortedSetGroupViews(bad, validation);
        EXPECT_EQ(owned.ok(), views.ok());
        if (validation == SortedSetMemberValidation::kVerifyUnique)
          EXPECT_EQ(owned.ok(), encoded_page.ok());
      }
    }
    EXPECT_FALSE(DecodeSortedSetGroupViews(encoded->substr(0, i)).ok());
    EXPECT_FALSE(DecodeEncodedSortedSetGroup(encoded->substr(0, i)).ok());
  }
  auto duplicate = *encoded;
  // Different scores can order duplicate member names correctly; uniqueness
  // must still reject a repeated, non-adjacent member.
  duplicate.replace(duplicate.find("item-2"), 6, "item-0");
  EXPECT_TRUE(absl::IsDataLoss(DecodeSortedSetGroupViews(duplicate).status()));
  EXPECT_TRUE(
      absl::IsDataLoss(DecodeEncodedSortedSetGroup(duplicate).status()));
  auto nan = *encoded;
  const auto bits =
      std::bit_cast<std::uint64_t>(std::numeric_limits<double>::quiet_NaN());
  for (unsigned i = 0; i < 8; ++i)
    nan[encoded->size() - (page.entries_.size() * 12 + 4) + i] =
        static_cast<char>(bits >> (8 * i));
  EXPECT_TRUE(absl::IsDataLoss(DecodeSortedSetGroupViews(nan).status()));
  page.entries_.clear();
  page.retired_ = true;
  auto retired = EncodeOrderedGroup(page);
  ASSERT_TRUE(retired.ok());
  EXPECT_FALSE(DecodeSortedSetGroupViews(*retired).ok());
  auto list = EncodeOrderedGroup(Page());
  ASSERT_TRUE(list.ok());
  EXPECT_FALSE(DecodeSortedSetGroupViews(*list).ok());
  EXPECT_FALSE(DecodeEncodedSortedSetGroup(*list).ok());
}

TEST(GroupedCollectionTest, EncodedSortedSetPageOwnsBytesAcrossCopyAndMove) {
  auto original = Page(7, 40, OrderedCollectionKind::kSortedSet);
  original.previous_ = 3;
  original.next_ = 9;
  for (auto& entry : original.entries_) entry.value_.append(32, '\0');
  auto wire = EncodeOrderedGroup(original);
  ASSERT_TRUE(wire.ok());
  auto decoded = DecodeEncodedSortedSetGroup(*wire);
  ASSERT_TRUE(decoded.ok()) << decoded.status();
  EXPECT_TRUE(decoded->entries_.empty());
  ASSERT_TRUE(decoded->encoded_sorted_set_);
  auto copied = *decoded;
  auto moved = std::move(copied);
  decoded = absl::DataLossError("release first owner");
  wire->assign(wire->size(), 'x');
  EXPECT_EQ(OrderedGroupSize(moved), original.entries_.size());
  auto encoder = OrderedGroupEncoder::Create(moved);
  ASSERT_TRUE(encoder.ok());
  ASSERT_TRUE(encoder->Next());  // The regenerated envelope.
  auto body = encoder->Next();
  ASSERT_TRUE(body);
  EXPECT_EQ(body->data(), moved.encoded_sorted_set_->bytes().data());
  EXPECT_FALSE(encoder->Next());  // The complete body is one borrowed span.
  auto roundtrip = EncodeOrderedGroup(moved);
  ASSERT_TRUE(roundtrip.ok());
  EXPECT_EQ(*roundtrip, *EncodeOrderedGroup(original));
  MaterializeOrderedGroupEntries(moved);
  EXPECT_FALSE(moved.encoded_sorted_set_);
  EXPECT_EQ(moved.entries_, original.entries_);
  auto ambiguous = *DecodeEncodedSortedSetGroup(*roundtrip);
  ambiguous.entries_.push_back({"unvalidated", 0});
  EXPECT_FALSE(OrderedGroupEncoder::Create(ambiguous).ok());
}

TEST(GroupedCollectionTest, EncodedV1SortedSetStreamsV2WithoutMaterializing) {
  auto original = Page(7, 0, OrderedCollectionKind::kSortedSet);
  original.previous_ = 3;
  original.next_ = 9;
  original.entries_ = {
      {"", -std::numeric_limits<double>::infinity()},
      {std::string("a\0", 2), -0.0},
      {std::string(128 * 1024, 'z'), std::numeric_limits<double>::infinity()}};
  const auto wire = test::EncodeOrderedGroupV1(original);
  ASSERT_TRUE(wire.ok());
  const auto source = DecodeEncodedSortedSetGroup(*wire);
  ASSERT_TRUE(source.ok());
  ASSERT_EQ(source->encoded_sorted_set_->version(), 1);
  const auto expected = EncodeOrderedGroup(original);
  ASSERT_TRUE(expected.ok());
  auto created = OrderedGroupEncoder::Create(*source);
  ASSERT_TRUE(created.ok());
  EXPECT_EQ(created->encoded_bytes(), wire->size() + 4);
  auto encoder = std::move(*created);
  std::string actual;
  bool borrowed = false;
  while (auto part = encoder.Next()) {
    if (part->size() == original.entries_.back().value_.size()) {
      EXPECT_EQ(part->data(),
                source->encoded_sorted_set_->entries().back().value_.data());
      borrowed = true;
    }
    actual.append(*part);
  }
  EXPECT_TRUE(borrowed);
  EXPECT_EQ(actual, *expected);
  EXPECT_EQ(actual.size(), encoder.encoded_bytes());
  EXPECT_TRUE(source->entries_.empty());
  EXPECT_EQ(source->encoded_sorted_set_->version(), 1);
  EXPECT_EQ(source->encoded_sorted_set_->bytes(),
            std::string_view(*wire).substr(kOrderedGroupHeaderBytes));
  // A link-only replacement also converts the old body, retaining identity
  // changes in the regenerated envelope rather than copying its old header.
  auto relinked = *source;
  relinked.next_ = original.next_ = 10;
  EXPECT_EQ(*EncodeOrderedGroup(relinked), *EncodeOrderedGroup(original));
}

TEST(GroupedCollectionTest, EncodedV1PointUpgradeAccountsForEndOffset) {
  const auto wire =
      test::EncodeOrderedGroupV1(Page(1, 1, OrderedCollectionKind::kSortedSet));
  ASSERT_TRUE(wire.ok());
  const auto source = DecodeEncodedSortedSetGroup(*wire);
  ASSERT_TRUE(source.ok());
  auto too_small =
      EditEncodedSortedSetGroup(*source, "item-0", 0, 1, wire->size());
  ASSERT_TRUE(too_small.ok());
  EXPECT_FALSE(*too_small);
  auto fits =
      EditEncodedSortedSetGroup(*source, "item-0", 0, 1, wire->size() + 4);
  ASSERT_TRUE(fits.ok());
  ASSERT_TRUE(*fits);
  ASSERT_EQ((*fits)->encoded_sorted_set_->version(), 2);
  auto encoded = EncodeOrderedGroup(**fits);
  ASSERT_TRUE(encoded.ok());
  EXPECT_EQ(encoded->size(), wire->size() + 4);
  EXPECT_EQ(source->encoded_sorted_set_->version(), 1);
}

TEST(GroupedCollectionTest, EncodedSortedSetPointEditsMatchOwnedImages) {
  auto original = Page(7, 40, OrderedCollectionKind::kSortedSet);
  original.previous_ = 3;
  original.next_ = 9;
  for (auto& entry : original.entries_) entry.value_.append(32, '\0');
  for (bool v1 : {false, true}) {
    auto encode = [v1](const OrderedGroupSnapshot& page) {
      return v1 ? test::EncodeOrderedGroupV1(page) : EncodeOrderedGroup(page);
    };
    const auto wire = encode(original);
    ASSERT_TRUE(wire.ok());
    const auto decoded = DecodeEncodedSortedSetGroup(*wire);
    ASSERT_TRUE(decoded.ok());
    for (std::size_t index = 0; index < original.entries_.size(); ++index) {
      for (const double score :
           {-std::numeric_limits<double>::infinity(), -0.0, 0.0, 4.0, 19.25,
            39.0, std::numeric_limits<double>::infinity()}) {
        auto expected = original;
        const auto before = expected.entries_[index].score_;
        const auto member = expected.entries_[index].value_;
        expected.entries_[index].score_ = score;
        std::sort(expected.entries_.begin(), expected.entries_.end(),
                  OrderedEntryLess);
        auto edited =
            EditEncodedSortedSetGroup(*decoded, member, before, score);
        ASSERT_TRUE(edited.ok()) << edited.status();
        ASSERT_TRUE(*edited);
        EXPECT_TRUE((*edited)->entries_.empty());
        ASSERT_TRUE((*edited)->encoded_sorted_set_);
        EXPECT_EQ((*edited)->encoded_sorted_set_->version(), 2);
        EXPECT_EQ(*EncodeOrderedGroup(**edited), *EncodeOrderedGroup(expected));
      }
      auto expected = original;
      const auto member = expected.entries_[index].value_;
      const auto score = expected.entries_[index].score_;
      expected.entries_.erase(expected.entries_.begin() + index);
      auto erased =
          EditEncodedSortedSetGroup(*decoded, member, score, std::nullopt);
      ASSERT_TRUE(erased.ok());
      ASSERT_TRUE(*erased);
      EXPECT_EQ(*EncodeOrderedGroup(**erased), *EncodeOrderedGroup(expected));
      auto restored =
          EditEncodedSortedSetGroup(**erased, member, std::nullopt, score);
      ASSERT_TRUE(restored.ok());
      ASSERT_TRUE(*restored);
      EXPECT_EQ(*EncodeOrderedGroup(**restored), *EncodeOrderedGroup(original));
      auto resolved = EditEncodedSortedSetGroup(
          **erased, member, std::nullopt, score, kCollectionGroupTargetBytes,
          SortedSetMemberAbsence::kVerified);
      ASSERT_TRUE(resolved.ok());
      ASSERT_TRUE(*resolved);
      EXPECT_EQ(*EncodeOrderedGroup(**resolved), *EncodeOrderedGroup(original));
    }
    // The immutable predecessor must survive every candidate edit unchanged.
    EXPECT_EQ(decoded->encoded_sorted_set_->bytes(),
              std::string_view(*wire).substr(kOrderedGroupHeaderBytes));
    EXPECT_EQ(*EncodeOrderedGroup(*decoded), *EncodeOrderedGroup(original));
  }
}

TEST(GroupedCollectionTest, EncodedSortedSetPointRejectsBadEditsAndFallsBack) {
  const auto wire =
      EncodeOrderedGroup(Page(1, 3, OrderedCollectionKind::kSortedSet));
  ASSERT_TRUE(wire.ok());
  const auto page = DecodeEncodedSortedSetGroup(*wire);
  ASSERT_TRUE(page.ok());
  EXPECT_FALSE(
      EditEncodedSortedSetGroup(*page, "item-0", std::nullopt, 10).ok());
  EXPECT_FALSE(EditEncodedSortedSetGroup(*page, "item-0", 9, 10).ok());
  EXPECT_FALSE(EditEncodedSortedSetGroup(*page, "missing", 0, 10).ok());
  EXPECT_FALSE(EditEncodedSortedSetGroup(*page, "missing", 0, 10,
                                         kCollectionGroupTargetBytes,
                                         SortedSetMemberAbsence::kVerified)
                   .ok());
  EXPECT_FALSE(
      EditEncodedSortedSetGroup(*page, "missing", std::nullopt, std::nullopt)
          .ok());
  EXPECT_FALSE(EditEncodedSortedSetGroup(
                   *page, "item-0", 0, std::numeric_limits<double>::quiet_NaN())
                   .ok());
  auto overflow =
      EditEncodedSortedSetGroup(*page, "new", std::nullopt, 10, wire->size());
  ASSERT_TRUE(overflow.ok());
  EXPECT_FALSE(*overflow);
  auto single_wire =
      EncodeOrderedGroup(Page(1, 1, OrderedCollectionKind::kSortedSet));
  ASSERT_TRUE(single_wire.ok());
  auto single = DecodeEncodedSortedSetGroup(*single_wire);
  ASSERT_TRUE(single.ok());
  auto empty = EditEncodedSortedSetGroup(*single, "item-0", 0, std::nullopt);
  ASSERT_TRUE(empty.ok());
  EXPECT_FALSE(*empty);
  auto invalid = *page;
  invalid.retired_ = true;
  EXPECT_FALSE(OrderedGroupEncoder::Create(invalid).ok());
  invalid = *page;
  invalid.kind_ = OrderedCollectionKind::kList;
  EXPECT_FALSE(OrderedGroupEncoder::Create(invalid).ok());
  invalid = *page;
  invalid.next_ = invalid.id_;
  EXPECT_FALSE(OrderedGroupEncoder::Create(invalid).ok());
  EXPECT_EQ(*EncodeOrderedGroup(*page), *wire);
}

TEST(GroupedCollectionTest, SortedSetStoredReadsTrustMemberUniqueness) {
  auto page = Page(1, 3, OrderedCollectionKind::kSortedSet);
  auto encoded = EncodeOrderedGroup(page);
  ASSERT_TRUE(encoded.ok());
  // Distinct scores preserve ordering even when a member is repeated. Writers
  // reject this input; only explicit stored reads skip the hash-set check.
  page.entries_.back().value_ = page.entries_.front().value_;
  EXPECT_FALSE(EncodeOrderedGroup(page).ok());
  encoded->replace(encoded->find("item-2"), 6, "item-0");
  EXPECT_TRUE(absl::IsDataLoss(DecodeOrderedGroup(*encoded).status()));
  EXPECT_TRUE(absl::IsDataLoss(DecodeSortedSetGroupViews(*encoded).status()));

  constexpr auto trusted = SortedSetMemberValidation::kTrustStored;
  auto owned = DecodeOrderedGroup(*encoded, trusted);
  ASSERT_TRUE(owned.ok()) << owned.status();
  EXPECT_EQ(owned->entries_, page.entries_);
  auto views = DecodeSortedSetGroupViews(*encoded, trusted);
  ASSERT_TRUE(views.ok()) << views.status();
  ASSERT_EQ(views->size(), page.entries_.size());
  for (std::size_t i = 0; i < views->size(); ++i) {
    EXPECT_EQ((*views)[i].value_, page.entries_[i].value_);
    EXPECT_EQ((*views)[i].score_, page.entries_[i].score_);
  }
}

TEST(GroupedCollectionTest, SortedSetStoredReadsKeepStructuralValidationV1) {
  auto encoded =
      test::EncodeOrderedGroupV1(Page(1, 3, OrderedCollectionKind::kSortedSet));
  ASSERT_TRUE(encoded.ok());
  const auto rejected = [](const std::string& bytes) {
    for (auto validation : {SortedSetMemberValidation::kVerifyUnique,
                            SortedSetMemberValidation::kTrustStored}) {
      EXPECT_TRUE(
          absl::IsDataLoss(DecodeOrderedGroup(bytes, validation).status()));
      EXPECT_TRUE(absl::IsDataLoss(
          DecodeSortedSetGroupViews(bytes, validation).status()));
    }
  };
  const auto set_score = [](std::string* bytes, std::size_t offset,
                            double score) {
    const auto bits = std::bit_cast<std::uint64_t>(score);
    for (unsigned i = 0; i < 8; ++i)
      (*bytes)[offset + 4 + i] = static_cast<char>(bits >> (8 * i));
  };
  auto bad = *encoded;
  bad.pop_back();
  rejected(bad);
  bad = *encoded;
  bad[kOrderedGroupHeaderBytes] = static_cast<char>(0xff);
  rejected(bad);
  bad = *encoded;
  set_score(&bad, kOrderedGroupHeaderBytes,
            std::numeric_limits<double>::quiet_NaN());
  rejected(bad);
  bad = *encoded;
  set_score(&bad, kOrderedGroupHeaderBytes, 4);
  rejected(bad);
  bad = *encoded;
  bad.replace(bad.find("item-1"), 6, "item-0");
  set_score(&bad, kOrderedGroupHeaderBytes + kOrderedEntryHeaderBytes + 6, 0);
  rejected(bad);
  bad = *encoded;
  std::fill_n(bad.begin() + 24, 8, '\0');
  rejected(bad);
}

TEST(GroupedCollectionTest, StringAndStreamHaveDistinctDurableKinds) {
  for (const auto kind :
       {OrderedCollectionKind::kStream, OrderedCollectionKind::kString}) {
    OrderedCollectionRoot root{.kind_ = kind,
                               .incarnation_ = 17,
                               .item_count_ = 4,
                               .first_group_ = 1,
                               .last_group_ = 1,
                               .next_group_id_ = 2,
                               .group_count_ = 1};
    const bool stream = kind == OrderedCollectionKind::kStream;
    if (stream) root.stream_length_ = 0;
    auto encoded = EncodeOrderedCollectionRoot(root);
    ASSERT_TRUE(encoded.ok()) << encoded.status();
    EXPECT_EQ(static_cast<unsigned char>((*encoded)[12]), stream ? 3 : 4);
    auto decoded = DecodeOrderedCollectionRoot(*encoded);
    ASSERT_TRUE(decoded.ok()) << decoded.status();
    EXPECT_EQ(*decoded, root);
    EXPECT_EQ(OrderedKind(OrderedValueType(kind)), kind);
    // Stream requires its length extension; raw String roots must not acquire
    // that interpretation merely because a kind byte is changed.
    (*encoded)[12] = static_cast<char>(stream ? OrderedCollectionKind::kString
                                              : OrderedCollectionKind::kStream);
    EXPECT_FALSE(DecodeOrderedCollectionRoot(*encoded).ok());
  }
}

TEST(GroupedCollectionTest, StringSegmentBoundariesDoNotOrderPayloadBytes) {
  OrderedGroupSnapshot left{
      .kind_ = OrderedCollectionKind::kString,
      .incarnation_ = 17,
      .id_ = 1,
      .next_ = 2,
      .entries_ = {{.value_ = std::string(kStringGroupBytes, 'z')}}};
  auto right = left;
  right.id_ = 2;
  right.previous_ = 1;
  right.next_ = 0;
  // Fixed segments are ordered by position, not by their arbitrary bytes.
  EXPECT_TRUE(ValidateOrderedGroupBoundary(left, right).ok());
  right.entries_.front().value_.assign(kStringGroupBytes, 'a');
  EXPECT_TRUE(ValidateOrderedGroupBoundary(left, right).ok());
  right.previous_ = 0;
  EXPECT_FALSE(ValidateOrderedGroupBoundary(left, right).ok());
}

TEST(GroupedCollectionTest, SortedSetRebalancePreservesOrderAndActiveIds) {
  // Sweep both directions, empty afterimages and mixed member sizes. The
  // two physical pages must remain independently encodable after a move.
  for (std::size_t old_cut = 0; old_cut <= 14; ++old_cut) {
    for (const bool mixed : {false, true}) {
      auto left = Page(11, 0, OrderedCollectionKind::kSortedSet);
      auto right = Page(42, 0, OrderedCollectionKind::kSortedSet);
      left.previous_ = 7;
      left.next_ = 42;
      right.previous_ = 11;
      right.next_ = 99;
      std::vector<OrderedCollectionEntry> all;
      for (std::size_t i = 0; i < 14; ++i) {
        all.push_back({std::string(mixed ? 700 + 37 * i : 1024, 'a' + i),
                       static_cast<double>(i)});
        (i < old_cut ? left.entries_ : right.entries_).push_back(all.back());
      }
      auto balanced = RebalanceSortedSetGroupPair(left, right);
      ASSERT_TRUE(balanced.ok()) << balanced.status();
      EXPECT_EQ(left.id_, 11);
      EXPECT_EQ(left.previous_, 7);
      EXPECT_EQ(left.next_, 42);
      EXPECT_EQ(right.id_, 42);
      EXPECT_EQ(right.previous_, 11);
      EXPECT_EQ(right.next_, 99);
      auto actual = left.entries_;
      actual.insert(actual.end(), right.entries_.begin(), right.entries_.end());
      EXPECT_EQ(actual, all);
      auto encoded_left = EncodeOrderedGroup(left);
      auto encoded_right = EncodeOrderedGroup(right);
      ASSERT_TRUE(encoded_left.ok()) << encoded_left.status();
      ASSERT_TRUE(encoded_right.ok()) << encoded_right.status();
      EXPECT_LE(encoded_left->size(), kCollectionGroupTargetBytes);
      EXPECT_LE(encoded_right->size(), kCollectionGroupTargetBytes);
      EXPECT_EQ(DecodeOrderedGroup(*encoded_left)->entries_, left.entries_);
      EXPECT_EQ(DecodeOrderedGroup(*encoded_right)->entries_, right.entries_);
      if (!mixed) EXPECT_EQ(*balanced, old_cut != 7);
    }
  }
}

TEST(GroupedCollectionTest, SortedSetRebalanceFallbackDoesNotMutatePages) {
  auto left = Page(1, 0, OrderedCollectionKind::kSortedSet);
  auto right = Page(2, 0, OrderedCollectionKind::kSortedSet);
  left.next_ = 2;
  right.previous_ = 1;
  for (std::size_t i = 0; i < 16; ++i)
    (i < 6 ? left.entries_ : right.entries_)
        .push_back({std::string(1024, 'a' + i), static_cast<double>(i)});
  const auto before_left = left.entries_;
  const auto before_right = right.entries_;
  auto balanced = RebalanceSortedSetGroupPair(left, right);
  ASSERT_TRUE(balanced.ok());
  EXPECT_FALSE(*balanced);
  EXPECT_EQ(left.entries_, before_left);
  EXPECT_EQ(right.entries_, before_right);
  right.entries_.resize(1);
  right.entries_[0].value_.assign(kCollectionGroupTargetBytes * 2, 'x');
  const auto oversized = right.entries_;
  balanced = RebalanceSortedSetGroupPair(left, right);
  ASSERT_TRUE(balanced.ok());
  EXPECT_FALSE(*balanced);
  EXPECT_EQ(right.entries_, oversized);
  EXPECT_EQ(left.entries_, before_left);
  right.previous_ = 0;
  EXPECT_FALSE(RebalanceSortedSetGroupPair(left, right).ok());
}

TEST(GroupedCollectionTest, SortedSetRebalanceRejectsInvalidOrdering) {
  auto left = Page(1, 1, OrderedCollectionKind::kSortedSet);
  auto right = Page(2, 0, OrderedCollectionKind::kSortedSet);
  left.next_ = 2;
  right.previous_ = 1;
  for (unsigned i = 0; i < 8; ++i)
    right.entries_.push_back({std::string(1024, 'a' + i), double(i)});
  left.entries_[0] = {std::string(1024, 'z'), 100};
  const auto before_left = left.entries_;
  const auto before_right = right.entries_;
  EXPECT_FALSE(RebalanceSortedSetGroupPair(left, right).ok());
  EXPECT_EQ(left.entries_, before_left);
  EXPECT_EQ(right.entries_, before_right);
}

TEST(GroupedCollectionTest, OrderedRecoveryReleasesInputBeforeBuildingArrays) {
  const auto root = StringRoot(130 * kStringGroupBytes);
  auto records = StringCandidates(root);
  auto directory = OrderedGroupDirectory::Recover(
      root, 1, records, {}, 0, std::nullopt,
      [&] { std::vector<RecoveredOrderedGroup>().swap(records); });
  ASSERT_TRUE(directory.ok()) << directory.status();
  EXPECT_TRUE(records.empty());
  ASSERT_EQ(directory->groups().size(), root.group_count_);
  for (std::size_t i = 0; i < directory->groups().size(); ++i) {
    EXPECT_EQ(directory->groups()[i].id_, i + 1);
    EXPECT_EQ(directory->groups()[i].record_token_, i + 1);
  }
}

TEST(GroupedCollectionTest, StringSegmentsValidateLengthsAndDirectPositions) {
  OrderedGroupSnapshot first{
      .kind_ = OrderedCollectionKind::kString,
      .incarnation_ = 17,
      .id_ = 1,
      .next_ = 2,
      .entries_ = {{.value_ = std::string(kStringGroupBytes, 'a')}}};
  OrderedGroupSnapshot tail{.kind_ = OrderedCollectionKind::kString,
                            .incarnation_ = 17,
                            .id_ = 2,
                            .previous_ = 1,
                            .entries_ = {{.value_ = "tail"}}};
  auto root = Root({first, tail}, 3);
  root.item_count_ = kStringGroupBytes + 4;
  auto candidates = Candidates({first, tail});
  candidates[0].item_count_ = kStringGroupBytes;
  candidates[1].item_count_ = 4;
  auto directory = OrderedGroupDirectory::Recover(root, 1, candidates, {});
  ASSERT_TRUE(directory.ok()) << directory.status();
  EXPECT_EQ(directory->Find(1), &directory->groups()[0]);
  EXPECT_EQ(directory->Find(2), &directory->groups()[1]);
  EXPECT_EQ(directory->Find(0), nullptr);
  EXPECT_EQ(directory->Find(3), nullptr);
  auto position = directory->FindRank(kStringGroupBytes + 2);
  ASSERT_TRUE(position.has_value());
  EXPECT_EQ(position->group_index_, 1);
  EXPECT_EQ(position->offset_, 2);
  EXPECT_FALSE(directory->FindRank(root.item_count_).has_value());
  auto encoded = EncodeOrderedGroup(first);
  ASSERT_TRUE(encoded.ok()) << encoded.status();
  EXPECT_EQ(encoded->size(), kOrderedGroupHeaderBytes + kStringGroupBytes);
  auto decoded = DecodeOrderedGroup(*encoded);
  ASSERT_TRUE(decoded.ok()) << decoded.status();
  EXPECT_EQ(decoded->entries_, first.entries_);
  OrderedGroupMetadataDecoder metadata(encoded->size());
  for (std::size_t offset = 0; offset < encoded->size(); offset += 13)
    ASSERT_TRUE(
        metadata.Read(std::string_view(*encoded).substr(offset, 13)).ok());
  ASSERT_TRUE(metadata.Finish().ok());
  EXPECT_EQ(metadata.Finish()->item_count_, kStringGroupBytes);
  first.entries_[0].value_.pop_back();
  EXPECT_FALSE(EncodeOrderedGroup(first).ok());
  candidates[0].item_count_--;
  candidates[1].item_count_++;
  EXPECT_FALSE(OrderedGroupDirectory::Recover(root, 1, candidates, {}).ok());
  tail.entries_.clear();
  tail.previous_ = 0;
  tail.retired_ = true;
  EXPECT_FALSE(EncodeOrderedGroup(tail).ok());
  auto retired = EncodeOrderedGroup(Page());
  ASSERT_TRUE(retired.ok());
  (*retired)[12] = static_cast<char>(OrderedCollectionKind::kString);
  (*retired)[13] = 1;
  EXPECT_FALSE(DecodeOrderedGroup(*retired).ok());
}

TEST(GroupedCollectionTest,
     BorrowedStringSegmentsPreserveWireAndDecodeOwnership) {
  for (const auto size :
       {std::size_t{1}, std::size_t{137}, kStringGroupBytes}) {
    SCOPED_TRACE(size);
    std::string source(size, '\0');
    for (std::size_t i = 0; i < size; ++i)
      source[i] = static_cast<char>(i % 256);
    const auto expected = source;
    OrderedGroupSnapshot borrowed{.kind_ = OrderedCollectionKind::kString,
                                  .incarnation_ = 17,
                                  .id_ = 2,
                                  .previous_ = 1,
                                  .borrowed_string_ = source};
    // Plans may move before preflight, without relocating the caller's body.
    auto moved = std::move(borrowed);
    EXPECT_TRUE(moved.entries_.empty());
    EXPECT_EQ(OrderedGroupSize(moved), size);
    EXPECT_EQ(OrderedStringBytes(moved).data(), source.data());
    {
      auto encoder = OrderedGroupEncoder::Create(moved);
      ASSERT_TRUE(encoder.ok()) << encoder.status();
      auto header = encoder->Next();
      ASSERT_TRUE(header.has_value());
      EXPECT_EQ(header->size(), kOrderedGroupHeaderBytes);
      auto body = encoder->Next();
      ASSERT_TRUE(body.has_value());
      EXPECT_EQ(body->data(), source.data());
      EXPECT_EQ(*body, expected);
      EXPECT_FALSE(encoder->Next().has_value());
      EXPECT_FALSE(encoder->Next().has_value());
    }
    OrderedGroupSnapshot owned{.kind_ = OrderedCollectionKind::kString,
                               .incarnation_ = 17,
                               .id_ = 2,
                               .previous_ = 1,
                               .entries_ = {{.value_ = source}}};
    auto encoded = EncodeOrderedGroup(moved);
    ASSERT_TRUE(encoded.ok()) << encoded.status();
    auto owned_encoded = EncodeOrderedGroup(owned);
    ASSERT_TRUE(owned_encoded.ok()) << owned_encoded.status();
    EXPECT_EQ(*encoded, *owned_encoded);
    auto metadata = DecodeOrderedGroupMetadata(*encoded, encoded->size());
    ASSERT_TRUE(metadata.ok()) << metadata.status();
    EXPECT_EQ(metadata->item_count_, size);
    EXPECT_EQ(metadata->previous_, 1);
    auto decoded = DecodeOrderedGroup(*encoded);
    ASSERT_TRUE(decoded.ok()) << decoded.status();
    ASSERT_EQ(decoded->entries_.size(), 1);
    EXPECT_FALSE(decoded->borrowed_string_.has_value());
    EXPECT_NE(OrderedStringBytes(*decoded).data(), source.data());
    EXPECT_NE(OrderedStringBytes(*decoded).data(), encoded->data());
    // Decoded pages used by incremental writers own their bytes independently
    // of both the full-write request and the encoded input buffer.
    source.assign(size, 'x');
    encoded->assign(encoded->size(), 'y');
    EXPECT_EQ(OrderedStringBytes(*decoded), expected);
    decoded->entries_.front().value_.front() = 'z';
    EXPECT_EQ(source, std::string(size, 'x'));
  }
}

TEST(GroupedCollectionTest,
     BorrowedStringSegmentsRejectInvalidRepresentations) {
  const std::string source(kStringGroupBytes + 1, 'x');
  OrderedGroupSnapshot page{.kind_ = OrderedCollectionKind::kString,
                            .incarnation_ = 17,
                            .id_ = 1,
                            .borrowed_string_ = std::string_view(source).substr(
                                0, kStringGroupBytes)};
  ASSERT_TRUE(OrderedGroupEncoder::Create(page).ok());
  auto broken = page;
  broken.entries_.push_back({.value_ = "ambiguous"});
  EXPECT_FALSE(OrderedGroupEncoder::Create(broken).ok());
  for (const auto kind :
       {OrderedCollectionKind::kList, OrderedCollectionKind::kSortedSet,
        OrderedCollectionKind::kStream}) {
    broken = page;
    broken.kind_ = kind;
    EXPECT_FALSE(OrderedGroupEncoder::Create(broken).ok());
  }
  broken = page;
  broken.retired_ = true;
  EXPECT_FALSE(OrderedGroupEncoder::Create(broken).ok());
  broken = page;
  broken.borrowed_string_ = std::string_view{};
  EXPECT_FALSE(OrderedGroupEncoder::Create(broken).ok());
  broken = page;
  broken.borrowed_string_ = source;
  EXPECT_FALSE(OrderedGroupEncoder::Create(broken).ok());
  broken = page;
  broken.next_ = 2;
  ASSERT_TRUE(OrderedGroupEncoder::Create(broken).ok());
  broken.borrowed_string_ =
      std::string_view(source).substr(0, kStringGroupBytes - 1);
  EXPECT_FALSE(OrderedGroupEncoder::Create(broken).ok());
  broken = page;
  broken.previous_ = 3;
  EXPECT_FALSE(OrderedGroupEncoder::Create(broken).ok());
  broken = page;
  broken.next_ = 3;
  EXPECT_FALSE(OrderedGroupEncoder::Create(broken).ok());
}

TEST(GroupedCollectionTest, BorrowedStringSegmentsPreserveBoundaryChecks) {
  const std::string source(kStringGroupBytes, 'x');
  OrderedGroupSnapshot first{.kind_ = OrderedCollectionKind::kString,
                             .incarnation_ = 17,
                             .id_ = 1,
                             .next_ = 2,
                             .borrowed_string_ = source};
  OrderedGroupSnapshot tail{.kind_ = OrderedCollectionKind::kString,
                            .incarnation_ = 17,
                            .id_ = 2,
                            .previous_ = 1,
                            .entries_ = {{.value_ = "tail"}}};
  EXPECT_TRUE(ValidateOrderedGroupBoundary(first, tail).ok());
  first.borrowed_string_.reset();
  first.entries_.push_back({.value_ = source});
  tail.entries_.clear();
  tail.borrowed_string_ = std::string_view(source).substr(0, 4);
  EXPECT_TRUE(ValidateOrderedGroupBoundary(first, tail).ok());
  tail.borrowed_string_ = std::string_view{};
  EXPECT_FALSE(ValidateOrderedGroupBoundary(first, tail).ok());
  tail.borrowed_string_ = std::string_view(source).substr(0, 4);
  tail.previous_ = 3;
  EXPECT_FALSE(ValidateOrderedGroupBoundary(first, tail).ok());
  tail.previous_ = 1;
  tail.incarnation_ = 18;
  EXPECT_FALSE(ValidateOrderedGroupBoundary(first, tail).ok());
}

TEST(GroupedCollectionTest, StringPointUpdatesShareUntouchedDirectoryChunks) {
  auto root = StringRoot(128 * kStringGroupBytes);
  auto records = StringCandidates(root);
  auto original = OrderedGroupDirectory::Recover(root, 1, records, {});
  ASSERT_TRUE(original.ok()) << original.status();

  // Replacing distant segments must neither copy unrelated metadata chunks
  // nor modify a reader's retained predecessor.
  std::array changed{records[95], records[63]};
  for (auto& record : changed) {
    record.sequence_ = record.lsn_ = 2;
    record.record_token_ += 1000;
  }
  root.revision_ = 2;
  auto updated = original->Apply(root, 2, changed, 2);
  ASSERT_TRUE(updated.ok()) << updated.status();
  EXPECT_EQ(&updated->groups()[0], &original->groups()[0]);
  EXPECT_EQ(&updated->groups()[127], &original->groups()[127]);
  for (const std::size_t index : {63, 95}) {
    EXPECT_NE(&updated->groups()[index], &original->groups()[index]);
    EXPECT_EQ(updated->groups()[index].record_token_, index + 1001);
    EXPECT_EQ(original->groups()[index].record_token_, index + 1);
    EXPECT_EQ(original->groups()[index].sequence_, 1);
  }
  EXPECT_EQ(updated->total_group_bytes(), original->total_group_bytes());

  auto again = changed.front();
  again.sequence_ = again.lsn_ = 3;
  again.record_token_ += 1000;
  root.revision_ = 3;
  auto latest = updated->Apply(root, 3, std::span(&again, 1), 3);
  ASSERT_TRUE(latest.ok()) << latest.status();
  EXPECT_EQ(&latest->groups()[63], &updated->groups()[63]);
  EXPECT_EQ(updated->groups()[95].record_token_, 1096);
  EXPECT_EQ(latest->groups()[95].record_token_, 2096);
  records.insert(records.end(), changed.begin(), changed.end());
  records.push_back(again);
  auto recovered = OrderedGroupDirectory::Recover(root, 3, records, {});
  ASSERT_TRUE(recovered.ok()) << recovered.status();
  EXPECT_EQ(latest->total_group_bytes(), recovered->total_group_bytes());
  for (std::size_t i = 0; i < latest->groups().size(); ++i) {
    EXPECT_EQ(latest->groups()[i].record_token_,
              recovered->groups()[i].record_token_);
    EXPECT_EQ(latest->groups()[i].sequence_, recovered->groups()[i].sequence_);
    EXPECT_EQ(latest->CountBefore(i), i * kStringGroupBytes);
  }
}

TEST(GroupedCollectionTest, StringGrowthPreservesPrefixAndChecksTailBoundary) {
  for (const std::uint64_t groups : {1, 31, 32, 33, 63, 64, 65, 128}) {
    for (const auto tail_bytes : std::array<std::uint64_t, 3>{
             1, kStringGroupBytes - 1, kStringGroupBytes}) {
      const auto before_root =
          StringRoot((groups - 1) * kStringGroupBytes + tail_bytes);
      const auto before = StringCandidates(before_root);
      auto original =
          OrderedGroupDirectory::Recover(before_root, 1, before, {});
      ASSERT_TRUE(original.ok()) << original.status();
      for (const auto growth : std::array<std::uint64_t, 3>{
               1, kStringGroupBytes + 17, 2 * kStringGroupBytes}) {
        SCOPED_TRACE(::testing::Message()
                     << "groups=" << groups << " tail=" << tail_bytes
                     << " growth=" << growth);
        auto root = StringRoot(before_root.item_count_ + growth);
        root.revision_ = 2;
        auto after = StringCandidates(root, 2);
        std::vector<RecoveredOrderedGroup> changed(after.begin() + groups - 1,
                                                   after.end());
        std::reverse(changed.begin(), changed.end());
        auto updated = original->Apply(root, 2, changed, 2);
        ASSERT_TRUE(updated.ok()) << updated.status();
        for (std::size_t i = 0; i + 1 < groups; ++i) after[i] = before[i];
        auto recovered = OrderedGroupDirectory::Recover(root, 2, after, {});
        ASSERT_TRUE(recovered.ok()) << recovered.status();
        EXPECT_EQ(updated->total_group_bytes(), recovered->total_group_bytes());
        ASSERT_EQ(updated->groups().size(), root.group_count_);
        for (std::size_t i = 0; i < updated->groups().size(); ++i) {
          EXPECT_EQ(updated->groups()[i].item_count_, after[i].item_count_);
          EXPECT_EQ(updated->groups()[i].next_, after[i].next_);
          EXPECT_EQ(updated->groups()[i].previous_, after[i].previous_);
          EXPECT_EQ(updated->groups()[i].sequence_, after[i].sequence_);
        }
        if (groups > 32)
          EXPECT_EQ(&updated->groups()[0], &original->groups()[0]);
        EXPECT_EQ(original->groups().back().next_, 0);
        EXPECT_EQ(original->groups().back().item_count_, tail_bytes);
        EXPECT_EQ(original->root().item_count_, before_root.item_count_);
        auto last = updated->FindRank(root.item_count_ - 1);
        ASSERT_TRUE(last.has_value());
        EXPECT_EQ(last->group_index_, root.group_count_ - 1);
        EXPECT_EQ(last->offset_, after.back().item_count_ - 1);

        // The old tail is the last entry of this reversed mutation list.
        // Even a full old tail must acquire the next segment's link.
        changed.pop_back();
        EXPECT_TRUE(
            absl::IsDataLoss(original->Apply(root, 2, changed, 2).status()));
      }
    }
  }
}

TEST(GroupedCollectionTest,
     StringUpdatesRejectMalformedDuplicateAndMissingPages) {
  auto root = StringRoot(2 * kStringGroupBytes - 1);
  const auto records = StringCandidates(root);
  auto original = OrderedGroupDirectory::Recover(root, 1, records, {});
  ASSERT_TRUE(original.ok()) << original.status();
  root.revision_ = 2;
  auto valid = records.front();
  valid.sequence_ = valid.lsn_ = 2;
  for (unsigned fault = 0; fault < 10; ++fault) {
    auto changed = valid;
    switch (fault) {
      case 0:
        changed.id_ = 0;
        break;
      case 1:
        changed.id_ = 3;
        break;
      case 2:
        ++changed.incarnation_;
        break;
      case 3:
        changed.retired_ = true;
        break;
      case 4:
        changed.sequence_ = 1;
        break;
      case 5:
        changed.lsn_ = 0;
        break;
      case 6:
        changed.record_token_ = 0;
        break;
      case 7:
        changed.previous_ = 1;
        break;
      case 8:
        changed.next_ = 0;
        break;
      case 9:
        --changed.item_count_;
        break;
    }
    EXPECT_TRUE(absl::IsDataLoss(
        original->Apply(root, 2, std::span(&changed, 1), 2).status()))
        << fault;
  }
  const std::array duplicates{valid, valid};
  EXPECT_TRUE(
      absl::IsDataLoss(original->Apply(root, 2, duplicates, 2).status()));
  EXPECT_EQ(original->groups().front().sequence_, 1);

  root = StringRoot(4 * kStringGroupBytes + 17);
  root.revision_ = 2;
  const auto after = StringCandidates(root, 2);
  const std::array complete{after[4], after[1], after[2], after[3]};
  ASSERT_TRUE(original->Apply(root, 2, complete, 2).ok());
  // The supplied count can match the number of new IDs while still omitting
  // one of them, or replacing that gap with a duplicate new ID.
  const std::array gap{after[4], after[1], after[3]};
  EXPECT_TRUE(absl::IsDataLoss(original->Apply(root, 2, gap, 2).status()));
  const std::array duplicate_append{after[4], after[1], after[4], after[3]};
  EXPECT_TRUE(
      absl::IsDataLoss(original->Apply(root, 2, duplicate_append, 2).status()));
  auto wrong_tail = complete;
  wrong_tail.front().item_count_ = kStringGroupBytes;
  EXPECT_TRUE(
      absl::IsDataLoss(original->Apply(root, 2, wrong_tail, 2).status()));
  EXPECT_EQ(original->groups().size(), 2);
  EXPECT_EQ(original->groups().back().item_count_, kStringGroupBytes - 1);
}

TEST(GroupedCollectionTest,
     StringByteDeltasCheckFinalTotalWithoutIntermediateOverflow) {
  auto root = StringRoot(2 * kStringGroupBytes);
  auto records = StringCandidates(root);
  records[0].encoded_bytes_ = UINT64_MAX - 10;
  records[1].encoded_bytes_ = 10;
  auto original = OrderedGroupDirectory::Recover(root, 1, records, {});
  ASSERT_TRUE(original.ok()) << original.status();
  root.revision_ = 2;
  for (auto& record : records) record.sequence_ = record.lsn_ = 2;
  records[0].encoded_bytes_ = UINT64_MAX;
  records[1].encoded_bytes_ = 0;
  auto updated = original->Apply(root, 2, records, 2);
  ASSERT_TRUE(updated.ok()) << updated.status();
  EXPECT_EQ(updated->total_group_bytes(), UINT64_MAX);
  EXPECT_TRUE(absl::IsDataLoss(
      original->Apply(root, 2, std::span(records.data(), 1), 2).status()));
  records[0].encoded_bytes_ = 0;
  updated = original->Apply(root, 2, records, 2);
  ASSERT_TRUE(updated.ok()) << updated.status();
  EXPECT_EQ(updated->total_group_bytes(), 0);
  EXPECT_EQ(original->total_group_bytes(), UINT64_MAX);
}

TEST(GroupedCollectionTest, SortedSetRootChecksMemberIndexPresence) {
  auto root = Root({Page(1, 3, OrderedCollectionKind::kSortedSet)}, 2);
  root.revision_ = 9;
  root.member_index_ = GroupedHashRoot{.incarnation_ = root.incarnation_,
                                       .field_count_ = 3,
                                       .group_count_ = 1,
                                       .revision_ = 7};
  auto bytes = EncodeOrderedCollectionRoot(root);
  ASSERT_TRUE(bytes.ok()) << bytes.status();
  EXPECT_EQ(bytes->size(), kIndexedSortedSetRootBytes);
  EXPECT_EQ(bytes->substr(8, 4), std::string("\x01\0\0\0", 4));
  EXPECT_EQ((*bytes)[13], '\x01');
  auto decoded = DecodeOrderedCollectionRoot(*bytes);
  ASSERT_TRUE(decoded.ok()) << decoded.status();
  EXPECT_EQ(*decoded, root);
  for (std::size_t n = 0; n < bytes->size(); ++n)
    EXPECT_FALSE(DecodeOrderedCollectionRoot(bytes->substr(0, n)).ok()) << n;
  EXPECT_FALSE(DecodeOrderedCollectionRoot(*bytes + "x").ok());
  auto malformed = *bytes;
  malformed[8] = 2;
  EXPECT_FALSE(DecodeOrderedCollectionRoot(malformed).ok());
  for (unsigned char flag : {0, 2, 255}) {
    malformed = *bytes;
    malformed[13] = static_cast<char>(flag);
    EXPECT_FALSE(DecodeOrderedCollectionRoot(malformed).ok());
  }
  root.member_index_->field_count_ = 2;
  EXPECT_FALSE(EncodeOrderedCollectionRoot(root).ok());
  root.member_index_->field_count_ = 3;
  root.member_index_->revision_ = 10;
  EXPECT_FALSE(EncodeOrderedCollectionRoot(root).ok());
  root.member_index_->revision_ = 7;
  root.kind_ = OrderedCollectionKind::kList;
  EXPECT_FALSE(EncodeOrderedCollectionRoot(root).ok());
}

TEST(GroupedCollectionTest, MemberScoresAreExactAndRejectMalformedValues) {
  for (const double score :
       {0.0, -0.0, 0.1, -19.5, std::numeric_limits<double>::infinity(),
        -std::numeric_limits<double>::infinity()}) {
    auto bytes = EncodeSortedSetMemberScore(score);
    ASSERT_EQ(bytes.size(), 8);
    auto decoded = DecodeSortedSetMemberScore(bytes);
    ASSERT_TRUE(decoded.ok()) << decoded.status();
    EXPECT_EQ(std::bit_cast<std::uint64_t>(*decoded),
              std::bit_cast<std::uint64_t>(score));
  }
  EXPECT_FALSE(DecodeSortedSetMemberScore("1").ok());
  EXPECT_FALSE(
      DecodeSortedSetMemberScore(
          EncodeSortedSetMemberScore(std::numeric_limits<double>::quiet_NaN()))
          .ok());
  EXPECT_FALSE(IsOrderedPageId({0, 0}));
  EXPECT_FALSE(IsOrderedPageId({0, 1}));
  EXPECT_FALSE(IsOrderedPageId({std::uint64_t{1} << 63, 1}));
  EXPECT_TRUE(IsOrderedPageId({1, 0}));
}

TEST(GroupedCollectionTest,
     CodecsRejectTruncationReservedBitsAndInvalidIdentity) {
  auto page = Page();
  auto root = EncodeOrderedCollectionRoot(Root({page}, 2));
  ASSERT_TRUE(root.ok());
  for (std::size_t i = 0; i < root->size(); ++i)
    EXPECT_FALSE(DecodeOrderedCollectionRoot(root->substr(0, i)).ok());
  for (std::size_t offset : {0, 8, 12, 13, 15, 16, 48, 60, 63}) {
    auto broken = *root;
    broken[offset] = static_cast<char>(0xff);
    if (offset != 16 && offset != 48)
      EXPECT_FALSE(DecodeOrderedCollectionRoot(broken).ok()) << offset;
  }
  auto bytes = EncodeOrderedGroup(page);
  ASSERT_TRUE(bytes.ok());
  for (std::size_t i = 0; i < bytes->size(); ++i)
    EXPECT_FALSE(DecodeOrderedGroup(bytes->substr(0, i)).ok());
  EXPECT_FALSE(DecodeOrderedGroup(*bytes + "x").ok());
  for (std::size_t offset : {0, 8, 12, 13, 14, 48, 52, 56, 63}) {
    auto broken = *bytes;
    broken[offset] = static_cast<char>(0xff);
    EXPECT_FALSE(DecodeOrderedGroup(broken).ok()) << offset;
  }
  auto bad_index = *bytes;
  bad_index[bytes->size() - (page.entries_.size() + 1) * 4] = '\xff';
  EXPECT_FALSE(DecodeOrderedGroup(bad_index).ok());
  page.previous_ = page.id_;
  EXPECT_FALSE(EncodeOrderedGroup(page).ok());
  page.previous_ = 0;
  page.entries_.clear();
  EXPECT_FALSE(EncodeOrderedGroup(page).ok());
  page.retired_ = true;
  auto retirement = EncodeOrderedGroup(page);
  ASSERT_TRUE(retirement.ok());
  EXPECT_EQ(retirement->size(), kOrderedGroupHeaderBytes);
  EXPECT_TRUE(DecodeOrderedGroup(*retirement).ok());
  page.next_ = 2;
  EXPECT_FALSE(EncodeOrderedGroup(page).ok());
}

TEST(GroupedCollectionTest,
     SortedSetChecksOrderBinaryTiesNanAndDuplicateMembers) {
  auto page = Page(1, 0, OrderedCollectionKind::kSortedSet);
  page.entries_ = {{"minus", -std::numeric_limits<double>::infinity()},
                   {std::string("a\0", 2), -0.0},
                   {std::string("a\xff", 2), 0.0},
                   {"plus", std::numeric_limits<double>::infinity()}};
  EXPECT_TRUE(EncodeOrderedGroup(page).ok());
  std::swap(page.entries_[1], page.entries_[2]);
  EXPECT_FALSE(EncodeOrderedGroup(page).ok());
  std::swap(page.entries_[1], page.entries_[2]);
  page.entries_.back().score_ = std::numeric_limits<double>::quiet_NaN();
  EXPECT_FALSE(EncodeOrderedGroup(page).ok());
  page.entries_.back() = {"minus", 2};
  EXPECT_FALSE(EncodeOrderedGroup(page).ok());
  auto list = Page();
  list.entries_[0].score_ = -0.0;
  EXPECT_FALSE(EncodeOrderedGroup(list).ok());
}

TEST(GroupedCollectionTest,
     ExtentEncoderBorrowsOversizedItemAndPreservesEmptyItem) {
  auto page = Page(1, 0);
  page.entries_ = {{"", 0}, {std::string(9 * 1024 * 1024, 'x'), 0}};
  auto encoder = OrderedGroupEncoder::Create(page);
  ASSERT_TRUE(encoder.ok()) << encoder.status();
  std::string materialized;
  std::size_t empty_spans = 0;
  bool borrowed = false;
  while (auto part = encoder->Next()) {
    if (part->empty()) ++empty_spans;
    if (part->size() == page.entries_[1].value_.size()) {
      EXPECT_EQ(part->data(), page.entries_[1].value_.data());
      borrowed = true;
    }
    while (!part->empty()) {
      const auto count = std::min<std::size_t>(4093, part->size());
      materialized.append(part->substr(0, count));
      part->remove_prefix(count);
    }
  }
  EXPECT_EQ(empty_spans, 1);
  EXPECT_TRUE(borrowed);
  EXPECT_EQ(materialized.size(), encoder->encoded_bytes());
  auto encoded = EncodeOrderedGroup(page);
  ASSERT_TRUE(encoded.ok());
  EXPECT_EQ(materialized, *encoded);
  auto decoded = DecodeOrderedGroup(materialized);
  ASSERT_TRUE(decoded.ok());
  EXPECT_EQ(decoded->entries_, page.entries_);
  auto split = SplitOrderedGroup(std::move(page), 2);
  ASSERT_TRUE(split.ok());
  ASSERT_EQ(split->groups_.size(), 2);
  EXPECT_EQ(split->groups_[1].entries_.size(), 1);
  EXPECT_GT(split->groups_[1].entries_[0].value_.size(), kExtentPayloadBytes);
}

TEST(GroupedCollectionTest, UnsplitPagePreservesStorageAndIdentity) {
  for (const auto kind :
       {OrderedCollectionKind::kList, OrderedCollectionKind::kSortedSet}) {
    for (const bool exact_fit : {false, true}) {
      auto page = Page(7, 3, kind);
      page.previous_ = 3;
      page.next_ = 9;
      page.entries_.reserve(32);
      for (auto& entry : page.entries_) entry.value_.resize(256, '\0');
      const auto expected = page.entries_;
      const auto* storage = page.entries_.data();
      const auto capacity = page.entries_.capacity();
      auto encoded = EncodeOrderedGroup(page);
      ASSERT_TRUE(encoded.ok()) << encoded.status();
      const auto target =
          exact_fit ? encoded->size() : kCollectionGroupTargetBytes;

      auto split = SplitOrderedGroup(std::move(page), 20, target, 0.5);
      ASSERT_TRUE(split.ok()) << split.status();
      ASSERT_EQ(split->groups_.size(), 1);
      const auto& kept = split->groups_.front();
      EXPECT_EQ(kept.entries_.data(), storage);
      EXPECT_EQ(kept.entries_.capacity(), capacity);
      EXPECT_EQ(kept.entries_, expected);
      EXPECT_EQ(kept.kind_, kind);
      EXPECT_EQ(kept.incarnation_, 17);
      EXPECT_EQ(kept.id_, 7);
      EXPECT_EQ(kept.previous_, 3);
      EXPECT_EQ(kept.next_, 9);
      EXPECT_EQ(split->next_group_id_, 20);
    }
  }
}

TEST(GroupedCollectionTest, SplitFillLeavesGrowthRoomAndKeepsFittingRemainder) {
  constexpr auto target = kCollectionGroupTargetBytes;
  for (const double ratio : {0.25, 0.5, 0.75, 1.0}) {
    SCOPED_TRACE(ratio);
    // One member beyond a full page. A half-filled split must produce two
    // useful pages, not two half pages followed by a one-member third page.
    auto page = Page(7, 185, OrderedCollectionKind::kSortedSet);
    page.previous_ = 3;
    page.next_ = 9;
    for (auto& entry : page.entries_) entry.value_.resize(32, 'x');
    const auto expected = page.entries_;
    auto split = SplitOrderedGroup(std::move(page), 20, target, ratio);
    ASSERT_TRUE(split.ok()) << split.status();
    ASSERT_EQ(split->groups_.size(), 2);
    EXPECT_EQ(split->next_group_id_, 21);
    EXPECT_EQ(split->groups_[0].id_, 7);
    EXPECT_EQ(split->groups_[0].previous_, 3);
    EXPECT_EQ(split->groups_[0].next_, 20);
    EXPECT_EQ(split->groups_[1].id_, 20);
    EXPECT_EQ(split->groups_[1].previous_, 7);
    EXPECT_EQ(split->groups_[1].next_, 9);
    std::vector<OrderedCollectionEntry> actual;
    for (auto& part : split->groups_) {
      auto encoded = EncodeOrderedGroup(part);
      ASSERT_TRUE(encoded.ok()) << encoded.status();
      EXPECT_LE(encoded->size(), target);
      if (part.id_ == 7) {
        EXPECT_LE(encoded->size(), target * ratio);
        EXPECT_GT(encoded->size(), target * ratio - 44);
      }
      actual.insert(actual.end(), part.entries_.begin(), part.entries_.end());
      if (ratio < 1) {
        // Both sides accept a subsequent growing write without another split.
        part.entries_.push_back(
            {std::string(32, 'z'), part.entries_.back().score_ + 0.5});
        const auto* storage = part.entries_.data();
        auto grown = SplitOrderedGroup(std::move(part), 21, target, ratio);
        ASSERT_TRUE(grown.ok()) << grown.status();
        ASSERT_EQ(grown->groups_.size(), 1);
        EXPECT_EQ(grown->groups_.front().entries_.data(), storage);
        EXPECT_EQ(grown->next_group_id_, 21);
      }
    }
    EXPECT_EQ(actual, expected);
  }
}

TEST(GroupedCollectionTest, SplitFillUsesBytesAndKeepsIndivisibleMembers) {
  auto page = Page(7, 30, OrderedCollectionKind::kSortedSet);
  page.previous_ = 3;
  page.next_ = 9;
  for (std::size_t i = 0; i < page.entries_.size(); ++i)
    page.entries_[i].value_.resize(i % 3 == 0 ? 3000 : 32, 'x');
  page.entries_[15].value_.resize(16000, 'x');
  const auto expected = page.entries_;
  auto split =
      SplitOrderedGroup(std::move(page), 20, kCollectionGroupTargetBytes, 0.5);
  ASSERT_TRUE(split.ok()) << split.status();
  std::vector<OrderedCollectionEntry> actual;
  std::size_t oversized = 0;
  for (std::size_t i = 0; i < split->groups_.size(); ++i) {
    const auto& part = split->groups_[i];
    auto encoded = EncodeOrderedGroup(part);
    ASSERT_TRUE(encoded.ok()) << encoded.status();
    if (encoded->size() > kCollectionGroupTargetBytes) {
      ASSERT_EQ(part.entries_.size(), 1);
      EXPECT_EQ(part.entries_.front().value_.size(), 16000);
      ++oversized;
    }
    if (i != 0)
      EXPECT_TRUE(
          ValidateOrderedGroupBoundary(split->groups_[i - 1], part).ok());
    actual.insert(actual.end(), part.entries_.begin(), part.entries_.end());
  }
  EXPECT_EQ(oversized, 1);
  EXPECT_EQ(actual, expected);
  EXPECT_EQ(split->groups_.front().id_, 7);
  EXPECT_EQ(split->groups_.front().previous_, 3);
  EXPECT_EQ(split->groups_.back().next_, 9);
}

TEST(GroupedCollectionTest, SplitFillRejectsInvalidRatios) {
  for (const double ratio :
       {0.0, -0.5, 1.01, std::numeric_limits<double>::infinity(),
        std::numeric_limits<double>::quiet_NaN()}) {
    SCOPED_TRACE(ratio);
    EXPECT_EQ(SplitOrderedGroup(Page(), 20, kCollectionGroupTargetBytes, ratio)
                  .status()
                  .code(),
              absl::StatusCode::kInvalidArgument);
    EXPECT_EQ(SplitCheckedSortedSetGroup(
                  Page(7, 3, OrderedCollectionKind::kSortedSet), 20,
                  kCollectionGroupTargetBytes, ratio)
                  .status()
                  .code(),
              absl::StatusCode::kInvalidArgument);
  }
}

TEST(GroupedCollectionTest, CheckedSortedSetSplitOwnsImmutableEntries) {
  static_assert(!std::is_constructible_v<CheckedSortedSetEntries,
                                         std::vector<OrderedCollectionEntry>>);
  static_assert(
      std::is_same_v<
          decltype(std::declval<const CheckedSortedSetEntries&>().entries()),
          std::span<const OrderedCollectionEntry>>);
  auto page = Page(7, 184, OrderedCollectionKind::kSortedSet);
  page.previous_ = 3;
  page.next_ = 9;
  for (auto& entry : page.entries_) entry.value_.resize(32, 'x');
  const auto expected = page.entries_;
  const auto* entries_storage = page.entries_.data();
  const auto* member_storage = page.entries_.front().value_.data();
  auto before = EncodeOrderedGroup(page);
  ASSERT_TRUE(before.ok()) << before.status();

  auto split = SplitCheckedSortedSetGroup(std::move(page), 20);
  ASSERT_TRUE(split.ok()) << split.status();
  ASSERT_EQ(split->groups_.size(), 1);
  auto kept = std::move(split->groups_.front());
  ASSERT_TRUE(kept.checked_sorted_set_.has_value());
  EXPECT_TRUE(kept.entries_.empty());
  const auto entries = OrderedGroupEntries(kept);
  ASSERT_EQ(entries.size(), expected.size());
  EXPECT_EQ(entries.data(), entries_storage);
  EXPECT_EQ(entries.front().value_.data(), member_storage);
  EXPECT_TRUE(std::equal(entries.begin(), entries.end(), expected.begin()));
  EXPECT_EQ(OrderedGroupSize(kept), expected.size());
  auto encoded = EncodeOrderedGroup(kept);
  ASSERT_TRUE(encoded.ok()) << encoded.status();
  EXPECT_EQ(*encoded, *before);
  // Link publication follows the split, but the immutable member sequence
  // and its proof survive ownership moves without another payload copy.
  kept.previous_ = 2;
  kept.next_ = 12;
  encoded = EncodeOrderedGroup(kept);
  ASSERT_TRUE(encoded.ok()) << encoded.status();
  auto decoded = DecodeOrderedGroup(*encoded);
  ASSERT_TRUE(decoded.ok()) << decoded.status();
  EXPECT_FALSE(decoded->checked_sorted_set_.has_value());
  EXPECT_EQ(decoded->entries_, expected);
  EXPECT_EQ(decoded->previous_, 2);
  EXPECT_EQ(decoded->next_, 12);
}

TEST(GroupedCollectionTest, CheckedSortedSetSplitMatchesOrdinarySplit) {
  auto page = Page(7, 30, OrderedCollectionKind::kSortedSet);
  page.previous_ = 3;
  page.next_ = 9;
  for (auto& entry : page.entries_) entry.value_.resize(32, 'x');
  // Include an indivisible oversized member between ordinary pages.
  page.entries_[15].value_.resize(4096, 'x');
  auto ordinary = SplitOrderedGroup(
      page, 20, 256,
      OrderedGroupSplitFillRatio(OrderedCollectionKind::kSortedSet));
  auto checked = SplitCheckedSortedSetGroup(std::move(page), 20, 256);
  ASSERT_TRUE(ordinary.ok()) << ordinary.status();
  ASSERT_TRUE(checked.ok()) << checked.status();
  ASSERT_EQ(checked->groups_.size(), ordinary->groups_.size());
  EXPECT_EQ(checked->next_group_id_, ordinary->next_group_id_);
  for (std::size_t i = 0; i < ordinary->groups_.size(); ++i) {
    ASSERT_TRUE(checked->groups_[i].checked_sorted_set_.has_value());
    auto expected = EncodeOrderedGroup(ordinary->groups_[i]);
    auto encoded = EncodeOrderedGroup(checked->groups_[i]);
    ASSERT_TRUE(expected.ok()) << expected.status();
    ASSERT_TRUE(encoded.ok()) << encoded.status();
    EXPECT_EQ(*encoded, *expected) << i;
    if (i != 0) {
      EXPECT_TRUE(ValidateOrderedGroupBoundary(checked->groups_[i - 1],
                                               checked->groups_[i])
                      .ok());
      EXPECT_TRUE(ValidateOrderedGroupBoundary(ordinary->groups_[i - 1],
                                               checked->groups_[i])
                      .ok());
      EXPECT_TRUE(ValidateOrderedGroupBoundary(checked->groups_[i - 1],
                                               ordinary->groups_[i])
                      .ok());
    }
  }
}

TEST(GroupedCollectionTest, CheckedSortedSetBoundariesRejectOverlap) {
  auto left = SplitCheckedSortedSetGroup(
      Page(7, 3, OrderedCollectionKind::kSortedSet), 20);
  auto right = SplitCheckedSortedSetGroup(
      Page(8, 3, OrderedCollectionKind::kSortedSet), 20);
  ASSERT_TRUE(left.ok()) << left.status();
  ASSERT_TRUE(right.ok()) << right.status();
  left->groups_.front().next_ = right->groups_.front().id_;
  right->groups_.front().previous_ = left->groups_.front().id_;
  EXPECT_FALSE(ValidateOrderedGroupBoundary(left->groups_.front(),
                                            right->groups_.front())
                   .ok());
}

TEST(GroupedCollectionTest, CheckedSortedSetSplitRejectsUnverifiedAfterimages) {
  const auto valid = Page(7, 20, OrderedCollectionKind::kSortedSet);
  const auto rejected = [&](auto change) {
    auto page = valid;
    change(page);
    EXPECT_FALSE(SplitCheckedSortedSetGroup(std::move(page), 20, 128).ok());
  };
  // These duplicate names would fall in different output pages. Checking
  // only each final encoder would miss the invalid input sequence.
  rejected([](auto& page) {
    page.entries_.back().value_ = page.entries_.front().value_;
  });
  rejected([](auto& page) {
    page.entries_.front().score_ = std::numeric_limits<double>::quiet_NaN();
  });
  rejected([](auto& page) { std::swap(page.entries_[0], page.entries_[1]); });
  rejected([](auto& page) { page.incarnation_ = 0; });
  rejected([](auto& page) { page.previous_ = page.id_; });
  rejected([](auto& page) { page.borrowed_string_ = "invalid"; });
  EXPECT_FALSE(SplitCheckedSortedSetGroup(Page(), 20).ok());
}

TEST(GroupedCollectionTest, CheckedSortedSetEntriesKeepEncoderGuards) {
  auto split = SplitCheckedSortedSetGroup(
      Page(7, 3, OrderedCollectionKind::kSortedSet), 20);
  ASSERT_TRUE(split.ok()) << split.status();
  const auto& valid = split->groups_.front();
  const auto rejected = [&](auto change) {
    auto page = valid;
    change(page);
    EXPECT_FALSE(OrderedGroupEncoder::Create(page).ok());
  };
  rejected([](auto& page) { page.entries_.push_back({"new", 3}); });
  rejected([](auto& page) { page.kind_ = OrderedCollectionKind::kList; });
  rejected([](auto& page) { page.retired_ = true; });
  rejected([](auto& page) { page.id_ = 0; });
  rejected([](auto& page) { page.next_ = page.id_; });
  rejected([](auto& page) { page.borrowed_string_ = "invalid"; });
  EXPECT_FALSE(SplitOrderedGroup(valid, 20).ok());
  EXPECT_FALSE(SplitCheckedSortedSetGroup(valid, 20).ok());
  auto left = valid;
  auto right = Page(8, 3, OrderedCollectionKind::kSortedSet);
  left.next_ = right.id_;
  right.previous_ = left.id_;
  for (auto& entry : right.entries_) entry.score_ += 3;
  EXPECT_FALSE(RebalanceSortedSetGroupPair(left, right).ok());
}

TEST(GroupedCollectionTest, UnsplitOversizedMemberPreservesStorageAndIdentity) {
  auto page = Page(7, 1, OrderedCollectionKind::kSortedSet);
  page.previous_ = 3;
  page.next_ = 9;
  page.entries_.front().value_.resize(kCollectionGroupTargetBytes + 1, 'x');
  const auto* storage = page.entries_.data();
  const auto* member = page.entries_.front().value_.data();
  const auto expected = page.entries_;

  auto split =
      SplitOrderedGroup(std::move(page), 20, kCollectionGroupTargetBytes, 0.5);
  ASSERT_TRUE(split.ok()) << split.status();
  ASSERT_EQ(split->groups_.size(), 1);
  const auto& kept = split->groups_.front();
  EXPECT_EQ(kept.entries_.data(), storage);
  EXPECT_EQ(kept.entries_.front().value_.data(), member);
  EXPECT_EQ(kept.entries_, expected);
  EXPECT_EQ(kept.id_, 7);
  EXPECT_EQ(kept.previous_, 3);
  EXPECT_EQ(kept.next_, 9);
  EXPECT_EQ(split->next_group_id_, 20);
}

TEST(GroupedCollectionTest, UnsplitPageStillValidatesIdentityAndEntries) {
  const auto valid = Page(7, 3, OrderedCollectionKind::kSortedSet);
  auto reject = [&](auto change) {
    auto page = valid;
    change(page);
    EXPECT_FALSE(SplitOrderedGroup(std::move(page), 20).ok());
  };
  reject([](auto& page) { page.incarnation_ = 0; });
  reject([](auto& page) { page.id_ = 0; });
  reject([](auto& page) { page.previous_ = page.id_; });
  reject([](auto& page) { page.next_ = page.id_; });
  reject([](auto& page) { page.previous_ = page.next_ = 3; });
  reject([](auto& page) { page.next_ = 20; });
  reject([](auto& page) { page.retired_ = true; });
  reject([](auto& page) { page.entries_.clear(); });
  reject([](auto& page) { std::swap(page.entries_[0], page.entries_[1]); });
  reject([](auto& page) {
    page.entries_.back().value_ = page.entries_.front().value_;
  });
  reject([](auto& page) {
    page.entries_.front().score_ = std::numeric_limits<double>::quiet_NaN();
  });
  reject([](auto& page) { page.kind_ = OrderedCollectionKind::kList; });
}

TEST(GroupedCollectionTest, SplitPreservesOrderIdsAndNeighbourLinks) {
  auto page = Page(7, 12);
  page.previous_ = 3;
  page.next_ = 9;
  const auto entries = page.entries_;
  auto split = SplitOrderedGroup(std::move(page), 20, 104);
  ASSERT_TRUE(split.ok()) << split.status();
  ASSERT_GT(split->groups_.size(), 1);
  EXPECT_EQ(split->groups_.front().id_, 7);
  EXPECT_EQ(split->groups_.front().previous_, 3);
  EXPECT_EQ(split->groups_.back().next_, 9);
  EXPECT_EQ(split->next_group_id_, 20 + split->groups_.size() - 1);
  std::vector<OrderedCollectionEntry> rebuilt;
  for (std::size_t i = 0; i < split->groups_.size(); ++i) {
    const auto& group = split->groups_[i];
    if (i != 0)
      EXPECT_TRUE(
          ValidateOrderedGroupBoundary(split->groups_[i - 1], group).ok());
    auto bytes = EncodeOrderedGroup(group);
    ASSERT_TRUE(bytes.ok());
    EXPECT_LE(bytes->size(), 104);
    rebuilt.insert(rebuilt.end(), group.entries_.begin(), group.entries_.end());
  }
  EXPECT_EQ(rebuilt, entries);
  EXPECT_FALSE(SplitOrderedGroup(Page(), 1).ok());
  EXPECT_FALSE(SplitOrderedGroup(Page(), 2, 64).ok());
  EXPECT_FALSE(
      SplitOrderedGroup(Page(), std::numeric_limits<std::uint64_t>::max(), 80)
          .ok());
}

TEST(GroupedCollectionTest,
     DirectoryRecoversCommittedSequenceBeforeRelocationLsn) {
  auto split = SplitOrderedGroup(Page(1, 10), 2, 104);
  ASSERT_TRUE(split.ok());
  auto root = Root(split->groups_, split->next_group_id_);
  auto candidates = Candidates(split->groups_);
  auto garbage = candidates.front();
  garbage.sequence_ = 9;
  garbage.lsn_ = 99;
  garbage.previous_ = 99;
  candidates.push_back(garbage);  // Future logical mutation is excluded.
  garbage.sequence_ = 2;
  garbage.txid_ = 88;
  candidates.push_back(garbage);  // Uncommitted candidate is excluded.
  garbage = candidates.front();
  garbage.lsn_ = 20;
  garbage.record_token_ = 123;
  candidates.push_back(garbage);
  auto directory = OrderedGroupDirectory::Recover(root, 2, candidates, {});
  ASSERT_TRUE(directory.ok()) << directory.status();
  EXPECT_EQ(directory->groups().front().record_token_, 123);
  for (std::uint64_t rank = 0; rank < root.item_count_; ++rank) {
    auto position = directory->FindRank(rank);
    ASSERT_TRUE(position.has_value());
    EXPECT_LT(position->offset_,
              directory->groups()[position->group_index_].item_count_);
    std::uint64_t reconstructed = position->offset_;
    for (std::size_t i = 0; i < position->group_index_; ++i)
      reconstructed += directory->groups()[i].item_count_;
    EXPECT_EQ(rank, reconstructed);
  }
  EXPECT_FALSE(directory->FindRank(root.item_count_).has_value());
  EXPECT_FALSE(OrderedGroupDirectory::Recover(root, 2, candidates, {88}).ok());
  garbage = candidates.front();
  garbage.lsn_ = 100;
  ++garbage.item_count_;
  candidates.push_back(garbage);
  EXPECT_FALSE(OrderedGroupDirectory::Recover(root, 2, candidates, {}).ok());
}

TEST(GroupedCollectionTest, SparseSameTopologyUpdateMatchesFullRecovery) {
  std::vector<OrderedGroupSnapshot> pages;
  for (std::uint64_t id = 1; id <= 128; ++id) {
    auto page = Page(id, 2);
    page.previous_ = id == 1 ? 0 : id - 1;
    page.next_ = id == 128 ? 0 : id + 1;
    pages.push_back(std::move(page));
  }
  auto root = Root(pages, 129);
  root.revision_ = 1;
  auto records = Candidates(pages);
  auto original = OrderedGroupDirectory::Recover(root, 1, records, {});
  ASSERT_TRUE(original.ok()) << original.status();

  auto changed = records[63];
  changed.sequence_ = changed.lsn_ = 2;
  changed.item_count_ = 4;
  root.item_count_ += 2;
  root.revision_ = 2;
  auto updated = original->Apply(root, 2, std::span(&changed, 1), 2);
  ASSERT_TRUE(updated.ok()) << updated.status();
  records.push_back(changed);
  auto recovered = OrderedGroupDirectory::Recover(root, 2, records, {});
  ASSERT_TRUE(recovered.ok()) << recovered.status();
  ASSERT_EQ(updated->groups().size(), recovered->groups().size());
  for (std::size_t i = 0; i < updated->groups().size(); ++i)
    EXPECT_EQ(updated->groups()[i].item_count_,
              recovered->groups()[i].item_count_);
  for (std::uint64_t rank = 0; rank < root.item_count_; ++rank) {
    const auto fast = updated->FindRank(rank);
    const auto complete = recovered->FindRank(rank);
    ASSERT_TRUE(fast && complete);
    EXPECT_EQ(fast->group_index_, complete->group_index_);
    EXPECT_EQ(fast->offset_, complete->offset_);
  }
  EXPECT_EQ(original->root().item_count_, 256);

  // Only the changed metadata chunk detaches; a pinned predecessor retains
  // its own counts even when the new view redistributes records across pages.
  EXPECT_EQ(&updated->groups()[0], &original->groups()[0]);
  EXPECT_NE(&updated->groups()[63], &original->groups()[63]);
  EXPECT_EQ(original->groups()[63].item_count_, 2);
  auto second = records[95];
  second.sequence_ = second.lsn_ = 2;
  second.item_count_ = 1;
  changed.item_count_ = 3;
  root.item_count_ = 256;
  const std::array redistributed{second, changed};  // Deliberately unordered.
  auto balanced = original->Apply(root, 2, redistributed, 2);
  ASSERT_TRUE(balanced.ok()) << balanced.status();
  for (std::size_t i = 0; i <= pages.size(); ++i) {
    const auto expected = 2 * i + (i > 63 && i <= 95 ? 1 : 0);
    EXPECT_EQ(balanced->CountBefore(i), expected) << i;
    EXPECT_EQ(original->CountBefore(i), 2 * i) << i;
  }
  EXPECT_EQ(&balanced->groups()[127], &original->groups()[127]);
  EXPECT_NE(&balanced->groups()[95], &original->groups()[95]);
  auto overflow = changed;
  overflow.item_count_ = UINT64_MAX;
  EXPECT_FALSE(original->Apply(root, 2, std::span(&overflow, 1), 2).ok());
  struct ResetMemory {
    ~ResetMemory() { (void)InitMemoryLimit(1024ULL * 1024 * 1024, 1); }
  } reset_memory;
  ASSERT_TRUE(InitMemoryLimit(1, 1).ok());
  EXPECT_EQ(original->Apply(root, 2, redistributed, 2).status().code(),
            absl::StatusCode::kResourceExhausted);
  EXPECT_EQ(original->groups()[63].item_count_, 2);
  ASSERT_TRUE(InitMemoryLimit(1024ULL * 1024 * 1024, 1).ok());

  changed.min_score_ = 1;
  changed.max_score_ = 0;
  EXPECT_FALSE(original->Apply(root, 2, std::span(&changed, 1), 2).ok());
}

TEST(GroupedCollectionTest, RankUpdatesPreserveViewsAcrossOrderedKinds) {
  for (const auto kind :
       {OrderedCollectionKind::kList, OrderedCollectionKind::kSortedSet,
        OrderedCollectionKind::kStream}) {
    std::vector<OrderedGroupSnapshot> pages;
    const std::array<std::size_t, 4> counts{3, 4, 2, 5};
    std::size_t preceding = 0;
    for (std::size_t i = 0; i < counts.size(); ++i) {
      auto page = Page(i + 1, counts[i], kind);
      if (kind == OrderedCollectionKind::kSortedSet) {
        for (auto& entry : page.entries_) {
          entry.score_ += preceding;
          entry.value_ = std::to_string(i) + "-" + entry.value_;
        }
      }
      preceding += counts[i];
      page.previous_ = i;
      page.next_ = i + 1 == counts.size() ? 0 : i + 2;
      pages.push_back(std::move(page));
    }
    auto root = Root(pages, 5);
    if (kind == OrderedCollectionKind::kStream) root.stream_length_ = 0;
    std::optional<HashGroupDirectory> members;
    if (root.member_index_) members = grouped_test::MemberDirectory(root);
    auto original = OrderedGroupDirectory::Recover(root, 1, Candidates(pages),
                                                   {}, 1, std::move(members));
    ASSERT_TRUE(original.ok()) << original.status();
    EXPECT_EQ(original->CountBefore(3), 9);
    ASSERT_TRUE(original->FindRank(8));
    EXPECT_EQ(original->FindRank(8)->group_index_, 2);

    RecoveredOrderedGroup changed = original->groups()[1];
    changed.sequence_ = changed.lsn_ = root.revision_ = 2;
    ++changed.item_count_;
    ++root.item_count_;
    const std::array changes{changed};
    std::vector<RecoveredGroupedRecord> member_changes;
    if (root.member_index_) {
      root.member_index_ = grouped_test::MemberRoot(root);
      member_changes.push_back(grouped_test::MemberRecord(root));
    }
    auto updated = original->Apply(root, 2, changes, 2, member_changes);
    ASSERT_TRUE(updated.ok()) << updated.status();
    EXPECT_EQ(updated->CountBefore(3), 10);
    ASSERT_TRUE(updated->FindRank(7));
    EXPECT_EQ(updated->FindRank(7)->group_index_, 1);
    EXPECT_EQ(original->CountBefore(3), 9);
    ASSERT_TRUE(original->FindRank(7));
    EXPECT_EQ(original->FindRank(7)->group_index_, 2);

    // The shared update path must reject malformed batches for every layout,
    // including duplicates whose deltas would otherwise be applied twice.
    for (auto field :
         {&OrderedGroupEntry::incarnation_, &OrderedGroupEntry::id_,
          &OrderedGroupEntry::sequence_, &OrderedGroupEntry::lsn_,
          &OrderedGroupEntry::record_token_, &OrderedGroupEntry::item_count_}) {
      auto invalid = changed;
      invalid.*field = 0;
      EXPECT_EQ(
          original->Apply(root, 2, std::span(&invalid, 1), 2, member_changes)
              .status()
              .code(),
          absl::StatusCode::kDataLoss);
    }
    const std::array duplicates{changed, changed};
    EXPECT_EQ(
        original->Apply(root, 2, duplicates, 2, member_changes).status().code(),
        absl::StatusCode::kDataLoss);
    auto bad_total = root;
    ++bad_total.item_count_;
    EXPECT_FALSE(
        original->Apply(bad_total, 2, changes, 2, member_changes).ok());
    EXPECT_EQ(original->CountBefore(3), 9);

    // Sharing a rank representation does not allow changing a collection
    // kind in place; the directory still owns that identity invariant.
    root.kind_ = kind == OrderedCollectionKind::kStream
                     ? OrderedCollectionKind::kList
                     : OrderedCollectionKind::kStream;
    root.member_index_.reset();
    if (root.kind_ == OrderedCollectionKind::kStream)
      root.stream_length_ = 0;
    else
      root.stream_length_.reset();
    EXPECT_EQ(original->Apply(root, 2, changes, 2).status().code(),
              absl::StatusCode::kFailedPrecondition);
    EXPECT_EQ(original->CountBefore(3), 9);
  }
}

TEST(GroupedCollectionTest, PageLookupHandlesContiguousAndSparseIds) {
  auto first = Page(7, 2);
  auto second = Page(8, 2);
  auto third = Page(12, 2);
  first.next_ = 8;
  second.previous_ = 7;
  second.next_ = 12;
  third.previous_ = 8;
  const std::vector pages{first, second, third};
  auto directory =
      OrderedGroupDirectory::Recover(Root(pages, 13), 1, Candidates(pages), {});
  ASSERT_TRUE(directory.ok()) << directory.status();
  EXPECT_EQ(directory->Find(7), &directory->groups()[0]);
  EXPECT_EQ(directory->Find(8), &directory->groups()[1]);
  EXPECT_EQ(directory->Find(12), &directory->groups()[2]);
  EXPECT_EQ(directory->Find(9), nullptr);
}

TEST(GroupedCollectionTest,
     DirectoryRejectsMissingCyclesDisconnectedAndWrongCounts) {
  auto split = SplitOrderedGroup(Page(1, 8), 2, 84);
  ASSERT_TRUE(split.ok());
  auto root = Root(split->groups_, split->next_group_id_);
  const auto good = Candidates(split->groups_);
  auto missing = good;
  missing.pop_back();
  EXPECT_FALSE(OrderedGroupDirectory::Recover(root, 1, missing, {}).ok());
  auto cycle = good;
  cycle.back().next_ = cycle.front().id_;
  EXPECT_FALSE(OrderedGroupDirectory::Recover(root, 1, cycle, {}).ok());
  auto disconnected = good;
  disconnected.front().next_ = 0;
  EXPECT_FALSE(OrderedGroupDirectory::Recover(root, 1, disconnected, {}).ok());
  auto counts = good;
  ++counts[1].item_count_;
  EXPECT_FALSE(OrderedGroupDirectory::Recover(root, 1, counts, {}).ok());
  auto backwards = good;
  backwards[1].previous_ = 0;
  EXPECT_FALSE(OrderedGroupDirectory::Recover(root, 1, backwards, {}).ok());
}

TEST(GroupedCollectionTest,
     EveryListSpliceMatchesVectorAndReplaysOnlyWithCommit) {
  const auto original = Page(1, 8).entries_;
  auto split = SplitOrderedGroup(Page(1, 8), 2, 104);
  ASSERT_TRUE(split.ok());
  const auto root = Root(split->groups_, split->next_group_id_);
  const auto candidates = Candidates(split->groups_);
  auto directory = OrderedGroupDirectory::Recover(root, 1, candidates, {});
  ASSERT_TRUE(directory.ok());
  for (std::size_t rank = 0; rank <= original.size(); ++rank) {
    for (std::size_t count = 0; count <= original.size() - rank; ++count) {
      for (std::size_t additions = 0; additions != 4; ++additions) {
        SCOPED_TRACE("rank=" + std::to_string(rank) +
                     " count=" + std::to_string(count) +
                     " additions=" + std::to_string(additions));
        std::vector<OrderedCollectionEntry> insertions(additions, {"new", 0});
        auto expected = original;
        expected.erase(expected.begin() + rank,
                       expected.begin() + rank + count);
        expected.insert(expected.begin() + rank, insertions.begin(),
                        insertions.end());
        auto plan = PlanOrderedCollectionSplice(
            *directory, Loaded(split->groups_), rank, count, insertions, 104);
        ASSERT_TRUE(plan.ok()) << plan.status();
        // Repeat each splice with only touched pages and neighbours whose
        // links change. This includes tail splits, partial pops, retirement,
        // middle edits and whole-key deletion, using the full plan as oracle.
        const auto first =
            directory->FindRank(std::min(rank, original.size() - 1));
        const auto last =
            count == 0 ? first : directory->FindRank(rank + count - 1);
        auto minimal = Loaded(split->groups_);
        std::erase_if(minimal, [&](const auto& page) {
          const auto index = *directory->FindIndex(page.snapshot_.id_);
          return (index < first->group_index_ || index > last->group_index_) &&
                 std::none_of(plan->writes_.begin(), plan->writes_.end(),
                              [&](const auto& write) {
                                return write.id_ == page.snapshot_.id_;
                              });
        });
        auto local = PlanOrderedCollectionSplice(*directory, std::move(minimal),
                                                 rank, count, insertions, 104);
        ASSERT_TRUE(local.ok()) << local.status();
        EXPECT_EQ(local->root_, plan->root_);
        EXPECT_EQ(local->delete_key_, plan->delete_key_);
        ASSERT_EQ(local->writes_.size(), plan->writes_.size());
        for (std::size_t i = 0; i < plan->writes_.size(); ++i)
          EXPECT_EQ(EncodeOrderedGroup(local->writes_[i]),
                    EncodeOrderedGroup(plan->writes_[i]));
        EXPECT_EQ(plan->expected_sequence_, 1);
        if (expected.empty()) {
          EXPECT_TRUE(plan->delete_key_);
          EXPECT_TRUE(plan->writes_.empty());
          continue;
        }
        auto updated = candidates;
        const auto writes = Candidates(plan->writes_, 2, 91);
        updated.insert(updated.end(), writes.begin(), writes.end());
        auto old_recovery =
            OrderedGroupDirectory::Recover(root, 1, updated, {});
        ASSERT_TRUE(old_recovery.ok()) << old_recovery.status();
        EXPECT_EQ(Materialize(*old_recovery, split->groups_, {}), original);
        auto recovery = OrderedGroupDirectory::Recover(
            plan->root_, plan->changed_ ? 2 : 1, updated, {91});
        ASSERT_TRUE(recovery.ok()) << recovery.status();
        EXPECT_EQ(Materialize(*recovery, split->groups_, plan->writes_),
                  expected);
        std::map<std::uint64_t, OrderedGroupSnapshot> pages;
        for (const auto& page : split->groups_) pages[page.id_] = page;
        for (const auto& page : plan->writes_) pages[page.id_] = page;
        for (std::size_t i = 1; i < recovery->groups().size(); ++i)
          EXPECT_TRUE(ValidateOrderedGroupBoundary(
                          pages.at(recovery->groups()[i - 1].id_),
                          pages.at(recovery->groups()[i].id_))
                          .ok());
      }
    }
  }
}

TEST(GroupedCollectionTest, SameSizeListReplacementNeedsOnlyItsOwnPage) {
  std::vector<OrderedGroupSnapshot> pages{Page(1, 2), Page(2, 2), Page(3, 2)};
  for (std::size_t i = 0; i < pages.size(); ++i) {
    pages[i].previous_ = i;
    pages[i].next_ = i == 2 ? 0 : i + 2;
  }
  auto directory =
      OrderedGroupDirectory::Recover(Root(pages, 4), 1, Candidates(pages), {});
  ASSERT_TRUE(directory.ok()) << directory.status();
  for (const auto rank : {0U, 2U, 3U, 5U}) {
    const auto index = rank / 2;
    auto plan = PlanOrderedCollectionSplice(*directory, Loaded({pages[index]}),
                                            rank, 1, {{.value_ = "change"}});
    ASSERT_TRUE(plan.ok()) << plan.status();
    ASSERT_EQ(plan->writes_.size(), 1);
    EXPECT_TRUE(plan->changed_);
    EXPECT_EQ(plan->root_.item_count_, 6);
    EXPECT_EQ(plan->root_.group_count_, 3);
    EXPECT_EQ(plan->root_.revision_, 0);
    const auto& page = plan->writes_.front();
    EXPECT_EQ(page.id_, pages[index].id_);
    EXPECT_EQ(page.previous_, pages[index].previous_);
    EXPECT_EQ(page.next_, pages[index].next_);
    EXPECT_EQ(page.entries_[rank % 2].value_, "change");
    EXPECT_EQ(page.entries_[1 - rank % 2], pages[index].entries_[1 - rank % 2]);
  }
  // A split that changes the next page's link still requires that neighbour;
  // stale pages must never pass even when the replacement has the same size.
  const auto exact_fit = EncodeOrderedGroup(pages[1])->size();
  EXPECT_EQ(PlanOrderedCollectionSplice(*directory, Loaded({pages[1]}), 2, 1,
                                        {{.value_ = "longer!"}}, exact_fit)
                .status()
                .code(),
            absl::StatusCode::kInvalidArgument);
  EXPECT_EQ(PlanOrderedCollectionSplice(*directory, Loaded({pages[1]}, 2), 2, 1,
                                        {{.value_ = "change"}})
                .status()
                .code(),
            absl::StatusCode::kAborted);
  // LSET of identical bytes remains a mutation for WATCH and replication.
  auto identical = PlanOrderedCollectionSplice(*directory, Loaded({pages[1]}),
                                               2, 1, {pages[1].entries_[0]});
  ASSERT_TRUE(identical.ok()) << identical.status();
  EXPECT_TRUE(identical->changed_);
}

TEST(GroupedCollectionTest, SpliceRejectsStaleMissingDuplicateAndInvalidInput) {
  auto split = SplitOrderedGroup(Page(1, 8), 2, 104);
  ASSERT_TRUE(split.ok());
  auto directory = OrderedGroupDirectory::Recover(
      Root(split->groups_, split->next_group_id_), 1,
      Candidates(split->groups_), {});
  ASSERT_TRUE(directory.ok());
  auto stale = Loaded(split->groups_);
  stale[0].sequence_ = 9;
  EXPECT_EQ(PlanOrderedCollectionSplice(*directory, std::move(stale), 0, 1, {})
                .status()
                .code(),
            absl::StatusCode::kAborted);
  auto missing = Loaded(split->groups_);
  missing.erase(missing.begin() + 1);
  EXPECT_FALSE(PlanOrderedCollectionSplice(
                   *directory, std::move(missing), 0,
                   split->groups_.front().entries_.size() + 1, {})
                   .ok());
  auto duplicate = Loaded(split->groups_);
  duplicate.push_back(duplicate.front());
  EXPECT_FALSE(
      PlanOrderedCollectionSplice(*directory, std::move(duplicate), 0, 1, {})
          .ok());
  EXPECT_FALSE(
      PlanOrderedCollectionSplice(*directory, Loaded(split->groups_), 9, 0, {})
          .ok());
  EXPECT_FALSE(
      PlanOrderedCollectionSplice(*directory, Loaded(split->groups_), 7, 2, {})
          .ok());
  EXPECT_FALSE(PlanOrderedCollectionSplice(*directory, Loaded(split->groups_),
                                           0, 1, {{"nonzero list score", 1}})
                   .ok());
}

TEST(GroupedCollectionTest,
     SortedSetSpliceChecksBoundsAndRepositionsCompleteEntries) {
  auto split =
      SplitOrderedGroup(Page(1, 8, OrderedCollectionKind::kSortedSet), 2, 104);
  ASSERT_TRUE(split.ok());
  const auto root = Root(split->groups_, split->next_group_id_);
  auto directory =
      OrderedGroupDirectory::Recover(root, 1, Candidates(split->groups_), {}, 1,
                                     grouped_test::MemberDirectory(root));
  ASSERT_TRUE(directory.ok());
  auto insert = PlanOrderedCollectionSplice(*directory, Loaded(split->groups_),
                                            2, 0, {{"new", 1.5}}, 104);
  ASSERT_TRUE(insert.ok()) << insert.status();
  EXPECT_FALSE(PlanOrderedCollectionSplice(*directory, Loaded(split->groups_),
                                           2, 0, {{"out of order", -1}}, 104)
                   .ok());
  auto replacement = Page(1, 8, OrderedCollectionKind::kSortedSet).entries_;
  auto moved = replacement.front();
  replacement.erase(replacement.begin());
  moved.score_ = 6.5;
  replacement.insert(replacement.begin() + 6, moved);
  // One enclosing splice is atomic even when a score update crosses pages.
  auto reposition = PlanOrderedCollectionSplice(
      *directory, Loaded(split->groups_), 0, 8, replacement, 104);
  ASSERT_TRUE(reposition.ok()) << reposition.status();
  auto candidates = Candidates(split->groups_);
  auto writes = Candidates(reposition->writes_, 2, 8);
  candidates.insert(candidates.end(), writes.begin(), writes.end());
  reposition->root_.revision_ = 2;
  auto recovered =
      OrderedGroupDirectory::Recover(reposition->root_, 2, candidates, {8}, 2,
                                     grouped_test::MemberDirectory(root));
  ASSERT_TRUE(recovered.ok()) << recovered.status();
  EXPECT_EQ(Materialize(*recovered, split->groups_, reposition->writes_),
            replacement);
}

TEST(GroupedCollectionTest,
     EveryPartialStructuralBatchKeepsOldRootRecoverable) {
  auto split = SplitOrderedGroup(Page(1, 8), 2, 104);
  ASSERT_TRUE(split.ok());
  const auto root = Root(split->groups_, split->next_group_id_);
  const auto old_records = Candidates(split->groups_);
  auto directory = OrderedGroupDirectory::Recover(root, 1, old_records, {});
  ASSERT_TRUE(directory.ok());
  auto plan = PlanOrderedCollectionSplice(*directory, Loaded(split->groups_), 2,
                                          4, {{"replacement", 0}}, 104);
  ASSERT_TRUE(plan.ok()) << plan.status();
  auto new_records = Candidates(plan->writes_, 2, 81);
  ASSERT_GT(new_records.size(), 1);
  for (std::size_t count = 0; count <= new_records.size(); ++count) {
    auto records = old_records;
    records.insert(records.end(), new_records.begin(),
                   new_records.begin() + count);
    auto restored = OrderedGroupDirectory::Recover(root, 1, records, {});
    ASSERT_TRUE(restored.ok()) << restored.status();
    EXPECT_EQ(Materialize(*restored, split->groups_, {}), Page(1, 8).entries_);
    // Publishing a committed root without all child snapshots is a protocol
    // violation, not permission to recover a silently truncated collection.
    if (count != new_records.size())
      EXPECT_FALSE(
          OrderedGroupDirectory::Recover(plan->root_, 2, records, {81}).ok());
    else
      EXPECT_TRUE(
          OrderedGroupDirectory::Recover(plan->root_, 2, records, {81}).ok());
  }
}

TEST(GroupedCollectionTest, RecoveryFindsRetiredPagesFromUnorderedCandidates) {
  std::vector<OrderedGroupSnapshot> pages{Page()};
  auto root = Root(pages, 82);
  auto candidates = Candidates(pages);
  for (std::uint64_t id = 2; id < 82; ++id)
    candidates.push_back({{.incarnation_ = root.incarnation_,
                           .id_ = id,
                           .sequence_ = 1,
                           .lsn_ = 1,
                           .record_token_ = id,
                           .retired_ = true}});
  std::reverse(candidates.begin(), candidates.end());
  auto recovered = OrderedGroupDirectory::Recover(root, 1, candidates, {});
  ASSERT_TRUE(recovered.ok()) << recovered.status();
  EXPECT_EQ(recovered->groups().size(), 1);
  EXPECT_EQ(recovered->retired_groups().size(), 80);
  for (std::uint64_t id = 2; id < 82; ++id) {
    EXPECT_EQ(recovered->Find(id), nullptr);
    const auto* retired = recovered->FindRecord(id);
    ASSERT_NE(retired, nullptr) << id;
    EXPECT_TRUE(retired->retired_);
    EXPECT_EQ(retired->record_token_, id);
  }
  EXPECT_EQ(recovered->FindRecord(82), nullptr);
}

TEST(GroupedCollectionTest, ResidentEntriesDropOnlyAdjudicatedTransactionTags) {
  static_assert(sizeof(OrderedGroupEntry) + 2 * sizeof(std::uint64_t) <=
                sizeof(RecoveredOrderedGroup));
  const std::vector<OrderedGroupSnapshot> pages{Page()};
  const auto root = Root(pages, 2);
  auto records = Candidates(pages);
  records[0].txid_ = 7;
  records[0].batch_txid_ = 9;
  EXPECT_FALSE(OrderedGroupDirectory::Recover(root, 1, records, {7}).ok());
  auto later = records[0];
  later.txid_ = 11;
  later.batch_txid_ = 13;
  later.lsn_ = later.record_token_ = 2;
  records.push_back(later);
  for (const auto committed_later : {false, true}) {
    const absl::flat_hash_set<std::uint64_t> committed =
        committed_later ? absl::flat_hash_set<std::uint64_t>{7, 9, 11, 13}
                        : absl::flat_hash_set<std::uint64_t>{7, 9, 11};
    auto directory =
        OrderedGroupDirectory::Recover(root, 1, records, committed);
    ASSERT_TRUE(directory.ok()) << directory.status();
    const auto* resident = directory->Find(1);
    ASSERT_NE(resident, nullptr);
    EXPECT_EQ(resident->record_token_, committed_later ? 2 : 1);
    EXPECT_EQ(resident->lsn_, committed_later ? 2 : 1);
    const RecoveredOrderedGroup selected = *resident;
    EXPECT_EQ(selected.txid_, 0);
    EXPECT_EQ(selected.batch_txid_, 0);
    EXPECT_EQ(selected.incarnation_, root.incarnation_);
    EXPECT_EQ(records[0].txid_, 7);
    EXPECT_EQ(records[1].batch_txid_, 13);
  }
}

TEST(GroupedCollectionTest, SmallOrderedDirectoryKeepsRetainedMemoryBounded) {
  struct ResetMemory {
    unsigned shard_ = CurrentMemoryAccountingShard();
    ~ResetMemory() {
      (void)InitMemoryLimit(1024ULL * 1024 * 1024, 1);
      BindMemoryAccountingShard(shard_ == 0 ? kMaxMemoryWorkers : shard_ - 1);
    }
  } reset;
  ASSERT_TRUE(InitMemoryLimit(1024ULL * 1024 * 1024, 1).ok());
  BindMemoryAccountingShard(0);
  const auto baseline = GetWorkerMemoryStats(0).retained_bytes_;
  for (const std::size_t count : {1, 2, 32}) {
    std::vector<OrderedGroupSnapshot> pages;
    for (std::size_t i = 0; i < count; ++i) {
      auto page = Page(i + 1, 2, OrderedCollectionKind::kStream);
      page.previous_ = i;
      page.next_ = i + 1 == count ? 0 : i + 2;
      pages.push_back(std::move(page));
    }
    auto root = Root(pages, count + 1);
    root.stream_length_ = 0;
    {
      auto directory =
          OrderedGroupDirectory::Recover(root, 1, Candidates(pages), {});
      ASSERT_TRUE(directory.ok()) << directory.status();
      // Count actual retained allocations, including metadata, ID lookup,
      // Fenwick storage, pointer nodes and their shared-ownership blocks.
      // The old 256-entry ID/count chunks alone consumed 6 KiB of payload.
      EXPECT_LT(GetWorkerMemoryStats(0).retained_bytes_ - baseline, 8 * 1024);
      EXPECT_EQ(directory->FindIndex(count), count - 1);
      EXPECT_EQ(directory->CountBefore(count), 2 * count);
      EXPECT_EQ(directory->FindRank(2 * count - 1)->group_index_, count - 1);
    }
    EXPECT_EQ(GetWorkerMemoryStats(0).retained_bytes_, baseline);
  }
}

TEST(GroupedCollectionTest, RetirementEvidenceCannotDisappearBeforeOlderPage) {
  auto split = SplitOrderedGroup(Page(1, 8), 2, 104);
  ASSERT_TRUE(split.ok());
  auto root = Root(split->groups_, split->next_group_id_);
  auto records = Candidates(split->groups_);
  auto directory = OrderedGroupDirectory::Recover(root, 1, records, {});
  ASSERT_TRUE(directory.ok());
  EXPECT_GE(directory->RetainedBytes(),
            directory->groups().size() *
                (sizeof(OrderedGroupEntry) + sizeof(std::uint64_t)));
  auto plan = PlanOrderedCollectionSplice(*directory, Loaded(split->groups_), 2,
                                          4, {}, 104);
  ASSERT_TRUE(plan.ok());
  auto updates = Candidates(plan->writes_, 2, 44);
  records.insert(records.end(), updates.begin(), updates.end());
  EXPECT_TRUE(
      OrderedGroupDirectory::Recover(plan->root_, 2, records, {44}).ok());
  auto retirement =
      std::find_if(records.begin(), records.end(),
                   [](const auto& record) { return record.retired_; });
  ASSERT_NE(retirement, records.end());
  const auto retired_id = retirement->id_;
  records.erase(retirement);
  EXPECT_FALSE(
      OrderedGroupDirectory::Recover(plan->root_, 2, records, {44}).ok());
  // Once the older physical incarnation of this page is also gone, no marker
  // is needed for that id. Root counts/links alone never resurrect its bytes.
  std::erase_if(records,
                [&](const auto& record) { return record.id_ == retired_id; });
  EXPECT_TRUE(
      OrderedGroupDirectory::Recover(plan->root_, 2, records, {44}).ok());
}

TEST(GroupedCollectionTest, EnvelopeOnlyDecodeAndDualDecisionRetirement) {
  auto page = Page(1, 3);
  auto bytes = EncodeOrderedGroup(page);
  ASSERT_TRUE(bytes.ok());
  const auto prefix =
      std::string_view(*bytes).substr(0, kOrderedGroupHeaderBytes);
  auto metadata = DecodeOrderedGroupMetadata(prefix, bytes->size());
  ASSERT_TRUE(metadata.ok()) << metadata.status();
  EXPECT_EQ(metadata->id_, 1);
  EXPECT_EQ(metadata->item_count_, 3);
  EXPECT_FALSE(DecodeOrderedGroupMetadata(prefix, bytes->size() - 1).ok());
  EXPECT_FALSE(
      DecodeOrderedGroupMetadata(prefix.substr(0, 63), bytes->size()).ok());

  auto root = Root({page}, 3);
  root.revision_ = 10;
  auto candidates = Candidates({page}, 10, 100);
  candidates.front().batch_txid_ = 200;
  candidates.push_back({{.incarnation_ = 17,
                         .id_ = 2,
                         .sequence_ = 9,
                         .lsn_ = 2,
                         .record_token_ = 2,
                         .retired_ = true}});
  EXPECT_FALSE(
      OrderedGroupDirectory::Recover(root, 10, candidates, {100}, 7).ok());
  auto directory =
      OrderedGroupDirectory::Recover(root, 10, candidates, {100, 200}, 7);
  ASSERT_TRUE(directory.ok()) << directory.status();
  EXPECT_EQ(directory->command_sequence(), 7);
  EXPECT_EQ(directory->sequence(), 10);
  EXPECT_EQ(directory->retired_groups().size(), 1);
  EXPECT_EQ(directory->Find(2), nullptr);
  EXPECT_NE(directory->FindRecord(2), nullptr);
  root.revision_ = 11;
  auto changed = candidates.front();
  changed.sequence_ = 11;
  changed.lsn_ = 11;
  auto updated = directory->Apply(root, 11, std::span(&changed, 1), 7);
  ASSERT_TRUE(updated.ok()) << updated.status();
  EXPECT_EQ(updated->retired_groups().size(), 1);
  EXPECT_EQ(updated->Find(1)->sequence_, 11);
  EXPECT_EQ(directory->Find(1)->sequence_, 10);
  auto revived = candidates.back();
  revived.sequence_ = 11;
  revived.retired_ = false;
  revived.item_count_ = 1;
  EXPECT_FALSE(directory->Apply(root, 11, std::span(&revived, 1), 7).ok());
}

TEST(GroupedCollectionTest,
     StreamRanksMatchCountsAcrossSparseUpdatesAndSnapshots) {
  for (const std::size_t pages : {1, 2, 31, 32, 255, 256, 257, 1025, 32769}) {
    std::vector<RecoveredOrderedGroup> records;
    std::vector<std::uint64_t> counts;
    OrderedCollectionRoot root{
        .kind_ = OrderedCollectionKind::kStream,
        .incarnation_ = 17,
        .first_group_ = 1,
        .last_group_ = pages,
        .next_group_id_ = pages + 1,
        .group_count_ = static_cast<std::uint32_t>(pages),
        .stream_length_ = 0};
    for (std::size_t n = 0; n < pages; ++n) {
      counts.push_back(3 + n % 7);
      root.item_count_ += counts.back();
      records.push_back({{.incarnation_ = 17,
                          .id_ = n + 1,
                          .previous_ = n,
                          .next_ = n + 1 == pages ? 0 : n + 2,
                          .sequence_ = 1,
                          .lsn_ = 1,
                          .item_count_ = counts.back(),
                          .record_token_ = n + 1}});
    }
    auto directory = OrderedGroupDirectory::Recover(root, 1, records, {});
    ASSERT_TRUE(directory.ok()) << directory.status();
    auto check = [](const OrderedGroupDirectory& d, const auto& expected) {
      std::uint64_t prefix = 0;
      for (std::size_t n = 0; n < expected.size(); ++n) {
        EXPECT_EQ(d.CountBefore(n), prefix);
        for (auto offset :
             {std::uint64_t{0}, expected[n] / 2, expected[n] - 1}) {
          const auto rank = d.FindRank(prefix + offset);
          ASSERT_TRUE(rank.has_value());
          EXPECT_EQ(rank->group_index_, n);
          EXPECT_EQ(rank->offset_, offset);
        }
        prefix += expected[n];
      }
      EXPECT_EQ(d.CountBefore(expected.size()), prefix);
      EXPECT_FALSE(d.FindRank(prefix).has_value());
    };
    check(*directory, counts);
    for (std::uint64_t revision = 2; revision != 8; ++revision) {
      auto pinned = *directory;
      const auto before = counts;
      std::vector<RecoveredOrderedGroup> changes;
      for (std::size_t n = 0; n < pages; ++n) {
        if (n != 0 && n != pages / 2 && n + 1 != pages) continue;
        RecoveredOrderedGroup changed = directory->groups()[n];
        changed.item_count_ = (revision + n) % 11 + 1;
        changed.sequence_ = changed.lsn_ = revision;
        root.item_count_ -= counts[n];
        root.item_count_ += changed.item_count_;
        counts[n] = changed.item_count_;
        changes.push_back(changed);
      }
      root.revision_ = revision;
      auto updated = directory->Apply(root, revision, changes, revision);
      ASSERT_TRUE(updated.ok()) << updated.status();
      check(*updated, counts);
      check(pinned, before);
      directory = std::move(updated);
    }
  }
}

TEST(GroupedCollectionTest, StructuralUpdatesMatchRecoveryAcrossSplices) {
  auto first = Page(1, 2), second = Page(2, 3), third = Page(3, 4);
  first.next_ = 2;
  second.previous_ = 1;
  second.next_ = 3;
  third.previous_ = 2;
  auto root = Root({first, second, third}, 4);
  auto records = Candidates({first, second, third});
  auto directory = OrderedGroupDirectory::Recover(root, 1, records, {});
  ASSERT_TRUE(directory.ok()) << directory.status();
  for (std::uint64_t revision = 2; revision != 102; ++revision) {
    // Replace an interior page with a fresh identity, leave both neighbours
    // connected, and retain increasingly many tombstones for GC lookup.
    auto left = *directory->Find(root.first_group_);
    auto middle = *directory->Find(left.next_);
    auto right = *directory->Find(middle.next_);
    auto inserted = middle;
    inserted.id_ = root.next_group_id_++;
    inserted.item_count_ = revision % 7 + 1;
    left.next_ = inserted.id_;
    right.previous_ = inserted.id_;
    middle.retired_ = true;
    middle.item_count_ = 0;
    middle.previous_ = middle.next_ = 0;
    std::vector<RecoveredOrderedGroup> changes{right, inserted, middle, left};
    for (auto& item : changes) {
      item.sequence_ = item.lsn_ = revision;
      item.encoded_bytes_ = item.retired_ ? 64 : 128 * item.item_count_;
      item.txid_ = revision + 1000;
      item.batch_txid_ = revision + 2000;
    }
    root.revision_ = revision;
    root.item_count_ =
        left.item_count_ + inserted.item_count_ + right.item_count_;
    auto updated = directory->Apply(root, revision, changes, revision);
    ASSERT_TRUE(updated.ok()) << updated.status();
    records.insert(records.end(), changes.begin(), changes.end());
    absl::flat_hash_set<std::uint64_t> committed;
    for (const auto& item : records) {
      committed.insert(item.txid_);
      committed.insert(item.batch_txid_);
    }
    auto recovered = OrderedGroupDirectory::Recover(root, revision, records,
                                                    committed, revision);
    ASSERT_TRUE(recovered.ok()) << recovered.status();
    EXPECT_EQ(updated->root(), recovered->root());
    EXPECT_EQ(updated->total_group_bytes(), recovered->total_group_bytes());
    EXPECT_EQ(updated->retired_groups().size(), revision - 1);
    if (directory->retired_groups().size() >= 32)
      EXPECT_EQ(&updated->retired_groups().front(),
                &directory->retired_groups().front());
    for (std::size_t n = 0; n < updated->groups().size(); ++n) {
      const auto& actual = updated->groups()[n];
      const auto& expected = recovered->groups()[n];
      EXPECT_EQ(actual.id_, expected.id_);
      EXPECT_EQ(actual.previous_, expected.previous_);
      EXPECT_EQ(actual.next_, expected.next_);
      EXPECT_EQ(actual.item_count_, expected.item_count_);
      EXPECT_EQ(updated->FindIndex(actual.id_), n);
      EXPECT_EQ(updated->CountBefore(n), recovered->CountBefore(n));
      EXPECT_EQ(updated->FindRank(updated->CountBefore(n))->group_index_, n);
    }
    EXPECT_EQ(directory->Find(left.id_)->next_, middle.id_);
    for (const auto& item : updated->retired_groups()) {
      const auto* expected = recovered->FindRecord(item.id_);
      ASSERT_NE(expected, nullptr);
      EXPECT_EQ(item.sequence_, expected->sequence_);
      EXPECT_TRUE(item.retired_);
    }
    directory = std::move(updated);
  }
}

TEST(GroupedCollectionTest,
     TailAppendsAndRetirementsPreservePinnedDirectories) {
  for (const auto kind :
       {OrderedCollectionKind::kList, OrderedCollectionKind::kStream}) {
    std::vector<OrderedGroupSnapshot> pages;
    for (std::uint64_t id = 1; id <= 70; ++id) {
      auto page = Page(id, 1, kind);
      page.previous_ = id - 1;
      page.next_ = id == 70 ? 0 : id + 1;
      pages.push_back(std::move(page));
    }
    auto root = Root(pages, 72);
    if (kind == OrderedCollectionKind::kStream) root.stream_length_ = 0;
    auto records = Candidates(pages, 1, 100);
    records.push_back({{.incarnation_ = 17,
                        .id_ = 71,
                        .sequence_ = 1,
                        .lsn_ = 1,
                        .record_token_ = 71,
                        .retired_ = true},
                       100,
                       0});
    auto directory = OrderedGroupDirectory::Recover(root, 1, records, {100});
    ASSERT_TRUE(directory.ok()) << directory.status();
    const auto pinned = *directory;
    for (std::uint64_t revision = 2; revision <= 5; ++revision) {
      std::vector<RecoveredOrderedGroup> changed;
      if (revision == 3 || revision == 5) {
        // Retire a lower identity than the existing tombstone to exercise
        // the sorted merge fallback as well as the append-only path.
        auto removed = directory->groups().front();
        auto next = directory->groups()[1];
        next.previous_ = 0;
        removed.retired_ = true;
        removed.item_count_ = removed.previous_ = removed.next_ = 0;
        changed = {removed, next};
        root.first_group_ = next.id_;
        --root.group_count_;
        --root.item_count_;
      } else {
        RecoveredOrderedGroup tail = directory->groups().back();
        auto inserted = Candidates({Page(root.next_group_id_++, 1, kind)})[0];
        tail.next_ = inserted.id_;
        inserted.previous_ = tail.id_;
        changed = {inserted, tail};
        root.last_group_ = inserted.id_;
        ++root.group_count_;
        ++root.item_count_;
      }
      root.revision_ = revision;
      for (auto& item : changed) item.sequence_ = item.lsn_ = revision;
      auto updated = directory->Apply(root, revision, changed, revision);
      ASSERT_TRUE(updated.ok()) << updated.status();
      if (revision % 2 == 0) {
        EXPECT_EQ(&updated->groups().front(), &directory->groups().front());
        EXPECT_EQ(&updated->retired_groups().front(),
                  &directory->retired_groups().front());
      }
      records.insert(records.end(), changed.begin(), changed.end());
      auto recovered = OrderedGroupDirectory::Recover(root, revision, records,
                                                      {100}, revision);
      ASSERT_TRUE(recovered.ok()) << recovered.status();
      for (std::size_t i = 0; i < updated->groups().size(); ++i) {
        EXPECT_EQ(updated->groups()[i].id_, recovered->groups()[i].id_);
        EXPECT_EQ(updated->CountBefore(i), recovered->CountBefore(i));
        EXPECT_EQ(updated->FindIndex(updated->groups()[i].id_), i);
      }
      for (const auto& item : updated->retired_groups()) {
        ASSERT_NE(recovered->FindRecord(item.id_), nullptr);
        EXPECT_EQ(item.sequence_, recovered->FindRecord(item.id_)->sequence_);
      }
      EXPECT_EQ(pinned.groups().size(), 70);
      EXPECT_EQ(pinned.groups().front().previous_, 0);
      EXPECT_EQ(pinned.groups().back().next_, 0);
      directory = std::move(updated);
    }
  }
}

TEST(GroupedCollectionTest, StreamTailAppendRanksMatchRecoveryAndPinOldViews) {
  // Cross both metadata chunk and Fenwick subtree boundaries. The changed
  // prefix count must affect newly appended subtrees exactly once.
  for (const std::size_t size : {1, 31, 32, 63, 255, 256, 1023, 1024}) {
    SCOPED_TRACE(size);
    std::vector<OrderedGroupSnapshot> pages;
    for (std::size_t i = 0; i < size; ++i) {
      auto page = Page(i + 1, 2 + i % 5, OrderedCollectionKind::kStream);
      page.previous_ = i;
      page.next_ = i + 1 == size ? 0 : i + 2;
      pages.push_back(std::move(page));
    }
    auto root = Root(pages, size + 1);
    root.stream_length_ = 0;
    auto records = Candidates(pages);
    for (auto& record : records)
      record.encoded_bytes_ = record.item_count_ * 100;
    auto directory = OrderedGroupDirectory::Recover(root, 1, records, {});
    ASSERT_TRUE(directory.ok()) << directory.status();
    const auto pinned = *directory;
    for (std::uint64_t revision = 2; revision <= 5; ++revision) {
      std::vector<RecoveredOrderedGroup> changed;
      auto head = directory->groups().front();
      RecoveredOrderedGroup tail = directory->groups().back();
      // Shrink an old prefix as well as growing the tail. A one-page input
      // exercises both roles in the same changed identity.
      if (revision == 2) {
        --head.item_count_;
        head.encoded_bytes_ -= 100;
        --root.item_count_;
        if (head.id_ == tail.id_)
          tail = head;
        else
          changed.push_back(head);
      }
      tail.next_ = root.next_group_id_;
      ++tail.item_count_;
      tail.encoded_bytes_ += 100;
      ++root.item_count_;
      changed.push_back(tail);
      for (int n = 0; n < 3; ++n) {
        auto next = Candidates({Page(root.next_group_id_++, n + 1,
                                     OrderedCollectionKind::kStream)})[0];
        next.previous_ = n == 0 ? tail.id_ : next.id_ - 1;
        next.next_ = n == 2 ? 0 : next.id_ + 1;
        next.encoded_bytes_ = next.item_count_ * 100;
        root.item_count_ += next.item_count_;
        root.last_group_ = next.id_;
        ++root.group_count_;
        changed.push_back(next);
      }
      root.revision_ = revision;
      for (auto& item : changed) item.sequence_ = item.lsn_ = revision;
      std::reverse(changed.begin(), changed.end());
      auto updated = directory->Apply(root, revision, changed, revision);
      ASSERT_TRUE(updated.ok()) << updated.status();
      records.insert(records.end(), changed.begin(), changed.end());
      auto recovered =
          OrderedGroupDirectory::Recover(root, revision, records, {}, revision);
      ASSERT_TRUE(recovered.ok()) << recovered.status();
      EXPECT_EQ(updated->total_group_bytes(), recovered->total_group_bytes());
      for (std::size_t i = 0; i < updated->groups().size(); ++i) {
        EXPECT_EQ(updated->groups()[i].id_, recovered->groups()[i].id_);
        EXPECT_EQ(updated->CountBefore(i), recovered->CountBefore(i));
        EXPECT_EQ(updated->FindIndex(updated->groups()[i].id_), i);
      }
      for (std::uint64_t rank = 0; rank < root.item_count_; ++rank) {
        const auto position = updated->FindRank(rank);
        const auto expected = recovered->FindRank(rank);
        ASSERT_TRUE(position && expected);
        EXPECT_EQ(position->group_index_, expected->group_index_);
        EXPECT_EQ(position->offset_, expected->offset_);
      }
      EXPECT_FALSE(updated->FindRank(root.item_count_));
      if (size > 64)
        EXPECT_EQ(&updated->groups()[32], &directory->groups()[32]);
      EXPECT_EQ(pinned.groups().size(), size);
      EXPECT_EQ(pinned.groups().back().next_, 0);
      EXPECT_EQ(pinned.groups().front().item_count_, 2);
      directory = std::move(updated);
    }
  }
}

TEST(GroupedCollectionTest,
     StreamTailAppendRejectsBrokenLinksAndKeepsGeneralOrder) {
  auto first = Page(1, 2, OrderedCollectionKind::kStream);
  auto last = Page(2, 3, OrderedCollectionKind::kStream);
  first.next_ = 2;
  last.previous_ = 1;
  auto root = Root({first, last}, 3);
  root.stream_length_ = 0;
  const auto records = Candidates({first, last});
  auto directory = OrderedGroupDirectory::Recover(root, 1, records, {});
  ASSERT_TRUE(directory.ok());
  RecoveredOrderedGroup tail = *directory->Find(2);
  tail.next_ = 3;
  std::vector<RecoveredOrderedGroup> changed{tail};
  // Fresh ids are opaque; their logical order need not be monotonic.
  for (const auto id : {3, 5, 4, 6})
    changed.push_back(
        Candidates({Page(id, 1, OrderedCollectionKind::kStream)})[0]);
  for (std::size_t i = 1; i < changed.size(); ++i) {
    changed[i].previous_ = changed[i - 1].id_;
    changed[i].next_ = i + 1 == changed.size() ? 0 : changed[i + 1].id_;
  }
  for (auto& item : changed) item.sequence_ = item.lsn_ = 2;
  root.revision_ = 2;
  root.group_count_ = 6;
  root.item_count_ = 9;
  root.last_group_ = 6;
  root.next_group_id_ = 7;
  auto general = directory->Apply(root, 2, changed, 2);
  ASSERT_TRUE(general.ok()) << general.status();
  EXPECT_EQ(general->groups()[3].id_, 5);
  // The monotonic case must preserve the same connectivity checks.
  std::sort(changed.begin(), changed.end(),
            [](const auto& a, const auto& b) { return a.id_ < b.id_; });
  for (std::size_t i = 1; i < changed.size(); ++i) {
    changed[i].previous_ = changed[i - 1].id_;
    changed[i].next_ = i + 1 == changed.size() ? 0 : changed[i + 1].id_;
  }
  ASSERT_TRUE(directory->Apply(root, 2, changed, 2).ok());
  auto reject = [&](auto alter) {
    auto broken = changed;
    alter(broken);
    EXPECT_FALSE(directory->Apply(root, 2, broken, 2).ok());
    EXPECT_EQ(directory->Find(2)->next_, 0);
  };
  reject([](auto& c) { c[0].next_ = 0; });
  reject([](auto& c) { c[0].previous_ = 0; });
  reject([](auto& c) { c[1].previous_ = 1; });
  reject([](auto& c) { c[2].next_ = 2; });
  reject([](auto& c) { ++c[1].item_count_; });
  reject([](auto& c) { c[1].record_token_ = 0; });
  reject([](auto& c) { c[1].retired_ = true; });
  reject([](auto& c) { c.push_back(c.front()); });
  reject([](auto& c) {
    c[0].encoded_bytes_ = UINT64_MAX;
    c[1].encoded_bytes_ = UINT64_MAX;
  });
  struct ResetMemory {
    ~ResetMemory() { (void)InitMemoryLimit(1024ULL * 1024 * 1024, 1); }
  } reset_memory;
  ASSERT_TRUE(InitMemoryLimit(1, 1).ok());
  EXPECT_EQ(directory->Apply(root, 2, changed, 2).status().code(),
            absl::StatusCode::kResourceExhausted);
  EXPECT_EQ(directory->groups().size(), 2);
  EXPECT_EQ(directory->Find(2)->next_, 0);
}

TEST(GroupedCollectionTest,
     StreamSuffixInsertMatchesRecoveryAcrossShiftedRanks) {
  // Messages precede node/group metadata, so inserting near the tail shifts
  // existing suffix ordinals. Include a suffix beyond the incremental bound
  // to verify the general builder has the same observable result.
  for (const std::size_t size : {300, 1023}) {
    for (const std::size_t trailing : {1, 3, 32, 128, 255, 256}) {
      SCOPED_TRACE(size);
      SCOPED_TRACE(trailing);
      std::vector<OrderedGroupSnapshot> pages;
      for (std::size_t i = 0; i < size; ++i) {
        auto page = Page(i + 1, 2 + i % 5, OrderedCollectionKind::kStream);
        page.previous_ = i;
        page.next_ = i + 1 == size ? 0 : i + 2;
        pages.push_back(std::move(page));
      }
      auto root = Root(pages, size + 1);
      root.stream_length_ = 0;
      auto records = Candidates(pages);
      for (auto& item : records) item.encoded_bytes_ = item.item_count_ * 100;
      auto directory = OrderedGroupDirectory::Recover(root, 1, records, {});
      ASSERT_TRUE(directory.ok());
      const auto pinned = *directory;
      const auto first = size - trailing - 1;
      auto head = directory->groups().front();
      auto left = directory->groups()[first];
      auto right = directory->groups()[first + 1];
      ++head.item_count_;
      head.encoded_bytes_ += 100;
      --left.item_count_;
      left.encoded_bytes_ -= 100;
      left.next_ = root.next_group_id_;
      std::vector<RecoveredOrderedGroup> changed{head, left};
      for (int n = 0; n < 3; ++n) {
        auto inserted = Candidates({Page(root.next_group_id_++, n + 1,
                                         OrderedCollectionKind::kStream)})[0];
        inserted.previous_ = n == 0 ? left.id_ : inserted.id_ - 1;
        inserted.next_ = n == 2 ? right.id_ : inserted.id_ + 1;
        inserted.encoded_bytes_ = inserted.item_count_ * 100;
        root.item_count_ += inserted.item_count_;
        ++root.group_count_;
        changed.push_back(inserted);
      }
      right.previous_ = changed.back().id_;
      changed.push_back(right);
      root.revision_ = 2;
      for (auto& item : changed) item.sequence_ = item.lsn_ = 2;
      std::reverse(changed.begin(), changed.end());
      auto updated = directory->Apply(root, 2, changed, 2);
      ASSERT_TRUE(updated.ok()) << updated.status();
      records.insert(records.end(), changed.begin(), changed.end());
      auto recovered = OrderedGroupDirectory::Recover(root, 2, records, {}, 2);
      ASSERT_TRUE(recovered.ok()) << recovered.status();
      EXPECT_EQ(updated->total_group_bytes(), recovered->total_group_bytes());
      for (std::size_t i = 0; i < updated->groups().size(); ++i) {
        EXPECT_EQ(updated->groups()[i].id_, recovered->groups()[i].id_);
        EXPECT_EQ(updated->CountBefore(i), recovered->CountBefore(i));
        EXPECT_EQ(updated->FindIndex(updated->groups()[i].id_), i);
      }
      for (std::uint64_t rank = 0; rank < root.item_count_; ++rank) {
        const auto position = updated->FindRank(rank);
        const auto expected = recovered->FindRank(rank);
        ASSERT_TRUE(position && expected);
        EXPECT_EQ(position->group_index_, expected->group_index_);
        EXPECT_EQ(position->offset_, expected->offset_);
      }
      if (first >= 64 && trailing < 256)
        EXPECT_EQ(&updated->groups()[32], &directory->groups()[32]);
      EXPECT_EQ(pinned.groups().size(), size);
      EXPECT_EQ(pinned.groups()[first].next_, right.id_);
      EXPECT_EQ(pinned.groups().front().item_count_, 2);
      // Omitting the successor after-image disconnects the new seam even
      // though every inserted page has the expected count and identity.
      changed.erase(changed.begin());
      EXPECT_FALSE(directory->Apply(root, 2, changed, 2).ok());
    }
  }
}

TEST(GroupedCollectionTest, StructuralUpdatesRejectDisconnectedOrInvalidPages) {
  auto first = Page(1, 2), last = Page(2, 3);
  first.next_ = 2;
  last.previous_ = 1;
  auto root = Root({first, last}, 3);
  auto directory =
      OrderedGroupDirectory::Recover(root, 1, Candidates({first, last}), {});
  ASSERT_TRUE(directory.ok()) << directory.status();
  auto inserted = Candidates({Page(3, 1)}, 2).front();
  inserted.previous_ = 2;
  RecoveredOrderedGroup tail = *directory->Find(2);
  tail.next_ = 3;
  tail.sequence_ = tail.lsn_ = 2;
  root.revision_ = 2;
  root.next_group_id_ = 4;
  root.last_group_ = 3;
  root.group_count_ = 3;
  root.item_count_ = 6;
  std::vector<RecoveredOrderedGroup> changes{inserted, tail};
  ASSERT_TRUE(directory->Apply(root, 2, changes, 2).ok());
  auto reject = [&](auto alter) {
    auto broken = changes;
    alter(broken);
    EXPECT_FALSE(directory->Apply(root, 2, broken, 2).ok());
    EXPECT_EQ(directory->Find(2)->next_, 0);
  };
  reject([](auto& c) { c[0].previous_ = 1; });
  reject([](auto& c) { c[0].next_ = 2; });
  reject([](auto& c) { c[1].next_ = 0; });
  reject([](auto& c) { c[0].record_token_ = 0; });
  reject([](auto& c) { c[0].id_ = 4; });
  reject([](auto& c) { c[0].item_count_ = 0; });
  reject([](auto& c) {
    c[0].max_score_ = std::numeric_limits<double>::quiet_NaN();
  });
  reject([](auto& c) { c.push_back(c.front()); });
  auto overflow = changes;
  overflow[0].encoded_bytes_ = UINT64_MAX;
  overflow[1].encoded_bytes_ = UINT64_MAX;
  EXPECT_FALSE(directory->Apply(root, 2, overflow, 2).ok());
}

TEST(GroupedCollectionTest, StreamingMetadataRebuildsBoundsAcrossAnyFraming) {
  const auto infinity = std::numeric_limits<double>::infinity();
  auto page = Page(1, 0, OrderedCollectionKind::kSortedSet);
  page.entries_ = {{"", -infinity},
                   {"a" + std::string(65537, 'x'), -0.0},
                   {"b", 0.0},
                   {"c", 1.5},
                   {"d", infinity}};
  // Retain multi-byte counts as well as header/score/offset chunk boundaries.
  for (unsigned i = 0; i < 252; ++i)
    page.entries_.insert(page.entries_.end() - 1,
                         {std::to_string(i), double(i + 2)});
  for (auto kind :
       {OrderedCollectionKind::kSortedSet, OrderedCollectionKind::kList}) {
    page.kind_ = kind;
    if (kind == OrderedCollectionKind::kList)
      for (auto& entry : page.entries_) entry.score_ = 0;
    for (const bool v1 : {false, true}) {
      const auto encoded =
          v1 ? test::EncodeOrderedGroupV1(page) : EncodeOrderedGroup(page);
      ASSERT_TRUE(encoded.ok()) << encoded.status();
      for (const std::size_t chunk : {1, 7, 12, 63, 64, 65, 4096, 65536}) {
        OrderedGroupMetadataDecoder decoder(encoded->size());
        EXPECT_TRUE(decoder.Read({}).ok());
        for (std::size_t offset = 0; offset < encoded->size(); offset += chunk)
          ASSERT_TRUE(
              decoder.Read(std::string_view(*encoded).substr(offset, chunk))
                  .ok())
              << "chunk=" << chunk << " offset=" << offset;
        const auto metadata = decoder.Finish();
        ASSERT_TRUE(metadata.ok()) << metadata.status();
        EXPECT_EQ(metadata->id_, page.id_);
        EXPECT_EQ(metadata->item_count_, page.entries_.size());
        EXPECT_EQ(metadata->min_score_, page.entries_.front().score_);
        EXPECT_EQ(metadata->max_score_, page.entries_.back().score_);
      }
    }
  }
  page.retired_ = true;
  page.entries_.clear();
  const auto encoded = EncodeOrderedGroup(page);
  ASSERT_TRUE(encoded.ok());
  OrderedGroupMetadataDecoder decoder(encoded->size());
  ASSERT_TRUE(decoder.Read(*encoded).ok());
  const auto retired = decoder.Finish();
  ASSERT_TRUE(retired.ok());
  EXPECT_TRUE(retired->retired_);
  EXPECT_EQ(retired->min_score_, 0);
  EXPECT_EQ(retired->max_score_, 0);
}

TEST(GroupedCollectionTest,
     StreamingMetadataRejectsTruncationInvalidOffsetsAndScores) {
  for (const auto kind :
       {OrderedCollectionKind::kList, OrderedCollectionKind::kSortedSet}) {
    auto page = Page(1, 32, kind);
    const auto encoded = EncodeOrderedGroup(page);
    ASSERT_TRUE(encoded.ok());
    for (std::size_t size = 0; size < encoded->size(); ++size) {
      OrderedGroupMetadataDecoder decoder(encoded->size());
      ASSERT_TRUE(
          decoder.Read(std::string_view(*encoded).substr(0, size)).ok());
      EXPECT_FALSE(decoder.Finish().ok()) << "truncated size=" << size;
    }
    OrderedGroupMetadataDecoder extra(encoded->size());
    ASSERT_TRUE(extra.Read(*encoded).ok());
    EXPECT_FALSE(extra.Read("x").ok());
    EXPECT_FALSE(extra.Finish().ok());
    auto reject = [&](const std::string& corrupt) {
      for (const std::size_t chunk : {1, 7, 4096}) {
        OrderedGroupMetadataDecoder decoder(corrupt.size());
        bool valid = true;
        for (std::size_t offset = 0; valid && offset < corrupt.size();
             offset += chunk)
          valid = decoder.Read(std::string_view(corrupt).substr(offset, chunk))
                      .ok();
        EXPECT_FALSE(decoder.Finish().ok());
      }
    };
    const auto offsets = encoded->size() - (page.entries_.size() + 1) * 4;
    for (std::size_t i = 0; i <= page.entries_.size(); ++i) {
      auto corrupt = *encoded;
      std::fill_n(corrupt.begin() + offsets + i * 4, 4, '\xff');
      reject(corrupt);
    }
    if (kind != OrderedCollectionKind::kSortedSet) continue;
    for (const double score :
         {-1.0, std::numeric_limits<double>::quiet_NaN()}) {
      auto corrupt = *encoded;
      const auto second_score =
          encoded->size() - (page.entries_.size() * 12 + 4) + 8;
      const auto bits = std::bit_cast<std::uint64_t>(score);
      for (unsigned byte = 0; byte < 8; ++byte)
        corrupt[second_score + byte] = static_cast<char>(bits >> (8 * byte));
      reject(corrupt);
    }
  }
}

TEST(GroupedCollectionTest, ScoreBoundsSeekGapsTiesInfinitiesAndExclusiveEnds) {
  const auto infinity = std::numeric_limits<double>::infinity();
  const std::vector<std::pair<double, double>> bounds = {
      {-infinity, -1}, {-0.0, 0.0}, {0, 0}, {0, 10}, {30, infinity}};
  std::vector<OrderedGroupSnapshot> pages;
  for (std::size_t i = 0; i < bounds.size(); ++i) {
    pages.push_back(
        {.kind_ = OrderedCollectionKind::kSortedSet,
         .incarnation_ = 17,
         .id_ = i + 1,
         .previous_ = i,
         .next_ = i + 1 == bounds.size() ? 0 : i + 2,
         .entries_ = {{std::to_string(i) + "a", bounds[i].first},
                      {std::to_string(i) + "b", bounds[i].second}}});
  }
  auto root = Root(pages, pages.size() + 1);
  const auto records = Candidates(pages);
  auto directory = OrderedGroupDirectory::Recover(
      root, 1, records, {}, 1, grouped_test::MemberDirectory(root));
  ASSERT_TRUE(directory.ok()) << directory.status();
  for (double score :
       {-infinity, -2.0, -1.0, -0.0, 0.0, 1.0, 10.0, 11.0, 30.0, infinity}) {
    for (bool exclusive : {false, true}) {
      std::size_t lower = 0, upper = 0;
      while (lower < bounds.size() &&
             (exclusive ? bounds[lower].second <= score
                        : bounds[lower].second < score))
        ++lower;
      while (upper < bounds.size() &&
             (exclusive ? bounds[upper].first < score
                        : bounds[upper].first <= score))
        ++upper;
      EXPECT_EQ(directory->LowerBoundScore(score, exclusive), lower) << score;
      EXPECT_EQ(directory->UpperBoundScore(score, exclusive), upper) << score;
    }
  }
  EXPECT_EQ(directory->LowerBoundScore(0), 1);
  EXPECT_EQ(directory->UpperBoundScore(0), 4);
  EXPECT_EQ(directory->LowerBoundScore(11), directory->UpperBoundScore(11));

  // A new logical view replaces the changed fence, while suspended readers
  // retain the previous directory's score range and rank counts.
  root.revision_ = 2;
  auto changed = records[3];
  changed.sequence_ = changed.lsn_ = 2;
  changed.max_score_ = 20;
  auto updated = directory->Apply(root, 2, std::span(&changed, 1), 2);
  ASSERT_TRUE(updated.ok()) << updated.status();
  EXPECT_EQ(directory->LowerBoundScore(15), 4);
  EXPECT_EQ(updated->LowerBoundScore(15), 3);
  EXPECT_EQ(updated->FindRank(6)->group_index_, 3);
}

TEST(GroupedCollectionTest, RecoveryRejectsInvalidAndNonMonotoneScoreBounds) {
  auto page = Page(1, 2, OrderedCollectionKind::kSortedSet);
  page.next_ = 2;
  auto next = Page(2, 2, OrderedCollectionKind::kSortedSet);
  next.previous_ = 1;
  for (auto& entry : next.entries_) entry.score_ += 2;
  const auto root = Root({page, next}, 3);
  auto records = Candidates({page, next});
  const auto good = records;
  ASSERT_TRUE(OrderedGroupDirectory::Recover(
                  root, 1, records, {}, 1, grouped_test::MemberDirectory(root))
                  .ok());
  records[1].min_score_ = 0;
  EXPECT_FALSE(OrderedGroupDirectory::Recover(
                   root, 1, records, {}, 1, grouped_test::MemberDirectory(root))
                   .ok());
  records = good;
  records[1].min_score_ = 4;
  EXPECT_FALSE(OrderedGroupDirectory::Recover(
                   root, 1, records, {}, 1, grouped_test::MemberDirectory(root))
                   .ok());
  records = good;
  records[1].max_score_ = std::numeric_limits<double>::quiet_NaN();
  EXPECT_FALSE(OrderedGroupDirectory::Recover(
                   root, 1, records, {}, 1, grouped_test::MemberDirectory(root))
                   .ok());
  records = good;
  auto conflicting = records[1];
  conflicting.lsn_ = 2;
  conflicting.max_score_ = 4;
  records.push_back(conflicting);
  EXPECT_FALSE(OrderedGroupDirectory::Recover(
                   root, 1, records, {}, 1, grouped_test::MemberDirectory(root))
                   .ok());
}

}  // namespace
}  // namespace lavik::storage
