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

#include "lavik/storage/detail/grouped/hash.h"

#include <algorithm>
#include <array>
#include <limits>
#include <map>
#include <random>
#include <string>
#include <vector>

#include "gtest/gtest.h"
#include "lavik/memory.h"
#include "lavik/storage/detail/hash_read.h"
#include "lavik/storage/engine.h"

namespace lavik::storage {
namespace {

// Legacy fixture sequences model both order domains equally. Tests for replay
// below call the production API directly with deliberately different C and R.
absl::StatusOr<HashGroupDirectory> Recover(
    GroupedHashRoot root, std::uint64_t sequence,
    std::span<const RecoveredGroupedRecord> candidates,
    const absl::flat_hash_set<std::uint64_t>& committed) {
  root.revision_ = sequence;
  return HashGroupDirectory::Recover(root, sequence, candidates, committed);
}

DigestSeed Seed(unsigned value = 7) {
  DigestSeed seed{};
  for (std::size_t i = 0; i < seed.size(); ++i) seed[i] = value + i;
  return seed;
}

HashValue Value(std::size_t count, std::size_t length = 128) {
  HashValue value;
  for (std::size_t i = 0; i < count; ++i) {
    auto field = "field-" + std::to_string(i);
    value.entries_.push_back({.digest_ = ComputeDigest(field),
                              .field_ = std::move(field),
                              .value_ = std::string(length, 'a' + i % 26)});
  }
  return value;
}

TEST(HashGroupPointProbe, OwnsValidatedBytesAcrossMovesAndKeepsWireFormat) {
  for (std::size_t count : {1U, 3U}) {
    for (std::size_t target = 0; target < count; ++target) {
      for (bool remove : {false, true}) {
        HashGroupSnapshot group{.incarnation_ = 17, .value_ = Value(count, 8)};
        auto& entry = group.value_.entries_[target];
        entry.field_.append("\0\xff", 2);
        const auto field = entry.field_;
        const std::string replacement("\0\1\2\3\xff\xfe\xfd\xfc", 8);
        auto payload = EncodeHashGroup(group);
        ASSERT_TRUE(payload.ok()) << payload.status();
        auto probe = HashGroupPointProbe::Create(*payload, Seed(), field);
        ASSERT_TRUE(probe.ok()) << probe.status();
        ASSERT_TRUE(*probe);
        payload->assign(payload->size(), '!');
        auto moved = std::move(**probe);
        EXPECT_EQ(moved.field(), field);
        EXPECT_EQ(moved.value(), entry.value_);
        auto changed = std::move(moved).Apply(
            remove ? std::nullopt
                   : std::optional<std::string_view>(replacement));
        ASSERT_TRUE(changed.ok()) << changed.status();
        ASSERT_TRUE(changed->prepared_);
        if (remove)
          group.value_.entries_.erase(group.value_.entries_.begin() + target);
        else
          entry.value_ = replacement;
        auto expected = EncodeHashGroup(group);
        auto actual = EncodeHashGroup(*changed);
        ASSERT_TRUE(expected.ok()) << expected.status();
        ASSERT_TRUE(actual.ok()) << actual.status();
        EXPECT_EQ(*actual, *expected);
        auto decoded = DecodeHashGroup(*actual);
        ASSERT_TRUE(decoded.ok()) << decoded.status();
        EXPECT_EQ(decoded->field_count(), count - remove);
      }
    }
  }
}

TEST(HashGroupPointProbe, RejectsUnrelatedCorruptionBeforeCertifyingMatch) {
  HashGroupSnapshot group{.incarnation_ = 17, .value_ = Value(3, 8)};
  auto payload = EncodeHashGroup(group);
  ASSERT_TRUE(payload.ok());
  auto reject = [&](std::string bytes) {
    auto result = HashGroupPointProbe::Create(bytes, Seed(), "field-0");
    EXPECT_EQ(result.status().code(), absl::StatusCode::kDataLoss);
  };
  auto duplicate = *payload;
  duplicate.replace(duplicate.find("field-2"), 7, "field-1");
  reject(duplicate);
  auto count = *payload;
  count[kHashGroupHeaderBytes + 8] = 1;
  reject(count);
  auto route = *payload;
  route[40] = 64;
  reject(route);
  auto truncated = *payload;
  truncated.pop_back();
  reject(truncated);
}

TEST(HashGroupPointProbe, MissingAndOversizedLeavesRequireCheckedFallback) {
  for (const auto length :
       std::array<std::size_t, 2>{8, kCollectionGroupTargetBytes}) {
    HashGroupSnapshot group{.incarnation_ = 17, .value_ = Value(3, length)};
    auto payload = EncodeHashGroup(group);
    ASSERT_TRUE(payload.ok());
    auto duplicate = *payload;
    duplicate.replace(duplicate.find("field-2"), 7, "field-1");
    auto probe = HashGroupPointProbe::Create(duplicate, Seed(), "missing");
    ASSERT_TRUE(probe.ok()) << probe.status();
    EXPECT_FALSE(*probe);
    // The actual fallback decodes and checks routing before any page plan.
    // A missing field must not let unrelated corruption become writable.
    auto decoded = DecodeHashGroup(duplicate);
    EXPECT_EQ(decoded.status().code(), absl::StatusCode::kDataLoss);
    auto route = *payload;
    route[40] = 64;
    probe = HashGroupPointProbe::Create(route, Seed(), "missing");
    ASSERT_TRUE(probe.ok()) << probe.status();
    EXPECT_FALSE(*probe);
    decoded = DecodeHashGroup(route);
    ASSERT_TRUE(decoded.ok()) << decoded.status();
    EXPECT_TRUE(std::any_of(decoded->value_.entries_.begin(),
                            decoded->value_.entries_.end(),
                            [&](const auto& entry) {
                              return !decoded->id_.ContainsHash(
                                  ComputeDigest(entry.field_, Seed()).value_);
                            }));
  }
}

TEST(HashGroupPointProbe, BoundsOwnedCopyAndRejectsGrowingReplacement) {
  HashGroupSnapshot group{.incarnation_ = 17, .value_ = Value(2, 8)};
  auto payload = EncodeHashGroup(group);
  ASSERT_TRUE(payload.ok());
  auto absent = HashGroupPointProbe::Create(*payload, Seed(), "missing");
  ASSERT_TRUE(absent.ok());
  EXPECT_FALSE(*absent);
  auto probe = HashGroupPointProbe::Create(*payload, Seed(), "field-0");
  ASSERT_TRUE(probe.ok());
  ASSERT_TRUE(*probe);
  auto rejected = std::move(**probe).Apply("larger than eight bytes");
  EXPECT_EQ(rejected.status().code(), absl::StatusCode::kInvalidArgument);
  EXPECT_EQ((**probe).value(), group.value_.entries_[0].value_);
  auto aliased = std::move(**probe).Apply((**probe).value());
  ASSERT_TRUE(aliased.ok()) << aliased.status();
  EXPECT_EQ(*EncodeHashGroup(*aliased), *payload);
  group.value_.entries_[1].value_.resize(kCollectionGroupTargetBytes, 'x');
  payload = EncodeHashGroup(group);
  ASSERT_TRUE(payload.ok());
  auto large = HashGroupPointProbe::Create(*payload, Seed(), "field-0");
  ASSERT_TRUE(large.ok());
  EXPECT_FALSE(*large);
}

TEST(CompactHashEdit, MatchesSequentialOwnedUpdates) {
  std::mt19937 random(42);
  for (unsigned trial = 0; trial < 300; ++trial) {
    HashValue original = Value(1 + random() % 64, random() % 128);
    original.entries_.push_back({.field_ = "", .value_ = ""});
    original.entries_.push_back(
        {.field_ = std::string("a\0b", 3), .value_ = std::string("x\0y", 3)});
    auto encoded = EncodeHashValue(original);
    ASSERT_TRUE(encoded.ok());
    std::vector<std::string> field_storage, value_storage;
    const auto n = 1 + random() % 24;
    for (unsigned i = 0; i < n; ++i) {
      field_storage.push_back(
          i % 5 == 0 ? "" : "field-" + std::to_string(random() % 80));
      value_storage.emplace_back(random() % 200,
                                 static_cast<char>(random() % 256));
    }
    std::vector<std::string_view> fields(field_storage.begin(),
                                         field_storage.end());
    std::vector<std::string_view> values(value_storage.begin(),
                                         value_storage.end());
    auto expected = original;
    bool changed = false;
    std::size_t added = 0;
    for (unsigned i = 0; i < n; ++i) {
      auto it = std::find_if(
          expected.entries_.begin(), expected.entries_.end(),
          [&](const auto& entry) { return entry.field_ == fields[i]; });
      if (it == expected.entries_.end()) {
        expected.entries_.push_back({.field_ = std::string(fields[i]),
                                     .value_ = std::string(values[i])});
        ++added;
        changed = true;
      } else {
        changed |= it->value_ != values[i];
        it->value_ = values[i];
      }
    }
    const auto expected_bytes = EncodeHashValue(expected);
    ASSERT_TRUE(expected_bytes.ok());
    auto result = EditCompactHash(*encoded, original.entries_.size(), fields,
                                  values, SIZE_MAX);
    ASSERT_TRUE(result.ok()) << result.status();
    ASSERT_TRUE(result->has_value());
    EXPECT_EQ((**result).changed_, changed);
    EXPECT_EQ((**result).added_, added);
    EXPECT_EQ((**result).count_, expected.entries_.size());
    EXPECT_EQ((**result).payload_, changed ? *expected_bytes : "");
    auto bounded = EditCompactHash(*encoded, original.entries_.size(), fields,
                                   values, expected_bytes->size() - 1);
    ASSERT_TRUE(bounded.ok());
    EXPECT_FALSE(bounded->has_value());
    auto exact = EditCompactHash(*encoded, original.entries_.size(), fields,
                                 values, expected_bytes->size());
    ASSERT_TRUE(exact.ok());
    ASSERT_TRUE(exact->has_value());
  }
}

TEST(CompactHashEdit, NoopTransientChangesBinaryAndBorrowedInputs) {
  HashValue value{
      .entries_ = {{.field_ = "", .value_ = ""},
                   {.field_ = std::string("a\0b", 3), .value_ = "old"}}};
  auto bytes = EncodeHashValue(value);
  ASSERT_TRUE(bytes.ok());
  std::vector<std::string_view> fields{"", ""}, values{"", ""};
  auto result = EditCompactHash(*bytes, 2, fields, values, 16383);
  ASSERT_TRUE(result.ok());
  ASSERT_TRUE(result->has_value());
  EXPECT_FALSE((**result).changed_);
  EXPECT_TRUE((**result).payload_.empty());
  values = {"temporary", ""};
  result = EditCompactHash(*bytes, 2, fields, values, 16383);
  ASSERT_TRUE(result.ok());
  ASSERT_TRUE(result->has_value());
  EXPECT_TRUE((**result).changed_);
  EXPECT_EQ((**result).payload_, *bytes);
  fields = {std::string_view("a\0b", 3)};
  values = {std::string_view("x\0y", 3)};
  result = EditCompactHash(*bytes, 2, fields, values, 16383);
  ASSERT_TRUE(result.ok());
  ASSERT_TRUE(result->has_value());
  bytes->assign(bytes->size(), '!');
  auto decoded = DecodeHashValue((**result).payload_);
  ASSERT_TRUE(decoded.ok());
  EXPECT_EQ(decoded->entries_[1].value_, std::string("x\0y", 3));
}

TEST(CompactHashEdit, ValidatesPastMatchesAndChecksCounts) {
  auto value = Value(2, 32);
  auto bytes = EncodeHashValue(value);
  ASSERT_TRUE(bytes.ok());
  const std::array<std::string_view, 1> fields{"field-0"},
      values{value.entries_[0].value_};
  EXPECT_FALSE(EditCompactHash(*bytes, 3, fields, values, 16383).ok());
  EXPECT_FALSE(EditCompactHash(*bytes, 2, fields, {}, 16383).ok());
  auto broken = *bytes;
  const auto second = kHashValueHeaderBytes + 8 + 7 + 32;
  broken[second] = static_cast<char>(255);
  // A no-op on the first field must still reject a damaged later entry.
  EXPECT_FALSE(EditCompactHash(broken, 2, fields, values, 16383).ok());
  broken = *bytes;
  broken.replace(broken.find("field-1"), 7, "field-0");
  EXPECT_FALSE(EditCompactHash(broken, 2, fields, values, 16383).ok());
}

TEST(CompactHashEdit, DeletePlanMatchesSequentialSetRemoval) {
  std::mt19937 random(91);
  for (unsigned trial = 0; trial < 200; ++trial) {
    auto original = Value(1 + random() % 256, 0);
    original.entries_.push_back({.field_ = "", .value_ = ""});
    original.entries_.push_back(
        {.field_ = std::string("a\0b", 3), .value_ = ""});
    auto bytes = EncodeHashValue(original);
    ASSERT_TRUE(bytes.ok());
    std::vector<std::string> storage;
    for (unsigned i = 0; i < 32; ++i)
      storage.push_back("field-" + std::to_string(random() % 256));
    std::vector<std::string_view> fields(storage.begin(), storage.end());
    fields.insert(fields.end(), {"", "", std::string_view("a\0b", 3)});
    auto expected = original;
    std::size_t removed = 0;
    for (auto field : fields) {
      auto it = std::find_if(
          expected.entries_.begin(), expected.entries_.end(),
          [&](const auto& entry) { return entry.field_ == field; });
      if (it != expected.entries_.end()) {
        expected.entries_.erase(it);
        ++removed;
      }
    }
    auto planned = PlanCompactHashEdit(*bytes, original.entries_.size(), fields,
                                       {}, 16383, CompactHashEditKind::kDelete);
    ASSERT_TRUE(planned.ok()) << planned.status();
    ASSERT_TRUE(planned->has_value());
    // Moving a plan must retain its framing even when its parts spill inline
    // capacity; the old image and request storage remain the byte owners.
    auto plan = std::move(**planned);
    EXPECT_EQ(plan.removed_, removed);
    EXPECT_EQ(plan.count_, expected.entries_.size());
    auto encoded = EncodeInlineRecordPayload(plan.payload_);
    ASSERT_TRUE(encoded.ok());
    if (expected.entries_.empty()) {
      EXPECT_TRUE(encoded->empty());
    } else {
      auto reference = EncodeHashValue(expected);
      ASSERT_TRUE(reference.ok());
      EXPECT_EQ(*encoded, *reference);
    }
  }
}

TEST(CompactHashEdit, DeleteValidatesNoopTailAndLastMember) {
  HashValue value{.entries_ = {{.field_ = "a", .value_ = ""},
                               {.field_ = "b", .value_ = ""}}};
  auto bytes = EncodeHashValue(value);
  ASSERT_TRUE(bytes.ok());
  const std::array<std::string_view, 1> missing{"absent"};
  auto no_op = PlanCompactHashEdit(*bytes, 2, missing, {}, 16383,
                                   CompactHashEditKind::kDelete);
  ASSERT_TRUE(no_op.ok());
  ASSERT_TRUE(no_op->has_value());
  EXPECT_FALSE((**no_op).changed_);
  EXPECT_TRUE((**no_op).payload_.empty());
  EXPECT_FALSE(PlanCompactHashEdit(*bytes + "x", 2, missing, {}, 16383,
                                   CompactHashEditKind::kDelete)
                   .ok());
  const std::array<std::string_view, 3> all{"b", "a", "a"};
  auto empty = PlanCompactHashEdit(*bytes, 2, all, {}, 16383,
                                   CompactHashEditKind::kDelete);
  ASSERT_TRUE(empty.ok());
  ASSERT_TRUE(empty->has_value());
  EXPECT_EQ((**empty).removed_, 2);
  EXPECT_EQ((**empty).count_, 0);
  EXPECT_TRUE((**empty).payload_.empty());
}

TEST(HashGroupEdits, OrderedDuplicatesOwnTheirBytesAndKeepWireFormat) {
  HashGroupSnapshot group{.incarnation_ = 17, .value_ = Value(8, 64)};
  auto payload = EncodeHashGroup(group);
  ASSERT_TRUE(payload.ok());
  std::vector<HashEntryView> edits{{"field-0", "first"},
                                   {"new", "a"},
                                   {"field-0", "last"},
                                   {"new", "b"},
                                   {"", "empty field"}};
  auto result =
      ApplyHashGroupEdits(*payload, Seed(), HashGroupEditKind::kSet, edits);
  ASSERT_TRUE(result.ok()) << result.status();
  EXPECT_EQ(result->added_, 2);
  ASSERT_EQ(result->leaves_.size(), 1);
  auto& leaf = result->leaves_[0];
  ASSERT_TRUE(leaf.prepared_);
  EXPECT_EQ(leaf.field_count(), 10);
  payload->assign(payload->size(), '!');
  edits.clear();
  auto encoded = EncodeHashGroup(leaf);
  ASSERT_TRUE(encoded.ok()) << encoded.status();
  auto decoded = DecodeHashGroup(*encoded);
  ASSERT_TRUE(decoded.ok()) << decoded.status();
  std::map<std::string, std::string> actual;
  for (const auto& entry : decoded->value_.entries_)
    actual.emplace(entry.field_, entry.value_);
  EXPECT_EQ(actual.size(), 10);
  EXPECT_EQ(actual["field-0"], "last");
  EXPECT_EQ(actual["new"], "b");
  EXPECT_EQ(actual[""], "empty field");
  EXPECT_EQ(*encoded, *EncodeHashGroup(*decoded));
  // Prepared bytes include the envelope and can be borrowed by an inline
  // writer. A different identity must not reuse that certified envelope.
  EXPECT_EQ(leaf.prepared_->record_payload(), *encoded);
  EXPECT_EQ(leaf.prepared_->bytes(),
            std::string_view(*encoded).substr(kHashGroupHeaderBytes));
  EXPECT_TRUE(DecodeHashValue(leaf.prepared_->bytes()).ok());
  auto cursor = HashGroupEncoder::Create(leaf);
  ASSERT_TRUE(cursor.ok());
  auto part = cursor->Next();
  ASSERT_TRUE(part.has_value());
  EXPECT_EQ(part->data(), leaf.prepared_->record_payload().data());
  EXPECT_EQ(part->size(), cursor->encoded_bytes());
  EXPECT_FALSE(cursor->Next());
  ++leaf.incarnation_;
  EXPECT_FALSE(HashGroupEncoder::Create(leaf).ok());
  --leaf.incarnation_;
  leaf.id_ = {0, 1};
  EXPECT_FALSE(HashGroupEncoder::Create(leaf).ok());
}

TEST(HashGroupEdits, NxNoopsRepeatedRemovalAndEmptyLeaf) {
  HashGroupSnapshot group{.incarnation_ = 17, .value_ = Value(1)};
  auto payload = EncodeHashGroup(group);
  ASSERT_TRUE(payload.ok());
  const std::array<HashEntryView, 3> edits{
      {{"field-0", "changed"}, {"new", "first"}, {"new", "last"}}};
  auto result = ApplyHashGroupEdits(*payload, Seed(),
                                    HashGroupEditKind::kSetIfAbsent, edits);
  ASSERT_TRUE(result.ok()) << result.status();
  EXPECT_EQ(result->added_, 1);
  auto encoded = EncodeHashGroup(result->leaves_[0]);
  ASSERT_TRUE(encoded.ok());
  auto decoded = DecodeHashGroup(*encoded);
  ASSERT_TRUE(decoded.ok());
  EXPECT_EQ(decoded->value_.entries_[0].value_, std::string(128, 'a'));
  EXPECT_EQ(decoded->value_.entries_[1].value_, "first");
  auto noop = ApplyHashGroupEdits(*encoded, Seed(),
                                  HashGroupEditKind::kSetIfAbsent, edits);
  ASSERT_TRUE(noop.ok());
  EXPECT_FALSE(noop->changed_);
  EXPECT_TRUE(noop->leaves_.empty());
  const std::array<HashEntryView, 4> removals{
      {{"new", ""}, {"new", ""}, {"absent", ""}, {"field-0", ""}}};
  auto removed = ApplyHashGroupEdits(*encoded, Seed(),
                                     HashGroupEditKind::kDelete, removals);
  ASSERT_TRUE(removed.ok()) << removed.status();
  EXPECT_EQ(removed->removed_, 2);
  ASSERT_EQ(removed->leaves_.size(), 1);
  EXPECT_EQ(removed->leaves_[0].field_count(), 0);
  auto empty = EncodeHashGroup(removed->leaves_[0]);
  ASSERT_TRUE(empty.ok());
  EXPECT_EQ(empty->size(), kHashGroupHeaderBytes);
  EXPECT_EQ(removed->leaves_[0].prepared_->record_payload(), *empty);
  EXPECT_TRUE(removed->leaves_[0].prepared_->bytes().empty());
  EXPECT_TRUE(DecodeHashGroup(*empty).ok());
}

TEST(HashGroupEdits,
     PointEditsMatchBatchEncodingAcrossEmptySplitAndBinaryData) {
  for (const auto count : {0, 1, 7, 200}) {
    auto value = Value(count, 128);
    if (count != 0) value.entries_[0].field_.clear();
    HashGroupSnapshot group{.incarnation_ = 17, .value_ = std::move(value)};
    auto payload = EncodeHashGroup(group);
    ASSERT_TRUE(payload.ok()) << payload.status();
    for (const auto kind :
         {HashGroupEditKind::kSet, HashGroupEditKind::kSetIfAbsent,
          HashGroupEditKind::kDelete}) {
      for (const auto& field : {std::string{}, std::string("field-3"),
                                std::string("new\0field", 9)}) {
        for (const auto& bytes :
             {std::string{}, std::string("v\0", 2), std::string(128, 'd'),
              std::string(9000, 'x')}) {
          SCOPED_TRACE(testing::Message() << count << ":" << int(kind) << ":"
                                          << field << ":" << bytes.size());
          const std::array<HashEntryView, 2> edits{
              {{field, bytes}, {field, bytes}}};
          auto point = ApplyHashGroupEdits(*payload, Seed(), kind,
                                           std::span(edits).first(1));
          auto batch = ApplyHashGroupEdits(*payload, Seed(), kind, edits);
          ASSERT_TRUE(point.ok()) << point.status();
          ASSERT_TRUE(batch.ok()) << batch.status();
          EXPECT_EQ(point->changed_, batch->changed_);
          EXPECT_EQ(point->added_, batch->added_);
          EXPECT_EQ(point->removed_, batch->removed_);
          ASSERT_EQ(point->leaves_.size(), batch->leaves_.size());
          for (std::size_t i = 0; i < point->leaves_.size(); ++i) {
            auto encoded = EncodeHashGroup(point->leaves_[i]);
            auto expected = EncodeHashGroup(batch->leaves_[i]);
            ASSERT_TRUE(encoded.ok()) << encoded.status();
            ASSERT_TRUE(expected.ok()) << expected.status();
            EXPECT_EQ(*encoded, *expected);
            EXPECT_TRUE(DecodeHashGroup(*encoded).ok());
          }
        }
      }
    }
  }
}

TEST(HashGroupEdits, SplitsAndOversizedValuesKeepOwnedStreamingPath) {
  HashGroupSnapshot group{.incarnation_ = 17, .value_ = Value(64, 64)};
  auto payload = EncodeHashGroup(group);
  ASSERT_TRUE(payload.ok());
  std::string large(100000, 'x');
  const std::array<HashEntryView, 1> edits{{{"large", large}}};
  auto result =
      ApplyHashGroupEdits(*payload, Seed(), HashGroupEditKind::kSet, edits);
  ASSERT_TRUE(result.ok()) << result.status();
  ASSERT_GT(result->leaves_.size(), 1);
  std::size_t count = 0;
  bool found = false;
  for (const auto& leaf : result->leaves_) {
    EXPECT_FALSE(leaf.prepared_);
    auto encoded = EncodeHashGroup(leaf);
    ASSERT_TRUE(encoded.ok());
    auto decoded = DecodeHashGroup(*encoded);
    ASSERT_TRUE(decoded.ok());
    for (const auto& entry : decoded->value_.entries_) {
      ++count;
      EXPECT_TRUE(
          leaf.id_.ContainsHash(ComputeDigest(entry.field_, Seed()).value_));
      if (entry.field_ == "large") {
        found = true;
        EXPECT_EQ(entry.value_, large);
      }
    }
  }
  EXPECT_TRUE(found);
  EXPECT_EQ(count, 65);
}

TEST(HashGroupEdits, RejectsCorruptionBeforeApplyingEvenANoop) {
  HashGroupSnapshot group{.incarnation_ = 17, .value_ = Value(2, 32)};
  auto payload = EncodeHashGroup(group);
  ASSERT_TRUE(payload.ok());
  const std::array<HashEntryView, 1> edits{{{"missing", ""}}};
  auto reject = [&](std::string bytes) {
    auto result =
        ApplyHashGroupEdits(bytes, Seed(), HashGroupEditKind::kDelete, edits);
    EXPECT_EQ(result.status().code(), absl::StatusCode::kDataLoss);
  };
  auto truncated = *payload;
  truncated.pop_back();
  reject(truncated);
  auto duplicate = *payload;
  duplicate.replace(duplicate.find("field-1"), 7, "field-0");
  reject(duplicate);
  auto count = *payload;
  count[kHashGroupHeaderBytes + 8] = 1;
  reject(count);
  auto route = *payload;
  route[40] = 64;  // Canonical prefix zero; these fields do not hash to zero.
  reject(route);
}

GroupedHashRoot Root(std::uint64_t count, std::uint32_t groups = 1) {
  return {.incarnation_ = 17,
          .seed_ = Seed(),
          .field_count_ = count,
          .group_count_ = groups,
          .revision_ = 1};
}

std::vector<RecoveredGroupedRecord> Candidates(
    const std::vector<HashGroupSnapshot>& groups, std::uint64_t seq = 1,
    std::uint64_t txid = 0) {
  std::vector<RecoveredGroupedRecord> candidates;
  for (const auto& group : groups) {
    candidates.push_back({.incarnation_ = group.incarnation_,
                          .id_ = group.id_,
                          .sequence_ = seq,
                          .lsn_ = seq,
                          .txid_ = txid,
                          .field_count_ = group.value_.entries_.size(),
                          .record_token_ = candidates.size() + 1,
                          .retired_ = group.retired_});
  }
  return candidates;
}

TEST(GroupedHashTest, MergePublicationPreservesDisjointChanges) {
  auto pages = GroupHashValue(Value(128), 17, Seed(), 1024);
  ASSERT_TRUE(pages.ok());
  ASSERT_GT(pages->size(), 2);
  auto records = Candidates(*pages);
  auto base = Recover(Root(128, pages->size()), 1, records, {});
  ASSERT_TRUE(base.ok()) << base.status();
  auto plan_root = base->root();
  --plan_root.field_count_;
  auto changed = pages->front();
  ASSERT_FALSE(changed.value_.entries_.empty());
  changed.value_.entries_.pop_back();
  const auto writes = std::span(&changed, 1);

  auto other = records.back();
  ASSERT_GT(other.field_count_, 0);
  --other.field_count_;
  other.sequence_ = other.lsn_ = 2;
  auto current_root = base->root();
  current_root.revision_ = 2;
  --current_root.field_count_;
  auto current = base->Apply(current_root, 2, std::span(&other, 1));
  ASSERT_TRUE(current.ok()) << current.status();
  auto merged = MergeHashPublication(*base, *current, plan_root, writes);
  ASSERT_TRUE(merged.ok()) << merged.status();
  EXPECT_EQ(merged->field_count_, 126);
  EXPECT_EQ(merged->revision_, 0);
  EXPECT_EQ(merged->group_count_, base->root().group_count_);

  ++plan_root.group_count_;
  EXPECT_TRUE(absl::IsFailedPrecondition(
      MergeHashPublication(*base, *current, plan_root, writes).status()));
  --plan_root.group_count_;
  changed.retired_ = true;
  EXPECT_TRUE(absl::IsFailedPrecondition(
      MergeHashPublication(*base, *current, plan_root, writes).status()));
}

TEST(GroupedHashDeathTest,
     MergePublicationRequiresProtectedLeavesAndValidPlan) {
  auto pages = GroupHashValue(Value(128), 17, Seed(), 1024);
  ASSERT_TRUE(pages.ok());
  auto records = Candidates(*pages);
  auto base = Recover(Root(128, pages->size()), 1, records, {});
  ASSERT_TRUE(base.ok()) << base.status();
  auto planned = base->root();
  const auto writes = std::span(&pages->front(), 1);
  auto overlap = records.front();
  overlap.sequence_ = overlap.lsn_ = 2;
  auto current_root = base->root();
  current_root.revision_ = 2;
  auto current = base->Apply(current_root, 2, std::span(&overlap, 1));
  ASSERT_TRUE(current.ok()) << current.status();
  EXPECT_DEATH(
      {
        const auto merged =
            MergeHashPublication(*base, *current, planned, writes);
        (void)merged;
      },
      "Hash page changed while protected");
  --planned.field_count_;
  EXPECT_DEATH(
      {
        const auto merged = MergeHashPublication(*base, *base, planned, writes);
        (void)merged;
      },
      "Hash plan count disagrees with pages");
}

TEST(GroupedHashTest, PrefixBoundsIncludeZeroAndFullWidth) {
  const auto maximum = std::numeric_limits<std::uint64_t>::max();
  EXPECT_TRUE((GroupedRecordId{}).ContainsHash(0));
  EXPECT_TRUE((GroupedRecordId{}).ContainsHash(maximum));
  EXPECT_EQ((GroupedRecordId{}).LastHash(), maximum);
  EXPECT_FALSE((GroupedRecordId{1, 0}).IsHashPrefix());
  EXPECT_FALSE((GroupedRecordId{0, 65}).IsHashPrefix());
  EXPECT_TRUE((GroupedRecordId{maximum, 64}).ContainsHash(maximum));
  EXPECT_FALSE((GroupedRecordId{maximum, 64}).ContainsHash(maximum - 1));
  EXPECT_EQ((GroupedRecordId{0, 1}).LastHash(), maximum >> 1);
}

TEST(GroupedHashTest, CompactPayloadHasAnExplicitLittleEndianHeader) {
  constexpr std::array<unsigned char, 42> fixture{
      'L', 'H', 'V', 'A', 'L', 'U', 'E', '1', 1, 0, 0,  0, 32,  0,
      0,   0,   1,   0,   0,   0,   0,   0,   0, 0, 42, 0, 0,   0,
      0,   0,   0,   0,   1,   0,   0,   0,   1, 0, 0,  0, 'f', 'v'};
  const std::string bytes(fixture.begin(), fixture.end());
  auto value = DecodeHashValue(bytes);
  ASSERT_TRUE(value.ok()) << value.status();
  ASSERT_EQ(value->entries_.size(), 1);
  EXPECT_EQ(value->entries_[0].field_, "f");
  EXPECT_EQ(value->entries_[0].value_, "v");
  auto encoded = EncodeHashValue(*value);
  ASSERT_TRUE(encoded.ok()) << encoded.status();
  constexpr std::array<unsigned char, 26> current{
      'L', 'H', 'V', 'A', 'L', 'U', 'E', '2', 1, 0, 0, 0,   26,
      0,   0,   0,   1,   0,   0,   0,   1,   0, 0, 0, 'f', 'v'};
  EXPECT_EQ(*encoded, std::string(current.begin(), current.end()));
  for (std::size_t offset : {8, 12, 16, 20, 24, 32, 36}) {
    auto broken = bytes;
    broken[offset] = static_cast<char>(0xff);
    EXPECT_FALSE(DecodeHashValue(broken).ok());
  }
}

TEST(CompactHashEdit, RewritesLegacyAndRetainsDemotedSeedIncludingZero) {
  auto value = Value(2, 8);
  auto bytes = EncodeHashValue(value);
  ASSERT_TRUE(bytes.ok());
  std::string legacy;
  AppendHashWireHeader(legacy, 2, bytes->size() + 16);
  legacy.append(*bytes, kHashValueHeaderBytes);
  const std::array<std::string_view, 1> field{"field-0"}, data{"replaced"};
  auto edit = EditCompactHash(legacy, 2, field, data, bytes->size());
  ASSERT_TRUE(edit.ok() && edit->has_value());
  value.entries_[0].value_ = data.front();
  EXPECT_EQ((**edit).payload_, *EncodeHashValue(value));

  for (const auto seed : {DigestSeed{}, Seed()}) {
    value.seed_ = seed;
    auto seeded = EncodeHashValue(value);
    ASSERT_TRUE(seeded.ok());
    ASSERT_EQ(seeded->size(), bytes->size() + sizeof(seed));
    EXPECT_EQ(seeded->substr(0, 8), "LHVALUE2");
    EXPECT_EQ(static_cast<unsigned char>((*seeded)[15]), 0x80);
    EXPECT_EQ(seeded->substr(16, 16),
              std::string_view(reinterpret_cast<const char*>(seed.data()),
                               seed.size()));
    auto decoded = DecodeHashValue(*seeded);
    ASSERT_TRUE(decoded.ok());
    EXPECT_EQ(decoded->seed_, seed);
    const std::array<std::string_view, 1> changed{"new"};
    auto updated = EditCompactHash(*seeded, 2, field, changed, seeded->size());
    ASSERT_TRUE(updated.ok() && updated->has_value());
    auto after = DecodeHashValue((**updated).payload_);
    ASSERT_TRUE(after.ok());
    EXPECT_EQ(after->seed_, seed);
    EXPECT_EQ(after->entries_[0].value_, "new");
    for (std::size_t length = 16; length < 32; ++length) {
      auto truncated = seeded->substr(0, length);
      truncated[12] = static_cast<char>(length);
      EXPECT_FALSE(HashValueReader::Open(truncated).ok());
    }
  }
}

TEST(HashGroupEdits, LegacyPointEditsRewriteOnlyTheTouchedLeaf) {
  HashGroupSnapshot group{.incarnation_ = 17, .value_ = Value(3, 8)};
  auto current = EncodeHashGroup(group);
  ASSERT_TRUE(current.ok());
  auto legacy = current->substr(0, kHashGroupHeaderBytes);
  const auto body =
      current->substr(kHashGroupHeaderBytes + kHashValueHeaderBytes);
  const auto size = body.size() + kLegacyHashValueHeaderBytes;
  for (unsigned i = 0; i < 4; ++i)
    legacy[36 + i] = static_cast<char>(size >> (8 * i));
  AppendHashWireHeader(legacy, 3, size);
  legacy += body;
  ASSERT_TRUE(DecodeHashGroup(legacy).ok());
  const HashEntryView change{"field-1", "12345678"};
  auto edit = ApplyHashGroupEdits(legacy, Seed(), HashGroupEditKind::kSet,
                                  {&change, 1});
  ASSERT_TRUE(edit.ok()) << edit.status();
  ASSERT_EQ(edit->leaves_.size(), 1);
  group.value_.entries_[1].value_ = change.value_;
  auto expected = EncodeHashGroup(group);
  ASSERT_TRUE(expected.ok());
  EXPECT_EQ(*EncodeHashGroup(edit->leaves_.front()), *expected);
  for (bool remove : {false, true}) {
    auto probe = HashGroupPointProbe::Create(legacy, Seed(), change.field_);
    ASSERT_TRUE(probe.ok() && probe->has_value());
    auto result = std::move(**probe).Apply(
        remove ? std::nullopt : std::optional(change.value_));
    ASSERT_TRUE(result.ok()) << result.status();
    if (remove) group.value_.entries_.erase(group.value_.entries_.begin() + 1);
    EXPECT_EQ(*EncodeHashGroup(*result), *EncodeHashGroup(group));
  }
}

TEST(GroupedHashTest, CompactEncodingMatchesAppendReferenceAtUnalignedLengths) {
  HashValue value;
  for (const std::size_t length :
       {0, 1, 7, 15, 16, 127, 128, 255, 256, 65537}) {
    auto& entry = value.entries_.emplace_back();
    entry.field_.resize(length);
    entry.value_.resize(length + 1);
    for (std::size_t i = 0; i < entry.field_.size(); ++i)
      entry.field_[i] = static_cast<char>(i);
    for (std::size_t i = 0; i < entry.value_.size(); ++i)
      entry.value_[i] = static_cast<char>(255 - i);
  }
  // Independent append-based reference checks every durable byte, including
  // binary strings, multi-byte lengths, and headers starting at odd offsets.
  // A round trip alone could miss matching encoder/decoder format mistakes.
  std::size_t bytes = kHashValueHeaderBytes;
  for (const auto& entry : value.entries_)
    bytes += 8 + entry.field_.size() + entry.value_.size();
  std::string reference;
  auto append_integer = [&](std::uint64_t number, std::size_t width) {
    for (std::size_t i = 0; i < width; ++i)
      reference.push_back(static_cast<char>(number >> (8 * i)));
  };
  append_integer(kHashValueMagic, 8);
  append_integer(value.entries_.size(), 4);
  append_integer(bytes, 4);
  for (const auto& entry : value.entries_) {
    append_integer(entry.field_.size(), 4);
    append_integer(entry.value_.size(), 4);
    reference.append(entry.field_);
    reference.append(entry.value_);
  }
  auto encoded = EncodeHashValue(value);
  ASSERT_TRUE(encoded.ok()) << encoded.status();
  EXPECT_EQ(*encoded, reference);
  EXPECT_EQ((*encoded)[encoded->size()], '\0');
  EXPECT_FALSE(EncodeHashValue(HashValue{}).ok());
}

TEST(GroupedHashTest, CompactReaderPreservesBinaryViewsAndCopiedPosition) {
  auto value = Value(3);
  value.entries_[0].field_ = std::string("a\0b", 3);
  value.entries_[0].value_ = std::string("\0x\xff", 3);
  value.entries_[1].field_.clear();
  value.entries_[1].value_.clear();
  auto encoded = EncodeHashValue(value);
  ASSERT_TRUE(encoded.ok()) << encoded.status();
  auto reader = HashValueReader::Open(*encoded);
  ASSERT_TRUE(reader.ok()) << reader.status();
  ASSERT_EQ(reader->size(), value.entries_.size());
  auto copy = *reader;
  for (const auto& expected : value.entries_) {
    auto entry = reader->Next();
    ASSERT_TRUE(entry.ok()) << entry.status();
    EXPECT_EQ(entry->field_, expected.field_);
    EXPECT_EQ(entry->value_, expected.value_);
    EXPECT_GE(entry->field_.data(), encoded->data());
    EXPECT_LE(entry->value_.data() + entry->value_.size(),
              encoded->data() + encoded->size());
  }
  EXPECT_EQ(reader->Next().status().code(), absl::StatusCode::kOutOfRange);
  auto first = copy.Next();
  ASSERT_TRUE(first.ok()) << first.status();
  EXPECT_EQ(first->field_, value.entries_[0].field_);
}

TEST(GroupedHashTest, CompactReaderFindConsumesThroughMatchAndKeepsErrors) {
  auto value = Value(3);
  value.entries_[0].field_ = std::string("a\0b", 3);
  value.entries_[0].value_.clear();
  auto encoded = EncodeHashValue(value);
  ASSERT_TRUE(encoded.ok());
  auto reader = HashValueReader::Open(*encoded);
  ASSERT_TRUE(reader.ok());
  auto empty = reader->Find(value.entries_[0].field_);
  ASSERT_TRUE(empty.ok());
  ASSERT_TRUE(empty->has_value());
  EXPECT_TRUE((**empty).empty());
  auto copy = *reader;
  auto last = reader->Find(value.entries_[2].field_);
  ASSERT_TRUE(last.ok());
  ASSERT_TRUE(last->has_value());
  EXPECT_EQ(**last, value.entries_[2].value_);
  EXPECT_GE((**last).data(), encoded->data());
  EXPECT_LE((**last).data() + (**last).size(),
            encoded->data() + encoded->size());
  EXPECT_EQ(reader->Next().status().code(), absl::StatusCode::kOutOfRange);
  auto second = copy.Next();
  ASSERT_TRUE(second.ok());
  EXPECT_EQ(second->field_, value.entries_[1].field_);

  auto broken = *encoded;
  broken.replace(broken.find("field-1") - 8, 4, 4, '\xff');
  auto bad = HashValueReader::Open(broken);
  ASSERT_TRUE(bad.ok());
  EXPECT_TRUE(bad->Find(value.entries_[0].field_).ok());
  const auto failure = bad->Find("absent");
  EXPECT_EQ(failure.status().message(), "Hash entry is truncated");
  EXPECT_EQ(bad->Next().status(), failure.status());
  EXPECT_EQ(bad->Find("absent").status(), failure.status());
}

TEST(GroupedHashTest, CompactReaderRejectsMalformedUnselectedBytes) {
  auto encoded = EncodeHashValue(Value(2));
  ASSERT_TRUE(encoded.ok()) << encoded.status();
  auto check = [](std::string_view payload) {
    auto reader = HashValueReader::Open(payload);
    if (!reader.ok()) return reader.status();
    for (std::size_t i = 0; i < reader->size(); ++i) {
      auto entry = reader->Next();
      if (!entry.ok()) {
        // A failed read must remain failed rather than skipping bad bytes.
        EXPECT_EQ(reader->Next().status(), entry.status());
        return entry.status();
      }
    }
    return absl::OkStatus();
  };
  auto set_size = [](std::string& payload) {
    for (std::size_t i = 0; i < 4; ++i)
      payload[12 + i] = static_cast<char>(payload.size() >> (8 * i));
  };
  for (std::size_t length = 0; length < encoded->size(); ++length) {
    auto broken = encoded->substr(0, length);
    EXPECT_FALSE(check(broken).ok()) << length;
    if (length >= kHashValueHeaderBytes) {
      set_size(broken);
      EXPECT_FALSE(check(broken).ok()) << length;
    }
  }
  auto trailing = *encoded + "x";
  set_size(trailing);
  EXPECT_EQ(check(trailing).message(), "Hash value has trailing bytes");
  for (std::size_t offset : {0, 8, 12, 16, 20}) {
    auto broken = *encoded;
    for (std::size_t i = 0; i < 4; ++i) broken[offset + i] = '\xff';
    EXPECT_FALSE(check(broken).ok()) << offset;
  }
  // Lowering the count can leave a syntactically valid first pair: the final
  // Next must still reject the omitted pair, even for HKEYS/HVALS selection.
  auto wrong_count = *encoded;
  wrong_count[8] = 1;
  EXPECT_EQ(check(wrong_count).message(), "Hash value has trailing bytes");
}

TEST(GroupedHashTest, RootRoundTripsAndRejectsMalformedEnvelopes) {
  const auto root = Root(100, 9);
  auto encoded = EncodeGroupedHashRoot(root);
  ASSERT_TRUE(encoded.ok()) << encoded.status();
  EXPECT_EQ(encoded->size(), kGroupedHashRootBytes);
  auto decoded = DecodeGroupedHashRoot(*encoded);
  ASSERT_TRUE(decoded.ok()) << decoded.status();
  EXPECT_EQ(*decoded, root);
  for (std::size_t length = 0; length < encoded->size(); ++length) {
    EXPECT_FALSE(DecodeGroupedHashRoot(encoded->substr(0, length)).ok());
  }
  EXPECT_FALSE(DecodeGroupedHashRoot(*encoded + "x").ok());
  for (std::size_t offset : {0, 8, 12, 52}) {
    auto broken = *encoded;
    broken[offset] ^= 0x7f;
    EXPECT_FALSE(DecodeGroupedHashRoot(broken).ok());
  }
  auto invalid = root;
  invalid.incarnation_ = 0;
  EXPECT_FALSE(EncodeGroupedHashRoot(invalid).ok());
  invalid = root;
  invalid.field_count_ = 0;
  EXPECT_FALSE(EncodeGroupedHashRoot(invalid).ok());
}

TEST(GroupedHashTest, RejectsInnerCountBeforeDecodingEntryStorage) {
  HashGroupSnapshot group{.incarnation_ = 17, .value_ = Value(1, 4096)};
  auto encoded = EncodeHashGroup(group);
  ASSERT_TRUE(encoded.ok()) << encoded.status();
  // Still plausible relative to the payload length, but greater than the
  // captured outer count used to admit the decoded page's vector capacity.
  (*encoded)[kHashGroupHeaderBytes + 8] = static_cast<char>(128);
  auto metadata = DecodeHashGroupMetadata(*encoded, encoded->size());
  ASSERT_TRUE(metadata.ok()) << metadata.status();
  ASSERT_EQ(metadata->field_count_, 1);
  auto decoded = DecodeHashGroup(*encoded);
  ASSERT_FALSE(decoded.ok());
  EXPECT_EQ(decoded.status().code(), absl::StatusCode::kDataLoss);
  EXPECT_EQ(decoded.status().message(),
            "Hash group inner count disagrees with envelope");
}

TEST(GroupedHashTest, ReplayCommandSequenceIsIndependentOfGroupRevision) {
  auto root = Root(1);
  root.revision_ = 100;
  std::vector<RecoveredGroupedRecord> candidates{
      {.incarnation_ = root.incarnation_, .sequence_ = 100, .field_count_ = 1},
      {.incarnation_ = root.incarnation_, .sequence_ = 101, .field_count_ = 2}};
  auto first = HashGroupDirectory::Recover(root, 7, candidates, {});
  ASSERT_TRUE(first.ok()) << first.status();
  EXPECT_EQ(first->sequence(), 100);
  EXPECT_EQ(first->command_sequence(), 7);
  root.revision_ = 101;
  root.field_count_ = 2;
  auto next = first->Apply(root, 7, std::span(candidates).last(1));
  ASSERT_TRUE(next.ok()) << next.status();
  EXPECT_EQ(next->sequence(), 101);
  EXPECT_EQ(next->command_sequence(), 7);
  EXPECT_FALSE(next->Apply(root, 7, std::span(candidates).last(1)).ok());
  root.revision_ = 102;
  candidates.back().sequence_ = 102;
  EXPECT_FALSE(next->Apply(root, 6, std::span(candidates).last(1)).ok());
  auto recovered = HashGroupDirectory::Recover(root, 7, candidates, {});
  ASSERT_TRUE(recovered.ok()) << recovered.status();
  EXPECT_EQ(recovered->Find("field")->sequence_, 102);
  candidates.push_back(candidates.back());
  candidates.back().field_count_ = 3;
  EXPECT_FALSE(HashGroupDirectory::Recover(root, 7, candidates, {}).ok());
}

TEST(GroupedHashTest,
     DirectoryReplacementAndSplitPreserveSnapshotsAndCoverage) {
  auto root = Root(10, 4);
  root.revision_ = 1;
  std::vector<RecoveredGroupedRecord> records;
  for (std::uint64_t i = 0; i < 4; ++i)
    records.push_back({.incarnation_ = root.incarnation_,
                       .id_ = {i << 62, 2},
                       .sequence_ = 1,
                       .field_count_ = i + 1,
                       .encoded_bytes_ = 128 + i});
  auto original = HashGroupDirectory::Recover(root, 1, records, {});
  ASSERT_TRUE(original.ok()) << original.status();
  const auto old_bytes = original->total_group_bytes();
  auto update = records[0];
  update.sequence_ = 2;
  update.field_count_ = 2;
  update.encoded_bytes_ += 32;
  auto parent = records[1];
  parent.sequence_ = 2;
  parent.field_count_ = 0;
  parent.encoded_bytes_ = 0;
  parent.retired_ = true;
  auto left = records[1];
  left.id_.bits_ = 3;
  left.sequence_ = 2;
  left.field_count_ = 1;
  left.encoded_bytes_ = 80;
  auto right = left;
  right.id_.prefix_ |= std::uint64_t{1} << 61;
  // Interleave a metadata replacement with an actual routing change. Inputs
  // are deliberately unsorted; both update forms share one atomic directory.
  std::vector<RecoveredGroupedRecord> changes{right, update, parent, left};
  auto next_root = root;
  next_root.revision_ = 2;
  next_root.field_count_ = 11;
  next_root.group_count_ = 5;
  auto next = original->Apply(next_root, 2, changes);
  ASSERT_TRUE(next.ok()) << next.status();
  EXPECT_EQ(next->groups().size(), 5);
  EXPECT_EQ(next->groups().at(0).field_count_, 2);
  EXPECT_EQ(next->groups().at(left.id_.prefix_).id_, left.id_);
  EXPECT_EQ(next->groups().at(right.id_.prefix_).id_, right.id_);
  EXPECT_EQ(next->total_group_bytes(), old_bytes + 32 - 129 + 160);
  EXPECT_EQ(original->groups().size(), 4);
  EXPECT_EQ(original->groups().at(0).field_count_, 1);
  EXPECT_EQ(original->groups().at(parent.id_.prefix_).id_, parent.id_);
  EXPECT_EQ(original->total_group_bytes(), old_bytes);
  // Duplicate updates, omitted retirements and bad aggregate metadata must
  // still fail without changing the old immutable snapshot.
  changes.push_back(update);
  EXPECT_FALSE(original->Apply(next_root, 2, changes).ok());
  changes.pop_back();
  changes.erase(changes.begin() + 2);
  EXPECT_FALSE(original->Apply(next_root, 2, changes).ok());
  next_root = root;
  next_root.revision_ = 2;
  EXPECT_FALSE(original->Apply(next_root, 2, std::span(&update, 1)).ok());
  next_root.field_count_ = 11;
  auto replaced = original->Apply(next_root, 2, std::span(&update, 1));
  ASSERT_TRUE(replaced.ok()) << replaced.status();
  EXPECT_EQ(replaced->groups().size(), 4);
  EXPECT_EQ(replaced->total_group_bytes(), old_bytes + 32);
  EXPECT_EQ(original->total_group_bytes(), old_bytes);
}

TEST(GroupedHashTest, CompleteSnapshotsAreBinarySafeAndNotMutationLogs) {
  HashGroupSnapshot group{.incarnation_ = 17, .value_ = Value(3)};
  group.value_.entries_[0].field_ = std::string("a\0b", 3);
  group.value_.entries_[0].value_ = std::string("\0x\xff", 3);
  group.value_.entries_[1].field_.clear();
  group.value_.entries_[1].value_.clear();
  auto encoded = EncodeHashGroup(group);
  ASSERT_TRUE(encoded.ok()) << encoded.status();
  auto decoded = DecodeHashGroup(*encoded);
  ASSERT_TRUE(decoded.ok()) << decoded.status();
  ASSERT_EQ(decoded->value_.entries_.size(), 3);
  EXPECT_EQ(decoded->incarnation_, group.incarnation_);
  EXPECT_EQ(decoded->id_, group.id_);
  for (std::size_t i = 0; i < 3; ++i) {
    EXPECT_EQ(decoded->value_.entries_[i].field_,
              group.value_.entries_[i].field_);
    EXPECT_EQ(decoded->value_.entries_[i].value_,
              group.value_.entries_[i].value_);
    EXPECT_EQ(decoded->value_.entries_[i].digest_,
              ComputeDigest(group.value_.entries_[i].field_));
  }
  for (std::size_t length = 0; length < encoded->size(); ++length) {
    EXPECT_FALSE(DecodeHashGroup(encoded->substr(0, length)).ok());
  }
  EXPECT_FALSE(DecodeHashGroup(*encoded + "x").ok());
  for (std::size_t offset : {0, 8, 12, 32, 36, 40, 41, 42}) {
    auto broken = *encoded;
    broken[offset] ^= 0x7f;
    EXPECT_FALSE(DecodeHashGroup(broken).ok()) << offset;
  }
}

TEST(GroupedHashTest, PointLookupDistinguishesMissingEmptyAndBinaryValues) {
  auto value = Value(3);
  value.entries_[0].field_ = std::string("f\0x", 3);
  value.entries_[0].value_ = std::string("v\0x", 3);
  value.entries_[1].value_.clear();
  auto encoded = EncodeHashGroup({.incarnation_ = 17, .value_ = value});
  ASSERT_TRUE(encoded.ok());
  std::size_t visited = 0;
  auto visit = [&](const HashEntryView& entry) {
    EXPECT_EQ(entry.field_, value.entries_[visited].field_);
    EXPECT_EQ(entry.value_, value.entries_[visited].value_);
    EXPECT_GE(entry.field_.data(), encoded->data());
    EXPECT_LE(entry.value_.data() + entry.value_.size(),
              encoded->data() + encoded->size());
    ++visited;
    return absl::OkStatus();
  };
  ASSERT_TRUE(VisitHashGroupFields(*encoded, 3, {}, Seed(), visit).ok());
  EXPECT_EQ(visited, 3);
  for (const auto& expected : value.entries_) {
    auto found = FindHashGroupField(*encoded, 3, expected.field_);
    ASSERT_TRUE(found.ok()) << found.status();
    ASSERT_TRUE(found->has_value());
    EXPECT_EQ(**found, expected.value_);
    EXPECT_GE((**found).data(), encoded->data());
    EXPECT_LE((**found).data() + (**found).size(),
              encoded->data() + encoded->size());
  }
  auto missing = FindHashGroupField(*encoded, 3, "absent");
  ASSERT_TRUE(missing.ok());
  EXPECT_FALSE(missing->has_value());

  auto empty = EncodeHashGroup({.incarnation_ = 17});
  ASSERT_TRUE(empty.ok());
  missing = FindHashGroupField(*empty, 0, "absent");
  ASSERT_TRUE(missing.ok());
  EXPECT_FALSE(missing->has_value());
  ASSERT_TRUE(VisitHashGroupFields(*empty, 0, {}, Seed(), visit).ok());
  EXPECT_EQ(visited, 3);
}

TEST(GroupedHashTest, PointLookupStopsAtMatchAndChecksTraversedEncoding) {
  auto encoded = EncodeHashGroup({.incarnation_ = 17, .value_ = Value(2)});
  ASSERT_TRUE(encoded.ok());
  for (bool compact : {false, true}) {
    SCOPED_TRACE(compact ? "compact" : "grouped");
    auto find = [compact](std::string_view bytes, std::string_view field) {
      return compact ? FindCompactHashField(bytes.substr(kHashGroupHeaderBytes),
                                            2, field)
                     : FindHashGroupField(bytes, 2, field);
    };
    auto broken = *encoded;
    broken.replace(broken.find("field-1"), 7, "field-0");
    auto found = find(broken, "field-0");
    ASSERT_TRUE(found.ok());
    ASSERT_TRUE(found->has_value());
    EXPECT_EQ(**found, std::string(128, 'a'));

    broken = *encoded;
    // A hit does not visit the damaged tail; a miss still checks its bounds.
    broken.replace(broken.find("field-1") - 8, 4, 4, '\xff');
    EXPECT_TRUE(find(broken, "field-0").ok());
    EXPECT_EQ(find(broken, "absent").status().message(),
              "Hash entry is truncated");

    broken = *encoded;
    broken[kHashGroupHeaderBytes] ^= 1;
    EXPECT_EQ(find(broken, "field-0").status().message(),
              "invalid Hash value header");
    broken = *encoded;
    broken[kHashGroupHeaderBytes + 8] = 1;
    EXPECT_EQ(find(broken, "field-0").status().message(),
              "Hash element count does not match record metadata");

    broken = *encoded + "x";
    const auto compact_bytes = broken.size() - kHashGroupHeaderBytes;
    for (std::size_t i = 0; i < 4; ++i)
      broken[36 + i] = static_cast<char>(compact_bytes >> (8 * i));
    for (std::size_t i = 0; i < 4; ++i)
      broken[kHashGroupHeaderBytes + 12 + i] =
          static_cast<char>(compact_bytes >> (8 * i));
    EXPECT_TRUE(find(broken, "field-0").ok());
    EXPECT_EQ(find(broken, "absent").status().message(),
              "Hash value has trailing bytes");
  }
}

TEST(GroupedHashTest, PersistedVisitorBorrowsEmptyAndBinaryFields) {
  auto value = Value(3);
  value.entries_[0].field_ = std::string("f\0x", 3);
  value.entries_[0].value_ = std::string("v\0x", 3);
  value.entries_[1].field_.clear();
  value.entries_[2].value_.clear();
  auto encoded = EncodeHashGroup({.incarnation_ = 17, .value_ = value});
  ASSERT_TRUE(encoded.ok());
  std::size_t visited = 0;
  auto visit = [&](const HashEntryView& entry) {
    EXPECT_EQ(entry.field_, value.entries_[visited].field_);
    EXPECT_EQ(entry.value_, value.entries_[visited].value_);
    EXPECT_GE(entry.field_.data(), encoded->data());
    EXPECT_LE(entry.value_.data() + entry.value_.size(),
              encoded->data() + encoded->size());
    ++visited;
    return absl::OkStatus();
  };
  ASSERT_TRUE(VisitPersistedHashGroupFields(*encoded, 3, visit).ok());
  EXPECT_EQ(visited, 3);
  auto empty = EncodeHashGroup({.incarnation_ = 17});
  ASSERT_TRUE(empty.ok());
  ASSERT_TRUE(VisitPersistedHashGroupFields(*empty, 0, visit).ok());
  EXPECT_EQ(visited, 3);
}

TEST(GroupedHashTest, PersistedVisitorKeepsFramingChecksAndVisitorErrors) {
  auto encoded = EncodeHashGroup({.incarnation_ = 17, .value_ = Value(2)});
  ASSERT_TRUE(encoded.ok());
  auto check = [](const std::string& bytes) {
    auto metadata = DecodeHashGroupMetadata(bytes, bytes.size());
    EXPECT_TRUE(metadata.ok());
    if (!metadata.ok()) return metadata.status();
    return VisitPersistedHashGroupFields(
        bytes, metadata->field_count_,
        [](const HashEntryView&) { return absl::OkStatus(); });
  };
  auto broken = *encoded;
  const auto second_header = broken.find("field-1") - 8;
  broken.replace(second_header, 4, 4, '\xff');
  auto status = check(broken);
  EXPECT_TRUE(absl::IsDataLoss(status));
  EXPECT_EQ(status.message(), "Hash entry is truncated");
  broken = *encoded;
  broken[kHashGroupHeaderBytes] ^= 1;
  status = check(broken);
  EXPECT_TRUE(absl::IsDataLoss(status));
  EXPECT_EQ(status.message(), "invalid Hash value header");
  broken = *encoded;
  broken[kHashGroupHeaderBytes + 8] = 1;
  status = check(broken);
  EXPECT_TRUE(absl::IsDataLoss(status));
  EXPECT_EQ(status.message(), "Hash group inner count disagrees with envelope");
  broken = *encoded + "x";
  const auto compact_bytes = broken.size() - kHashGroupHeaderBytes;
  for (std::size_t i = 0; i < 4; ++i)
    broken[36 + i] = static_cast<char>(compact_bytes >> (8 * i));
  for (std::size_t i = 0; i < 4; ++i)
    broken[kHashGroupHeaderBytes + 12 + i] =
        static_cast<char>(compact_bytes >> (8 * i));
  status = check(broken);
  EXPECT_TRUE(absl::IsDataLoss(status));
  EXPECT_EQ(status.message(), "Hash value has trailing bytes");
  std::size_t visited = 0;
  status =
      VisitPersistedHashGroupFields(*encoded, 2, [&](const HashEntryView&) {
        ++visited;
        return absl::ResourceExhaustedError("visitor rejected output");
      });
  EXPECT_TRUE(absl::IsResourceExhausted(status));
  EXPECT_EQ(status.message(), "visitor rejected output");
  EXPECT_EQ(visited, 1);
}

TEST(GroupedHashTest, PersistedVisitorTrustsPublishedUniquenessAndRoutes) {
  const auto seed = Seed(91);
  const GroupedRecordId id{ComputeDigest("field-0", seed).value_, 64};
  ASSERT_FALSE(id.ContainsHash(ComputeDigest("field-1", seed).value_));
  auto encoded =
      EncodeHashGroup({.incarnation_ = 17, .id_ = id, .value_ = Value(2)});
  ASSERT_TRUE(encoded.ok());
  auto visit = [](const HashEntryView&) { return absl::OkStatus(); };
  EXPECT_TRUE(VisitPersistedHashGroupFields(*encoded, 2, visit).ok());
  EXPECT_TRUE(
      absl::IsDataLoss(VisitHashGroupFields(*encoded, 2, id, seed, visit)));

  encoded = EncodeHashGroup({.incarnation_ = 17, .value_ = Value(3)});
  ASSERT_TRUE(encoded.ok());
  encoded->replace(encoded->find("field-2"), 7, "field-1");
  std::vector<std::string> fields;
  ASSERT_TRUE(VisitPersistedHashGroupFields(*encoded, 3,
                                            [&](const HashEntryView& entry) {
                                              fields.emplace_back(entry.field_);
                                              return absl::OkStatus();
                                            })
                  .ok());
  EXPECT_EQ(fields,
            (std::vector<std::string>{"field-0", "field-1", "field-1"}));
  EXPECT_TRUE(absl::IsDataLoss(DecodeHashGroup(*encoded).status()));
  EXPECT_TRUE(
      absl::IsDataLoss(VisitHashGroupFields(*encoded, 3, {}, seed, visit)));
}

TEST(GroupedHashTest,
     PointLookupLeavesUnrelatedDuplicateValidationToFullDecode) {
  auto encoded = EncodeHashGroup({.incarnation_ = 17, .value_ = Value(3)});
  ASSERT_TRUE(encoded.ok());
  encoded->replace(encoded->find("field-2"), 7, "field-1");
  auto found = FindHashGroupField(*encoded, 3, "field-0");
  ASSERT_TRUE(found.ok());
  ASSERT_TRUE(found->has_value());
  EXPECT_EQ(**found, std::string(128, 'a'));
  EXPECT_FALSE(DecodeHashGroup(*encoded).ok());
  std::size_t visited = 0;
  const auto status =
      VisitHashGroupFields(*encoded, 3, {}, Seed(), [&](const HashEntryView&) {
        ++visited;
        return absl::OkStatus();
      });
  EXPECT_EQ(status.code(), absl::StatusCode::kDataLoss);
  EXPECT_EQ(status.message(), "duplicate field in Hash group");
  EXPECT_EQ(visited, 2);
}

TEST(GroupedHashTest, BorrowedVisitorChecksUnrelatedRouteAndPropagatesFailure) {
  // The first field is a valid match; the unrelated second field must still
  // be checked against the persisted seed, independently of process hashing.
  const auto seed = Seed(91);
  const auto value = Value(2);
  const GroupedRecordId id{ComputeDigest("field-0", seed).value_, 64};
  ASSERT_FALSE(id.ContainsHash(ComputeDigest("field-1", seed).value_));
  auto encoded =
      EncodeHashGroup({.incarnation_ = 17, .id_ = id, .value_ = value});
  ASSERT_TRUE(encoded.ok());
  auto metadata = DecodeHashGroupMetadata(*encoded, encoded->size());
  ASSERT_TRUE(metadata.ok());
  std::size_t visited = 0;
  auto status =
      VisitHashGroupFields(*encoded, metadata->field_count_, metadata->id_,
                           seed, [&](const HashEntryView&) {
                             ++visited;
                             return absl::OkStatus();
                           });
  EXPECT_EQ(status.code(), absl::StatusCode::kDataLoss);
  EXPECT_EQ(status.message(), "Hash field outside its group route");
  EXPECT_EQ(visited, 1);

  status =
      VisitHashGroupFields(*encoded, metadata->field_count_, metadata->id_,
                           seed, [](const HashEntryView&) {
                             return absl::DataLossError("invalid member score");
                           });
  EXPECT_EQ(status.message(), "invalid member score");
}

TEST(GroupedHashTest,
     MultiLookupPreservesRepeatedOperandsAndStopsAfterAllMatches) {
  auto value = Value(3);
  value.entries_[0].value_.clear();
  auto encoded = EncodeHashGroup({.incarnation_ = 17, .value_ = value});
  ASSERT_TRUE(encoded.ok());
  for (bool compact : {false, true}) {
    SCOPED_TRACE(compact ? "compact" : "grouped");
    auto find = [compact](std::string_view bytes, std::uint32_t count,
                          std::span<HashFieldLookup> requests) {
      return compact ? FindCompactHashFields(
                           bytes.substr(kHashGroupHeaderBytes), count, requests)
                     : FindHashGroupFields(bytes, count, requests);
    };
    std::array<HashFieldLookup, 4> requests{{
        {.field_ = "absent", .result_index_ = 1},
        {.field_ = "field-0", .result_index_ = 3},
        {.field_ = "field-1", .result_index_ = 2},
        {.field_ = "field-1", .result_index_ = 0},
    }};
    ASSERT_TRUE(find(*encoded, 3, requests).ok());
    EXPECT_FALSE(requests[0].value_);
    ASSERT_TRUE(requests[1].value_);
    EXPECT_TRUE(requests[1].value_->empty());
    ASSERT_TRUE(requests[2].value_);
    EXPECT_EQ(*requests[2].value_, std::string(128, 'b'));
    EXPECT_EQ(requests[2].value_, requests[3].value_);

    auto broken = *encoded;
    broken.replace(broken.find("field-2"), 7, "field-1");
    ASSERT_TRUE(find(broken, 3, requests).ok());
    EXPECT_FALSE(requests[0].value_);
    EXPECT_EQ(requests[2].value_, std::string(128, 'b'));
    EXPECT_EQ(requests[2].value_, requests[3].value_);

    broken = *encoded;
    broken.replace(broken.find("field-2") - 8, 4, 4, '\xff');
    EXPECT_EQ(find(broken, 3, requests).message(), "Hash entry is truncated");
    ASSERT_TRUE(find(broken, 3, std::span(requests).subspan(1)).ok());
    EXPECT_EQ(requests[2].value_, std::string(128, 'b'));
    EXPECT_EQ(requests[2].value_, requests[3].value_);
    broken = *encoded;
    broken[kHashGroupHeaderBytes + 8] = 2;
    EXPECT_EQ(find(broken, 3, requests).message(),
              "Hash element count does not match record metadata");

    if (!compact) {
      auto empty = EncodeHashGroup({.incarnation_ = 17});
      ASSERT_TRUE(empty.ok());
      ASSERT_TRUE(find(*empty, 0, requests).ok());
      for (const auto& request : requests) EXPECT_FALSE(request.value_);
    }
  }
}

TEST(GroupedHashTest, RankLookupPreservesDrawPositionsAndSkipsUnusedTail) {
  auto encoded = EncodeHashGroup({.incarnation_ = 17, .value_ = Value(3)});
  ASSERT_TRUE(encoded.ok());
  encoded->replace(encoded->find("field-2") - 8, 4, 4, '\xff');
  for (const bool compact : {false, true}) {
    SCOPED_TRACE(compact ? "compact" : "grouped");
    auto find = [&](std::span<HashRankLookup> requests) {
      return compact
                 ? FindCompactHashRanks(
                       std::string_view(*encoded).substr(kHashGroupHeaderBytes),
                       3, requests)
                 : FindHashGroupRanks(*encoded, 3, requests);
    };
    std::array<HashRankLookup, 3> requests{{
        {.rank_ = 0, .result_index_ = 2},
        {.rank_ = 1, .result_index_ = 0},
        {.rank_ = 1, .result_index_ = 1},
    }};
    ASSERT_TRUE(find(requests).ok());
    EXPECT_EQ(requests[0].entry_.field_, "field-0");
    EXPECT_EQ(requests[1].entry_.value_, std::string(128, 'b'));
    EXPECT_EQ(requests[2].entry_.value_, requests[1].entry_.value_);
    EXPECT_EQ(requests[0].result_index_, 2);
    requests.back().rank_ = 2;
    EXPECT_EQ(find(requests).message(), "Hash entry is truncated");
    requests.back().rank_ = 3;
    EXPECT_EQ(find(requests).message(), "Hash sample rank exceeds page");
  }
}

class HashLookupMemoryTest : public ::testing::Test {
 protected:
  void SetUp() override {
    previous_shard_ = CurrentMemoryAccountingShard();
    ASSERT_TRUE(InitMemoryLimit(1024ULL * 1024 * 1024, 1).ok());
    BindMemoryAccountingShard(0);
  }
  void TearDown() override {
    EXPECT_TRUE(InitMemoryLimit(1024ULL * 1024 * 1024, 1).ok());
    BindMemoryAccountingShard(previous_shard_ == 0 ? kMaxMemoryWorkers
                                                   : previous_shard_ - 1);
  }
  unsigned previous_shard_ = 0;
};

TEST_F(HashLookupMemoryTest, CompactMultiGetOwnsBytesAndPreservesOperandOrder) {
  auto encoded = EncodeHashValue(Value(16, 128));
  ASSERT_TRUE(encoded.ok());
  CompactReadResult snapshot = std::optional<CompactValueView>{
      CompactValueView{.encoded_ = *encoded, .logical_size_ = 16}};
  HashOperation operation{
      .kind_ = HashOperationKind::kGetMany,
      .fields_ = {"field-15", "absent", "field-0", "field-15"}};
  auto result = ReadCompactHash(snapshot, operation, ValueType::kHash);
  ASSERT_TRUE(result.ok()) << result.status();
  ASSERT_EQ(result->values_.size(), 4);
  encoded->assign(encoded->size(), '!');
  EXPECT_EQ(result->values_[0], std::string(128, 'p'));
  EXPECT_EQ(result->values_[1], std::nullopt);
  EXPECT_EQ(result->values_[2], std::string(128, 'a'));
  EXPECT_EQ(result->values_[3], std::string(128, 'p'));
  ASSERT_EQ(result->value_count(), 4);
  EXPECT_EQ(result->value_view(0), std::string(128, 'p'));
  EXPECT_EQ(result->value_view(1), std::nullopt);
  EXPECT_EQ(result->value_view(2), std::string(128, 'a'));
  EXPECT_EQ(result->value_view(3), std::string(128, 'p'));
}

TEST_F(HashLookupMemoryTest, CompactSetMembershipSkipsUnvisitedTail) {
  auto encoded = EncodeHashValue(Value(3, 0));
  ASSERT_TRUE(encoded.ok());
  encoded->replace(encoded->find("field-2") - 8, 4, 4, '\xff');
  CompactReadResult snapshot = std::optional<CompactValueView>{
      CompactValueView{.encoded_ = *encoded, .logical_size_ = 3}};
  for (const auto kind :
       {HashOperationKind::kExists, HashOperationKind::kGetMany}) {
    SCOPED_TRACE(static_cast<int>(kind));
    HashOperation operation{.kind_ = kind, .fields_ = {"field-0"}};
    if (kind == HashOperationKind::kGetMany)
      operation.fields_ = {"field-1", "field-0", "field-1"};
    auto result = ReadCompactHash(snapshot, operation, ValueType::kSet);
    ASSERT_TRUE(result.ok()) << result.status();
    if (kind == HashOperationKind::kExists) {
      EXPECT_EQ(result->integer_, 1);
    } else {
      ASSERT_EQ(result->values_.size(), 3);
      for (const auto& value : result->values_) {
        ASSERT_TRUE(value.has_value());
        EXPECT_TRUE(value->empty());
      }
    }
    operation.fields_.front() = "absent";
    EXPECT_EQ(ReadCompactHash(snapshot, operation, ValueType::kSet)
                  .status()
                  .message(),
              "Hash entry is truncated");
  }
}

// The cursor can come from the grouped form that the value was demoted from,
// so no cursor may hide an entry, and COUNT does not split the reply.
TEST_F(HashLookupMemoryTest, CompactScanReturnsAllOwnedMatchesForAnyCursor) {
  const auto value = Value(16, 128);
  auto encoded = EncodeHashValue(value);
  ASSERT_TRUE(encoded.ok());
  for (const auto type : {ValueType::kHash, ValueType::kSet}) {
    std::vector<std::string> expected;
    for (const auto& entry : value.entries_) {
      if (!entry.field_.starts_with("field-1")) continue;
      expected.push_back(entry.field_);
      if (type == ValueType::kHash) expected.push_back(entry.value_);
    }
    for (const std::uint64_t cursor :
         {std::uint64_t{0}, std::uint64_t{1} << 40,
          std::numeric_limits<std::uint64_t>::max()}) {
      const HashOperation operation{.kind_ = HashOperationKind::kScan,
                                    .cursor_ = cursor,
                                    .scan_count_ = 3,
                                    .match_ = "field-1*"};
      auto bytes = *encoded;
      CompactReadResult input = std::optional<CompactValueView>{
          CompactValueView{.encoded_ = bytes, .logical_size_ = 16}};
      auto result = ReadCompactHash(input, operation, type);
      ASSERT_TRUE(result.ok()) << result.status();
      bytes.assign(bytes.size(), '!');
      std::vector<std::string> observed;
      for (const auto& field : result->values_) observed.push_back(*field);
      EXPECT_EQ(observed, expected);
      EXPECT_EQ(result->cursor_, 0);
    }
  }
}

TEST_F(HashLookupMemoryTest, ProjectedReadsOwnBytesAcrossMoves) {
  // Field-only projection fits SSO; WITHVALUES crosses into an allocated
  // block. Both packed snapshots and page replies survive source reuse.
  const HashValue value{
      .entries_ = {{.field_ = "", .value_ = ""},
                   {.field_ = "second", .value_ = std::string(128, 'v')}}};
  const auto before = GetWorkerMemoryStats(0);
  for (const auto kind :
       {HashOperationKind::kReadSnapshot, HashOperationKind::kReadPage}) {
    for (const bool with_values : {false, true}) {
      auto encoded = EncodeHashValue(value);
      ASSERT_TRUE(encoded.ok());
      CompactReadResult input = std::optional<CompactValueView>{
          CompactValueView{.encoded_ = *encoded, .logical_size_ = 2}};
      // A packing hint must not change the owned kReadPage representation
      // used by collection operations that move its individual strings.
      HashOperation operation{
          .kind_ = kind, .with_values_ = with_values, .packed_output_ = true};
      auto result = ReadCompactHash(input, operation, ValueType::kHash);
      ASSERT_TRUE(result.ok()) << result.status();
      if (kind == HashOperationKind::kReadSnapshot) {
        ASSERT_TRUE(result->snapshot_);
        ASSERT_EQ(result->snapshot_->blocks_.size(), 1);
        ASSERT_EQ(result->snapshot_->values_.size(), with_values ? 4 : 2);
        EXPECT_TRUE(result->values_.empty());
      } else {
        EXPECT_FALSE(result->snapshot_);
        ASSERT_EQ(result->values_.size(), with_values ? 4 : 2);
        EXPECT_EQ(result->cursor_, 0);
        EXPECT_EQ(result->length_, 2);
      }
      auto moved = std::move(*result);
      encoded->assign(encoded->size(), '!');
      EXPECT_EQ(moved.value_count(), with_values ? 4 : 2);
      EXPECT_EQ(moved.value_view(0), "");
      EXPECT_EQ(moved.value_view(with_values ? 2 : 1), "second");
      if (with_values) {
        EXPECT_EQ(moved.value_view(1), "");
        EXPECT_EQ(moved.value_view(3), std::string(128, 'v'));
      }
      EXPECT_EQ(GetWorkerMemoryStats(0).retained_bytes_,
                before.retained_bytes_ + moved.retained_charge_.bytes());
      EXPECT_EQ(GetWorkerMemoryStats(0).admission_pending_bytes_,
                before.admission_pending_bytes_);
    }
  }
  EXPECT_EQ(GetWorkerMemoryStats(0).retained_bytes_, before.retained_bytes_);
}

TEST_F(HashLookupMemoryTest, FullProjectionsPackOnlySelectedBytes) {
  // Exercise SSO-only blocks, non-SSO members, empty fields/values and embedded
  // NULs. Packed and default output preserve the same component order.
  for (const bool large : {false, true}) {
    const HashValue value{
        .entries_ = {{.field_ = "", .value_ = ""},
                     {.field_ = std::string("f\0x", 3),
                      .value_ = std::string("v\0y", 3)},
                     {.field_ = std::string(large ? 32 : 1, 'f'),
                      .value_ = std::string(large ? 128 : 1, 'v')}}};
    for (const auto kind :
         {HashOperationKind::kKeys, HashOperationKind::kValues,
          HashOperationKind::kGetAll}) {
      std::vector<std::string> expected;
      std::string expected_block;
      for (const auto& entry : value.entries_) {
        if (kind != HashOperationKind::kValues)
          expected.push_back(entry.field_);
        if (kind != HashOperationKind::kKeys) expected.push_back(entry.value_);
      }
      for (const auto& component : expected) expected_block += component;
      for (const bool packed : {false, true}) {
        SCOPED_TRACE(::testing::Message()
                     << "kind=" << static_cast<int>(kind) << " large=" << large
                     << " packed=" << packed);
        const auto before = GetWorkerMemoryStats(0);
        {
          auto encoded = EncodeHashValue(value);
          ASSERT_TRUE(encoded.ok());
          CompactReadResult input = std::optional<CompactValueView>{
              CompactValueView{.encoded_ = *encoded, .logical_size_ = 3}};
          // with_values only selects kReadSnapshot/kReadPage components. In
          // particular it must not accidentally make HVALS include fields.
          HashOperation operation{
              .kind_ = kind, .with_values_ = true, .packed_output_ = packed};
          auto result = ReadCompactHash(input, operation, ValueType::kHash);
          ASSERT_TRUE(result.ok()) << result.status();
          EXPECT_TRUE(result->key_exists_);
          EXPECT_EQ(result->length_, 3);
          if (packed) {
            ASSERT_TRUE(result->snapshot_);
            EXPECT_TRUE(result->values_.empty());
            ASSERT_EQ(result->snapshot_->blocks_.size(), 1);
            EXPECT_EQ(result->snapshot_->blocks_.front(), expected_block);
          } else {
            EXPECT_FALSE(result->snapshot_);
            EXPECT_EQ(result->values_.size(), expected.size());
          }
          auto moved = std::move(*result);
          encoded->assign(encoded->size(), '!');
          ASSERT_EQ(moved.value_count(), expected.size());
          for (std::size_t i = 0; i < expected.size(); ++i)
            EXPECT_EQ(moved.value_view(i), expected[i]);
          EXPECT_EQ(GetWorkerMemoryStats(0).retained_bytes_,
                    before.retained_bytes_ + moved.retained_charge_.bytes());
          EXPECT_EQ(GetWorkerMemoryStats(0).admission_pending_bytes_,
                    before.admission_pending_bytes_);
        }
        EXPECT_EQ(GetWorkerMemoryStats(0).retained_bytes_,
                  before.retained_bytes_);
      }
    }
  }
}

TEST_F(HashLookupMemoryTest, PackedReadsPreserveMissingAndEmptyComponents) {
  CompactReadResult missing = std::optional<CompactValueView>{};
  for (const auto kind : {HashOperationKind::kKeys, HashOperationKind::kValues,
                          HashOperationKind::kGetAll}) {
    auto result = ReadCompactHash(
        missing, {.kind_ = kind, .packed_output_ = true}, ValueType::kHash);
    ASSERT_TRUE(result.ok()) << result.status();
    EXPECT_FALSE(result->key_exists_);
    EXPECT_EQ(result->value_count(), 0);
  }
  auto encoded = EncodeHashValue(Value(2, 0));
  ASSERT_TRUE(encoded.ok());
  CompactReadResult input = std::optional<CompactValueView>{
      CompactValueView{.encoded_ = *encoded, .logical_size_ = 2}};
  auto members = ReadCompactHash(
      input, {.kind_ = HashOperationKind::kKeys, .packed_output_ = true},
      ValueType::kSet);
  ASSERT_TRUE(members.ok()) << members.status();
  ASSERT_TRUE(members->snapshot_);
  EXPECT_TRUE(members->values_.empty());
  ASSERT_EQ(members->value_count(), 2);
  EXPECT_EQ(members->value_view(0), "field-0");
  EXPECT_EQ(members->value_view(1), "field-1");
  auto empty_values = ReadCompactHash(
      input, {.kind_ = HashOperationKind::kValues, .packed_output_ = true},
      ValueType::kHash);
  ASSERT_TRUE(empty_values.ok()) << empty_values.status();
  ASSERT_TRUE(empty_values->snapshot_);
  ASSERT_EQ(empty_values->snapshot_->blocks_.size(), 1);
  EXPECT_TRUE(empty_values->snapshot_->blocks_.front().empty());
  ASSERT_EQ(empty_values->value_count(), 2);
  EXPECT_EQ(empty_values->value_view(0), "");
  EXPECT_EQ(empty_values->value_view(1), "");
  auto fields = ReadCompactHash(input,
                                {.kind_ = HashOperationKind::kGetMany,
                                 .fields_ = {"missing", "field-0", "field-1"},
                                 .packed_output_ = true},
                                ValueType::kHash);
  ASSERT_TRUE(fields.ok()) << fields.status();
  EXPECT_FALSE(fields->snapshot_);
  ASSERT_EQ(fields->value_count(), 3);
  EXPECT_EQ(fields->value_view(0), std::nullopt);
  EXPECT_EQ(fields->value_view(1), "");
  EXPECT_EQ(fields->value_view(2), "");
}

TEST_F(HashLookupMemoryTest, PackedFullReadsRejectInvalidPayloadWithoutCharge) {
  auto payload = EncodeHashValue(Value(3, 32));
  ASSERT_TRUE(payload.ok());
  auto broken = *payload;
  broken.replace(broken.find("field-2") - 8, 4, 4, '\xff');
  const auto before = GetWorkerMemoryStats(0);
  for (const auto kind : {HashOperationKind::kKeys, HashOperationKind::kValues,
                          HashOperationKind::kGetAll}) {
    EXPECT_FALSE(ReadHashPayloadResult(*payload, kind, 4, false, true).ok());
    EXPECT_FALSE(ReadHashPayloadResult(broken, kind, 3, false, true).ok());
    EXPECT_EQ(GetWorkerMemoryStats(0).retained_bytes_, before.retained_bytes_);
    EXPECT_EQ(GetWorkerMemoryStats(0).admission_pending_bytes_,
              before.admission_pending_bytes_);
  }
}

TEST_F(HashLookupMemoryTest, CompactReadsChargeOutputAndRejectOom) {
  auto payload = EncodeHashValue(Value(4, 128));
  ASSERT_TRUE(payload.ok());
  CompactReadResult snapshot = std::optional<CompactValueView>{
      CompactValueView{.encoded_ = *payload, .logical_size_ = 4}};
  const auto before = GetWorkerMemoryStats(0);
  for (const auto kind :
       {HashOperationKind::kGet, HashOperationKind::kGetMany,
        HashOperationKind::kScan, HashOperationKind::kRandomFields,
        HashOperationKind::kReadSnapshot, HashOperationKind::kReadPage,
        HashOperationKind::kGetAll, HashOperationKind::kKeys,
        HashOperationKind::kValues}) {
    for (const bool packed : {false, true}) {
      HashOperation op{.kind_ = kind, .fields_ = {"field-0"}};
      op.packed_output_ = packed;
      if (kind == HashOperationKind::kGetMany) op.fields_.push_back("field-0");
      {
        auto result = ReadCompactHash(snapshot, op, ValueType::kHash);
        ASSERT_TRUE(result.ok());
        EXPECT_GT(result->retained_charge_.bytes(), 0);
        EXPECT_EQ(GetWorkerMemoryStats(0).retained_bytes_,
                  before.retained_bytes_ + result->retained_charge_.bytes());
        EXPECT_EQ(GetWorkerMemoryStats(0).admission_pending_bytes_,
                  before.admission_pending_bytes_);
      }
      EXPECT_EQ(GetWorkerMemoryStats(0).retained_bytes_,
                before.retained_bytes_);
      ASSERT_TRUE(InitMemoryLimit(1, 1).ok());
      auto rejected = ReadCompactHash(snapshot, op, ValueType::kHash);
      EXPECT_EQ(rejected.status().code(), absl::StatusCode::kResourceExhausted);
      EXPECT_EQ(GetWorkerMemoryStats(0).retained_bytes_,
                before.retained_bytes_);
      EXPECT_EQ(GetWorkerMemoryStats(0).admission_pending_bytes_,
                before.admission_pending_bytes_);
      ASSERT_TRUE(InitMemoryLimit(1024ULL * 1024 * 1024, 1).ok());
    }
  }
}

TEST_F(HashLookupMemoryTest, SmallRoutingMapsDoNotRetainAnOverlay) {
  for (unsigned count : {32, 256, 1023}) {
    HashGroupMap<std::uint64_t> map;
    for (unsigned key = 0; key < count; ++key)
      ASSERT_TRUE(map.Set(key, {.sequence_ = 1}).ok());
    const auto retained = GetWorkerMemoryStats(0).retained_bytes_;
    // Without pinned snapshots, replacements release the old path and must
    // not add one fixed-capacity allocation per small collection.
    for (unsigned key : {0U, count / 2, count - 1}) {
      ASSERT_TRUE(map.SetBuffered(key, {.sequence_ = 2}).ok());
      EXPECT_EQ(map.Get(key)->sequence_, 2);
      EXPECT_EQ(GetWorkerMemoryStats(0).retained_bytes_, retained);
    }
  }
}

TEST_F(HashLookupMemoryTest, RoutingUpdatesAdmitMemoryAndFailAtomically) {
  const auto before = GetWorkerMemoryStats(0);
  {
    HashGroupMap<std::uint64_t> map;
    for (unsigned key = 0; key < 1024; ++key)
      ASSERT_TRUE(map.SetBuffered(key, {.sequence_ = 1}).ok());
    auto original = map;
    for (unsigned key = 0; key < 8; ++key)
      ASSERT_TRUE(map.SetBuffered(key, {.sequence_ = 2}).ok());
    auto snapshot = map;
    const auto retained = GetWorkerMemoryStats(0).retained_bytes_;
    ASSERT_GT(retained, before.retained_bytes_);
    ASSERT_TRUE(InitMemoryLimit(1, 1).ok());
    for (unsigned key : {0, 8, 1024}) {
      EXPECT_EQ(map.SetBuffered(key, {.sequence_ = 3}).code(),
                absl::StatusCode::kResourceExhausted);
      EXPECT_EQ(map.Erase(key).code(), absl::StatusCode::kResourceExhausted);
    }
    EXPECT_EQ(map.size(), 1024);
    for (unsigned key = 0; key < 1024; ++key) {
      EXPECT_EQ(original.Get(key)->sequence_, 1);
      EXPECT_EQ(map.Get(key)->sequence_, key < 8 ? 2 : 1);
      EXPECT_EQ(snapshot.Get(key)->sequence_, key < 8 ? 2 : 1);
    }
    EXPECT_EQ(GetWorkerMemoryStats(0).retained_bytes_, retained);
    EXPECT_EQ(GetWorkerMemoryStats(0).admission_pending_bytes_,
              before.admission_pending_bytes_);
    ASSERT_TRUE(InitMemoryLimit(1024ULL * 1024 * 1024, 1).ok());
  }
  EXPECT_EQ(GetWorkerMemoryStats(0).retained_bytes_, before.retained_bytes_);
}

TEST_F(HashLookupMemoryTest, OwnsValueAndReleasesChargeAfterMove) {
  for (std::size_t size : {0, 3, 4096}) {
    std::string source(size, 'v');
    const auto before = GetWorkerMemoryStats(0);
    {
      HashResult result;
      ASSERT_TRUE(RetainHashLookupValue(result, source).ok());
      ASSERT_EQ(result.values_.size(), 1);
      ASSERT_TRUE(result.values_[0].has_value());
      source.assign(size, 'x');
      EXPECT_EQ(*result.values_[0], std::string(size, 'v'));
      const auto charge = result.retained_charge_.bytes();
      EXPECT_GE(charge, sizeof(HashResult) + size);
      EXPECT_EQ(GetWorkerMemoryStats(0).retained_bytes_,
                before.retained_bytes_ + charge);
      EXPECT_EQ(GetWorkerMemoryStats(0).admission_pending_bytes_,
                before.admission_pending_bytes_);
      HashResult moved = std::move(result);
      EXPECT_EQ(result.retained_charge_.bytes(), 0);
      EXPECT_EQ(moved.retained_charge_.bytes(), charge);
    }
    EXPECT_EQ(GetWorkerMemoryStats(0).retained_bytes_, before.retained_bytes_);
  }
}

TEST_F(HashLookupMemoryTest,
       MissingValueOwnsSlotAndAdmissionFailureDoesNotAllocate) {
  const auto before = GetWorkerMemoryStats(0);
  {
    HashResult result;
    ASSERT_TRUE(RetainHashLookupValue(result, std::nullopt).ok());
    ASSERT_EQ(result.values_.size(), 1);
    EXPECT_FALSE(result.values_[0].has_value());
    EXPECT_GT(result.retained_charge_.bytes(), sizeof(HashResult));
  }
  EXPECT_EQ(GetWorkerMemoryStats(0).retained_bytes_, before.retained_bytes_);
  ASSERT_TRUE(InitMemoryLimit(1, 1).ok());
  for (auto matched : {std::optional<std::string_view>{},
                       std::optional<std::string_view>{"value"}}) {
    HashResult result;
    auto status = RetainHashLookupValue(result, matched);
    EXPECT_EQ(status.code(), absl::StatusCode::kResourceExhausted);
    EXPECT_EQ(result.values_.capacity(), 0);
    EXPECT_EQ(result.retained_charge_.bytes(), 0);
    EXPECT_EQ(GetWorkerMemoryStats(0).admission_pending_bytes_,
              before.admission_pending_bytes_);
  }
}

TEST_F(HashLookupMemoryTest,
       MultiLookupRetainsOrderAndReleasesPartialOutputOnOom) {
  const auto before = GetWorkerMemoryStats(0);
  {
    HashResult result;
    // The caller admits the output slots once, then each page adds only the
    // strings copied by RetainHashGroupValues.
    auto slots = TryReserveMemory(sizeof(HashResult) +
                                  5 * sizeof(std::optional<std::string>));
    ASSERT_TRUE(slots);
    result.values_.resize(5);
    result.retained_charge_.Adopt(
        &*slots, sizeof(HashResult) +
                     result.values_.capacity() * sizeof(result.values_[0]));
    std::string source(4096, 'v');
    std::array<HashFieldLookup, 4> page{{
        {.result_index_ = 2, .value_ = source},
        {.result_index_ = 0, .value_ = std::string_view{}},
        {.result_index_ = 3, .value_ = source},
        {.result_index_ = 1, .value_ = std::nullopt},
    }};
    ASSERT_TRUE(RetainHashGroupValues(result, page).ok());
    source.assign(4096, 'x');
    ASSERT_TRUE(result.values_[0]);
    EXPECT_TRUE(result.values_[0]->empty());
    EXPECT_FALSE(result.values_[1]);
    EXPECT_EQ(result.values_[2], std::string(4096, 'v'));
    EXPECT_EQ(result.values_[2], result.values_[3]);
    EXPECT_FALSE(result.values_[4]);
    const auto charge = result.retained_charge_.bytes();
    EXPECT_EQ(GetWorkerMemoryStats(0).retained_bytes_,
              before.retained_bytes_ + charge);
    EXPECT_EQ(GetWorkerMemoryStats(0).admission_pending_bytes_,
              before.admission_pending_bytes_);

    ASSERT_TRUE(InitMemoryLimit(1, 1).ok());
    std::array<HashFieldLookup, 1> next{{
        {.result_index_ = 4, .value_ = source},
    }};
    EXPECT_EQ(RetainHashGroupValues(result, next).code(),
              absl::StatusCode::kResourceExhausted);
    EXPECT_FALSE(result.values_[4]);
    EXPECT_EQ(result.retained_charge_.bytes(), charge);
    EXPECT_EQ(GetWorkerMemoryStats(0).admission_pending_bytes_,
              before.admission_pending_bytes_);
  }
  EXPECT_EQ(GetWorkerMemoryStats(0).retained_bytes_, before.retained_bytes_);
}

TEST(GroupedHashTest, EmptyLeafAndRetiredLeafAreDifferentStates) {
  for (bool retired : {false, true}) {
    HashGroupSnapshot group{.incarnation_ = 17, .retired_ = retired};
    auto encoded = EncodeHashGroup(group);
    ASSERT_TRUE(encoded.ok()) << encoded.status();
    EXPECT_EQ(encoded->size(), 48);
    auto decoded = DecodeHashGroup(*encoded);
    ASSERT_TRUE(decoded.ok()) << decoded.status();
    EXPECT_EQ(decoded->retired_, retired);
    EXPECT_TRUE(decoded->value_.entries_.empty());
  }
  HashGroupSnapshot bad{
      .incarnation_ = 17, .retired_ = true, .value_ = Value(1)};
  EXPECT_FALSE(EncodeHashGroup(bad).ok());
}

TEST(GroupedHashTest, DuplicateFieldsAreRejectedBeforePublication) {
  auto value = Value(3);
  value.entries_[1].field_ = value.entries_[0].field_;
  EXPECT_FALSE(GroupHashValue(value, 17, Seed()).ok());
  EXPECT_FALSE(EncodeHashGroup({.incarnation_ = 17, .value_ = value}).ok());
  // Also reject duplicate fields introduced in otherwise valid compact bytes.
  auto compact = EncodeHashValue(value);
  ASSERT_TRUE(compact.ok());
  auto envelope = EncodeHashGroup({.incarnation_ = 17, .value_ = Value(3)});
  ASSERT_TRUE(envelope.ok());
  envelope->replace(48, std::string::npos, *compact);
  EXPECT_FALSE(DecodeHashGroup(*envelope).ok());
}

TEST(GroupedHashTest, PromotionRoutesEveryFieldToOneBoundedGroup) {
  for (unsigned seed_id = 0; seed_id < 16; ++seed_id) {
    const auto seed = Seed(seed_id);
    const auto value = Value(1000);
    auto groups = GroupHashValue(value, 17, seed);
    ASSERT_TRUE(groups.ok()) << groups.status();
    ASSERT_GT(groups->size(), 1);
    auto root = Root(1000, groups->size());
    root.seed_ = seed;
    auto candidates = Candidates(*groups);
    std::mt19937 random(seed_id);
    std::shuffle(candidates.begin(), candidates.end(), random);
    auto directory = Recover(root, 1, candidates, {});
    ASSERT_TRUE(directory.ok()) << directory.status();
    std::map<std::string, std::string> all;
    for (const auto& group : *groups) {
      auto encoded = EncodeHashGroup(group);
      ASSERT_TRUE(encoded.ok()) << encoded.status();
      EXPECT_LE(encoded->size(), kCollectionGroupTargetBytes + 48);
      for (const auto& entry : group.value_.entries_) {
        const auto* selected = directory->Find(entry.field_);
        ASSERT_NE(selected, nullptr);
        EXPECT_EQ(selected->id_, group.id_);
        // The persisted routing seed differs from the process lookup seed.
        EXPECT_EQ(entry.digest_, ComputeDigest(entry.field_));
        EXPECT_TRUE(all.emplace(entry.field_, entry.value_).second);
      }
    }
    ASSERT_EQ(all.size(), value.entries_.size());
    for (const auto& entry : value.entries_)
      EXPECT_EQ(all.at(entry.field_), entry.value_);
  }
}

TEST(GroupedHashTest, LargeIndivisibleFieldDoesNotCauseRecursiveExplosion) {
  auto groups = GroupHashValue(Value(1, 1024 * 1024), 17, Seed());
  ASSERT_TRUE(groups.ok()) << groups.status();
  ASSERT_EQ(groups->size(), 1);
  EXPECT_EQ(groups->front().id_, GroupedRecordId{});
  EXPECT_EQ(groups->front().value_.entries_[0].value_.size(), 1024 * 1024);
  EXPECT_FALSE(GroupHashValue(Value(1), 17, Seed(), 0).ok());
  EXPECT_FALSE(GroupHashValue({}, 17, Seed()).ok());
}

TEST(GroupedHashTest, MaximalIndividualValueLeavesRoomForGroupFraming) {
  // Check the actual 512 MiB boundary without allocating half a gigabyte just
  // to exercise arithmetic. The group envelope must allow the field name and
  // framing in addition to the maximal individual value.
  auto size = AppendHashEntrySize(kHashValueHeaderBytes, 6, kMaxStringBytes,
                                  kHashGroupPayloadLimit);
  ASSERT_TRUE(size.ok()) << size.status();
  EXPECT_EQ(*size, kHashValueHeaderBytes + 8 + 6 + kMaxStringBytes);
  EXPECT_FALSE(AppendHashEntrySize(kHashValueHeaderBytes, 6, kMaxStringBytes,
                                   kMaxStringBytes)
                   .ok());
  EXPECT_FALSE(AppendHashEntrySize(kHashValueHeaderBytes, 6,
                                   kMaxStringBytes + 1, kHashGroupPayloadLimit)
                   .ok());
  EXPECT_FALSE(AppendHashEntrySize(kHashValueHeaderBytes, kMaxStringBytes + 1,
                                   0, kHashGroupPayloadLimit)
                   .ok());
  EXPECT_FALSE(AppendHashEntrySize(std::numeric_limits<std::size_t>::max(), 1,
                                   1, kHashGroupPayloadLimit)
                   .ok());
  EXPECT_FALSE(AppendHashEntrySize(0, 0, 0, 7).ok());
  const auto exact = AppendHashEntrySize(kHashGroupPayloadLimit - 8, 0, 0,
                                         kHashGroupPayloadLimit);
  ASSERT_TRUE(exact.ok());
  EXPECT_EQ(*exact + kHashGroupHeaderBytes, kMaxRecordPayloadBytes);
  EXPECT_FALSE(AppendHashEntrySize(*exact, 0, 0, kHashGroupPayloadLimit).ok());
}

TEST(GroupedHashTest, StreamingEncoderBorrowsTheLargeValueAndMatchesCodec) {
  HashGroupSnapshot group{.incarnation_ = 17,
                          .value_ = Value(1, kExtentPayloadBytes + 123)};
  auto encoded = EncodeHashGroup(group);
  ASSERT_TRUE(encoded.ok());
  auto cursor = HashGroupEncoder::Create(group);
  ASSERT_TRUE(cursor.ok());
  EXPECT_EQ(cursor->encoded_bytes(), encoded->size());
  const std::string& value = group.value_.entries_[0].value_;
  bool borrowed = false;
  std::string assembled;
  // Tiny destination slices deliberately cut across headers, entry lengths,
  // names and values; an extent consumer must not assume record alignment.
  while (auto span = cursor->Next()) {
    if (span->data() == value.data()) {
      borrowed = true;
      EXPECT_EQ(span->size(), value.size());
    }
    for (std::size_t offset = 0; offset < span->size(); offset += 4093) {
      assembled.append(span->substr(
          offset, std::min<std::size_t>(4093, span->size() - offset)));
    }
  }
  EXPECT_TRUE(borrowed);
  EXPECT_FALSE(cursor->Next().has_value());
  EXPECT_EQ(assembled, *encoded);
  auto decoded = DecodeHashGroup(assembled);
  ASSERT_TRUE(decoded.ok());
  ASSERT_EQ(decoded->value_.entries_.size(), 1);
  EXPECT_EQ(decoded->value_.entries_[0].value_, value);
}

TEST(GroupedHashTest, StreamingEncoderDistinguishesEmptySpansFromEnd) {
  HashGroupSnapshot group{.incarnation_ = 17};
  group.value_.entries_.push_back({.field_ = "", .value_ = ""});
  group.value_.entries_.push_back({.field_ = "other", .value_ = ""});
  auto cursor = HashGroupEncoder::Create(group);
  ASSERT_TRUE(cursor.ok());
  std::size_t empty_spans = 0;
  std::string bytes;
  while (auto span = cursor->Next()) {
    empty_spans += span->empty();
    bytes.append(*span);
  }
  EXPECT_EQ(empty_spans, 3);
  auto decoded = DecodeHashGroup(bytes);
  ASSERT_TRUE(decoded.ok());
  EXPECT_EQ(decoded->value_.entries_.size(), 2);
  for (bool retired : {false, true}) {
    HashGroupSnapshot empty{.incarnation_ = 17, .retired_ = retired};
    auto empty_cursor = HashGroupEncoder::Create(empty);
    ASSERT_TRUE(empty_cursor.ok());
    auto header = empty_cursor->Next();
    ASSERT_TRUE(header.has_value());
    EXPECT_EQ(header->size(), kHashGroupHeaderBytes);
    EXPECT_FALSE(empty_cursor->Next().has_value());
    auto decoded_empty = DecodeHashGroup(*header);
    ASSERT_TRUE(decoded_empty.ok());
    EXPECT_EQ(decoded_empty->retired_, retired);
  }
}

TEST(GroupedHashTest, StreamingEncoderValidatesBeforeEmittingAnyBytes) {
  HashGroupSnapshot group{.incarnation_ = 17, .value_ = Value(1)};
  group.value_.entries_.push_back(group.value_.entries_[0]);
  EXPECT_FALSE(HashGroupEncoder::Create(group).ok());
  group.value_.entries_.pop_back();
  group.retired_ = true;
  EXPECT_FALSE(HashGroupEncoder::Create(group).ok());
  group.retired_ = false;
  group.incarnation_ = 0;
  EXPECT_FALSE(HashGroupEncoder::Create(group).ok());
}

TEST(GroupedHashTest, LogicalEncodingSizeCanExceedStringAndRecordLimits) {
  const auto limit = std::string().max_size();
  std::size_t bytes = kHashValueHeaderBytes;
  for (unsigned i = 0; i < 3; ++i) {
    auto next = AppendHashEntrySize(bytes, 6, kMaxStringBytes, limit);
    ASSERT_TRUE(next.ok()) << next.status();
    bytes = *next;
  }
  EXPECT_GT(bytes, kMaxRecordPayloadBytes);
  EXPECT_EQ(bytes, kHashValueHeaderBytes + 3 * (8 + 6 + kMaxStringBytes));
  EXPECT_FALSE(AppendHashEntrySize(0, kMaxStringBytes + 1, 0, limit).ok());
  EXPECT_FALSE(AppendHashEntrySize(0, 0, kMaxStringBytes + 1, limit).ok());
  EXPECT_FALSE(AppendHashEntrySize(limit - 7, 0, 0, limit).ok());
  EXPECT_FALSE(AppendHashEntrySize(limit - 8, 1, 0, limit).ok());
  EXPECT_FALSE(AppendHashEntrySize(limit - 8, 0, 1, limit).ok());
  EXPECT_EQ(*AppendHashEntrySize(limit - 8, 0, 0, limit), limit);
}

TEST(GroupedHashTest, LargeLogicalValueRoundTripsBeyondRecordLimit) {
  // This regression exercises the actual codec above both historical
  // caps. Release the source strings before decoding to bound peak payload
  // memory to roughly 2 GiB instead of retaining three complete copies.
  constexpr std::size_t kValueBytes = kMaxRecordPayloadBytes / 3 + 1;
  auto value = Value(3, kValueBytes);
  auto encoded = EncodeHashValue(value);
  ASSERT_TRUE(encoded.ok()) << encoded.status();
  ASSERT_GT(encoded->size(), kMaxRecordPayloadBytes);
  value.entries_.clear();

  auto decoded = DecodeHashValue(*encoded);
  ASSERT_TRUE(decoded.ok()) << decoded.status();
  ASSERT_EQ(decoded->entries_.size(), 3);
  for (std::size_t i = 0; i < decoded->entries_.size(); ++i) {
    const auto& entry = decoded->entries_[i];
    EXPECT_EQ(entry.field_, "field-" + std::to_string(i));
    EXPECT_EQ(entry.digest_, ComputeDigest(entry.field_));
    EXPECT_EQ(entry.value_.size(), kValueBytes);
    EXPECT_EQ(entry.value_.find_first_not_of(static_cast<char>('a' + i)),
              std::string::npos);
  }
  // A caller's target above the record limit must still split the logical
  // value into valid physical leaves, rather than reject the whole value.
  std::string().swap(*encoded);
  auto groups = GroupHashValue(std::move(*decoded), 17, Seed(), SIZE_MAX);
  ASSERT_TRUE(groups.ok()) << groups.status();
  ASSERT_GT(groups->size(), 1);
  std::size_t count = 0;
  for (const auto& group : *groups) {
    std::size_t bytes =
        group.value_.entries_.empty() ? 0 : kHashValueHeaderBytes;
    for (const auto& entry : group.value_.entries_)
      bytes += 8 + entry.field_.size() + entry.value_.size();
    EXPECT_LE(bytes, kHashGroupPayloadLimit);
    count += group.value_.entries_.size();
  }
  EXPECT_EQ(count, 3);
}

TEST(GroupedHashTest, RejectsFieldsOutsideTheLeafBeingUpdated) {
  HashGroupSnapshot group{.incarnation_ = 17, .value_ = Value(1)};
  const auto hash =
      ComputeDigest(group.value_.entries_[0].field_, Seed()).value_;
  group.id_ = {.prefix_ = hash ^ 1, .bits_ = 64};
  EXPECT_FALSE(SplitHashGroup(group, Seed()).ok());
}

TEST(GroupedHashTest, DurableRoutingDoesNotDependOnProcessLookupSeed) {
  const auto original_seed = CurrentDigestSeed();
  auto groups = GroupHashValue(Value(100), 17, Seed());
  ASSERT_TRUE(groups.ok()) << groups.status();
  auto root = Root(100, groups->size());
  auto directory = Recover(root, 1, Candidates(*groups), {});
  ASSERT_TRUE(directory.ok()) << directory.status();
  std::vector<GroupedRecordId> before;
  for (const auto& entry : Value(100).entries_) {
    ASSERT_NE(directory->Find(entry.field_), nullptr);
    before.push_back(directory->Find(entry.field_)->id_);
  }
  RestoreDigestSeed(Seed(99));
  for (std::size_t i = 0; i < 100; ++i) {
    const auto* group = directory->Find("field-" + std::to_string(i));
    EXPECT_NE(group, nullptr);
    if (group != nullptr) EXPECT_EQ(group->id_, before[i]);
  }
  RestoreDigestSeed(original_seed);
}

TEST(GroupedHashTest, RecoverySelectsEachGroupSequenceIndependently) {
  std::vector<RecoveredGroupedRecord> records{
      {.incarnation_ = 17,
       .id_ = {0, 1},
       .sequence_ = 1,
       .lsn_ = 100,
       .field_count_ = 90},
      {.incarnation_ = 17,
       .id_ = {0, 1},
       .sequence_ = 2,
       .lsn_ = 2,
       .field_count_ = 3},
      {.incarnation_ = 17,
       .id_ = {1ULL << 63, 1},
       .sequence_ = 1,
       .lsn_ = 3,
       .field_count_ = 7},
  };
  auto directory = Recover(Root(10, 2), 2, records, {});
  ASSERT_TRUE(directory.ok()) << directory.status();
  EXPECT_EQ(directory->groups().at(0).sequence_, 2);
  EXPECT_EQ(directory->groups().at(1ULL << 63).sequence_, 1);
}

TEST(GroupedHashTest, RecoveryFiltersUncommittedFutureAndOtherIncarnations) {
  std::vector<RecoveredGroupedRecord> records{
      {.incarnation_ = 17, .sequence_ = 1, .lsn_ = 1, .field_count_ = 10},
      {.incarnation_ = 17,
       .sequence_ = 2,
       .lsn_ = 2,
       .txid_ = 99,
       .field_count_ = 30},
      {.incarnation_ = 17, .sequence_ = 3, .lsn_ = 3, .field_count_ = 40},
      {.incarnation_ = 18, .sequence_ = 2, .lsn_ = 4, .field_count_ = 50},
  };
  auto old = Recover(Root(10), 2, records, {});
  ASSERT_TRUE(old.ok()) << old.status();
  EXPECT_EQ(old->groups().at(0).sequence_, 1);
  auto committed = Recover(Root(30), 2, records, {99});
  ASSERT_TRUE(committed.ok()) << committed.status();
  EXPECT_EQ(committed->groups().at(0).sequence_, 2);
}

TEST(GroupedHashTest, SplitRecoveryIsOldOrNewAndNeverAPartialDirectory) {
  const RecoveredGroupedRecord old{
      .incarnation_ = 17, .sequence_ = 1, .lsn_ = 1, .field_count_ = 10};
  std::vector<RecoveredGroupedRecord> writes{
      {.incarnation_ = 17,
       .sequence_ = 2,
       .lsn_ = 2,
       .txid_ = 99,
       .retired_ = true},
      {.incarnation_ = 17,
       .id_ = {0, 1},
       .sequence_ = 2,
       .lsn_ = 3,
       .txid_ = 99,
       .field_count_ = 4},
      {.incarnation_ = 17,
       .id_ = {1ULL << 63, 1},
       .sequence_ = 2,
       .lsn_ = 4,
       .txid_ = 99,
       .field_count_ = 6},
  };
  // Every subset models data pages reaching disk before the commit decision.
  for (unsigned subset = 0; subset < 8; ++subset) {
    std::vector<RecoveredGroupedRecord> records{old};
    for (unsigned i = 0; i < 3; ++i) {
      if (subset & (1U << i)) records.push_back(writes[i]);
    }
    auto before = Recover(Root(10), 1, records, {});
    ASSERT_TRUE(before.ok()) << before.status();
    EXPECT_EQ(before->groups().size(), 1);
    auto after = Recover(Root(10, 2), 2, records, {99});
    EXPECT_EQ(after.ok(), subset == 7) << subset << ": " << after.status();
  }
}

TEST(GroupedHashTest, EmptyLeafRemainsRoutableAfterDeletingItsLastField) {
  std::vector<RecoveredGroupedRecord> records{
      {.incarnation_ = 17, .id_ = {0, 1}, .sequence_ = 2, .lsn_ = 2},
      {.incarnation_ = 17,
       .id_ = {1ULL << 63, 1},
       .sequence_ = 1,
       .lsn_ = 1,
       .field_count_ = 1},
  };
  auto directory = Recover(Root(1, 2), 2, records, {});
  ASSERT_TRUE(directory.ok()) << directory.status();
  EXPECT_EQ(directory->groups().at(0).field_count_, 0);
  for (const auto& entry : Value(100).entries_)
    EXPECT_NE(directory->Find(entry.field_), nullptr);
  records[0].retired_ = true;
  EXPECT_FALSE(Recover(Root(1, 2), 2, records, {}).ok());
}

TEST(GroupedHashTest, RelocationUsesLsnOnlyWithinTheSameLogicalVersion) {
  std::vector<RecoveredGroupedRecord> records{
      {.incarnation_ = 17, .sequence_ = 1, .lsn_ = 100, .field_count_ = 20},
      {.incarnation_ = 17,
       .sequence_ = 2,
       .lsn_ = 2,
       .txid_ = 7,
       .field_count_ = 10,
       .record_token_ = 1},
      {.incarnation_ = 17,
       .sequence_ = 2,
       .lsn_ = 3,
       .field_count_ = 10,
       .record_token_ = 2},
  };
  auto directory = Recover(Root(10), 2, records, {7});
  ASSERT_TRUE(directory.ok()) << directory.status();
  EXPECT_EQ(directory->groups().at(0).record_token_, 2);
  records.back().field_count_ = 9;
  EXPECT_FALSE(Recover(Root(10), 2, records, {7}).ok());
}

TEST(GroupedHashTest, RejectsCountsGapsOverlapsAndMalformedIdentities) {
  std::vector<RecoveredGroupedRecord> records{
      {.incarnation_ = 17, .sequence_ = 1, .lsn_ = 1, .field_count_ = 10},
  };
  EXPECT_FALSE(Recover(Root(11), 1, records, {}).ok());
  EXPECT_FALSE(Recover(Root(10, 2), 1, records, {}).ok());
  EXPECT_FALSE(Recover(Root(10), 0, records, {}).ok());
  records[0].id_ = {0, 1};
  EXPECT_FALSE(Recover(Root(10), 1, records, {}).ok());
  records[0].id_ = {1, 0};
  EXPECT_FALSE(Recover(Root(10), 1, records, {}).ok());
  records[0].id_ = {0, 0};
  records.push_back({.incarnation_ = 17,
                     .id_ = {1ULL << 63, 1},
                     .sequence_ = 1,
                     .field_count_ = 1});
  EXPECT_FALSE(Recover(Root(11, 2), 1, records, {}).ok());
}

TEST(GroupedHashTest, SingleFieldUpdateWritesOnlyItsGroup) {
  auto groups = GroupHashValue(Value(1000), 17, Seed());
  ASSERT_TRUE(groups.ok()) << groups.status();
  auto directory =
      Recover(Root(1000, groups->size()), 1, Candidates(*groups), {});
  ASSERT_TRUE(directory.ok()) << directory.status();
  const auto* selected = directory->Find("field-23");
  ASSERT_NE(selected, nullptr);
  const auto& group = groups->at(selected->record_token_ - 1);
  const std::vector<std::string_view> fields{"field-23"};
  const std::vector<std::string_view> values{"replacement"};
  auto plan = PlanHashGroupMutation(
      *directory, {{1, group}}, HashGroupMutationKind::kSet, fields, values);
  ASSERT_TRUE(plan.ok()) << plan.status();
  EXPECT_EQ(plan->expected_sequence_, 1);
  EXPECT_EQ(plan->affected_fields_, 0);
  EXPECT_EQ(plan->root_, directory->root());
  ASSERT_EQ(plan->writes_.size(), 1);
  EXPECT_EQ(plan->writes_.front().id_, selected->id_);
  EXPECT_TRUE(plan->changed_);
  EXPECT_FALSE(plan->delete_key_);
  EXPECT_EQ(directory->Find("field-23")->sequence_, 1);
  // Missing/stale snapshots are rejected before any publication.
  EXPECT_FALSE(PlanHashGroupMutation(
                   *directory, {}, HashGroupMutationKind::kSet, fields, values)
                   .ok());
  EXPECT_FALSE(PlanHashGroupMutation(*directory, {{2, group}},
                                     HashGroupMutationKind::kSet, fields,
                                     values)
                   .ok());
}

TEST(GroupedHashTest, DuplicateMutationOperandsPreserveRedisCounts) {
  auto groups = GroupHashValue(Value(1), 17, Seed());
  ASSERT_TRUE(groups.ok()) << groups.status();
  auto directory = Recover(Root(1), 1, Candidates(*groups), {});
  ASSERT_TRUE(directory.ok()) << directory.status();
  const std::vector<std::string_view> fields{"new", "new", "field-0"};
  const std::vector<std::string_view> values{"one", "two", "three"};
  auto plan =
      PlanHashGroupMutation(*directory, {{1, groups->front()}},
                            HashGroupMutationKind::kSet, fields, values);
  ASSERT_TRUE(plan.ok()) << plan.status();
  EXPECT_EQ(plan->affected_fields_, 1);
  EXPECT_EQ(plan->root_.field_count_, 2);
  ASSERT_EQ(plan->writes_.size(), 1);
  std::map<std::string, std::string> after;
  for (const auto& entry : plan->writes_[0].value_.entries_)
    after[entry.field_] = entry.value_;
  EXPECT_EQ(after.at("new"), "two");
  EXPECT_EQ(after.at("field-0"), "three");

  const std::vector<std::string_view> deletes{"field-0", "field-0", "missing"};
  auto removed = PlanHashGroupMutation(*directory, {{1, groups->front()}},
                                       HashGroupMutationKind::kDelete, deletes);
  ASSERT_TRUE(removed.ok()) << removed.status();
  EXPECT_EQ(removed->affected_fields_, 1);
  EXPECT_TRUE(removed->delete_key_);
  EXPECT_TRUE(removed->writes_.empty());
}

TEST(GroupedHashTest, NoopAndSetIfAbsentDoNotRewriteGroups) {
  auto value = Value(1);
  auto groups = GroupHashValue(value, 17, Seed());
  ASSERT_TRUE(groups.ok()) << groups.status();
  auto directory = Recover(Root(1), 1, Candidates(*groups), {});
  ASSERT_TRUE(directory.ok()) << directory.status();
  const std::vector<std::string_view> fields{"field-0"};
  const std::vector<std::string_view> same{value.entries_[0].value_};
  auto plan = PlanHashGroupMutation(*directory, {{1, groups->front()}},
                                    HashGroupMutationKind::kSet, fields, same);
  ASSERT_TRUE(plan.ok()) << plan.status();
  EXPECT_FALSE(plan->changed_);
  EXPECT_TRUE(plan->writes_.empty());
  const std::vector<std::string_view> other{"not applied"};
  plan =
      PlanHashGroupMutation(*directory, {{1, groups->front()}},
                            HashGroupMutationKind::kSetIfAbsent, fields, other);
  ASSERT_TRUE(plan.ok()) << plan.status();
  EXPECT_FALSE(plan->changed_);
  EXPECT_EQ(plan->affected_fields_, 0);
}

TEST(GroupedHashTest, MutationSplitIncludesOldLeafRetirement) {
  auto groups = GroupHashValue(Value(4, 1), 17, Seed());
  ASSERT_TRUE(groups.ok()) << groups.status();
  auto directory = Recover(Root(4), 1, Candidates(*groups), {});
  ASSERT_TRUE(directory.ok()) << directory.status();
  const std::vector<std::string_view> fields{"field-0"};
  const std::string large(1024, 'x');
  const std::vector<std::string_view> values{large};
  auto plan =
      PlanHashGroupMutation(*directory, {{1, groups->front()}},
                            HashGroupMutationKind::kSet, fields, values, 256);
  ASSERT_TRUE(plan.ok()) << plan.status();
  ASSERT_GT(plan->writes_.size(), 2);
  EXPECT_TRUE(plan->writes_.front().retired_);
  EXPECT_EQ(plan->writes_.front().id_, GroupedRecordId{});
  auto candidates = Candidates(*groups);
  auto updates = Candidates(plan->writes_, 2, 99);
  candidates.insert(candidates.end(), updates.begin(), updates.end());
  auto next = Recover(plan->root_, 2, candidates, {99});
  ASSERT_TRUE(next.ok()) << next.status();
  EXPECT_EQ(next->root().field_count_, 4);
  EXPECT_EQ(next->groups().size() + 1, plan->writes_.size());
}

TEST(GroupedHashTest, RandomizedPartialWritesRecoverAgainstReferenceHash) {
  for (unsigned seed_id = 0; seed_id < 4; ++seed_id) {
    auto seed = Seed(seed_id);
    auto original = Value(50, 12);
    auto grouped = GroupHashValue(original, 17, seed, 256);
    ASSERT_TRUE(grouped.ok()) << grouped.status();
    std::vector<HashGroupSnapshot> media = *grouped;
    auto candidates = Candidates(media);
    auto root = Root(50, grouped->size());
    root.seed_ = seed;
    std::uint64_t root_sequence = 1;
    absl::flat_hash_set<std::uint64_t> commits;
    std::map<std::string, std::string> expected;
    for (const auto& entry : original.entries_)
      expected[entry.field_] = entry.value_;
    std::mt19937 random(seed_id);
    for (unsigned step = 0; step < 150; ++step) {
      SCOPED_TRACE("seed=" + std::to_string(seed_id) +
                   " step=" + std::to_string(step));
      auto directory = Recover(root, root_sequence, candidates, commits);
      ASSERT_TRUE(directory.ok()) << directory.status();
      const bool deleting = random() % 4 == 0;
      std::vector<std::string> owned_fields;
      std::vector<std::string> owned_values;
      const unsigned operands = 1 + random() % 8;
      for (unsigned i = 0; i < operands; ++i) {
        owned_fields.push_back("field-" + std::to_string(random() % 100));
        owned_values.push_back(
            std::string(1 + random() % 200, 'a' + random() % 26));
      }
      std::vector<std::string_view> fields(owned_fields.begin(),
                                           owned_fields.end());
      std::vector<std::string_view> values(owned_values.begin(),
                                           owned_values.end());
      if (deleting) values.clear();
      std::map<GroupedRecordId, LoadedHashGroup> affected;
      for (auto field : fields) {
        const auto* group = directory->Find(field);
        ASSERT_NE(group, nullptr);
        affected.try_emplace(
            group->id_, LoadedHashGroup{group->sequence_,
                                        media.at(group->record_token_ - 1)});
      }
      std::vector<LoadedHashGroup> loaded;
      for (auto& [id, group] : affected) loaded.push_back(std::move(group));
      auto plan =
          PlanHashGroupMutation(*directory, std::move(loaded),
                                deleting ? HashGroupMutationKind::kDelete
                                         : HashGroupMutationKind::kSet,
                                fields, values, 256);
      ASSERT_TRUE(plan.ok()) << plan.status();
      ASSERT_FALSE(plan->delete_key_);
      const bool commit = random() % 4 != 0;
      const std::uint64_t sequence = step + 2;
      const std::uint64_t txid = step + 100;
      for (const auto& write : plan->writes_) {
        if (!commit && random() % 2 == 0) continue;
        auto encoded = EncodeHashGroup(write);
        ASSERT_TRUE(encoded.ok()) << encoded.status();
        auto decoded = DecodeHashGroup(*encoded);
        ASSERT_TRUE(decoded.ok()) << decoded.status();
        media.push_back(std::move(*decoded));
        candidates.push_back({.incarnation_ = 17,
                              .id_ = write.id_,
                              .sequence_ = sequence,
                              .lsn_ = media.size(),
                              .txid_ = txid,
                              .field_count_ = write.value_.entries_.size(),
                              .record_token_ = media.size(),
                              .retired_ = write.retired_});
      }
      if (commit && plan->changed_) {
        commits.insert(txid);
        root = plan->root_;
        root_sequence = sequence;
        for (std::size_t i = 0; i < fields.size(); ++i) {
          if (deleting)
            expected.erase(owned_fields[i]);
          else
            expected[owned_fields[i]] = owned_values[i];
        }
      }
      // Physical scan ordering is not logical commit ordering.
      std::shuffle(candidates.begin(), candidates.end(), random);
      auto recovered = Recover(root, root_sequence, candidates, commits);
      ASSERT_TRUE(recovered.ok()) << recovered.status();
      std::map<std::string, std::string> actual;
      for (const auto& [prefix, group] : recovered->groups()) {
        for (const auto& entry :
             media.at(group.record_token_ - 1).value_.entries_) {
          EXPECT_TRUE(actual.emplace(entry.field_, entry.value_).second);
          ASSERT_NE(recovered->Find(entry.field_), nullptr);
          EXPECT_EQ(recovered->Find(entry.field_)->id_, group.id_);
        }
      }
      EXPECT_EQ(actual, expected);
    }
  }
}

}  // namespace
}  // namespace lavik::storage
