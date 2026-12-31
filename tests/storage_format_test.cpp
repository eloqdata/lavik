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

#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <span>
#include <string_view>
#include <vector>

#include "lavik/storage/engine.h"
#include "lavik/storage/format.h"

TEST(StorageFormatTest, MixedRecordCrcPoliciesPreserveLegacyEncoding) {
  using namespace lavik::storage;
  const std::string key = "key";
  const std::string value = "value";
  const auto payload = std::as_bytes(std::span(value));
  RecordHeader record{
      .header_bytes_ =
          static_cast<std::uint16_t>(RecordHeaderBytes(key.size())),
      .value_type_ = ValueType::kString,
      .key_bytes_ = static_cast<std::uint32_t>(key.size()),
      .logical_size_ = static_cast<std::uint32_t>(value.size()),
      .payload_bytes_ = static_cast<std::uint32_t>(value.size()),
      .total_disk_bytes_ = static_cast<std::uint32_t>(
          AlignRecord(RecordHeaderBytes(key.size()) + value.size())),
      .payload_checksum_ = Crc32c(payload),
  };
  std::vector<std::byte> encoded(record.header_bytes_);
  for (bool no_crc : {false, true, false}) {
    record.no_crc_ = no_crc;
    ASSERT_TRUE(EncodeRecordHeader(record, key, encoded));
    RecordHeader decoded;
    std::string_view decoded_key;
    ASSERT_TRUE(DecodeRecordHeader(encoded, &decoded, &decoded_key));
    EXPECT_EQ(decoded.no_crc_, no_crc);
    EXPECT_EQ(decoded_key, key);
    EXPECT_EQ(decoded.payload_checksum_, no_crc ? 0 : record.payload_checksum_);
    if (no_crc) EXPECT_EQ(decoded.header_checksum_, 0);
    EXPECT_TRUE(ValidateRecordPayload(decoded, payload));
    const std::string corrupt = "Value";
    EXPECT_EQ(ValidateRecordPayload(decoded, std::as_bytes(std::span(corrupt))),
              no_crc);
    EXPECT_FALSE(ValidateRecordPayload(decoded, payload.first(1)));

    // Header corruption is checked when CRC is present; framing checks are
    // mandatory with either policy. Existing records leave metadata bit 15
    // zero.
    std::uint16_t metadata = 0;
    std::memcpy(&metadata, encoded.data() + 20, sizeof(metadata));
    EXPECT_EQ((metadata & 0x8000) != 0, no_crc);
    auto changed = encoded;
    changed[kRecordHeaderBaseBytes] ^= std::byte{1};
    EXPECT_EQ(DecodeRecordHeader(changed, &decoded, &decoded_key), no_crc);
    changed = encoded;
    changed[0] ^= std::byte{1};
    EXPECT_FALSE(DecodeRecordHeader(changed, &decoded, &decoded_key));
    changed = encoded;
    const std::uint32_t oversized = kStorageBlockBytes;
    std::memcpy(changed.data() + 16, &oversized, sizeof(oversized));
    EXPECT_FALSE(DecodeRecordHeader(changed, &decoded, &decoded_key));

    if (!no_crc) {
      metadata |= 0x8000;
      std::memcpy(encoded.data() + 20, &metadata, sizeof(metadata));
      EXPECT_FALSE(DecodeRecordHeader(encoded, &decoded, &decoded_key));
    }
  }
}

TEST(StorageFormatTest, MixedLocationDerivedAndLegacySlots) {
  using namespace lavik::storage;
  // Build a v1 wire fixture from its fixed offsets, independently of the
  // current encoder. CRC covers the whole 4 KiB page in both formats.
  std::array<std::byte, kBlockHeaderBytes> pages{};
  auto legacy = std::span(pages).first<kBlockHeaderSlotBytes>();
  const auto store = [&](std::size_t offset, auto value) {
    std::memcpy(legacy.data() + offset, &value, sizeof(value));
  };
  store(0, kBlockMagic);
  store(8,
        kInvalidBlockId);  // Even a sentinel in this obsolete field is ignored.
  store(16, std::uint32_t{1});
  store(20, std::uint32_t{kBlockHeaderBytes});
  store(24, std::uint32_t{kStorageBlockBytes});
  store(32, std::uint64_t{9});  // allocation epoch
  store(40, std::uint32_t{kBlockHeaderBytes});
  store(56, std::uint32_t{1});  // sequence
  store(64, std::uint32_t{1});  // writer count
  store(68, std::uint8_t{1});   // record block
  store(60, Crc32c(legacy));
  BlockHeader header;
  ASSERT_TRUE(DecodeBlockHeaderPages(pages, &header));
  header.header_sequence_++;
  auto current = std::span(pages).last<kBlockHeaderSlotBytes>();
  EncodeBlockHeader(header, current);
  std::uint64_t wire_epoch;
  std::memcpy(&wire_epoch, current.data() + 8, sizeof(wire_epoch));
  EXPECT_EQ(wire_epoch, 9u);
  ASSERT_TRUE(DecodeBlockHeaderPages(pages, &header));
  EXPECT_EQ(header.version_, kStorageFormatVersion);

  current.back() ^= std::byte{1};
  ASSERT_TRUE(DecodeBlockHeaderPages(pages, &header));
  EXPECT_EQ(header.header_sequence_, 1u);

  // Changing only the historical ID still invalidates the legacy slot CRC.
  legacy[8] ^= std::byte{1};
  EXPECT_FALSE(DecodeBlockHeaderPages(pages, &header));
}

TEST(StorageFormatTest, ExtentCrcPolicyIsProtectedByBlockHeader) {
  using namespace lavik::storage;
  static_assert(offsetof(BlockHeader, extent_index_) == 64);
  BlockHeader header;
  header.layout_worker_count_ = 1;
  header.kind_ = BlockKind::kPayloadExtent;
  header.extent_no_crc_ = 1;
  header.extent_payload_bytes_ = 5;
  header.committed_bytes_ = kBlockHeaderBytes + 5;
  std::array<std::byte, kBlockHeaderSlotBytes> encoded{};
  EncodeBlockHeader(header, encoded);
  BlockHeader decoded;
  ASSERT_TRUE(DecodeBlockHeader(encoded, &decoded));
  EXPECT_EQ(decoded.extent_no_crc_, 1);
  encoded[offsetof(BlockHeader, extent_no_crc_)] = std::byte{0};
  EXPECT_FALSE(DecodeBlockHeader(encoded, &decoded));
  header.extent_payload_checksum_ = 1;
  EncodeBlockHeader(header, encoded);
  EXPECT_FALSE(DecodeBlockHeader(encoded, &decoded));
  header.extent_payload_checksum_ = 0;
  header.extent_no_crc_ = 2;
  EncodeBlockHeader(header, encoded);
  EXPECT_FALSE(DecodeBlockHeader(encoded, &decoded));
  header.extent_no_crc_ = 1;
  header.kind_ = BlockKind::kRecords;
  header.extent_payload_bytes_ = 0;
  header.committed_bytes_ = kBlockHeaderBytes;
  EncodeBlockHeader(header, encoded);
  EXPECT_FALSE(DecodeBlockHeader(encoded, &decoded));
}

TEST(StorageStateTest, PromotionBaseEqualityIncludesDurabilityFrontier) {
  using namespace lavik::storage;
  const PromotionBase base{
      .group_id_ = "group-a",
      .parent_history_id_ = "history-a",
      .parent_frontier_ = {.history_context_ = "context-a",
                           .flow_cursors_ = {4, 8}},
      .population_token_ = {.generation_ = 7, .digest_ = 11},
      .catalog_token_ = {.catalog_generation_ = 3, .dump_crc64_ = 5},
      .storage_accumulator_ = "accumulator-a",
  };
  PromotionBase equal = base;
  EXPECT_EQ(equal, base);

  equal.parent_frontier_.flow_cursors_[1] = 9;
  EXPECT_NE(equal, base);
}

TEST(StorageFormatTest, ComputesStableProcessLocalDigests) {
  using namespace lavik::storage;
  static_assert(sizeof(Digest) == sizeof(std::uint64_t));
  static_assert(kRecordHeaderBaseBytes == 72);
  static_assert(kMaxRecordFixedHeaderBytes == 88);

  const Digest first = ComputeDigest("key");
  EXPECT_TRUE(first == ComputeDigest("key"));
  EXPECT_FALSE(first == ComputeDigest("other-key"));
  EXPECT_EQ(DigestHash{}(first), first.value_);
}

namespace {

lavik::storage::RecordHeader GroupRecordHeader(std::string_view key,
                                               bool external = false,
                                               bool transaction = false,
                                               bool external_key = false) {
  using namespace lavik::storage;
  const auto header_bytes =
      RecordHeaderBytes(key.size(), external_key, transaction, false, true);
  const std::uint32_t payload_bytes = external ? 64 : 80;
  return RecordHeader{
      .header_bytes_ = static_cast<std::uint16_t>(header_bytes),
      .kind_ = RecordKind::kValue,
      .db_id_ = 3,
      .value_type_ = ValueType::kHash,
      .external_ = external,
      .key_indirect_ = external_key,
      .auxiliary_group_ = true,
      .group_incarnation_ = 17,
      .group_prefix_ = std::uint64_t{1} << 63,
      .group_prefix_bits_ = 1,
      .key_id_ = external_key ? IndirectKeyId{123, 456} : IndirectKeyId{},
      .key_bytes_ = static_cast<std::uint32_t>(key.size()),
      .logical_size_ = 1,
      .payload_bytes_ = payload_bytes,
      .total_disk_bytes_ =
          static_cast<std::uint32_t>(AlignRecord(header_bytes + payload_bytes)),
      .txid_ = transaction ? 19U : 0U,
      .mutation_sequence_ = 21,
      .lsn_ = 23,
      .allocation_epoch_ = 25,
  };
}

}  // namespace

TEST(StorageFormatTest, GroupIdentitySurvivesInlineAndExtentHeaderRoundTrips) {
  using namespace lavik::storage;
  constexpr std::string_view key = "hash-key";
  for (const bool external : {false, true}) {
    for (const bool transaction : {false, true}) {
      for (const bool external_key : {false, true}) {
        const auto header =
            GroupRecordHeader(key, external, transaction, external_key);
        std::vector<std::byte> bytes(header.header_bytes_);
        ASSERT_TRUE(EncodeRecordHeader(header, key, bytes));
        RecordHeader decoded;
        std::string_view decoded_key;
        ASSERT_TRUE(DecodeRecordHeader(bytes, &decoded, &decoded_key));
        EXPECT_TRUE(decoded.auxiliary_group_);
        EXPECT_FALSE(decoded.grouped_);
        EXPECT_EQ(decoded.external_, external);
        EXPECT_EQ(decoded.key_indirect_, external_key);
        EXPECT_EQ(decoded.key_id_, header.key_id_);
        EXPECT_EQ(decoded.group_incarnation_, 17);
        EXPECT_EQ(decoded.group_prefix_, std::uint64_t{1} << 63);
        EXPECT_EQ(decoded.group_prefix_bits_, 1);
        EXPECT_EQ(decoded.txid_, header.txid_);
        EXPECT_EQ(decoded_key, external_key ? std::string_view{} : key);
        // Every byte of the sparse identity, including its reserved padding,
        // belongs to the checked header, not to unchecked recovery metadata.
        const auto identity = RecordFixedHeaderBytes(transaction, false);
        for (std::size_t i = 0; i < kRecordAuxiliaryGroupIdentityBytes; ++i) {
          bytes[identity + i] ^= std::byte{1};
          EXPECT_FALSE(DecodeRecordHeader(bytes, &decoded, &decoded_key));
          bytes[identity + i] ^= std::byte{1};
        }
        for (std::size_t length = 0; length < bytes.size(); ++length) {
          EXPECT_FALSE(DecodeRecordHeader(
              std::span<const std::byte>(bytes).first(length), &decoded,
              &decoded_key));
        }
      }
    }
  }
}

TEST(StorageFormatTest, GroupHeaderRejectsAmbiguousOrInvalidIdentity) {
  using namespace lavik::storage;
  constexpr std::string_view key = "hash-key";
  const auto original = GroupRecordHeader(key);
  auto rejected = [&](RecordHeader header) {
    std::vector<std::byte> bytes(header.header_bytes_);
    EXPECT_FALSE(EncodeRecordHeader(header, key, bytes));
  };
  auto changed = original;
  changed.grouped_ = true;
  rejected(changed);
  changed = original;
  changed.group_incarnation_ = 0;
  rejected(changed);
  changed = original;
  changed.group_prefix_bits_ = 65;
  rejected(changed);
  changed = original;
  changed.group_prefix_ |= 1;
  rejected(changed);
  changed = original;
  changed.group_prefix_bits_ = 0;
  rejected(changed);
  changed = original;
  changed.value_type_ = ValueType::kString;
  rejected(changed);
  changed = original;
  changed.mutation_sequence_ = 0;
  rejected(changed);
  changed = original;
  changed.expire_at_ms_ = 123;
  rejected(changed);
  changed = original;
  changed.auxiliary_group_ = false;
  rejected(changed);
  for (const unsigned bits : {0U, 64U}) {
    changed = original;
    changed.group_prefix_bits_ = bits;
    changed.group_prefix_ = bits == 0 ? 0 : 123;
    std::vector<std::byte> bytes(changed.header_bytes_);
    EXPECT_TRUE(EncodeRecordHeader(changed, key, bytes));
  }
}

TEST(StorageFormatTest, GroupRetirementIsCheckedHeaderMetadata) {
  using namespace lavik::storage;
  constexpr std::string_view key = "retired-group";
  for (const bool external : {false, true}) {
    auto header = GroupRecordHeader(key, external, true, external);
    header.group_retired_ = true;
    header.logical_size_ = 0;
    std::vector<std::byte> bytes(header.header_bytes_);
    ASSERT_TRUE(EncodeRecordHeader(header, key, bytes));
    RecordHeader decoded;
    std::string_view decoded_key;
    ASSERT_TRUE(DecodeRecordHeader(bytes, &decoded, &decoded_key));
    EXPECT_TRUE(decoded.group_retired_);
    EXPECT_EQ(decoded.group_prefix_bits_, header.group_prefix_bits_);
    EXPECT_EQ(decoded.logical_size_, 0);
    EXPECT_EQ(decoded.header_bytes_, header.header_bytes_);
    header.logical_size_ = 1;
    EXPECT_FALSE(EncodeRecordHeader(header, key, bytes));
    header.logical_size_ = 0;
    header.auxiliary_group_ = false;
    header.group_incarnation_ = 0;
    header.group_prefix_ = 0;
    header.group_prefix_bits_ = 0;
    header.header_bytes_ = RecordHeaderBytes(key.size(), external, true, false);
    header.total_disk_bytes_ =
        AlignRecord(header.header_bytes_ + header.payload_bytes_);
    EXPECT_FALSE(EncodeRecordHeader(header, key, bytes));
  }
}

TEST(StorageFormatTest, GroupBatchDecisionRequiresAnEnclosingTransaction) {
  using namespace lavik::storage;
  constexpr std::string_view key = "nested-group";
  auto header = GroupRecordHeader(key, false, true);
  header.group_batch_txid_ = 37;
  std::vector<std::byte> bytes(header.header_bytes_);
  ASSERT_TRUE(EncodeRecordHeader(header, key, bytes));
  RecordHeader decoded;
  std::string_view decoded_key;
  ASSERT_TRUE(DecodeRecordHeader(bytes, &decoded, &decoded_key));
  EXPECT_EQ(decoded.txid_, header.txid_);
  EXPECT_EQ(decoded.group_batch_txid_, 37);
  header.txid_ = 0;
  header.header_bytes_ =
      RecordHeaderBytes(key.size(), false, false, false, true);
  header.total_disk_bytes_ =
      AlignRecord(header.header_bytes_ + header.payload_bytes_);
  EXPECT_FALSE(EncodeRecordHeader(header, key, bytes));
}

TEST(StorageFormatTest, GroupedRootMarkerDoesNotCarryAGroupIdentity) {
  using namespace lavik::storage;
  constexpr std::string_view key = "hash-key";
  RecordHeader root{
      .header_bytes_ =
          static_cast<std::uint16_t>(RecordHeaderBytes(key.size())),
      .kind_ = RecordKind::kValue,
      .value_type_ = ValueType::kHash,
      .grouped_ = true,
      .key_bytes_ = key.size(),
      .logical_size_ = 99,
      .payload_bytes_ = 56,
      .total_disk_bytes_ = static_cast<std::uint32_t>(
          AlignRecord(RecordHeaderBytes(key.size()) + 56)),
      .mutation_sequence_ = 21,
  };
  std::vector<std::byte> bytes(root.header_bytes_);
  ASSERT_TRUE(EncodeRecordHeader(root, key, bytes));
  RecordHeader decoded;
  std::string_view decoded_key;
  ASSERT_TRUE(DecodeRecordHeader(bytes, &decoded, &decoded_key));
  EXPECT_TRUE(decoded.grouped_);
  EXPECT_FALSE(decoded.auxiliary_group_);
  EXPECT_EQ(decoded.group_incarnation_, 0);
  root.group_incarnation_ = 17;
  EXPECT_FALSE(EncodeRecordHeader(root, key, bytes));
  root.group_incarnation_ = 0;
  root.external_ = true;
  EXPECT_FALSE(EncodeRecordHeader(root, key, bytes));
  root.external_ = false;
  root.logical_size_ = 0;
  EXPECT_FALSE(EncodeRecordHeader(root, key, bytes));
}

TEST(StorageFormatTest, CollectionGroupHeadersKeepTypeAndRoutingSemantics) {
  using namespace lavik::storage;
  constexpr std::string_view key = "collection-key";
  for (const auto type : {ValueType::kHash, ValueType::kSet, ValueType::kList,
                          ValueType::kSortedSet}) {
    const bool ordered =
        type == ValueType::kList || type == ValueType::kSortedSet;
    for (const bool external : {false, true}) {
      for (const bool transaction : {false, true}) {
        for (const bool external_key : {false, true}) {
          auto header =
              GroupRecordHeader(key, external, transaction, external_key);
          header.value_type_ = type;
          header.group_prefix_ = ordered ? 123 : std::uint64_t{1} << 63;
          header.group_prefix_bits_ = ordered ? 0 : 1;
          std::vector<std::byte> bytes(header.header_bytes_);
          ASSERT_TRUE(EncodeRecordHeader(header, key, bytes));
          RecordHeader decoded;
          std::string_view decoded_key;
          ASSERT_TRUE(DecodeRecordHeader(bytes, &decoded, &decoded_key));
          EXPECT_EQ(decoded.value_type_, type);
          EXPECT_EQ(decoded.group_prefix_, header.group_prefix_);
          EXPECT_EQ(decoded.group_prefix_bits_, header.group_prefix_bits_);
          if (ordered) {
            header.group_prefix_ = 0;
            EXPECT_EQ(EncodeRecordHeader(header, key, bytes),
                      type == ValueType::kSortedSet);
            header.group_prefix_ = std::uint64_t{1} << 63;
            header.group_prefix_bits_ = 1;
            EXPECT_EQ(EncodeRecordHeader(header, key, bytes),
                      type == ValueType::kSortedSet);
            header.group_prefix_ = 123;  // Not a canonical high-bit prefix.
            EXPECT_FALSE(EncodeRecordHeader(header, key, bytes));
          } else {
            header.group_prefix_ = 123;
            header.group_prefix_bits_ = 0;
            EXPECT_FALSE(EncodeRecordHeader(header, key, bytes));
            header.group_prefix_ = 0;
            EXPECT_TRUE(EncodeRecordHeader(header, key, bytes));
          }
        }
      }
    }
  }
}

TEST(StorageFormatTest, GroupedRootsAllowStringsAndCollections) {
  using namespace lavik::storage;
  constexpr std::string_view key = "collection-key";
  RecordHeader root{
      .header_bytes_ =
          static_cast<std::uint16_t>(RecordHeaderBytes(key.size())),
      .kind_ = RecordKind::kValue,
      .grouped_ = true,
      .key_bytes_ = key.size(),
      .logical_size_ = 99,
      .payload_bytes_ = 64,
      .total_disk_bytes_ = static_cast<std::uint32_t>(
          AlignRecord(RecordHeaderBytes(key.size()) + 64)),
      .mutation_sequence_ = 21,
  };
  std::vector<std::byte> bytes(root.header_bytes_);
  for (const auto type : {ValueType::kHash, ValueType::kSet, ValueType::kList,
                          ValueType::kSortedSet, ValueType::kNone,
                          ValueType::kString, ValueType::kStream}) {
    root.value_type_ = type;
    const bool collection =
        type == ValueType::kHash || type == ValueType::kSet ||
        type == ValueType::kList || type == ValueType::kSortedSet ||
        type == ValueType::kStream || type == ValueType::kString;
    EXPECT_EQ(EncodeRecordHeader(root, key, bytes), collection);
    if (collection) {
      RecordHeader decoded;
      std::string_view decoded_key;
      ASSERT_TRUE(DecodeRecordHeader(bytes, &decoded, &decoded_key));
      EXPECT_TRUE(decoded.grouped_);
      EXPECT_EQ(decoded.value_type_, type);
    }
    root.logical_size_ = 0;
    EXPECT_EQ(EncodeRecordHeader(root, key, bytes), type == ValueType::kStream);
    root.logical_size_ = 99;
  }
  for (const auto type :
       {ValueType::kNone, ValueType::kString, ValueType::kStream}) {
    auto auxiliary = GroupRecordHeader(key);
    auxiliary.value_type_ = type;
    std::vector<std::byte> aux_bytes(auxiliary.header_bytes_);
    EXPECT_FALSE(EncodeRecordHeader(auxiliary, key, aux_bytes));
  }
}

TEST(StorageFormatTest, RestoresCheckpointDigestSeedBeforeHashing) {
  using namespace lavik::storage;
  const DigestSeed original = CurrentDigestSeed();
  DigestSeed checkpoint_seed{};
  checkpoint_seed.fill(0xa5);

  RestoreDigestSeed(checkpoint_seed);
  const Digest restored = ComputeDigest("checkpoint-key");
  EXPECT_EQ(CurrentDigestSeed(), checkpoint_seed);
  EXPECT_EQ(restored, ComputeDigest("checkpoint-key"));

  DigestSeed different_seed{};
  different_seed.fill(0x5a);
  RestoreDigestSeed(different_seed);
  EXPECT_NE(restored, ComputeDigest("checkpoint-key"));
  RestoreDigestSeed(original);
}

TEST(StorageFormatTest, KeepsRuntimeAndRecoveryKeyLimitsIdentical) {
  using namespace lavik::storage;
  EXPECT_TRUE(ValidRecordKeySize(MaxKeyBytes()));
  EXPECT_FALSE(ValidRecordKeySize(MaxKeyBytes() + 1));
}

TEST(StorageFormatTest, ComputesRedisClusterSlotsAndHashTags) {
  using lavik::storage::RedisSlot;

  EXPECT_EQ(RedisSlot("123456789"), 12'739);
  EXPECT_EQ(RedisSlot("foo"), 12'182);
  EXPECT_EQ(RedisSlot("bar"), 5'061);
  EXPECT_EQ(RedisSlot("{user1000}.following"), 3'443);
  EXPECT_EQ(RedisSlot("{user1000}.followers"), 3'443);

  // Redis uses the first opening brace. A missing closing brace or an empty
  // first pair makes it hash the entire key, even if a later tag is valid.
  EXPECT_EQ(RedisSlot("foo{bar}{zap}"), RedisSlot("bar"));
  EXPECT_EQ(RedisSlot("foo{{bar}}zap"), RedisSlot("{bar"));
  EXPECT_EQ(RedisSlot("foo{}{bar}"), 8'363);
  EXPECT_EQ(RedisSlot("foo{bar"), 15'278);

  const std::string_view binary_tag("a{b\0c}d", 7);
  const std::string_view binary_value("b\0c", 3);
  EXPECT_EQ(RedisSlot(binary_tag), RedisSlot(binary_value));
}

TEST(StorageFormatTest, RedisSlotMatchesBitwiseCrcAtEveryBlockBoundary) {
  using lavik::storage::RedisSlot;
  // Binary keys without braces exercise every tail length and starting
  // alignment against an independent CRC-16/XMODEM recurrence.
  std::array<char, 40> bytes{};
  for (std::size_t i = 0; i < bytes.size(); ++i) {
    bytes[i] = static_cast<char>(i % 2 == 0 ? i : 0x80 + i);
  }
  for (std::size_t offset = 0; offset < 8; ++offset) {
    const std::string_view key(bytes.data() + offset, bytes.size() - offset);
    std::uint16_t crc = 0;
    EXPECT_EQ(RedisSlot(key.substr(0, 0)), 0);
    for (std::size_t length = 1; length <= key.size(); ++length) {
      crc ^= static_cast<unsigned char>(key[length - 1]) << 8;
      for (unsigned bit = 0; bit < 8; ++bit) {
        crc = static_cast<std::uint16_t>((crc & 0x8000U) ? (crc << 1) ^ 0x1021U
                                                         : crc << 1);
      }
      ASSERT_EQ(RedisSlot(key.substr(0, length)), crc & 0x3fffU)
          << "offset=" << offset << " length=" << length;
    }
  }
}

TEST(StorageFormatTest, Crc64MatchesBitwiseReferenceAtEveryLengthAndSplit) {
  using lavik::storage::Crc64;
  using lavik::storage::ExtendCrc64;
  // The check value published for CRC-64/REDIS.
  constexpr std::string_view kCheck = "123456789";
  EXPECT_EQ(Crc64(std::as_bytes(std::span(kCheck))), 0xe9c6d914c4b8d9caULL);

  std::array<std::byte, 67> input;
  for (std::size_t i = 0; i < input.size(); ++i) {
    input[i] = static_cast<std::byte>(i * 151 + 7);
  }
  const std::span<const std::byte> bytes(input);
  std::uint64_t reference = 0;
  for (std::size_t length = 0; length <= input.size(); ++length) {
    if (length != 0) {
      reference ^= std::to_integer<std::uint64_t>(input[length - 1]);
      for (unsigned bit = 0; bit < 8; ++bit) {
        reference = (reference & 1) != 0
                        ? (reference >> 1) ^ 0x95ac9329ac4bc9b5ULL
                        : reference >> 1;
      }
    }
    for (std::size_t split = 0; split <= length; ++split) {
      ASSERT_EQ(ExtendCrc64(Crc64(bytes.first(split)),
                            bytes.subspan(split, length - split)),
                reference)
          << "length=" << length << " split=" << split;
    }
  }
}

TEST(StorageFormatTest, EncodesAndValidatesPersistentMetadata) {
  using namespace lavik::storage;
  static_assert(kCommonFormatVersion == 1);
  static_assert(kStorageFormatVersionLegacyV1 == 1);
  static_assert(kStorageFormatVersion == 2);

  constexpr std::uint64_t device_id = kDeviceIdLimit - 2;
  constexpr std::uint32_t local_block =
      static_cast<std::uint32_t>(kLocalBlockIdLimit - 1);
  constexpr std::uint64_t block_id = MakeBlockId(device_id, local_block);
  static_assert(DeviceIdForBlock(block_id) == device_id);
  static_assert(LocalBlockId(block_id) == local_block);
  static_assert(LocalBlockOffset(block_id) ==
                static_cast<std::uint64_t>(local_block) * kStorageBlockBytes);

  DeviceLabel label{
      .magic_ = kDeviceLabelMagic,
      .version_ = kStorageFormatVersionLegacyV1,
      .header_bytes_ = kDirectIoAlignment,
      .storage_set_id_ = 17,
      .device_id_ = device_id,
      .capacity_blocks_ = kLocalBlockIdLimit,
      .device_count_ = 7,
      .block_bytes_ = kStorageBlockBytes,
  };
  std::array<std::byte, kDirectIoAlignment> label_page{};
  for (const auto version :
       {kStorageFormatVersionLegacyV1, kStorageFormatVersion,
        kArchiveDeviceLabelVersion}) {
    label.version_ = version;
    EncodeDeviceLabel(label, label_page);
    DeviceLabel decoded_label{};
    ASSERT_TRUE(DecodeDeviceLabel(label_page, &decoded_label));
    EXPECT_EQ(decoded_label.version_, version);
    ASSERT_TRUE(decoded_label.storage_set_id_ == label.storage_set_id_);
    ASSERT_TRUE(decoded_label.device_id_ == label.device_id_);
    ASSERT_TRUE(decoded_label.capacity_blocks_ == label.capacity_blocks_);
    ASSERT_TRUE(decoded_label.device_count_ == label.device_count_);
    label_page.back() ^= std::byte{1};
    ASSERT_TRUE(!DecodeDeviceLabel(label_page, &decoded_label));
  }

  std::array<std::byte, 37> metadata_payload{};
  for (std::size_t i = 0; i < metadata_payload.size(); ++i) {
    metadata_payload[i] = static_cast<std::byte>(i + 1);
  }
  std::array<std::byte, kDirectIoAlignment> metadata_page{};
  EncodeMetadataPage(MetadataPageKind::kEpochs, 11, 23, metadata_payload,
                     metadata_page);
  std::array<std::byte, 64> decoded_payload{};
  std::uint64_t metadata_generation = 0;
  ASSERT_TRUE(DecodeMetadataPage(metadata_page, MetadataPageKind::kEpochs, 11,
                                 &metadata_generation, decoded_payload));
  ASSERT_TRUE(metadata_generation == 23);
  ASSERT_TRUE(std::memcmp(metadata_payload.data(), decoded_payload.data(),
                          metadata_payload.size()) == 0);
  for (std::size_t i = metadata_payload.size(); i < decoded_payload.size();
       ++i) {
    ASSERT_TRUE(decoded_payload[i] == std::byte{0});
  }
  ASSERT_TRUE(!DecodeMetadataPage(metadata_page, MetadataPageKind::kScanBitmap,
                                  11, &metadata_generation, decoded_payload));
  EncodeMetadataPage(MetadataPageKind::kCheckpointBitmap, 7, 29,
                     metadata_payload, metadata_page);
  ASSERT_TRUE(DecodeMetadataPage(metadata_page,
                                 MetadataPageKind::kCheckpointBitmap, 7,
                                 &metadata_generation, decoded_payload));
  ASSERT_EQ(metadata_generation, 29);
  EncodeMetadataPage(MetadataPageKind::kEpochs, 11, 23, metadata_payload,
                     metadata_page);
  ASSERT_TRUE(!DecodeMetadataPage(metadata_page, MetadataPageKind::kEpochs, 12,
                                  &metadata_generation, decoded_payload));
  metadata_page.back() ^= std::byte{1};
  ASSERT_TRUE(!DecodeMetadataPage(metadata_page, MetadataPageKind::kEpochs, 11,
                                  &metadata_generation, decoded_payload));

  SystemStateRoot system_root{
      .magic_ = kSystemStateRootMagic,
      .version_ = kCommonFormatVersion,
      .root_bytes_ = sizeof(SystemStateRoot),
      .generation_ = 41,
      .manifest_ =
          ExtentRef{
              .block_id_ = block_id,
              .allocation_epoch_ = 19,
              .payload_bytes_ = 123,
              .payload_checksum_ = 0x12345678,
          },
      .manifest_bytes_ = 123,
  };
  std::array<std::byte, sizeof(SystemStateRoot)> system_root_bytes{};
  EncodeSystemStateRoot(system_root, system_root_bytes);
  SystemStateRoot decoded_system_root;
  ASSERT_TRUE(DecodeSystemStateRoot(system_root_bytes, &decoded_system_root));
  EXPECT_EQ(decoded_system_root, system_root);
  system_root_bytes[8] = std::byte{2};  // Unknown versions are rejected.
  EXPECT_FALSE(DecodeSystemStateRoot(system_root_bytes, &decoded_system_root));

  constexpr std::uint64_t one_pib_blocks = std::uint64_t{1} << 27;
  static_assert(ScanBitmapBytes(one_pib_blocks) == 16 * 1024 * 1024);
  static_assert(kSystemStateMetadataOffset ==
                kEpochMetadataOffset +
                    kEpochMetadataPageCount * 2 * kDirectIoAlignment);
  static_assert(kScanBitmapMetadataOffset ==
                kSystemStateMetadataOffset + 2 * kDirectIoAlignment);
  static_assert(CheckpointBitmapMetadataOffset(one_pib_blocks) >
                kScanBitmapMetadataOffset);
  static_assert(DataBlockBegin(one_pib_blocks) >= 3);
  static_assert(FixedMetadataBytes(one_pib_blocks) <=
                static_cast<std::uint64_t>(DataBlockBegin(one_pib_blocks)) *
                    kStorageBlockBytes);
  static_assert(MetadataPageSlotOffset(kEpochMetadataOffset, 1, 0) +
                    kDirectIoAlignment ==
                MetadataPageSlotOffset(kEpochMetadataOffset, 1, 1));

  BlockHeader header{
      .magic_ = kBlockMagic,
      .allocation_epoch_ = 9,
      .version_ = kStorageFormatVersion,
      .header_bytes_ = kBlockHeaderBytes,
      .block_bytes_ = kStorageBlockBytes,
      .writer_id_ = 3,
      .committed_bytes_ = kBlockHeaderBytes,
      .record_count_ = 0,
      .max_lsn_ = 0,
      .header_sequence_ = 1,
      .checksum_ = 0,
      .layout_worker_count_ = 4,
  };
  std::array<std::byte, kBlockHeaderSlotBytes> block_page{};
  EncodeBlockHeader(header, block_page);
  BlockHeader decoded_header{};
  ASSERT_TRUE(DecodeBlockHeader(block_page, &decoded_header));
  ASSERT_TRUE(decoded_header.allocation_epoch_ == header.allocation_epoch_);

  // Double-slot resolution: the valid slot with the larger
  // (allocation_epoch, header_sequence) wins; torn/zero slots are skipped.
  {
    std::array<std::byte, kBlockHeaderBytes> pages{};
    BlockHeader winner{};
    std::uint8_t active_slot = 9;
    ASSERT_TRUE(!DecodeBlockHeaderPages(pages, &winner, &active_slot));
    std::memcpy(pages.data(), block_page.data(), block_page.size());
    ASSERT_TRUE(DecodeBlockHeaderPages(pages, &winner, &active_slot));
    ASSERT_TRUE(active_slot == 0 &&
                winner.committed_bytes_ == kBlockHeaderBytes);
    BlockHeader newer = header;
    newer.committed_bytes_ = kBlockHeaderBytes + 4096;
    newer.header_sequence_ = 2;
    std::array<std::byte, kBlockHeaderSlotBytes> newer_page{};
    EncodeBlockHeader(newer, newer_page);
    std::memcpy(pages.data() + kBlockHeaderSlotBytes, newer_page.data(),
                newer_page.size());
    ASSERT_TRUE(DecodeBlockHeaderPages(pages, &winner, &active_slot));
    ASSERT_TRUE(active_slot == 1 &&
                winner.committed_bytes_ == kBlockHeaderBytes + 4096);
    pages[kBlockHeaderSlotBytes + 8] ^= std::byte{0xff};  // tear slot 1
    ASSERT_TRUE(DecodeBlockHeaderPages(pages, &winner, &active_slot));
    ASSERT_TRUE(active_slot == 0 &&
                winner.committed_bytes_ == kBlockHeaderBytes);

    // A flush that adds no records still restamps the header, so equal
    // committed_bytes must be broken by the sequence, not by slot order.
    BlockHeader restamped = header;
    restamped.header_sequence_ = 2;
    restamped.max_lsn_ = 77;
    EncodeBlockHeader(restamped, newer_page);
    std::memcpy(pages.data() + kBlockHeaderSlotBytes, newer_page.data(),
                newer_page.size());
    ASSERT_TRUE(DecodeBlockHeaderPages(pages, &winner, &active_slot));
    ASSERT_TRUE(active_slot == 1 && winner.max_lsn_ == 77);
  }

  BlockHeader extent_header = header;
  extent_header.kind_ = BlockKind::kPayloadExtent;
  extent_header.committed_bytes_ = kBlockHeaderBytes + 1234;
  extent_header.extent_index_ = 2;
  extent_header.extent_payload_bytes_ = 1234;
  extent_header.extent_payload_checksum_ = 0x12345678U;
  EncodeBlockHeader(extent_header, block_page);
  ASSERT_TRUE(DecodeBlockHeader(block_page, &decoded_header));
  ASSERT_TRUE(decoded_header.kind_ == BlockKind::kPayloadExtent);
  ASSERT_TRUE(decoded_header.extent_index_ == extent_header.extent_index_);
  ASSERT_TRUE(decoded_header.extent_payload_bytes_ ==
              extent_header.extent_payload_bytes_);
  ASSERT_TRUE(decoded_header.extent_payload_checksum_ ==
              extent_header.extent_payload_checksum_);

  BlockHeader transaction_header = header;
  transaction_header.kind_ = BlockKind::kTransaction;
  transaction_header.checkpoint_generation_ = 0;
  transaction_header.record_count_ = 3;
  transaction_header.committed_bytes_ = kBlockHeaderBytes + 3 * 120;
  EncodeBlockHeader(transaction_header, block_page);
  ASSERT_TRUE(DecodeBlockHeader(block_page, &decoded_header));
  EXPECT_EQ(decoded_header.kind_, BlockKind::kTransaction);
  EXPECT_EQ(decoded_header.checkpoint_generation_, 0);

  transaction_header.checkpoint_generation_ = 17;
  EncodeBlockHeader(transaction_header, block_page);
  EXPECT_FALSE(DecodeBlockHeader(block_page, &decoded_header));

  BlockHeader checkpoint_header = header;
  checkpoint_header.kind_ = BlockKind::kCheckpointIndex;
  checkpoint_header.checkpoint_generation_ = 23;
  checkpoint_header.extent_index_ = 2;
  checkpoint_header.extent_payload_bytes_ = 4096;
  checkpoint_header.extent_payload_checksum_ = 0x87654321U;
  checkpoint_header.record_count_ = 11;
  checkpoint_header.committed_bytes_ = kBlockHeaderBytes + 4096;
  EncodeBlockHeader(checkpoint_header, block_page);
  ASSERT_TRUE(DecodeBlockHeader(block_page, &decoded_header));
  EXPECT_EQ(decoded_header.kind_, BlockKind::kCheckpointIndex);
  EXPECT_EQ(decoded_header.checkpoint_generation_, 23);
  BlockHeader export_header = header;
  export_header.kind_ = BlockKind::kRedisExportBacklog;
  export_header.record_count_ = 2;
  export_header.committed_bytes_ = kBlockHeaderBytes + 256;
  EncodeBlockHeader(export_header, block_page);
  ASSERT_TRUE(DecodeBlockHeader(block_page, &decoded_header));
  EXPECT_EQ(decoded_header.kind_, BlockKind::kRedisExportBacklog);
  export_header.checkpoint_generation_ = 17;
  EncodeBlockHeader(export_header, block_page);
  EXPECT_FALSE(DecodeBlockHeader(block_page, &decoded_header));
  BlockHeader records_with_generation = header;
  records_with_generation.checkpoint_generation_ = 17;
  EncodeBlockHeader(records_with_generation, block_page);
  EXPECT_FALSE(DecodeBlockHeader(block_page, &decoded_header));

  constexpr std::string_view key = "typed-expiring-key";
  constexpr std::string_view value = "value";
  const std::size_t record_header_bytes =
      RecordHeaderBytes(key.size(), false, true, true);
  RecordHeader record{
      .header_bytes_ = static_cast<std::uint16_t>(record_header_bytes),
      .kind_ = RecordKind::kValue,
      .db_id_ = 3,
      .value_type_ = ValueType::kString,
      .external_ = false,
      .key_bytes_ = static_cast<std::uint32_t>(key.size()),
      .logical_size_ = value.size(),
      .payload_bytes_ = static_cast<std::uint32_t>(value.size()),
      .total_disk_bytes_ = static_cast<std::uint32_t>(
          AlignRecord(record_header_bytes + value.size())),
      .txid_ = 4,
      .replication_epoch_ = 5,
      .db_epoch_ = 6,
      .mutation_sequence_ = 7,
      .expire_at_ms_ = 1'900'000'000'123ULL,
      .lsn_ = 9,
      .allocation_epoch_ = 10,
      .payload_checksum_ = Crc32c(std::span<const std::byte>(
          reinterpret_cast<const std::byte*>(value.data()), value.size())),
  };
  std::array<std::byte, kMaxRecordHeaderBytes> record_page{};
  std::fill(record_page.begin(), record_page.end(), std::byte{0xa5});
  ASSERT_TRUE(EncodeRecordHeader(
      record, key,
      std::span<std::byte>(record_page.data(), record_header_bytes)));
  EXPECT_TRUE(std::all_of(
      record_page.begin() + RecordFixedHeaderBytes(true, true) + key.size(),
      record_page.begin() + record_header_bytes,
      [](std::byte byte) { return byte == std::byte{0}; }));
  RecordHeader decoded_record{};
  std::string_view decoded_key;
  ASSERT_TRUE(DecodeRecordHeader(
      std::span<const std::byte>(record_page.data(), record_header_bytes),
      &decoded_record, &decoded_key));
  ASSERT_TRUE(decoded_key == key);
  ASSERT_TRUE(decoded_record.value_type_ == ValueType::kString);
  ASSERT_TRUE(!decoded_record.external_);
  ASSERT_TRUE(decoded_record.expire_at_ms_ == record.expire_at_ms_);
  record_page[record_header_bytes - 1] ^= std::byte{1};
  ASSERT_TRUE(!DecodeRecordHeader(
      std::span<const std::byte>(record_page.data(), record_header_bytes),
      &decoded_record, &decoded_key));

  RecordHeader external_record = record;
  external_record.external_ = true;
  external_record.logical_size_ = 9ULL * 1024 * 1024;
  external_record.payload_bytes_ =
      sizeof(ExtentManifestHeader) + 2 * sizeof(ExtentRef);
  external_record.total_disk_bytes_ = static_cast<std::uint32_t>(
      AlignRecord(record_header_bytes + external_record.payload_bytes_));
  std::fill(record_page.begin(), record_page.end(), std::byte{0});
  ASSERT_TRUE(EncodeRecordHeader(
      external_record, key,
      std::span<std::byte>(record_page.data(), record_header_bytes)));
  ASSERT_TRUE(DecodeRecordHeader(
      std::span<const std::byte>(record_page.data(), record_header_bytes),
      &decoded_record, &decoded_key));
  ASSERT_TRUE(decoded_record.external_);
  ASSERT_TRUE(decoded_record.value_type_ == ValueType::kString);
  ASSERT_TRUE(decoded_record.logical_size_ == external_record.logical_size_);
  ASSERT_TRUE(decoded_record.payload_bytes_ == external_record.payload_bytes_);

  external_record.logical_size_ = kMaxBitmapBytes;
  ASSERT_TRUE(EncodeRecordHeader(
      external_record, key,
      std::span<std::byte>(record_page.data(), record_header_bytes)));
  ASSERT_TRUE(DecodeRecordHeader(
      std::span<const std::byte>(record_page.data(), record_header_bytes),
      &decoded_record, &decoded_key));
  external_record.logical_size_ = kMaxBitmapBytes + 1;
  ASSERT_TRUE(EncodeRecordHeader(
      external_record, key,
      std::span<std::byte>(record_page.data(), record_header_bytes)));
  ASSERT_FALSE(DecodeRecordHeader(
      std::span<const std::byte>(record_page.data(), record_header_bytes),
      &decoded_record, &decoded_key));
}

TEST(StorageFormatTest, EncodesIndirectKeyUuidWithoutRepeatingOriginal) {
  using namespace lavik::storage;

  const std::string key(8192, 'k');
  const std::size_t header_bytes = RecordHeaderBytes(key.size(), true);
  ASSERT_LE(header_bytes, kMaxRecordHeaderBytes);
  RecordHeader record{
      .header_bytes_ = static_cast<std::uint16_t>(header_bytes),
      .kind_ = RecordKind::kTombstone,
      .db_id_ = 2,
      .value_type_ = ValueType::kNone,
      .external_ = false,
      .key_indirect_ = true,
      .key_id_ = {123, 456},
      .key_bytes_ = static_cast<std::uint32_t>(key.size()),
      .logical_size_ = 0,
      .payload_bytes_ = 0,
      .total_disk_bytes_ =
          static_cast<std::uint32_t>(AlignRecord(header_bytes)),
      .replication_epoch_ = 3,
      .db_epoch_ = 4,
      .mutation_sequence_ = 5,
      .allocation_epoch_ = 6,
  };
  std::array<std::byte, kMaxRecordHeaderBytes> page{};
  ASSERT_TRUE(EncodeRecordHeader(
      record, key, std::span<std::byte>(page.data(), header_bytes)));

  RecordHeader decoded{};
  std::string_view decoded_key;
  ASSERT_TRUE(
      DecodeRecordHeader(std::span<const std::byte>(page.data(), header_bytes),
                         &decoded, &decoded_key));
  EXPECT_TRUE(decoded.key_indirect_);
  EXPECT_TRUE(decoded_key.empty());
  EXPECT_EQ(decoded.key_bytes_, key.size());
  EXPECT_EQ(decoded.header_bytes_,
            kRecordHeaderBaseBytes + sizeof(IndirectKeyId));
  EXPECT_EQ(decoded.key_id_, record.key_id_);
  EXPECT_EQ(decoded.payload_bytes_, 0);
  // UUID identity is checksummed just like an inline key.
  auto corrupt = page;
  corrupt[kRecordHeaderBaseBytes] ^= std::byte{1};
  EXPECT_FALSE(DecodeRecordHeader(std::span(corrupt).first(header_bytes),
                                  &decoded, &decoded_key));
  record.key_id_ = {};
  EXPECT_FALSE(
      EncodeRecordHeader(record, key, std::span(page).first(header_bytes)));
}

TEST(StorageFormatTest, UsesSparseRecordHeaderExtensions) {
  using namespace lavik::storage;

  EXPECT_EQ(RecordFixedHeaderBytes(false, false), 72);
  EXPECT_EQ(RecordFixedHeaderBytes(true, false), 80);
  EXPECT_EQ(RecordFixedHeaderBytes(false, true), 80);
  EXPECT_EQ(RecordFixedHeaderBytes(true, true), 88);

  for (const std::uint64_t txid : {std::uint64_t{0}, std::uint64_t{17}}) {
    for (const std::uint64_t expiry :
         {std::uint64_t{0}, std::uint64_t{1'900'000'000'123ULL}}) {
      const std::size_t header_bytes =
          RecordHeaderBytes(0, false, txid != 0, expiry != 0);
      RecordHeader record{
          .header_bytes_ = static_cast<std::uint16_t>(header_bytes),
          .kind_ = RecordKind::kValue,
          .db_id_ = 3,
          .value_type_ = ValueType::kString,
          .key_bytes_ = 0,
          .logical_size_ = 1,
          .payload_bytes_ = 1,
          .total_disk_bytes_ =
              static_cast<std::uint32_t>(AlignRecord(header_bytes + 1)),
          .txid_ = txid,
          .replication_epoch_ = 5,
          .db_epoch_ = 6,
          .mutation_sequence_ = 7,
          .expire_at_ms_ = expiry,
          .lsn_ = 9,
          .allocation_epoch_ = 10,
      };
      std::array<std::byte, kMaxRecordFixedHeaderBytes> encoded{};
      ASSERT_TRUE(EncodeRecordHeader(
          record, {}, std::span<std::byte>(encoded.data(), header_bytes)));

      RecordHeader decoded{};
      std::string_view key;
      ASSERT_TRUE(DecodeRecordHeader(
          std::span<const std::byte>(encoded.data(), header_bytes), &decoded,
          &key));
      EXPECT_EQ(decoded.header_bytes_, header_bytes);
      EXPECT_EQ(decoded.txid_, txid);
      EXPECT_EQ(decoded.expire_at_ms_, expiry);
      EXPECT_TRUE(key.empty());
    }
  }
}

TEST(StorageFormatTest, EncodesMemoryReplicationFrames) {
  using namespace lavik::storage;

  constexpr std::string_view payload = "replication-payload";
  ReplicationFrameHeader frame{
      .header_bytes_ = sizeof(ReplicationFrameHeader),
      .kind_ = ReplicationEventKind::kMutation,
      .flags_ = ReplicationFrameFlag::kFirst | ReplicationFrameFlag::kLast,
      .lsn_ = 41,
      .partition_sequence_ = 99,
      .payload_bytes_ = static_cast<std::uint32_t>(payload.size()),
      .total_disk_bytes_ = static_cast<std::uint32_t>(
          AlignRecord(sizeof(ReplicationFrameHeader) + payload.size())),
      .fragment_index_ = 0,
      .partition_id_ = 1234,
      .payload_checksum_ = Crc32c(std::span<const std::byte>(
          reinterpret_cast<const std::byte*>(payload.data()), payload.size())),
  };
  std::array<std::byte, sizeof(ReplicationFrameHeader)> frame_bytes{};
  ASSERT_TRUE(EncodeReplicationFrameHeader(frame, frame_bytes));
  ReplicationFrameHeader decoded_frame{};
  ASSERT_TRUE(DecodeReplicationFrameHeader(frame_bytes, &decoded_frame));
  EXPECT_EQ(decoded_frame.lsn_, frame.lsn_);
  EXPECT_EQ(decoded_frame.partition_sequence_, frame.partition_sequence_);
  EXPECT_EQ(decoded_frame.partition_id_, frame.partition_id_);
  EXPECT_EQ(decoded_frame.payload_checksum_, frame.payload_checksum_);

  frame.kind_ = ReplicationEventKind::kEphemeral;
  ASSERT_TRUE(EncodeReplicationFrameHeader(frame, frame_bytes));
  ASSERT_TRUE(DecodeReplicationFrameHeader(frame_bytes, &decoded_frame));
  EXPECT_EQ(decoded_frame.kind_, ReplicationEventKind::kEphemeral);

  // Middle fragments deliberately carry neither boundary flag.
  frame.kind_ = ReplicationEventKind::kMutation;
  frame.flags_ = 0;
  frame.fragment_index_ = 1;
  ASSERT_TRUE(EncodeReplicationFrameHeader(frame, frame_bytes));
  ASSERT_TRUE(DecodeReplicationFrameHeader(frame_bytes, &decoded_frame));
  frame_bytes[7] ^= std::byte{1};
  EXPECT_FALSE(DecodeReplicationFrameHeader(frame_bytes, &decoded_frame));
}

TEST(StorageFormatTest, RejectsOversizedInlineHeaderBeforeChecksumCopy) {
  using namespace lavik::storage;

  constexpr std::uint32_t key_bytes = 60'000;
  const std::size_t header_bytes = RecordHeaderBytes(key_bytes, false);
  ASSERT_GT(header_bytes, kMaxRecordHeaderBytes);
  ASSERT_LE(header_bytes, std::numeric_limits<std::uint16_t>::max());
  std::vector<std::byte> input(header_bytes);
  // The compact layout starts with the 64-bit magic followed by key_bytes. Only
  // fields are needed to prove the decoder rejects the derived oversized
  // header before copying into its bounded checksum buffer.
  const std::uint64_t magic = kRecordMagic;
  std::memcpy(input.data(), &magic, sizeof(magic));
  std::memcpy(input.data() + sizeof(magic), &key_bytes, sizeof(key_bytes));

  RecordHeader decoded{};
  std::string_view key;
  EXPECT_FALSE(DecodeRecordHeader(input, &decoded, &key));
}
