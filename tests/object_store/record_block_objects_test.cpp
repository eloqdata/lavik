/*
 * Copyright (C) 2026 EloqData Inc.
 * SPDX-License-Identifier: Apache-2.0
 */

#include <map>
#include <vector>

#include "archive_epoch.h"
#include "generation_impl.h"
#include "gtest/gtest.h"
#include "record_block_objects_impl.h"

namespace lavik::object_store {
namespace {
using namespace storage;

const GenerationId kGeneration =
    GenerationId::Parse("00000000-0000-4000-8000-000000000001").value();
constexpr auto kBlock = MakeBlockId(3, 1001);

struct MemoryStore {
  mutable std::vector<std::pair<std::string, std::string>> puts;
  mutable int timeouts = 0;
  bycorf::Task<absl::StatusOr<std::string>> PutParts(
      std::string key, std::string_view first, std::string_view second) const {
    puts.emplace_back(std::move(key), absl::StrCat(first, second));
    if (timeouts > 0) {
      --timeouts;
      co_return absl::DeadlineExceededError("committed, acknowledgement lost");
    }
    co_return std::string("etag");
  }
};

template <class T>
T RunImmediate(bycorf::Task<T> task) {
  auto handle = std::move(task).ReleaseHandle();
  bycorf::Task<T> owner(handle);
  handle.resume();
  return std::move(owner).TakeResult();
}

TEST(RecordBlockObjects, RetriesSameObjectAndAdvancesAfterAcknowledgement) {
  MemoryStore store;
  store.timeouts = 1;
  RecordBlockObjects writer(store, kGeneration, kBlock);
  std::array<std::byte, kBlockHeaderSlotBytes> encoded;
  std::array<std::byte, kDirectIoAlignment> data{};
  RecordBlockFlush flush{kBlock, kBlockHeaderBytes, encoded, data};
  BlockHeader header{.allocation_epoch_ = 7,
                     .committed_bytes_ = kBlockHeaderBytes + kDirectIoAlignment,
                     .record_count_ = 1,
                     .header_sequence_ = 1,
                     .layout_worker_count_ = 1};
  EncodeBlockHeader(header, encoded);
  ASSERT_TRUE(RunImmediate(writer.Upload(flush)).ok());
  ASSERT_EQ(store.puts.size(), 2u);
  EXPECT_EQ(store.puts[0], store.puts[1]);
  EXPECT_EQ(store.puts[0].first,
            absl::StrCat(kGeneration.BlockPrefix(), "3/1001/8192"));

  flush.offset_ = header.committed_bytes_;
  header.committed_bytes_ += kDirectIoAlignment;
  ++header.record_count_;
  ++header.header_sequence_;
  // A valid CRC from another allocation cannot extend this object chain.
  ++header.allocation_epoch_;
  EncodeBlockHeader(header, encoded);
  EXPECT_TRUE(absl::IsDataLoss(RunImmediate(writer.Upload(flush))));
  EXPECT_EQ(store.puts.size(), 2u);
  --header.allocation_epoch_;
  EncodeBlockHeader(header, encoded);
  ASSERT_TRUE(RunImmediate(writer.Upload(flush)).ok());
  EXPECT_EQ(store.puts.back().first,
            absl::StrCat(kGeneration.BlockPrefix(), "3/1001/12288"));
}

TEST(RecordBlockObjects, ExtentChecksumsCoverOnlyItsLogicalPayload) {
  MemoryStore store;
  RecordBlockObjects writer(store, kGeneration, kBlock);
  std::array<std::byte, kBlockHeaderSlotBytes> encoded;
  std::array<std::byte, 17> data{};
  BlockHeader header{.allocation_epoch_ = 1,
                     .committed_bytes_ = kBlockHeaderBytes + data.size(),
                     .header_sequence_ = 1,
                     .layout_worker_count_ = 1,
                     .kind_ = BlockKind::kPayloadExtent,
                     .extent_payload_bytes_ = data.size(),
                     .extent_payload_checksum_ = Crc32c(data)};
  EncodeBlockHeader(header, encoded);
  RecordBlockFlush flush{kBlock, kBlockHeaderBytes, encoded, data};
  data.front() = std::byte{1};
  EXPECT_TRUE(absl::IsDataLoss(RunImmediate(writer.Upload(flush))));
  data.front() = std::byte{0};
  EXPECT_TRUE(RunImmediate(writer.Upload(flush)).ok());
  EXPECT_TRUE(absl::IsDataLoss(RunImmediate(writer.Upload(flush))));
}

TEST(RecordBlockObjects, AmbiguousFailureStopsLaterWrites) {
  MemoryStore store;
  store.timeouts = 2;
  RecordBlockObjects writer(store, kGeneration, kBlock);
  std::array<std::byte, kBlockHeaderSlotBytes> encoded;
  std::array<std::byte, kDirectIoAlignment> data{};
  EncodeBlockHeader({.allocation_epoch_ = 1,
                     .committed_bytes_ = kBlockHeaderBytes + kDirectIoAlignment,
                     .record_count_ = 1,
                     .header_sequence_ = 1,
                     .layout_worker_count_ = 1},
                    encoded);
  RecordBlockFlush flush{kBlock, kBlockHeaderBytes, encoded, data};
  EXPECT_TRUE(absl::IsDeadlineExceeded(RunImmediate(writer.Upload(flush))));
  data[0] = std::byte{1};
  EXPECT_TRUE(absl::IsDeadlineExceeded(RunImmediate(writer.Upload(flush))));
  EXPECT_EQ(store.puts.size(), 2u);
}
// Return one key per page in service (lexical) order.
struct PagedStore {
  struct Page {
    std::vector<std::string> keys_;
    std::string next_token_;
  };
  std::map<std::string, std::string> objects;
  bycorf::Task<absl::StatusOr<Page>> List(std::string_view,
                                          const std::string& marker) const {
    auto it = marker.empty() ? objects.begin() : objects.upper_bound(marker);
    Page page;
    if (it != objects.end()) {
      page.keys_.push_back(it->first);
      if (std::next(it) != objects.end()) page.next_token_ = it->first;
    }
    co_return page;
  }
  bycorf::Task<absl::StatusOr<std::string>> Get(const std::string& key) const {
    co_return objects.at(key);
  }
};

TEST(RecordBlockObjects, EpochPagesValidateIndexKindChecksumAndRange) {
  static_assert(kTombEntries == 507);
  TombPage page;
  page.epochs.back() = 123;
  auto bytes = page.Encode(3);
  TombPage loaded;
  ASSERT_TRUE(loaded.Decode(bytes, 3).ok());
  EXPECT_EQ(loaded.epochs, page.epochs);
  EXPECT_FALSE(loaded.Decode(bytes, 4).ok());
  EXPECT_FALSE(Watermark{}.Decode(bytes, 3).ok());
  bytes.back() ^= 1;
  EXPECT_FALSE(loaded.Decode(bytes, 3).ok());
  page.epochs.front() = RecordLocationCore::kAllocationEpochMask + 1;
  EXPECT_FALSE(loaded.Decode(page.Encode(3), 3).ok());
}

TEST(RecordBlockObjects, EpochInKeyMustMatchHeader) {
  MemoryStore writes;
  RecordBlockObjects writer(writes, kGeneration, kBlock, 7);
  std::array<std::byte, kBlockHeaderSlotBytes> slot;
  std::array<std::byte, kDirectIoAlignment> data{};
  BlockHeader header{.allocation_epoch_ = 6,
                     .committed_bytes_ = kBlockHeaderBytes + kDirectIoAlignment,
                     .record_count_ = 1,
                     .header_sequence_ = 1,
                     .layout_worker_count_ = 1};
  RecordBlockFlush flush{kBlock, kBlockHeaderBytes, slot, data};
  EncodeBlockHeader(header, slot);
  EXPECT_FALSE(RunImmediate(writer.Upload(flush)).ok());
  EXPECT_TRUE(writes.puts.empty());
  header.allocation_epoch_ = 7;
  EncodeBlockHeader(header, slot);
  ASSERT_TRUE(RunImmediate(writer.Upload(flush)).ok());
  ASSERT_EQ(writes.puts.size(), 1);
  EXPECT_EQ(writes.puts.front().first,
            absl::StrCat(kGeneration.BlockPrefix(), "3/1001/7/8192"));
  PagedStore archive;
  archive.objects.emplace(writes.puts.front());
  RecordBlockObjects reader(archive, kGeneration, kBlock, 7);
  EXPECT_TRUE(RunImmediate(reader.Download()).ok());
  header.allocation_epoch_ = 6;
  EncodeBlockHeader(header, slot);
  std::memcpy(archive.objects.begin()->second.data(), slot.data(), slot.size());
  EXPECT_TRUE(absl::IsDataLoss(RunImmediate(reader.Download()).status()));
}

TEST(RecordBlockObjects, OnlyRecoveryAcceptsAnExistingBlockPrefix) {
  MemoryStore writes;
  RecordBlockObjects writer(writes, kGeneration, kBlock);
  PagedStore archive;
  RecordBlockObjects reader(archive, kGeneration, kBlock);
  std::array<std::byte, kBlockHeaderSlotBytes> slot;
  constexpr auto first_bytes = 2 * kDirectIoAlignment;
  std::array<std::byte, first_bytes> prefix{};
  BlockHeader header{.allocation_epoch_ = 1,
                     .committed_bytes_ = kBlockHeaderBytes + first_bytes,
                     .record_count_ = 2,
                     .header_sequence_ = 2,
                     .layout_worker_count_ = 1};
  EncodeBlockHeader(header, slot);
  RecordBlockFlush flush{kBlock, kBlockHeaderBytes, slot, prefix};
  EXPECT_TRUE(absl::IsDataLoss(RunImmediate(writer.Upload(flush))));
  EXPECT_TRUE(writes.puts.empty());

  auto object = [&](std::size_t data_size) {
    EncodeBlockHeader(header, slot);
    std::string bytes(reinterpret_cast<const char*>(slot.data()), slot.size());
    return bytes.append(data_size, 'x');
  };
  archive.objects[absl::StrCat(kGeneration.BlockPrefix(), "3/1001/8192")] =
      object(first_bytes);
  auto& next = archive.objects[absl::StrCat(kGeneration.FragmentPrefix(kBlock),
                                            header.committed_bytes_)];
  header.committed_bytes_ += kDirectIoAlignment;
  ++header.record_count_;
  ++header.header_sequence_;
  next = object(kDirectIoAlignment);
  auto image = RunImmediate(reader.Download());
  ASSERT_TRUE(image.ok()) << image.status();
  EXPECT_EQ(image->data().size(), first_bytes + kDirectIoAlignment);

  ++header.header_sequence_;
  next = object(kDirectIoAlignment);
  EXPECT_TRUE(absl::IsDataLoss(RunImmediate(reader.Download()).status()));
}

// The first page is empty but has a continuation, and the final page can
// fail. No caller may observe a partial successful result in either case.
struct PagedCatalogStore {
  static constexpr char kOld[] = "00000000-0000-4000-8000-000000000001";
  static constexpr char kCurrent[] = "00000000-0000-4000-8000-000000000002";
  bool fail_last_page = false;
  bool current_missing = false;
  bool reject_refresh = false;
  bool unchanged_etag = false;
  mutable std::string current = kCurrent;
  mutable std::string etag = "initial";
  std::vector<std::string> block_keys;
  mutable std::vector<std::string> deletes;

  bycorf::Task<absl::StatusOr<std::string>> Get(std::string key,
                                                std::string* tag) const {
    EXPECT_EQ(key, "CURRENT");
    if (current_missing) co_return absl::NotFoundError("no CURRENT");
    if (tag) *tag = etag;
    co_return current;
  }
  bycorf::Task<absl::StatusOr<std::string>> Put(std::string key,
                                                std::string_view bytes,
                                                std::string match) const {
    EXPECT_EQ(key, "CURRENT");
    if (reject_refresh || match.empty() || match != etag)
      co_return absl::FailedPreconditionError("stale ETag");
    current = bytes;
    if (!unchanged_etag) etag = current;
    co_return etag;
  }
  bycorf::Task<absl::StatusOr<PagedStore::Page>> List(const std::string& prefix,
                                                      const std::string& token,
                                                      unsigned) const {
    if (prefix != "generation/") {
      EXPECT_EQ(prefix, absl::StrCat("blocks/", kOld, "/"));
      co_return PagedStore::Page{
          deletes.empty() ? block_keys : std::vector<std::string>{}, {}};
    }
    if (token.empty()) co_return PagedStore::Page{{}, "first"};
    if (token == "first")
      co_return PagedStore::Page{{absl::StrCat(prefix, kOld)}, "last"};
    EXPECT_EQ(token, "last");
    if (fail_last_page)
      co_return absl::UnavailableError("injected LIST failure");
    co_return PagedStore::Page{{absl::StrCat(prefix, kCurrent)}, {}};
  }
  bycorf::Task<absl::Status> Delete(std::string key) const {
    deletes.push_back(std::move(key));
    co_return absl::OkStatus();
  }
};

TEST(GenerationCatalog, RefreshRotatesWriterWithoutChangingGeneration) {
  PagedCatalogStore store;
  GenerationCatalog catalog(store);
  std::string tag;
  auto original = RunImmediate(catalog.Current(&tag));
  ASSERT_TRUE(original.ok());
  ASSERT_TRUE(RunImmediate(catalog.RefreshCurrent(*original, tag)).ok());
  const auto first = store.current;
  EXPECT_TRUE(first.starts_with(absl::StrCat(original->str(), "\n")));
  EXPECT_FALSE(RunImmediate(catalog.RefreshCurrent(*original, tag)).ok());
  EXPECT_EQ(store.current, first);
  auto next = RunImmediate(catalog.Current(&tag));
  ASSERT_TRUE(next.ok());
  EXPECT_EQ(*original, *next);
  ASSERT_TRUE(RunImmediate(catalog.RefreshCurrent(*next, tag)).ok());
  EXPECT_NE(first, store.current);
  for (const auto* suffix : {"\n", "\ninvalid", "\nextra\nfields"}) {
    store.current = absl::StrCat(original->str(), suffix);
    EXPECT_TRUE(absl::IsDataLoss(RunImmediate(catalog.Current()).status()));
  }
}

TEST(GenerationCatalog, CollectionRequiresSuccessfulConditionalRefresh) {
  PagedCatalogStore store;
  GenerationCatalog catalog(store);
  EXPECT_TRUE(absl::IsAborted(RunImmediate(catalog.Collect(kGeneration))));
  store.reject_refresh = true;
  EXPECT_TRUE(absl::IsFailedPrecondition(RunImmediate(catalog.Collect())));
  store.reject_refresh = false;
  store.unchanged_etag = true;
  EXPECT_TRUE(absl::IsFailedPrecondition(RunImmediate(catalog.Collect())));
  store.etag.clear();
  EXPECT_TRUE(absl::IsDataLoss(RunImmediate(catalog.Collect())));
  EXPECT_TRUE(store.deletes.empty());
}

TEST(GenerationCatalog, ExactPrefixIsListableButNotAGenerationBlockName) {
  PagedCatalogStore store;
  const std::string prefix = absl::StrCat("blocks/", store.kOld, "/");
  store.block_keys = {prefix, prefix + "0/1/8192"};
  generation_internal::ListCursor cursor;
  auto keys = RunImmediate(cursor.Next(store, prefix, 1000));
  ASSERT_TRUE(keys.ok()) << keys.status();
  EXPECT_EQ(*keys, store.block_keys);
  GenerationCatalog catalog(store);
  EXPECT_TRUE(absl::IsDataLoss(RunImmediate(catalog.Collect())));
  EXPECT_TRUE(store.deletes.empty());

  store.block_keys = {"outside"};
  generation_internal::ListCursor invalid;
  EXPECT_TRUE(absl::IsDataLoss(
      RunImmediate(invalid.Next(store, prefix, 1000)).status()));
}

TEST(GenerationCatalog, FinishesEveryMetadataPageBeforeCollecting) {
  PagedCatalogStore store;
  GenerationCatalog catalog(store);
  store.current_missing = true;
  EXPECT_TRUE(absl::IsNotFound(RunImmediate(catalog.Collect())));
  EXPECT_TRUE(store.deletes.empty());
  store.current_missing = false;
  store.fail_last_page = true;
  EXPECT_TRUE(absl::IsUnavailable(RunImmediate(catalog.List()).status()));
  EXPECT_TRUE(absl::IsUnavailable(RunImmediate(catalog.Collect())));
  EXPECT_TRUE(store.deletes.empty());
  store.fail_last_page = false;
  auto generations = RunImmediate(catalog.List());
  ASSERT_TRUE(generations.ok());
  ASSERT_EQ(generations->size(), 2u);
  EXPECT_EQ(generations->back().str(), PagedCatalogStore::kCurrent);
  ASSERT_TRUE(RunImmediate(catalog.Collect()).ok());
  EXPECT_EQ(store.deletes, std::vector<std::string>{absl::StrCat(
                               "generation/", PagedCatalogStore::kOld)});
}

class RecordBlockChain : public testing::TestWithParam<BlockKind> {};

TEST_P(RecordBlockChain, ValidatesLengthKindAndAllocationAcrossListPages) {
  PagedStore store;
  RecordBlockObjects reader(store, kGeneration, kBlock);
  BlockHeader header{.allocation_epoch_ = 5,
                     .committed_bytes_ = kBlockHeaderBytes + kDirectIoAlignment,
                     .record_count_ = 1,
                     .header_sequence_ = 1,
                     .layout_worker_count_ = 1,
                     .kind_ = GetParam()};
  auto object = [&] {
    std::array<std::byte, kBlockHeaderSlotBytes> slot;
    EncodeBlockHeader(header, slot);
    std::string result(reinterpret_cast<const char*>(slot.data()), slot.size());
    result.append(kDirectIoAlignment, 'x');
    return result;
  };
  store.objects[absl::StrCat(kGeneration.BlockPrefix(), "3/1001/8192")] =
      object();
  ++header.header_sequence_;
  ++header.record_count_;
  header.committed_bytes_ += kDirectIoAlignment;
  auto& second =
      store.objects[absl::StrCat(kGeneration.BlockPrefix(), "3/1001/12288")];
  second = object();
  auto complete = RunImmediate(reader.Download());
  ASSERT_TRUE(complete.ok()) << complete.status();
  second.pop_back();
  EXPECT_TRUE(absl::IsDataLoss(RunImmediate(reader.Download()).status()));
  header.kind_ = GetParam() == BlockKind::kRecords ? BlockKind::kTransaction
                                                   : BlockKind::kRecords;
  second = object();
  EXPECT_TRUE(absl::IsDataLoss(RunImmediate(reader.Download()).status()));
  header.kind_ = GetParam();
  ++header.allocation_epoch_;
  second = object();
  EXPECT_TRUE(absl::IsDataLoss(RunImmediate(reader.Download()).status()));
}
INSTANTIATE_TEST_SUITE_P(FlushStreams, RecordBlockChain,
                         testing::Values(BlockKind::kRecords,
                                         BlockKind::kIndirectKeys,
                                         BlockKind::kTransaction));
}  // namespace
}  // namespace lavik::object_store
