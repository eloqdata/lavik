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

// Build authoritative record images independently of the foreground adapter.
// This prevents a writer and its recovery decoder from hiding the same bug,
// and exercises incomplete transactions without timing a process crash.
#include <arpa/inet.h>
#include <fcntl.h>
#include <signal.h>
#include <sys/resource.h>
#include <sys/socket.h>
#include <sys/wait.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <chrono>
#include <cstring>
#include <fstream>
#include <future>
#include <map>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include "../support/test_data_path.h"
#include "gtest/gtest.h"
#include "lavik/fault_injection.h"
#include "lavik/rdb.h"
#include "lavik/storage/detail/collection_limits.h"
#include "lavik/storage/detail/grouped/collection.h"
#include "lavik/storage/detail/grouped/hash.h"
#include "lavik/storage/detail/ordered_compact_codec.h"
#include "lavik/storage/format.h"
#include "write_e2e_support.h"

namespace {
using namespace lavik::storage;
using namespace std::chrono_literals;
std::string server_binary;

void Check(bool condition, std::string_view message) {
  if (!condition) throw std::runtime_error(std::string(message));
}

void WriteAt(int fd, std::span<const std::byte> bytes, std::uint64_t offset) {
  while (!bytes.empty()) {
    const ssize_t written = ::pwrite(fd, bytes.data(), bytes.size(), offset);
    if (written < 0 && errno == EINTR) continue;
    Check(written > 0, "writing private recovery image failed");
    bytes = bytes.subspan(written);
    offset += written;
  }
}

class RecordImage {
 public:
  explicit RecordImage(std::uint64_t blocks = 16) : kBlocks(blocks) {
    std::string pattern =
        lavik::test::TestDataPath("lavik-grouped-recovery-XXXXXX");
    fd_ = ::mkstemp(pattern.data());
    Check(fd_ >= 0, "mkstemp failed");
    path_ = std::move(pattern);
    Check(::ftruncate(fd_, kBlocks * kStorageBlockBytes) == 0,
          "sizing private recovery image failed");
    std::array<std::byte, kDirectIoAlignment> page{};
    EncodeDeviceLabel(DeviceLabel{.storage_set_id_ = 101,
                                  .device_id_ = 0,
                                  .capacity_blocks_ = kBlocks,
                                  .device_count_ = 1},
                      page);
    WriteAt(fd_, page, 0);
  }
  ~RecordImage() {
    CloseFile();
    if (!path_.empty()) ::unlink(path_.c_str());
  }
  const std::string& path() const { return path_; }

  // A server refuses a data file that is open for writing elsewhere. The next
  // access of a member function opens it again.
  void CloseFile() const {
    if (fd_ >= 0) ::close(fd_);
    fd_ = -1;
  }

  // Model a different physical-owner assignment without changing the logical
  // checkpoint shard, allocation identity, or any record bytes. Two-worker
  // foreground blocks have writer IDs 0/1; the next scan must choose the other
  // worker while restoring the existing checkpoint's accounting.
  void ReassignForegroundBlockOwners() {
    std::size_t changed = 0;
    std::array<std::byte, kBlockHeaderBytes> bytes{};
    for (std::uint64_t id = DataBlockBegin(kBlocks); id < kBlocks; ++id) {
      Check(::pread(File(), bytes.data(), bytes.size(),
                    id * kStorageBlockBytes) ==
                static_cast<ssize_t>(bytes.size()),
            "block header read failed");
      BlockHeader header;
      if (!DecodeBlockHeaderPages(bytes, &header) ||
          header.kind_ != BlockKind::kRecords ||
          header.layout_worker_count_ != 2)
        continue;
      header.writer_id_ = 1 - header.writer_id_;
      ++header.header_sequence_;
      std::array<std::byte, kDirectIoAlignment> page{};
      EncodeBlockHeader(header, page);
      WriteAt(File(), page, id * kStorageBlockBytes);
      WriteAt(File(), page, id * kStorageBlockBytes + kDirectIoAlignment);
      ++changed;
    }
    Check(changed != 0, "no foreground blocks to reassign");
    Check(::fsync(File()) == 0, "block owner reassignment sync failed");
  }

  void CorruptLastCheckpointObjectChunk() {
    std::uint64_t selected = 0, sequence = 0;
    std::uint32_t payload_bytes = 0;
    std::array<std::byte, kBlockHeaderBytes> bytes{};
    for (std::uint64_t id = DataBlockBegin(kBlocks); id < kBlocks; ++id) {
      Check(::pread(File(), bytes.data(), bytes.size(),
                    id * kStorageBlockBytes) ==
                static_cast<ssize_t>(bytes.size()),
            "checkpoint header read failed");
      BlockHeader header;
      if (!DecodeBlockHeaderPages(bytes, &header) ||
          header.kind_ != BlockKind::kCheckpointIndex)
        continue;
      std::array<std::byte, 64> chunk{};
      Check(::pread(File(), chunk.data(), chunk.size(),
                    id * kStorageBlockBytes + kBlockHeaderBytes) ==
                static_cast<ssize_t>(chunk.size()),
            "checkpoint chunk read failed");
      std::uint32_t kind;
      std::uint64_t stream_sequence;
      std::memcpy(&kind, chunk.data() + 28, sizeof(kind));
      std::memcpy(&stream_sequence, chunk.data() + 56, sizeof(stream_sequence));
      if (kind == 4 && stream_sequence >= sequence) {
        selected = id;
        sequence = stream_sequence;
        payload_bytes = header.extent_payload_bytes_;
      }
    }
    Check(selected != 0, "no checkpoint object chunk to corrupt");
    const std::uint64_t offset =
        selected * kStorageBlockBytes + kBlockHeaderBytes + payload_bytes - 1;
    std::byte byte{};
    Check(::pread(File(), &byte, 1, offset) == 1,
          "checkpoint byte read failed");
    byte ^= std::byte{1};
    WriteAt(File(), std::span(&byte, 1), offset);
    Check(::fsync(File()) == 0, "checkpoint corruption sync failed");
  }

  void Root(std::string_view key, const GroupedHashRoot& root,
            std::uint64_t sequence, std::uint64_t txid = 0,
            std::uint64_t expire_at_ms = 0) {
    auto persisted = root;
    if (persisted.revision_ == 0) persisted.revision_ = sequence;
    auto bytes = EncodeGroupedHashRoot(persisted);
    Check(bytes.ok(), "root fixture encoding failed");
    Append(key, *bytes,
           RecordHeader{
               .value_type_ = ValueType::kHash,
               .grouped_ = true,
               .logical_size_ = static_cast<std::uint32_t>(root.field_count_),
               .txid_ = txid,
               .mutation_sequence_ = sequence,
               .expire_at_ms_ = expire_at_ms});
  }

  std::vector<ExtentRef> Group(std::string_view key,
                               const HashGroupSnapshot& group,
                               std::uint64_t sequence, std::uint64_t txid = 0,
                               bool external = false,
                               std::uint64_t batch_txid = 0) {
    auto encoded = EncodeHashGroup(group);
    Check(encoded.ok(), "group fixture encoding failed");
    return GroupPayload(
        key, std::move(*encoded),
        RecordHeader{.value_type_ = ValueType::kHash,
                     .external_ = external,
                     .auxiliary_group_ = true,
                     .group_retired_ = group.retired_,
                     .group_incarnation_ = group.incarnation_,
                     .group_prefix_ = group.id_.prefix_,
                     .group_prefix_bits_ = group.id_.bits_,
                     .group_batch_txid_ = batch_txid,
                     .logical_size_ = static_cast<std::uint32_t>(
                         group.value_.entries_.size()),
                     .txid_ = txid,
                     .mutation_sequence_ = sequence});
  }

  void OrderedRoot(std::string_view key, OrderedCollectionRoot root,
                   std::uint64_t sequence, std::uint64_t txid = 0,
                   std::uint64_t expire_at_ms = 0,
                   std::span<const OrderedCollectionEntry> members = {}) {
    // Build the matching physical member graph for ordinary Sorted Set
    // fixtures. Tests of graph corruption supply their own records and root.
    if (root.kind_ == OrderedCollectionKind::kSortedSet && !members.empty()) {
      Check(members.size() == root.item_count_,
            "member fixture count mismatch");
      root.member_index_ = GroupedHashRoot{.incarnation_ = root.incarnation_,
                                           .seed_ = CurrentDigestSeed(),
                                           .field_count_ = root.item_count_,
                                           .group_count_ = 1,
                                           .revision_ = root.revision_};
      HashGroupSnapshot group{.incarnation_ = root.incarnation_};
      for (const auto& member : members) {
        group.value_.entries_.push_back(
            {.digest_ = ComputeDigest(member.value_),
             .field_ = member.value_,
             .value_ = EncodeSortedSetMemberScore(member.score_)});
      }
      auto payload = EncodeHashGroup(group);
      Check(payload.ok(), "member fixture encoding failed");
      const bool external = payload->size() > kCollectionGroupTargetBytes;
      GroupPayload(key, std::move(*payload),
                   RecordHeader{.value_type_ = ValueType::kSortedSet,
                                .external_ = external,
                                .auxiliary_group_ = true,
                                .group_incarnation_ = root.incarnation_,
                                .logical_size_ =
                                    static_cast<std::uint32_t>(members.size()),
                                .txid_ = txid,
                                .mutation_sequence_ = root.revision_});
    }
    auto encoded = EncodeOrderedCollectionRoot(root);
    Check(encoded.ok(), "ordered root fixture encoding failed");
    Append(key, *encoded,
           RecordHeader{
               .value_type_ = root.kind_ == OrderedCollectionKind::kList
                                  ? ValueType::kList
                                  : ValueType::kSortedSet,
               .grouped_ = true,
               .logical_size_ = static_cast<std::uint32_t>(root.item_count_),
               .txid_ = txid,
               .mutation_sequence_ = sequence,
               .expire_at_ms_ = expire_at_ms});
  }

  std::vector<ExtentRef> OrderedGroup(std::string_view key,
                                      const OrderedGroupSnapshot& group,
                                      std::uint64_t revision,
                                      std::uint64_t txid = 0,
                                      bool external = false,
                                      std::uint64_t batch_txid = 0) {
    auto encoded = EncodeOrderedGroup(group);
    Check(encoded.ok(), "ordered group fixture encoding failed");
    return GroupPayload(
        key, std::move(*encoded),
        RecordHeader{
            .value_type_ = group.kind_ == OrderedCollectionKind::kList
                               ? ValueType::kList
                               : ValueType::kSortedSet,
            .external_ = external,
            .auxiliary_group_ = true,
            .group_retired_ = group.retired_,
            .group_incarnation_ = group.incarnation_,
            .group_prefix_ = group.id_,
            .group_batch_txid_ = batch_txid,
            .logical_size_ = static_cast<std::uint32_t>(group.entries_.size()),
            .txid_ = txid,
            .mutation_sequence_ = revision});
  }

  std::vector<ExtentRef> GroupPayload(std::string_view key, std::string payload,
                                      const RecordHeader& record) {
    std::vector<ExtentRef> extents;
    if (record.external_) {
      std::size_t offset = 0;
      while (offset < payload.size()) {
        const std::uint64_t id = Allocate();
        const std::size_t count =
            std::min(kExtentPayloadBytes, payload.size() - offset);
        const auto bytes =
            std::as_bytes(std::span(payload.data() + offset, count));
        ExtentRef ref{.block_id_ = id,
                      .allocation_epoch_ = id + 100,
                      .payload_bytes_ = static_cast<std::uint32_t>(count),
                      .payload_checksum_ = Crc32c(bytes)};
        BlockHeader header{
            .allocation_epoch_ = ref.allocation_epoch_,
            .committed_bytes_ =
                static_cast<std::uint32_t>(kBlockHeaderBytes + count),
            .header_sequence_ = 1,
            .layout_worker_count_ = 1,
            .kind_ = BlockKind::kPayloadExtent,
            .extent_index_ = static_cast<std::uint32_t>(extents.size()),
            .extent_payload_bytes_ = ref.payload_bytes_,
            .extent_payload_checksum_ = ref.payload_checksum_,
        };
        std::array<std::byte, kDirectIoAlignment> page{};
        EncodeBlockHeader(header, page);
        WriteAt(File(), page, LocalBlockOffset(id));
        WriteAt(File(), bytes, LocalBlockOffset(id) + kBlockHeaderBytes);
        extents.push_back(ref);
        offset += count;
      }
      ExtentManifestHeader manifest{
          .extent_count_ = static_cast<std::uint32_t>(extents.size())};
      payload.resize(sizeof(manifest) + extents.size() * sizeof(ExtentRef));
      std::memcpy(payload.data(), &manifest, sizeof(manifest));
      std::memcpy(payload.data() + sizeof(manifest), extents.data(),
                  extents.size() * sizeof(ExtentRef));
    }
    Append(key, payload, record);
    return extents;
  }

  void KeyRecord(const IndirectKeyId& id, std::string_view key) {
    Append(IndirectKeyIdBytes(id), key,
           RecordHeader{.value_type_ = ValueType::kString,
                        .logical_size_ = static_cast<std::uint32_t>(key.size()),
                        .mutation_sequence_ = 1},
           BlockKind::kIndirectKeys);
  }

  void FinishBlock(BlockKind kind) {
    Finish();
    records_.erase(kind);
  }

  void InlineValue(std::string_view key, std::uint64_t sequence,
                   std::uint64_t expiry, std::uint64_t txid = 0) {
    Append(key, "v",
           RecordHeader{.value_type_ = ValueType::kString,
                        .logical_size_ = 1,
                        .txid_ = txid,
                        .mutation_sequence_ = sequence,
                        .expire_at_ms_ = expiry});
  }

  void Tombstone(std::string_view key, std::uint64_t sequence) {
    Append(key, {},
           RecordHeader{.kind_ = RecordKind::kTombstone,
                        .mutation_sequence_ = sequence});
  }

  void IndirectValue(const IndirectKeyId& id, std::string_view key,
                     std::string_view value, std::uint64_t sequence,
                     std::uint64_t expiry = 0) {
    Append(
        key, value,
        RecordHeader{.value_type_ = ValueType::kString,
                     .key_indirect_ = true,
                     .key_id_ = id,
                     .logical_size_ = static_cast<std::uint32_t>(value.size()),
                     .mutation_sequence_ = sequence,
                     .expire_at_ms_ = expiry});
  }

  void Commit(std::uint64_t txid) {
    Append({}, {}, RecordHeader{.kind_ = RecordKind::kTxCommit, .txid_ = txid});
  }

  void CommitInNextBlock(std::uint64_t txid) {
    // Persist the prepare block, then put the decision on the next physical
    // stripe so the two-worker cold scan reads it on a different worker.
    Finish();
    records_.erase(BlockKind::kTransaction);
    Commit(txid);
  }

  // Retirement clears the allocation bit but deliberately leaves the durable
  // bytes behind. In this image the retired transaction is above every live
  // block, so a restarted allocator cannot infer its history from the bitmap.
  void RetireTransactionBlock() {
    std::erase(allocated_, records_.at(BlockKind::kTransaction).block_id_);
  }

  void RestoreLegacyTransactionHeader() {
    const auto& block = records_.at(BlockKind::kTransaction);
    std::array<std::byte, kBlockHeaderBytes> header{};
    Check(::pread(File(), header.data(), header.size(),
                  LocalBlockOffset(block.block_id_)) ==
              static_cast<ssize_t>(header.size()),
          "reading reactivated transaction header failed");
    Check(std::all_of(header.begin(), header.end(),
                      [](std::byte b) { return b == std::byte{0}; }),
          "reactivated tail retained its old transaction header");
    // Also cover checkpoints produced before activation invalidated this
    // unused ready-pool entry. Restore its former header/body, without changing
    // the checkpoint's complete live graph or its allocation bitmap.
    std::array<std::byte, kDirectIoAlignment> page{};
    EncodeBlockHeader(block.header_, page);
    WriteAt(File(), page, LocalBlockOffset(block.block_id_));
    WriteAt(File(), block.payload_,
            LocalBlockOffset(block.block_id_) + kBlockHeaderBytes);
    Check(::fdatasync(File()) == 0, "syncing legacy transaction header failed");
  }

  void Finish() {
    for (auto& [tx, block] : records_) {
      std::array<std::byte, kDirectIoAlignment> page{};
      EncodeBlockHeader(block.header_, page);
      WriteAt(File(), page, LocalBlockOffset(block.block_id_));
      WriteAt(File(), block.payload_,
              LocalBlockOffset(block.block_id_) + kBlockHeaderBytes);
    }
    std::vector<std::byte> bitmap(ScanBitmapBytes(kBlocks));
    for (const std::uint64_t id : allocated_) {
      bitmap[id / 8] |= static_cast<std::byte>(1U << (id % 8));
    }
    std::array<std::byte, kDirectIoAlignment> page{};
    EncodeMetadataPage(MetadataPageKind::kScanBitmap, 0, 1, bitmap, page);
    WriteAt(File(), page, kScanBitmapMetadataOffset);
    Check(::fdatasync(File()) == 0, "syncing private recovery image failed");
  }

  void ChangeExtentOrdinal(const ExtentRef& extent) {
    std::array<std::byte, kBlockHeaderBytes> bytes{};
    const auto offset = LocalBlockOffset(extent.block_id_);
    Check(::pread(File(), bytes.data(), bytes.size(), offset) ==
              static_cast<ssize_t>(bytes.size()),
          "reading extent header failed");
    BlockHeader header{};
    Check(DecodeBlockHeaderPages(bytes, &header), "invalid fixture extent");
    ++header.extent_index_;
    ++header.header_sequence_;
    std::array<std::byte, kDirectIoAlignment> page{};
    EncodeBlockHeader(header, page);
    WriteAt(File(), page, offset);
    Check(::fdatasync(File()) == 0, "syncing extent header failed");
  }

  void CorruptExtentBody(const ExtentRef& extent) {
    // Corrupt a non-prefix extent without changing either copy of its CRC.
    // Startup must read all extents, not stop after obtaining the envelope.
    const std::array<std::byte, 1> bad{std::byte{0xff}};
    WriteAt(File(), bad,
            LocalBlockOffset(extent.block_id_) + kBlockHeaderBytes + 37);
    Check(::fdatasync(File()) == 0, "syncing extent corruption failed");
  }

  void FreeExtents(std::span<const ExtentRef> extents) {
    std::array<std::byte, kBlockHeaderBytes> empty{};
    for (const ExtentRef& extent : extents) {
      allocated_.erase(
          std::find(allocated_.begin(), allocated_.end(), extent.block_id_));
      WriteAt(File(), empty, LocalBlockOffset(extent.block_id_));
    }
    std::vector<std::byte> bitmap(ScanBitmapBytes(kBlocks));
    for (const auto id : allocated_) {
      bitmap[id / 8] |= static_cast<std::byte>(1U << (id % 8));
    }
    std::array<std::byte, kDirectIoAlignment> page{};
    EncodeMetadataPage(MetadataPageKind::kScanBitmap, 0, 2, bitmap, page);
    WriteAt(File(), page, kScanBitmapMetadataOffset);
    Check(::fdatasync(File()) == 0, "syncing reclaimed fixture extents failed");
  }

 private:
  struct RecordsBlock {
    std::uint64_t block_id_ = kInvalidBlockId;
    BlockHeader header_;
    std::vector<std::byte> payload_;
  };
  std::uint64_t Allocate() {
    const std::uint64_t id = DataBlockBegin(kBlocks) + allocated_.size();
    Check(id < kBlocks - 8, "fixture exhausted foreground blocks");
    allocated_.push_back(id);
    return id;
  }
  void Append(std::string_view key, std::string_view payload,
              RecordHeader record, BlockKind kind = BlockKind::kRecords) {
    const bool tagged = record.txid_ != 0;
    if (tagged) kind = BlockKind::kTransaction;
    auto [position, inserted] = records_.try_emplace(kind);
    auto& block = position->second;
    if (inserted) {
      const auto id = Allocate();
      block.block_id_ = id;
      block.header_ = BlockHeader{
          .allocation_epoch_ = id + 100,
          .committed_bytes_ = kBlockHeaderBytes,
          .header_sequence_ = 1,
          .layout_worker_count_ = 1,
          .kind_ = kind,
      };
    }
    record.key_bytes_ = key.size();
    record.header_bytes_ =
        RecordHeaderBytes(key.size(), record.key_indirect_, tagged,
                          record.expire_at_ms_ != 0, record.auxiliary_group_);
    record.payload_bytes_ = payload.size();
    record.total_disk_bytes_ =
        AlignRecord(record.header_bytes_ + payload.size());
    record.allocation_epoch_ = block.header_.allocation_epoch_;
    if (record.lsn_ == 0) record.lsn_ = ++lsn_;
    lsn_ = std::max(lsn_, record.lsn_);
    record.payload_checksum_ = Crc32c(std::as_bytes(std::span(payload)));
    const auto offset = block.payload_.size();
    Check(offset + record.total_disk_bytes_ <= kExtentPayloadBytes,
          "fixture record block is full");
    block.payload_.resize(offset + record.total_disk_bytes_);
    auto output = std::span(block.payload_).subspan(offset);
    Check(EncodeRecordHeader(record, key, output.first(record.header_bytes_)),
          "fixture record header encoding failed");
    if (!payload.empty()) {
      std::memcpy(output.data() + record.header_bytes_, payload.data(),
                  payload.size());
    }
    block.header_.committed_bytes_ += record.total_disk_bytes_;
    ++block.header_.record_count_;
    block.header_.max_lsn_ = std::max(block.header_.max_lsn_, record.lsn_);
  }
  int File() const {
    if (fd_ < 0) {
      fd_ = ::open(path_.c_str(), O_RDWR | O_CLOEXEC);
      Check(fd_ >= 0, "opening private recovery image failed");
    }
    return fd_;
  }

  const std::uint64_t kBlocks;
  mutable int fd_ = -1;
  std::string path_;
  std::uint64_t lsn_ = 0;
  std::vector<std::uint64_t> allocated_;
  std::map<BlockKind, RecordsBlock> records_;
};

class ChildServer {
 public:
  explicit ChildServer(const RecordImage& image, bool checkpoint = false,
                       std::string_view crash_point = {}, bool defrag = false,
                       bool pause_snapshot = false,
                       std::string_view fail_group_batch = {},
                       std::string_view fail_transaction_write = {},
                       std::string_view pause_record_write = {},
                       std::string_view pause_root_pin = {},
                       rlim_t stack_bytes = 0, std::string max_memory = "1G",
                       unsigned workers = 2) {
    const int listener = ::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
    Check(listener >= 0, "port socket failed");
    sockaddr_in address{.sin_family = AF_INET,
                        .sin_addr = {.s_addr = htonl(INADDR_LOOPBACK)}};
    Check(::bind(listener, reinterpret_cast<sockaddr*>(&address),
                 sizeof(address)) == 0,
          "port bind failed");
    socklen_t size = sizeof(address);
    Check(::getsockname(listener, reinterpret_cast<sockaddr*>(&address),
                        &size) == 0,
          "getsockname failed");
    port_ = ntohs(address.sin_port);
    ::close(listener);
    log_ = image.path() + ".log";
    dump_ = image.path() + ".rdb";
    if (!pause_record_write.empty()) {
      record_write_pause_ = image.path() + ".pause";
      Check(std::ofstream(record_write_pause_).good(), "pause file failed");
    }
    image.CloseFile();
    pid_ = ::fork();
    Check(pid_ >= 0, "fork failed");
    if (pid_ == 0) {
      if (stack_bytes != 0) {
        // Apply before exec so newly created worker threads inherit this bound.
        const rlimit limit{stack_bytes, stack_bytes};
        if (::setrlimit(RLIMIT_STACK, &limit) != 0) ::_exit(127);
      }
      if (!crash_point.empty()) {
        ::setenv("LAVIK_CRASH_POINT", std::string(crash_point).c_str(), 1);
      }
      if (pause_snapshot) ::setenv("LAVIK_RDB_SCAN_PAUSE_MS", "1000", 1);
      if (!fail_group_batch.empty()) {
        ::setenv("LAVIK_FAIL_GROUP_BATCH_KEY",
                 std::string(fail_group_batch).c_str(), 1);
      }
      if (!fail_transaction_write.empty()) {
        ::setenv("LAVIK_FAIL_TX_WRITE",
                 std::string(fail_transaction_write).c_str(), 1);
      }
      if (!pause_record_write.empty()) {
        ::setenv("LAVIK_RECORD_WRITE_PAUSE_KEY",
                 std::string(pause_record_write).c_str(), 1);
        ::setenv("LAVIK_RECORD_WRITE_PAUSE_FILE", record_write_pause_.c_str(),
                 1);
      }
      if (!pause_root_pin.empty()) {
        ::setenv("LAVIK_GROUP_ROOT_PIN_PAUSE_KEY",
                 std::string(pause_root_pin).c_str(), 1);
        // Preserve the recovered tagged source before the first client can
        // configure maintenance. An online cleaner may otherwise promote it
        // immediately after recovery, invalidating the intended pin scenario.
        ::setenv("LAVIK_TX_CLEANER_START_PAUSED", "1", 1);
      }
      const int log = ::open(log_.c_str(), O_CREAT | O_WRONLY | O_TRUNC, 0600);
      if (log < 0) ::_exit(127);
      ::dup2(log, STDOUT_FILENO);
      ::dup2(log, STDERR_FILENO);
      ::close(log);
      std::vector<std::string> args{server_binary,
                                    "--bind",
                                    "127.0.0.1",
                                    "--port",
                                    std::to_string(port_),
                                    "--threads",
                                    std::to_string(workers),
                                    "--recv-buffers-per-worker",
                                    "8",
                                    "--max-memory",
                                    std::move(max_memory),
                                    "--flush-max-ms",
                                    "20",
                                    "--logtostderr",
                                    "--data-file",
                                    image.path()};
      args.insert(args.end(),
                  {"--rdb-dir", lavik::test::TestDataDirectory().string(),
                   "--dbfilename", dump_.substr(dump_.rfind('/') + 1)});
      if (!defrag) args.emplace_back("--defrag-paused");
      if (checkpoint) {
        // Exercise the smallest supported pool: shutdown must borrow both
        // slots, including when a long key spans multiple checkpoint chunks.
        args.insert(args.end(), {"--shutdown-checkpoint",
                                 "--storage-write-buffers-per-worker", "2"});
      }
      std::vector<char*> argv;
      for (auto& arg : args) argv.push_back(arg.data());
      argv.push_back(nullptr);
      ::execv(argv.front(), argv.data());
      ::_exit(127);
    }
  }
  ~ChildServer() {
    if (pid_ > 0) {
      ::kill(pid_, SIGKILL);
      ::waitpid(pid_, nullptr, 0);
    }
    ::unlink(log_.c_str());
    ::unlink(dump_.c_str());
    ReleaseRecordWrite();
  }
  // Lets the write that `pause_record_write` holds go on.
  void ReleaseRecordWrite() const {
    if (!record_write_pause_.empty()) ::unlink(record_write_pause_.c_str());
  }
  std::uint64_t PeakResidentKiB() const {
    std::ifstream status("/proc/" + std::to_string(pid_) + "/status");
    for (std::string line; std::getline(status, line);)
      if (line.starts_with("VmHWM:")) return std::stoull(line.substr(6));
    throw std::runtime_error("missing child VmHWM");
  }
  const std::string& DumpPath() const { return dump_; }
  std::uint16_t port() const { return port_; }
  std::string Log() const {
    std::ifstream stream(log_);
    return {std::istreambuf_iterator<char>(stream), {}};
  }
  bool WaitForLog(std::string_view message,
                  const std::future<std::string>* command = nullptr) const {
    const auto until = std::chrono::steady_clock::now() + 20s;
    while (std::chrono::steady_clock::now() < until) {
      if (Log().find(message) != std::string::npos) return true;
      // A completed command cannot subsequently reach its pause hook. Report
      // its actual result instead of spending the timeout hiding an error.
      if (command != nullptr &&
          command->wait_for(0s) == std::future_status::ready)
        return Log().find(message) != std::string::npos;
      std::this_thread::sleep_for(10ms);
    }
    return false;
  }
  std::string Command(std::initializer_list<std::string_view> args,
                      std::chrono::seconds startup_timeout = 20s,
                      std::chrono::seconds receive_timeout = 10s) {
    const auto until = std::chrono::steady_clock::now() + startup_timeout;
    int fd = -1;
    while (std::chrono::steady_clock::now() < until) {
      fd = ::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
      Check(fd >= 0, "client socket failed");
      sockaddr_in address{.sin_family = AF_INET,
                          .sin_port = htons(port_),
                          .sin_addr = {.s_addr = htonl(INADDR_LOOPBACK)}};
      if (::connect(fd, reinterpret_cast<sockaddr*>(&address),
                    sizeof(address)) == 0)
        break;
      ::close(fd);
      fd = -1;
      int status = 0;
      if (::waitpid(pid_, &status, WNOHANG) == pid_) {
        pid_ = -1;
        throw std::runtime_error("server failed startup: " + Log());
      }
      std::this_thread::sleep_for(10ms);
    }
    if (fd < 0)
      throw std::runtime_error("server did not become ready: " + Log());
    timeval timeout{.tv_sec = receive_timeout.count()};
    ::setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout));
    std::string command = "*" + std::to_string(args.size()) + "\r\n";
    for (const auto arg : args) {
      command += "$" + std::to_string(arg.size()) + "\r\n";
      command.append(arg).append("\r\n");
    }
    std::string_view remaining(command);
    while (!remaining.empty()) {
      const auto written =
          ::send(fd, remaining.data(), remaining.size(), MSG_NOSIGNAL);
      if (written < 0 && errno == EINTR) continue;
      Check(written > 0, "client send failed");
      remaining.remove_prefix(written);
    }
    std::string line;
    while (!line.ends_with("\r\n")) {
      char byte;
      const auto read = ::recv(fd, &byte, 1, 0);
      if (read < 0 && errno == EINTR) continue;
      if (read != 1) {
        const auto error = errno;
        ::close(fd);
        throw std::runtime_error(
            "client response ended early for " + std::string(*args.begin()) +
            " errno=" + std::to_string(error) + "\n" + Log());
      }
      line.push_back(byte);
    }
    if (line.starts_with('$') && line != "$-1\r\n") {
      const std::size_t length = std::stoull(line.substr(1));
      std::string bulk(length + 2, '\0');
      std::size_t read_bytes = 0;
      while (read_bytes < bulk.size()) {
        const auto read =
            ::recv(fd, bulk.data() + read_bytes, bulk.size() - read_bytes, 0);
        if (read < 0 && errno == EINTR) continue;
        Check(read > 0, "client bulk response ended early");
        read_bytes += read;
      }
      Check(bulk.ends_with("\r\n"), "client bulk response is malformed");
      bulk.resize(length);
      ::close(fd);
      return bulk;
    }
    ::close(fd);
    return line.substr(0, line.size() - 2);
  }
  int Wait(bool stop = false) {
    if (stop) Check(::kill(pid_, SIGINT) == 0, "stopping server failed");
    const auto until = std::chrono::steady_clock::now() + 20s;
    while (std::chrono::steady_clock::now() < until) {
      int status = 0;
      if (::waitpid(pid_, &status, WNOHANG) == pid_) {
        pid_ = -1;
        Check(WIFEXITED(status), "server did not exit normally");
        return WEXITSTATUS(status);
      }
      std::this_thread::sleep_for(10ms);
    }
    throw std::runtime_error("server did not exit: " + Log());
  }

 private:
  pid_t pid_ = -1;
  std::uint16_t port_ = 0;
  std::string log_;
  std::string dump_;
  std::string record_write_pause_;
};

HashGroupSnapshot SingleGroup(std::size_t value_bytes = 128) {
  HashGroupSnapshot group{.incarnation_ = 17};
  group.value_.entries_.push_back(
      HashEntry{.digest_ = ComputeDigest("field"),
                .field_ = "field",
                .value_ = std::string(value_bytes, 'v')});
  return group;
}

void CheckUniqueInlineKeyBudget(bool tagged) {
  // The final index fits the online budget. At this cardinality either a
  // pointer-to-LSN or pointer-to-txid table would add 34 MiB during recovery.
  RecordImage image(32);
  const auto kind = tagged ? BlockKind::kTransaction : BlockKind::kRecords;
  for (std::uint64_t i = 0; i < 1000000; ++i) {
    image.InlineValue("k" + std::to_string(i), i + 1, 0,
                      tagged ? i / 1000 + 1 : 0);
    if ((i + 1) % 80000 == 0) image.FinishBlock(kind);
  }
  if (tagged) {
    // Keep decisions in a separate block and vary the ID within each
    // prepare block so the lookup must use individual record offsets.
    image.FinishBlock(kind);
    for (std::uint64_t id = 1; id <= 1000; ++id) image.Commit(id);
  }
  image.Finish();
  ChildServer server(image, false, {}, false, false, {}, {}, {}, {}, 0, "242M",
                     1);
  // Allow slower debug workers to scan a million records before listening.
  EXPECT_EQ(server.Command({"DBSIZE"}, 60s), ":1000000");
  EXPECT_EQ(server.Command({"GET", "k0"}), "v");
  EXPECT_EQ(server.Command({"GET", "k999999"}), "v");
}

TEST(GroupedRecoveryE2e, UniqueInlineKeysFitWithoutPerKeyLsnStorage) {
  CheckUniqueInlineKeyBudget(false);
}

TEST(GroupedRecoveryE2e, TaggedWinnersFitWithoutPerKeyTxidStorage) {
  CheckUniqueInlineKeyBudget(true);
}

TEST(GroupedRecoveryE2e, SupersededOversizedExpiriesDoNotBlockStartup) {
  RecordImage image;
  constexpr auto legacy = kMaxExpireAtMs + 1;
  // Keep versions in one records block so the obsolete version is
  // encountered first. Include both an in-place change to the maximum
  // supported deadline and replacements that drop the expiry field.
  image.InlineValue("corrected", 1, legacy);
  image.InlineValue("corrected", 2, kMaxExpireAtMs);
  image.InlineValue("persistent", 3, legacy);
  image.InlineValue("persistent", 4, 0);
  image.InlineValue("deleted", 5, legacy);
  image.Tombstone("deleted", 6);
  image.InlineValue("tie", 7, legacy);
  image.InlineValue("tie", 7, 4102444800123ULL);
  image.InlineValue("newer-first", 9, 0);
  image.InlineValue("newer-first", 8, legacy);
  // A grouped root only competes after the ordinary scan has finished.
  image.InlineValue("hash", 10, legacy);
  image.Group("hash", SingleGroup(), 11);
  image.Root("hash", {.incarnation_ = 17, .field_count_ = 1, .group_count_ = 1},
             11);
  image.Finish();
  ChildServer server(image);
  EXPECT_EQ(server.Command({"PEXPIRETIME", "corrected"}),
            ":" + std::to_string(kMaxExpireAtMs));
  EXPECT_EQ(server.Command({"PEXPIRETIME", "persistent"}), ":-1");
  EXPECT_EQ(server.Command({"EXISTS", "deleted"}), ":0");
  EXPECT_EQ(server.Command({"PEXPIRETIME", "tie"}), ":4102444800123");
  EXPECT_EQ(server.Command({"GET", "newer-first"}), "v");
  EXPECT_EQ(server.Command({"HGET", "hash", "field"}), std::string(128, 'v'));
  EXPECT_EQ(server.Command({"DBSIZE"}), ":5");
}

TEST(GroupedRecoveryE2e, OversizedWinningExpiryStillBlocksStartup) {
  for (const bool grouped : {false, true}) {
    SCOPED_TRACE(grouped);
    RecordImage image;
    image.InlineValue("winner", 1, kMaxExpireAtMs);
    if (grouped) {
      image.Group("winner", SingleGroup(), 2);
      image.Root("winner",
                 {.incarnation_ = 17, .field_count_ = 1, .group_count_ = 1}, 2,
                 0, kMaxExpireAtMs + 1);
    } else {
      image.InlineValue("winner", 2, kMaxExpireAtMs + 1);
    }
    image.Finish();
    ChildServer server(image);
    EXPECT_NE(server.Wait(), 0) << server.Log();
    EXPECT_NE(
        server.Log().find("record expiration exceeds 48-bit millisecond limit"),
        std::string::npos)
        << server.Log();
  }
}

TEST(GroupedRecoveryE2e, EqualSequenceUsesPhysicalLsnAcrossPagesAndScanners) {
  RecordImage image;
  // Place the first winner's header across a direct I/O boundary. Distinct
  // payloads expose which physical copy won, independent of scanner order.
  const std::string key(256, 'k');
  auto put = [&](std::string_view name, std::string value, std::uint64_t lsn) {
    const auto bytes = static_cast<std::uint32_t>(value.size());
    image.GroupPayload(name, std::move(value),
                       RecordHeader{.value_type_ = ValueType::kString,
                                    .logical_size_ = bytes,
                                    .mutation_sequence_ = 7,
                                    .lsn_ = lsn});
  };
  put("pad", std::string(kDirectIoAlignment - RecordHeaderBytes(3) - 32, 'p'),
      1);
  put(key, "first", 10);
  put(key, "newest", 30);
  put(key, "older", 20);
  put("other", "old", 40);
  image.FinishBlock(BlockKind::kRecords);
  put("other", "latest", 60);
  put(key, "stale", 15);
  image.Finish();
  ChildServer server(image);
  EXPECT_EQ(server.Command({"GET", key}), "newest");
  EXPECT_EQ(server.Command({"GET", "other"}), "latest");
  EXPECT_EQ(server.Command({"DBSIZE"}), ":3");
}

TEST(GroupedRecoveryE2e, IndirectStartupMemoryDoesNotScaleWithKeyPayloads) {
  // Keep UUID count, user records and physical blocks fixed across boots.
  // The large image adds 118 MiB of key bytes. Even one retained copy
  // exceeds the allowance for allocator and worker startup variation.
  auto peak = [](std::size_t bytes) {
    RecordImage image(64);
    std::string key;
    for (std::uint64_t i = 1; i <= 480; ++i) {
      key = std::to_string(i);
      key.resize(bytes, 'k');
      const IndirectKeyId id{RedisSlot(key), i};
      image.KeyRecord(id, key);
      image.IndirectValue(id, key, "value", i);
      if (i % 30 == 0) image.FinishBlock(BlockKind::kIndirectKeys);
    }
    ChildServer server(image);
    EXPECT_EQ(server.Command({"DBSIZE"}), ":480");
    EXPECT_EQ(server.Command({"GET", key}), "value");
    return server.PeakResidentKiB();
  };
  const auto small = peak(4096);
  const auto large = peak(256 * 1024);
  EXPECT_LT(large, small + 80 * 1024);
}

TEST(GroupedRecoveryE2e, CheckpointStreamsObsoleteIndirectReferences) {
  // Keep the winners, record blocks and buffer pools fixed. Only the
  // number of obsolete records still pinning each UUID changes.
  auto peak = [](std::uint64_t versions) {
    RecordImage image(64);
    std::vector<std::string> keys;
    for (std::uint64_t i = 1; i <= 12; ++i) {
      auto& key = keys.emplace_back(std::to_string(i));
      key.resize(3000, 'k');
      const IndirectKeyId id{RedisSlot(key), i};
      image.KeyRecord(id, key);
      for (std::uint64_t version = 1; version <= versions; ++version)
        image.IndirectValue(id, key, version == versions ? "last" : "old",
                            version);
      image.FinishBlock(BlockKind::kRecords);
    }
    {
      ChildServer cold(image, true, {}, false, false, {}, {}, {}, {}, 0, "1G",
                       1);
      EXPECT_EQ(cold.Command({"DBSIZE"}, 60s), ":12");
      EXPECT_EQ(cold.Wait(true), 0) << cold.Log();
      EXPECT_NE(cold.Log().find("published shutdown checkpoint generation="),
                std::string::npos)
          << cold.Log();
    }
    ChildServer restored(image, true, {}, false, false, {}, {}, {}, {}, 0, "1G",
                         1);
    EXPECT_EQ(restored.Command({"DBSIZE"}, 60s), ":12");
    EXPECT_NE(restored.Log().find("loaded shutdown checkpoint generation="),
              std::string::npos)
        << restored.Log();
    for (const auto& key : keys)
      EXPECT_EQ(restored.Command({"GET", key}), "last");
    return restored.PeakResidentKiB();
  };
  const auto small = peak(1);
  const auto large = peak(50000);
  // Allow the final offset maps and allocator variation. A growing vector
  // of 600,000 decoded 40-byte references alone would reserve 40 MiB.
  EXPECT_LT(large, small + 32 * 1024)
      << "small=" << small << " large=" << large;
}

TEST(GroupedRecoveryE2e, BoundedStartupExpiryWithinOneSlot) {
#if !LAVIK_FAULTS_ENABLED
  GTEST_SKIP() << "requires the recovery clock hook";
#else
  // Compare two cold starts of the same image. Copying all expired inline
  // keys, even just for one partition, would retain another 86 MiB. Leave
  // headroom for write buffers and variation in startup allocations.
  RecordImage image(64);
  constexpr std::uint64_t expiry = 4102444800000ULL;
  image.InlineValue("{ttl}persistent", 1, 0);
  image.InlineValue("{ttl}future", 2, expiry + 1);
  const std::string indirect = "{ttl}" + std::string(4096, 'i');
  const IndirectKeyId id{RedisSlot(indirect), 1};
  image.KeyRecord(id, indirect);
  image.IndirectValue(id, indirect, "expired", 3, expiry);
  for (std::uint64_t i = 1; i <= 50000; ++i) {
    std::string key = "{ttl}" + std::to_string(i);
    key.resize(1800, 'k');
    image.InlineValue(key, i + 3, expiry);
    if (i % 3125 == 0) image.FinishBlock(BlockKind::kRecords);
  }
  std::uint64_t control_peak;
  {
    ChildServer server(image);
    ASSERT_EQ(server.Command({"DBSIZE"}), ":50003");
    control_peak = server.PeakResidentKiB();
    ASSERT_EQ(server.Wait(true), 0) << server.Log();
  }
  {
    grouped_e2e::ScopedEnvironment clock("LAVIK_RECOVERY_NOW_MS",
                                         "4102444800000");
    ChildServer server(image);
    EXPECT_EQ(server.Command({"DBSIZE"}), ":2");
    EXPECT_LT(server.PeakResidentKiB(), control_peak + 48 * 1024);
    ASSERT_EQ(server.Wait(true), 0) << server.Log();
  }
  // Wall time is back before the TTL. A missed winner would now be live.
  ChildServer recovered(image);
  EXPECT_EQ(recovered.Command({"DBSIZE"}), ":2");
  EXPECT_EQ(recovered.Command({"GET", "{ttl}persistent"}), "v");
  EXPECT_EQ(recovered.Command({"GET", "{ttl}future"}), "v");
  EXPECT_EQ(recovered.Command({"EXISTS", indirect}), ":0");
#endif
}

TEST(GroupedRecoveryE2e, MergesEqualIndirectKeysAcrossUuidsAndCopies) {
  RecordImage image;
  const std::string key(32768, 'k');
  const IndirectKeyId first{RedisSlot(key), 1}, second{RedisSlot(key), 2};
  image.KeyRecord(first, key);
  image.KeyRecord(second, key);
  image.KeyRecord(first, key);
  // Physical order must not override the logical mutation sequence.
  image.IndirectValue(first, key, "relocated", 2);
  image.IndirectValue(second, key, "latest", 2);
  image.IndirectValue(first, key, "old", 1);
  image.Finish();
  ChildServer server(image);
  EXPECT_EQ(server.Command({"DBSIZE"}), ":1");
  EXPECT_EQ(server.Command({"GET", key}), "latest");
}

TEST(GroupedRecoveryE2e, ReleasesKeyRecordPinsAfterLiveAccounting) {
#if !LAVIK_FAULTS_ENABLED
  GTEST_SKIP() << "requires the defrag retirement crash point";
#else
  RecordImage image(32);
  const std::string key(32768, 'k');
  const IndirectKeyId id{RedisSlot(key), 1};
  // Only the KeyRecord block qualifies for defrag. Recovery must compare
  // all three copies before reclaiming the source, then allow relocation
  // of the one live copy once the allocator is ready.
  for (int copy = 0; copy < 3; ++copy) image.KeyRecord(id, key);
  image.IndirectValue(id, key, "value", 1);
  image.Finish();
  {
    ChildServer server(image, false, "defrag-source-retired", true);
    ASSERT_EQ(server.Wait(), 86) << server.Log();
  }
  ChildServer recovered(image);
  EXPECT_EQ(recovered.Command({"GET", key}), "value");
  EXPECT_EQ(recovered.Command({"DBSIZE"}), ":1");
#endif
}

TEST(GroupedRecoveryE2e, RejectsDifferentKeysForOneUuid) {
  RecordImage image;
  const std::string key = "{same-slot}" + std::string(4096, 'x');
  const IndirectKeyId id{RedisSlot(key), 1};
  image.KeyRecord(id, key);
  image.KeyRecord(id, "{same-slot}" + std::string(4096, 'y'));
  image.Finish();
  ChildServer server(image);
  EXPECT_NE(server.Wait(), 0) << server.Log();
  EXPECT_NE(server.Log().find("inconsistent copies of indirect key"),
            std::string::npos)
      << server.Log();
}

TEST(GroupedRecoveryE2e, ExpiredIndirectWinnerShieldsOlderUuid) {
  RecordImage image;
  const std::string key(4096, 'e');
  const IndirectKeyId first{RedisSlot(key), 1}, second{RedisSlot(key), 2};
  image.KeyRecord(first, key);
  image.KeyRecord(second, key);
  image.IndirectValue(first, key, "old", 1);
  image.IndirectValue(second, key, "expired", 2, 1);
  image.Finish();
  {
    ChildServer server(image);
    EXPECT_EQ(server.Command({"DBSIZE"}), ":0");
    EXPECT_EQ(server.Wait(true), 0) << server.Log();
  }
  grouped_e2e::ScopedEnvironment clock("LAVIK_RECOVERY_NOW_MS", "0");
  ChildServer recovered(image);
  EXPECT_EQ(recovered.Command({"EXISTS", key}), ":0");
  EXPECT_EQ(recovered.Command({"DBSIZE"}), ":0");
}

TEST(GroupedRecoveryE2e, ResolvesPreparesUsingAnotherScanWorkersDecision) {
  RecordImage image(32);
  image.GroupPayload("key", "yes",
                     RecordHeader{.value_type_ = ValueType::kString,
                                  .logical_size_ = 3,
                                  .txid_ = 41,
                                  .mutation_sequence_ = 1});
  image.GroupPayload("key", "bad",
                     RecordHeader{.value_type_ = ValueType::kString,
                                  .logical_size_ = 3,
                                  .txid_ = 42,
                                  .mutation_sequence_ = 2});
  image.CommitInNextBlock(41);
  image.Finish();
  {
    ChildServer server(image, true);
    EXPECT_EQ(server.Command({"GET", "key"}), "yes");
    EXPECT_EQ(server.Command({"DBSIZE"}), ":1");
    // Checkpoint shutdown drains the cleaner. A missed live reference can
    // pass the first GET but lose the prepare when its block is retired.
    ASSERT_EQ(server.Wait(true), 0) << server.Log();
    ASSERT_NE(server.Log().find("published shutdown checkpoint generation="),
              std::string::npos)
        << server.Log();
  }
  ChildServer cold(image);
  EXPECT_EQ(cold.Command({"GET", "key"}), "yes");
  EXPECT_EQ(cold.Command({"DBSIZE"}), ":1");
}

TEST(GroupedRecoveryE2e, CombinesCommitMasksAcrossScannersWithoutFillingGaps) {
  RecordImage image;
  constexpr std::uint64_t sparse = (std::uint64_t{1} << 50) + 17;
  auto prepare = [&](std::string_view key, std::uint64_t txid) {
    image.GroupPayload(key, "v",
                       RecordHeader{.value_type_ = ValueType::kString,
                                    .logical_size_ = 1,
                                    .txid_ = txid,
                                    .mutation_sequence_ = txid});
  };
  prepare("first", 1);
  prepare("gap", 2);
  prepare("other", 3);
  prepare("isolated", 5);
  prepare("last", 63);
  prepare("next", 64);
  prepare("far", sparse);
  prepare("missing", sparse + 1);
  // Both scanners contribute to the first word. The second also revisits
  // that word after a large jump, with one isolated decision.
  image.Commit(63);
  image.Commit(1);
  image.CommitInNextBlock(3);
  image.Commit(4);
  image.Commit(3);
  image.Commit(64);
  image.Commit(sparse);
  image.Commit(5);
  image.Finish();
  ChildServer server(image);
  for (const auto* key : {"first", "other", "isolated", "last", "next", "far"})
    EXPECT_EQ(server.Command({"GET", key}), "v") << key;
  EXPECT_EQ(server.Command({"DBSIZE"}), ":6");
}

TEST(GroupedRecoveryE2e, RestoresRootAndAuxiliaryWithoutExposingExtraKeys) {
  RecordImage image;
  auto group = SingleGroup();
  image.Group("hash", group, 1, 41);
  image.Root(
      "hash",
      GroupedHashRoot{.incarnation_ = 17, .field_count_ = 1, .group_count_ = 1},
      1, 41);
  image.Commit(41);
  image.Finish();
  ChildServer server(image);
  EXPECT_EQ(server.Command({"HLEN", "hash"}), ":1");
  EXPECT_EQ(server.Command({"DBSIZE"}), ":1");
  EXPECT_EQ(server.Command({"HGET", "hash", "field"}), std::string(128, 'v'));
}

TEST(GroupedRecoveryE2e, LegacyCompactAboveEightKiBReadsMutatesAndRecovers) {
  RecordImage image(64);
  const std::string large(12 * 1024, 'v');
  const auto expires =
      std::chrono::duration_cast<std::chrono::milliseconds>(
          (std::chrono::system_clock::now() + 10min).time_since_epoch())
          .count();
  std::map<std::string, std::vector<std::string>> mutations;
  auto add = [&](std::string key, ValueType type, const std::string& payload,
                 std::vector<std::string> mutation) {
    // Persist a legal old compact record directly: current foreground writes
    // would promote it. Threshold changes must not make these images
    // unreadable.
    Check(payload.size() >= 8 * 1024 && payload.size() < 16 * 1024,
          "legacy compact fixture is outside the old promotion window");
    image.GroupPayload(
        key, payload,
        RecordHeader{
            .value_type_ = type,
            .logical_size_ = type == ValueType::kString
                                 ? static_cast<std::uint32_t>(large.size())
                                 : 1,
            .mutation_sequence_ = 1,
            .expire_at_ms_ = static_cast<std::uint64_t>(expires)});
    mutations.emplace(std::move(key), std::move(mutation));
  };
  add("string", ValueType::kString, large, {"APPEND", "string", "tail"});
  auto hash = EncodeHashValue(SingleGroup(large.size()).value_);
  ASSERT_TRUE(hash.ok());
  add("hash", ValueType::kHash, *hash, {"HSET", "hash", "tail", "added"});
  HashValue set;
  set.entries_.push_back({.field_ = large});
  auto encoded_set = EncodeHashValue(set);
  ASSERT_TRUE(encoded_set.ok());
  add("set", ValueType::kSet, *encoded_set, {"SADD", "set", "tail"});
  const std::vector<OrderedCollectionEntry> entries{{large}};
  for (const std::uint16_t version : {1, 2}) {
    const auto list_key = "list-v" + std::to_string(version);
    const auto zset_key = "zset-v" + std::to_string(version);
    auto list = EncodeOrderedCompactValue(OrderedCollectionKind::kList, entries,
                                          version);
    auto zset = EncodeOrderedCompactValue(OrderedCollectionKind::kSortedSet,
                                          entries, version);
    ASSERT_TRUE(list.ok()) << list.status();
    ASSERT_TRUE(zset.ok()) << zset.status();
    add(list_key, ValueType::kList, *list, {"RPUSH", list_key, "tail"});
    add(zset_key, ValueType::kSortedSet, *zset,
        {"ZADD", zset_key, "2", "tail"});
  }
  image.Finish();
  std::map<std::string, std::string> before, after;
  {
    ChildServer server(image, true);
    grouped_e2e::Client client(server.port());
    for (const auto& [key, mutation] : mutations) {
      const auto dump = client.Command({"DUMP", key});
      ASSERT_EQ(dump.kind_, '$') << key << dump.text_;
      before.emplace(key, dump.text_);
      EXPECT_EQ(client.Command({"PEXPIRETIME", key}).text_,
                std::to_string(expires));
    }
    ASSERT_EQ(server.Wait(true), 0) << server.Log();
  }
  {
    ChildServer server(image, true);
    grouped_e2e::Client client(server.port());
    for (const auto& [key, mutation] : mutations) {
      EXPECT_EQ(client.Command({"DUMP", key}).text_, before.at(key)) << key;
      const auto changed = client.Command(mutation);
      ASSERT_NE(changed.kind_, '-') << key << changed.text_;
      const auto dump = client.Command({"DUMP", key});
      ASSERT_EQ(dump.kind_, '$') << key << dump.text_;
      EXPECT_NE(dump.text_, before.at(key));
      after.emplace(key, dump.text_);
    }
    client.Durable();
    // Crash recovery must select the promoted graph without a fresh checkpoint.
  }
  ChildServer recovered(image);
  grouped_e2e::Client client(recovered.port());
  for (const auto& [key, dump] : after) {
    EXPECT_EQ(client.Command({"DUMP", key}).text_, dump) << key;
    EXPECT_EQ(client.Command({"PEXPIRETIME", key}).text_,
              std::to_string(expires))
        << key;
  }
}

TEST(GroupedRecoveryE2e, LegacyCompactWorkspaceRemainsBoundedUnderOom) {
  RecordImage image;
  const std::string zset_key(128, 'k');
  constexpr std::string_view kStreamKey = "large-inline-stream";
  const std::string large(16 * 1024 - 90, 'v');
  const std::vector<OrderedCollectionEntry> entries{{large, 1}};
  auto zset =
      EncodeOrderedCompactValue(OrderedCollectionKind::kSortedSet, entries);
  ASSERT_TRUE(zset.ok()) << zset.status();

  // One LXS1 message (1-0), field "f", one logical node and no consumers.
  // Construct the old compact image directly: foreground writes now promote
  // these payloads, which would stop exercising the compact scratch boundary.
  std::string stream("LXS1");
  auto put = [&](std::uint64_t value, unsigned width) {
    for (unsigned i = 0; i < width; ++i)
      stream.push_back(static_cast<char>(value >> (8 * i)));
  };
  put(1, 8);
  put(0, 8);
  stream.append(16, '\0');
  put(1, 8);
  put(1, 4);
  put(1, 8);
  put(0, 8);
  put(2, 4);
  put(1, 4);
  stream.append("f");
  put(large.size(), 4);
  stream.append(large);
  put(1, 4);
  put(1, 4);
  put(0, 4);
  auto add = [&](std::string_view key, ValueType type,
                 const std::string& payload) {
    ASSERT_GE(payload.size(), kCollectionPromotionBytes);
    ASSERT_LT(payload.size(), 16 * 1024);
    ASSERT_GE(AlignRecord(RecordHeaderBytes(key.size()) + payload.size()),
              kCompactWorkspaceInputBytes);
    image.GroupPayload(
        key, payload,
        RecordHeader{
            .value_type_ = type, .logical_size_ = 1, .mutation_sequence_ = 1});
  };
  ASSERT_NO_FATAL_FAILURE(add(zset_key, ValueType::kSortedSet, *zset));
  ASSERT_NO_FATAL_FAILURE(add(kStreamKey, ValueType::kStream, stream));
  image.Finish();
  {
    ChildServer server(image);
    grouped_e2e::Client client(server.port());
    const auto range = client.Command({"ZRANGE", zset_key, "0", "-1"});
    ASSERT_EQ(range.items_.size(), 1);
    EXPECT_EQ(range.items_[0].text_, large);
    const auto messages =
        client.Command({"XRANGE", std::string(kStreamKey), "-", "+"});
    ASSERT_EQ(messages.items_.size(), 1);
    ASSERT_EQ(messages.items_[0].items_.size(), 2);
    ASSERT_EQ(messages.items_[0].items_[1].items_.size(), 2);
    EXPECT_EQ(messages.items_[0].items_[1].items_[1].text_, large);
    ASSERT_EQ(server.Wait(true), 0) << server.Log();
  }
  {
    grouped_e2e::ScopedEnvironment oom("LAVIK_TEST_OOM_AFTER_RECOVERY", "1");
    ChildServer server(image);
    EXPECT_TRUE(server.Command({"SET", "must-be-rejected", "v"})
                    .starts_with("-OOM command not allowed"));
    for (const auto& args : {std::initializer_list<std::string_view>{
                                 "ZREMRANGEBYRANK", zset_key, "0", "-1"},
                             {"ZREMRANGEBYSCORE", zset_key, "-inf", "+inf"},
                             {"ZREMRANGEBYLEX", zset_key, "-", "+"}}) {
      const auto reply = server.Command(args);
      EXPECT_TRUE(reply.starts_with("-OOM grouped operation scratch admission"))
          << reply;
    }
    EXPECT_EQ(server.Command({"ZCARD", zset_key}), ":1");
    const auto trimmed = server.Command({"XTRIM", kStreamKey, "MAXLEN", "0"});
    EXPECT_TRUE(
        trimmed.starts_with("-ERR OOM grouped operation scratch admission"))
        << trimmed;
    EXPECT_EQ(server.Command({"XLEN", kStreamKey}), ":1");
    EXPECT_EQ(server.Command({"DEL", kStreamKey}), ":1");
    ASSERT_EQ(server.Wait(true), 0) << server.Log();
  }
  ChildServer recovered(image);
  EXPECT_EQ(recovered.Command({"ZCARD", zset_key}), ":1");
  EXPECT_EQ(recovered.Command({"EXISTS", kStreamKey}), ":0");
}

TEST(GroupedRecoveryE2e, ManyGroupedRootsInOneSlotRecoverInWindows) {
  // Slot ranges alone cannot split this population. The final directories
  // fit at 350 MiB, but keeping all root candidates through publication
  // exceeds the budget. Old inline versions compete with the grouped roots.
  RecordImage image(64);
  constexpr unsigned count = 120000;
  const auto group = SingleGroup(4);
  const GroupedHashRoot root{
      .incarnation_ = 17, .field_count_ = 1, .group_count_ = 1};
  for (unsigned i = 0; i < count; ++i) {
    const auto key = "h{window}" + std::to_string(i);
    image.Group(key, group, 2);
    if ((i + 1) % 15000 == 0) image.FinishBlock(BlockKind::kRecords);
  }
  for (unsigned i = 0; i < count; ++i) {
    const auto key = "h{window}" + std::to_string(i);
    image.Root(key, root, 2);
    image.InlineValue(key, 1, 0);
    if ((i + 1) % 15000 == 0) image.FinishBlock(BlockKind::kRecords);
  }
  image.Finish();
  ChildServer server(image, false, {}, false, false, {}, {}, {}, {}, 0, "350M",
                     1);
  ASSERT_EQ(server.Command({"DBSIZE"}, 60s), ":" + std::to_string(count));
  for (const auto* key : {"h{window}0", "h{window}15000", "h{window}119999"})
    EXPECT_EQ(server.Command({"HGET", key, "field"}), "vvvv");
}

TEST(GroupedRecoveryE2e, LargeListDirectorySpansCheckpointFragments) {
  // Small payloads keep the fixture cheap. One page per element gives the
  // same directory as a large RPUSH workload, bigger than one fragment.
  RecordImage image(64);
  constexpr std::uint64_t count = 125000;
  for (std::uint64_t id = 1; id <= count; ++id) {
    image.OrderedGroup(
        "list",
        OrderedGroupSnapshot{.kind_ = OrderedCollectionKind::kList,
                             .incarnation_ = 17,
                             .id_ = id,
                             .previous_ = id - 1,
                             .next_ = id == count ? 0 : id + 1,
                             .entries_ = {{std::to_string(id)}}},
        1);
    if (id % 20000 == 0) image.FinishBlock(BlockKind::kRecords);
  }
  image.OrderedRoot("list",
                    OrderedCollectionRoot{.kind_ = OrderedCollectionKind::kList,
                                          .incarnation_ = 17,
                                          .item_count_ = count,
                                          .first_group_ = 1,
                                          .last_group_ = count,
                                          .next_group_id_ = count + 1,
                                          .group_count_ = count,
                                          .revision_ = 1},
                    1);
  image.Finish();
  // Require both the cold path and the checkpoint fast path to fit. Falling
  // back after a failed decode would otherwise hide a peak on the second boot.
  for (bool restored : {false, true}) {
    ChildServer server(image, true, {}, false, false, {}, {}, {}, {}, 0, "224M",
                       1);
    ASSERT_EQ(server.Command({"LLEN", "list"}, 60s),
              ":" + std::to_string(count));
    for (auto id : {1u, 74000u, 75000u, 125000u}) {
      EXPECT_EQ(server.Command({"LINDEX", "list", std::to_string(id - 1)}),
                std::to_string(id));
    }
    if (restored)
      EXPECT_NE(server.Log().find("loaded shutdown checkpoint generation="),
                std::string::npos)
          << server.Log();
    ASSERT_EQ(server.Wait(true), 0) << server.Log();
    EXPECT_NE(server.Log().find("published shutdown checkpoint generation="),
              std::string::npos)
        << server.Log();
  }
}

TEST(GroupedRecoveryE2e, LargeStringRestartsAtTheWriteBudget) {
  // One root spans 65,536 segments and cannot be split across recovery
  // windows. Keeping its candidates through index construction exceeds
  // the same budget that admitted the incremental writes.
  RecordImage image(128);
  image.Finish();
  constexpr std::uint64_t kMiB = 1024 * 1024;
  const auto budget = std::to_string(186 * kMiB);
  auto start = [&] {
    return ChildServer(image, false, {}, true, false, {}, {}, {}, {}, 0, budget,
                       1);
  };
  {
    auto server = start();
    grouped_e2e::Client client(server.port());
    for (std::uint64_t end = kMiB; end <= kMaxStringBytes; end += kMiB) {
      const auto reply =
          client.Command({"SETRANGE", "big", std::to_string(end - 1), "x"});
      ASSERT_EQ(reply.kind_, ':') << reply.text_;
      ASSERT_EQ(reply.text_, std::to_string(end));
      // Bound pending writes independently of the device's flush latency.
      if (end % (32 * kMiB) == 0) client.Durable();
    }
    ASSERT_EQ(server.Wait(true), 0) << server.Log();
  }
  auto recovered = start();
  ASSERT_EQ(recovered.Command({"STRLEN", "big"}, 60s),
            ":" + std::to_string(kMaxStringBytes));
  for (const auto end : {kMiB, kMaxStringBytes / 2, kMaxStringBytes}) {
    EXPECT_EQ(recovered.Command({"GETRANGE", "big", std::to_string(end - 2),
                                 std::to_string(end - 1)}),
              std::string("\0x", 2));
  }
  EXPECT_EQ(recovered.Wait(true), 0) << recovered.Log();
}

TEST(GroupedRecoveryE2e, OneHashGroupWithManyRevisionsFitsAtRestart) {
  // One worker owns the key, but both scanners encounter its history. The
  // live graph fits comfortably. Retaining every revision would add over
  // 34 MiB to that owner's share before directory construction even starts.
  RecordImage image(40);
  constexpr std::uint64_t versions = 320000;
  auto group = SingleGroup(4);
  for (std::uint64_t seq = 1; seq <= versions; ++seq) {
    image.Group("hash", group, seq);
    if (seq % 16000 == 0) image.FinishBlock(BlockKind::kRecords);
  }
  group.value_.entries_.front().value_ = "winner";
  image.Group("hash", group, versions + 1);
  // A later physical copy of an old version and a revision beyond the
  // winning root must both lose, regardless of scanner interleaving.
  group.value_.entries_.front().value_ = "vvvv";
  image.Group("hash", group, versions);
  image.Group("hash", group, versions + 2);
  image.Root("hash",
             GroupedHashRoot{.incarnation_ = 17,
                             .field_count_ = 1,
                             .group_count_ = 1,
                             .revision_ = versions + 1},
             7);
  image.Finish();
  ChildServer server(image, false, {}, false, false, {}, {}, {}, {}, 0, "304M");
  EXPECT_EQ(server.Command({"HGET", "hash", "field"}), "winner");
  EXPECT_EQ(server.Command({"DBSIZE"}), ":1");
  EXPECT_EQ(server.Wait(true), 0) << server.Log();
}

TEST(GroupedRecoveryE2e, IgnoresUncommittedAndFutureGroupVersions) {
  RecordImage image;
  auto group = SingleGroup();
  image.Group("hash", group, 1);
  image.Root(
      "hash",
      GroupedHashRoot{.incarnation_ = 17, .field_count_ = 1, .group_count_ = 1},
      1);
  group.value_.entries_.push_back(HashEntry{
      .digest_ = ComputeDigest("second"), .field_ = "second", .value_ = "x"});
  image.Group("hash", group, 1, 99);   // Same sequence, no decision.
  image.Group("hash", group, 2, 100);  // Committed but newer than winning root.
  image.Commit(100);
  image.Finish();
  ChildServer server(image);
  EXPECT_EQ(server.Command({"HLEN", "hash"}), ":1");
  EXPECT_EQ(server.Command({"DBSIZE"}), ":1");
  EXPECT_EQ(server.Command({"HGET", "hash", "field"}), std::string(128, 'v'));
}

TEST(GroupedRecoveryE2e,
     FailedCommandBatchDoesNotCommitWithItsOuterTransaction) {
  RecordImage image;
  auto old = SingleGroup();
  old.id_.bits_ = 1;
  old.id_.prefix_ =
      ComputeDigest("field", DigestSeed{}).value_ & (std::uint64_t{1} << 63);
  image.Group("hash", old, 1);
  auto sibling = old;
  sibling.id_.prefix_ ^= std::uint64_t{1} << 63;
  sibling.value_.entries_.clear();
  image.Group("hash", sibling, 1);
  image.Root(
      "hash",
      GroupedHashRoot{.incarnation_ = 17, .field_count_ = 1, .group_count_ = 2},
      1);
  auto failed = old;
  failed.value_.entries_[0].value_.assign(128, 'x');
  image.Group("hash", failed, 2, 77, false, 100);
  // A later successful command in the same EXEC changes another group and
  // commits a newer root. The failed command's lower seq is not sufficient
  // authority: its separate batch decision is deliberately absent.
  image.Group("hash", sibling, 3, 77, false, 101);
  image.Root(
      "hash",
      GroupedHashRoot{.incarnation_ = 17, .field_count_ = 1, .group_count_ = 2},
      3, 77);
  image.Commit(101);
  image.Commit(77);
  image.Finish();
  {
    ChildServer server(image, true);
    EXPECT_EQ(server.Command({"HLEN", "hash"}), ":1");
    EXPECT_EQ(server.Command({"HGET", "hash", "field"}), std::string(128, 'v'));
    // Shutdown transaction cleaning must clear both decision dependencies on
    // promoted groups before freeing the generation containing those commits.
    EXPECT_EQ(server.Wait(true), 0) << server.Log();
  }
  ChildServer recovered(image);
  EXPECT_EQ(recovered.Command({"HGET", "hash", "field"}),
            std::string(128, 'v'));
}

TEST(GroupedRecoveryE2e, RejectsCommittedRootWithMissingGroup) {
  RecordImage image;
  image.Root(
      "hash",
      GroupedHashRoot{.incarnation_ = 17, .field_count_ = 1, .group_count_ = 1},
      1);
  image.Finish();
  ChildServer server(image);
  EXPECT_NE(server.Wait(), 0) << server.Log();
  EXPECT_NE(server.Log().find("Hash"), std::string::npos);
}

TEST(GroupedRecoveryE2e, ManyInlineOrderedRootsRecoverOnSmallStack) {
  RecordImage image;
  constexpr unsigned kKeys = 4096;
  for (unsigned i = 0; i < kKeys; ++i) {
    const auto kind = i % 2 == 0 ? OrderedCollectionKind::kList
                                 : OrderedCollectionKind::kSortedSet;
    const std::string key = "inline-" + std::to_string(i);
    image.OrderedGroup(
        key,
        OrderedGroupSnapshot{.kind_ = kind,
                             .incarnation_ = 17,
                             .id_ = 1,
                             .entries_ = {{"value", i % 2 == 0 ? 0.0 : 3.5}}},
        1);
    image.OrderedRoot(key,
                      OrderedCollectionRoot{.kind_ = kind,
                                            .incarnation_ = 17,
                                            .item_count_ = 1,
                                            .first_group_ = 1,
                                            .last_group_ = 1,
                                            .next_group_id_ = 2,
                                            .group_count_ = 1,
                                            .revision_ = 1},
                      1, 0, 0,
                      std::array{OrderedCollectionEntry{"value", 3.5}});
  }
  image.Finish();
  // Inline metadata needs no I/O between roots. A small worker stack catches
  // synchronous coroutine-transfer chains without a multi-GiB fixture.
  ChildServer server(image, false, {}, false, false, {}, {}, {}, {},
                     256 * 1024);
  EXPECT_EQ(server.Command({"DBSIZE"}), ":" + std::to_string(kKeys));
  for (unsigned i : {0U, 1U, kKeys / 2, kKeys / 2 + 1, kKeys - 2, kKeys - 1}) {
    const std::string key = "inline-" + std::to_string(i);
    if (i % 2 == 0) {
      EXPECT_EQ(server.Command({"LLEN", key}), ":1");
      EXPECT_EQ(server.Command({"LINDEX", key, "0"}), "value");
    } else {
      EXPECT_EQ(server.Command({"ZCARD", key}), ":1");
      EXPECT_EQ(server.Command({"ZSCORE", key, "value"}), "3.5");
    }
  }
  EXPECT_EQ(server.Wait(true), 0) << server.Log();
}

TEST(GroupedRecoveryE2e, ReclaimedExpiredGraphsDoNotPreventStartup) {
  for (const bool ordered : {false, true}) {
    // Only the expired, unshielded winner can have used the full-device
    // escape valve. Missing live or shielding graphs remain fatal.
    for (const int mode : {0, 1, 2}) {
      SCOPED_TRACE(ordered);
      SCOPED_TRACE(mode);
      RecordImage image;
      const RecordHeader compact{.value_type_ = ValueType::kString,
                                 .logical_size_ = 1,
                                 .mutation_sequence_ = 1};
      image.GroupPayload("keep", "v", compact);
      if (mode == 2) image.GroupPayload("expired", "v", compact);
      const std::uint64_t expiry = mode == 1 ? 0 : 1;
      if (ordered) {
        const OrderedCollectionRoot root{.kind_ = OrderedCollectionKind::kList,
                                         .incarnation_ = 17,
                                         .item_count_ = 2,
                                         .first_group_ = 1,
                                         .last_group_ = 2,
                                         .next_group_id_ = 3,
                                         .group_count_ = 2,
                                         .revision_ = 2};
        image.OrderedRoot("expired", root, 2, 0, expiry);
        // Page two was reclaimed, while the root shares a live records block.
        image.OrderedGroup(
            "expired",
            OrderedGroupSnapshot{.kind_ = OrderedCollectionKind::kList,
                                 .incarnation_ = 17,
                                 .id_ = 1,
                                 .next_ = 2,
                                 .entries_ = {{"gone", 0}}},
            2);
      } else {
        image.Root("expired",
                   GroupedHashRoot{.incarnation_ = 17,
                                   .field_count_ = 1,
                                   .group_count_ = 1,
                                   .revision_ = 2},
                   2, 0, expiry);
      }
      image.Finish();
      {
        ChildServer server(image);
        if (mode != 0) {
          EXPECT_NE(server.Wait(), 0) << server.Log();
          continue;
        }
        EXPECT_EQ(server.Command({"EXISTS", "expired"}), ":0");
        EXPECT_EQ(server.Command({"DBSIZE"}), ":1");
        EXPECT_EQ(server.Command({"GET", "keep"}), "v");
        EXPECT_EQ(server.Command({"SET", "after", "repair"}), "+OK");
        EXPECT_EQ(server.Wait(true), 0) << server.Log();
      }
      // Successful repair must persist the deletion even though its root was
      // already detached in memory. The live "keep" record preserves the old
      // block, so merely forgetting the expired root cannot pass this boot.
#if LAVIK_TEST_FAULTS_AVAILABLE
      grouped_e2e::ScopedEnvironment clock("LAVIK_RECOVERY_NOW_MS", "0");
#endif
      ChildServer recovered(image);
      EXPECT_EQ(recovered.Command({"EXISTS", "expired"}), ":0");
      EXPECT_EQ(recovered.Command({"GET", "keep"}), "v");
      EXPECT_EQ(recovered.Command({"GET", "after"}), "repair");
      EXPECT_EQ(recovered.Command({"DBSIZE"}), ":2");
      EXPECT_EQ(recovered.Wait(true), 0) << recovered.Log();
    }
  }
}

TEST(GroupedRecoveryE2e, AccountsForTaggedChildrenAcrossLiveBatches) {
  // All keys share one logical owner. Multiple batches, including the final
  // partial one, must protect their prepares until promotion is durable.
  RecordImage image(48);
  const auto group = SingleGroup(8);
  for (unsigned i = 0; i < 3000; ++i) {
    const auto key = "h{bar}" + std::to_string(i);
    image.Group(key, group, 1, 41, false, 42);
    image.Root(key, {.incarnation_ = 17, .field_count_ = 1, .group_count_ = 1},
               1, 41);
  }
  image.CommitInNextBlock(41);
  image.Commit(42);
  image.Finish();
  {
    ChildServer server(image, true);
    ASSERT_EQ(server.Command({"DBSIZE"}), ":3000");
    ASSERT_EQ(server.Wait(true), 0) << server.Log();
    ASSERT_NE(server.Log().find("published shutdown checkpoint generation="),
              std::string::npos)
        << server.Log();
  }
  ChildServer cold(image);
  EXPECT_EQ(cold.Command({"DBSIZE"}), ":3000");
  for (const auto* key : {"h{bar}0", "h{bar}1500", "h{bar}2999"})
    EXPECT_EQ(cold.Command({"HGET", key, "field"}), "vvvvvvvv");
}

TEST(GroupedRecoveryE2e, ReclaimedExpiredGroupExtentsDoNotPreventStartup) {
  for (const bool ordered : {false, true}) {
    // Exercise both reconstruction and the later Hash payload validation.
    // A valid first child must not enter live accounting before the complete
    // graph passes validation; the second child's last extent is reclaimed.
    for (const int mode : {0, 1, 2, 3}) {
      SCOPED_TRACE(ordered);
      SCOPED_TRACE(mode);
      RecordImage image;
      const RecordHeader compact{.value_type_ = ValueType::kString,
                                 .logical_size_ = 1,
                                 .mutation_sequence_ = 1};
      image.GroupPayload("keep", "v", compact);
      if (mode == 2) image.GroupPayload("expired", "v", compact);
      const std::uint64_t expiry = mode == 1 ? 0 : 1;
      std::vector<ExtentRef> extents;
      if (ordered) {
        image.OrderedRoot(
            "expired",
            OrderedCollectionRoot{.kind_ = OrderedCollectionKind::kList,
                                  .incarnation_ = 17,
                                  .item_count_ = 2,
                                  .first_group_ = 1,
                                  .last_group_ = 2,
                                  .next_group_id_ = 3,
                                  .group_count_ = 2,
                                  .revision_ = 2},
            2, 0, expiry);
        image.OrderedGroup(
            "expired",
            OrderedGroupSnapshot{.kind_ = OrderedCollectionKind::kList,
                                 .incarnation_ = 17,
                                 .id_ = 1,
                                 .next_ = 2,
                                 .entries_ = {{"first", 0}}},
            2);
        extents = image.OrderedGroup(
            "expired",
            OrderedGroupSnapshot{
                .kind_ = OrderedCollectionKind::kList,
                .incarnation_ = 17,
                .id_ = 2,
                .previous_ = 1,
                .entries_ = {{std::string(9 * 1024 * 1024, 'v'), 0}}},
            2, 0, true);
      } else {
        auto group = SingleGroup(9 * 1024 * 1024);
        group.id_.bits_ = 1;
        group.id_.prefix_ = ComputeDigest("field", DigestSeed{}).value_ &
                            (std::uint64_t{1} << 63);
        auto sibling = group;
        sibling.id_.prefix_ ^= std::uint64_t{1} << 63;
        sibling.value_.entries_.clear();
        image.Group("expired", sibling, 2);
        extents = image.Group("expired", group, 2, 0, true);
        image.Root("expired",
                   GroupedHashRoot{.incarnation_ = 17,
                                   .field_count_ = 1,
                                   .group_count_ = 2,
                                   .revision_ = 2},
                   2, 0, expiry);
      }
      image.Finish();
      ASSERT_EQ(extents.size(), 2);
      if (mode == 3) {
        // A matching extent identity with corrupt contents is not evidence
        // of reclamation, even when its selected root has expired.
        image.CorruptExtentBody(extents.back());
      } else {
        image.FreeExtents(std::span(extents).last(1));
      }
      {
        ChildServer server(image);
        if (mode != 0) {
          EXPECT_NE(server.Wait(), 0) << server.Log();
          EXPECT_NE(server.Log().find(mode == 3 ? "checksum mismatch"
                                                : "does not match manifest"),
                    std::string::npos)
              << server.Log();
          continue;
        }
        EXPECT_EQ(server.Command({"EXISTS", "expired"}), ":0");
        EXPECT_EQ(server.Command({"GET", "keep"}), "v");
        EXPECT_EQ(server.Command({"DBSIZE"}), ":1");
        EXPECT_EQ(server.Command({"SET", "expired", "replacement"}), "+OK");
        EXPECT_EQ(server.Wait(true), 0) << server.Log();
      }
#if LAVIK_TEST_FAULTS_AVAILABLE
      grouped_e2e::ScopedEnvironment clock("LAVIK_RECOVERY_NOW_MS", "0");
#endif
      ChildServer recovered(image);
      EXPECT_EQ(recovered.Command({"GET", "expired"}), "replacement");
      EXPECT_EQ(recovered.Command({"GET", "keep"}), "v");
      EXPECT_EQ(recovered.Command({"DBSIZE"}), ":2");
      EXPECT_EQ(recovered.Wait(true), 0) << recovered.Log();
    }
  }
}

TEST(GroupedRecoveryE2e, StartupExpirationsSurviveCrashAndClockRollback) {
#if !LAVIK_TEST_FAULTS_AVAILABLE
  GTEST_SKIP() << "requires recovery crash and clock fault hooks";
#else
  for (bool detached : {true, false}) {
    SCOPED_TRACE(detached);
    RecordImage image;
    constexpr std::uint64_t expiry = 4102444800000ULL;
    // Keep the source block scannable. The hash tag routes every deletion to
    // the same worker as the optional root whose children are already gone.
    image.InlineValue("keep", 1, 0);
    if (detached) {
      image.Root("expired",
                 GroupedHashRoot{.incarnation_ = 17,
                                 .field_count_ = 1,
                                 .group_count_ = 1,
                                 .revision_ = 2},
                 2, 0, expiry);
    }
    // Cross multiple key batches while keeping the append below the normal
    // flush threshold. The last batch must be durable even without a root.
    for (unsigned i = 0; i < 257; ++i) {
      image.InlineValue("{expired}" + std::to_string(i), i + 3, expiry);
    }
    image.Finish();
    {
      grouped_e2e::ScopedEnvironment clock("LAVIK_RECOVERY_NOW_MS",
                                           "4102444800000");
      ChildServer server(image, false, "recovery-expired-tombstones-complete");
      ASSERT_EQ(server.Wait(), 86) << server.Log();
    }
    // Crash before periodic flush or graceful shutdown, then restore wall
    // time so that any missing tombstone exposes a live value.
    ChildServer recovered(image);
    EXPECT_EQ(
        recovered.Command({"EXISTS", "expired", "{expired}0", "{expired}256"}),
        ":0");
    EXPECT_EQ(recovered.Command({"GET", "keep"}), "v");
    EXPECT_EQ(recovered.Command({"DBSIZE"}), ":1");
    EXPECT_EQ(recovered.Wait(true), 0) << recovered.Log();
  }
#endif
}

TEST(GroupedRecoveryE2e, IndexedSortedSetRequiresAndChecksMemberGraph) {
  for (const int mode : {0, 1, 2}) {
    SCOPED_TRACE(mode);
    RecordImage image;
    const std::string member(9 * 1024 * 1024, 'D');
    OrderedGroupSnapshot page{.kind_ = OrderedCollectionKind::kSortedSet,
                              .incarnation_ = 17,
                              .id_ = 1,
                              .entries_ = {{member, 3.5}}};
    image.OrderedGroup("indexed", page, 2, 0, true);
    OrderedCollectionRoot root{
        .kind_ = OrderedCollectionKind::kSortedSet,
        .incarnation_ = 17,
        .item_count_ = 1,
        .first_group_ = 1,
        .last_group_ = 1,
        .next_group_id_ = 2,
        .group_count_ = 1,
        .revision_ = 2,
        .member_index_ = GroupedHashRoot{.incarnation_ = 17,
                                         .field_count_ = 1,
                                         .group_count_ = 1,
                                         .revision_ = 1}};
    image.OrderedRoot("indexed", root, 2);
    std::vector<ExtentRef> member_extents;
    if (mode != 1) {
      HashGroupSnapshot prefix{.incarnation_ = 17};
      prefix.value_.entries_.push_back(
          {.digest_ = ComputeDigest(member),
           .field_ = member,
           .value_ = EncodeSortedSetMemberScore(3.5)});
      auto encoded = EncodeHashGroup(prefix);
      ASSERT_TRUE(encoded.ok()) << encoded.status();
      RecordHeader header{.value_type_ = ValueType::kSortedSet,
                          .external_ = true,
                          .auxiliary_group_ = true,
                          .group_incarnation_ = 17,
                          .logical_size_ = 1,
                          .mutation_sequence_ = 1};
      member_extents = image.GroupPayload("indexed", *encoded, header);
      // This revision is visible to the ordered root, but the member index
      // still names revision 1. Selecting by the page revision loses it.
      prefix.value_.entries_[0].value_ = EncodeSortedSetMemberScore(99);
      encoded = EncodeHashGroup(prefix);
      ASSERT_TRUE(encoded.ok());
      header.mutation_sequence_ = 2;
      image.GroupPayload("indexed", *encoded, header);
    }
    image.Finish();
    if (mode == 2) {
      ASSERT_GE(member_extents.size(), 2);
      image.CorruptExtentBody(member_extents.back());
    }
    ChildServer server(image);
    if (mode != 0) {
      EXPECT_NE(server.Wait(), 0) << server.Log();
      continue;
    }
    EXPECT_EQ(server.Command({"ZCARD", "indexed"}), ":1");
    EXPECT_EQ(server.Command({"ZSCORE", "indexed", member}), "3.5");
    EXPECT_EQ(server.Command({"DBSIZE"}), ":1");
    EXPECT_EQ(server.Wait(true), 0) << server.Log();
    ChildServer recovered(image);
    EXPECT_EQ(recovered.Command({"ZSCORE", "indexed", member}), "3.5");
    EXPECT_EQ(recovered.Wait(true), 0) << recovered.Log();
  }
}

TEST(GroupedRecoveryE2e, RetainsSplitParentRetirementEvidence) {
  RecordImage image(64);
  auto group = SingleGroup();
  image.Group("hash", group, 1);
  auto retired = group;
  retired.retired_ = true;
  retired.value_.entries_.clear();
  image.Group("hash", retired, 2, 42);
  group.id_.bits_ = 1;
  group.id_.prefix_ =
      ComputeDigest("field", DigestSeed{}).value_ & (std::uint64_t{1} << 63);
  // Empty siblings remain part of the routing partition after a split.
  image.Group("hash", group, 2, 42);
  group.id_.prefix_ ^= std::uint64_t{1} << 63;
  group.value_.entries_.clear();
  image.Group("hash", group, 2, 42);
  image.Root(
      "hash",
      GroupedHashRoot{.incarnation_ = 17, .field_count_ = 1, .group_count_ = 2},
      2, 42);
  image.Commit(42);
  image.Finish();
  for (int boot = 0; boot != 3; ++boot) {
    ChildServer server(image, boot < 2);
    EXPECT_EQ(server.Command({"HLEN", "hash"}), ":1");
    EXPECT_EQ(server.Command({"DBSIZE"}), ":1");
    EXPECT_EQ(server.Command({"HGET", "hash", "field"}), std::string(128, 'v'));
    if (boot == 1)
      EXPECT_NE(server.Log().find("loaded shutdown checkpoint generation="),
                std::string::npos)
          << server.Log();
    EXPECT_EQ(server.Wait(true), 0) << server.Log();
    if (boot < 2)
      EXPECT_NE(server.Log().find("published shutdown checkpoint generation="),
                std::string::npos)
          << server.Log();
  }
}

TEST(GroupedRecoveryE2e, RejectsWrongLiveExtentOrdinalDuringAccounting) {
  // Ordinary external values are not loaded while choosing root winners.
  // A valid header checksum must not hide a mismatched manifest ordinal.
  RecordImage image;
  auto extents =
      image.GroupPayload("key", "value",
                         RecordHeader{.value_type_ = ValueType::kString,
                                      .external_ = true,
                                      .logical_size_ = 5,
                                      .mutation_sequence_ = 1});
  ASSERT_EQ(extents.size(), 1);
  image.Finish();
  image.ChangeExtentOrdinal(extents.front());
  ChildServer server(image);
  EXPECT_NE(server.Wait(), 0) << server.Log();
  EXPECT_NE(server.Log().find("live extent header does not match manifest"),
            std::string::npos)
      << server.Log();
}

TEST(GroupedRecoveryE2e, ValidatesOversizedGroupBeyondItsEnvelopeExtent) {
  RecordImage image;
  const auto extents =
      image.Group("hash", SingleGroup(9 * 1024 * 1024), 1, 0, true);
  ASSERT_EQ(extents.size(), 2);
  image.Root(
      "hash",
      GroupedHashRoot{.incarnation_ = 17, .field_count_ = 1, .group_count_ = 1},
      1);
  image.Finish();
  image.CorruptExtentBody(extents.back());
  ChildServer server(image);
  EXPECT_NE(server.Wait(), 0) << server.Log();
  EXPECT_NE(server.Log().find("checksum mismatch"), std::string::npos)
      << server.Log();
}

TEST(GroupedRecoveryE2e, RestoresOversizedGroupAcrossWorkerTopologyChange) {
  RecordImage image;
  const auto extents =
      image.Group("hash", SingleGroup(9 * 1024 * 1024), 1, 0, true);
  ASSERT_EQ(extents.size(), 2);
  image.Root(
      "hash",
      GroupedHashRoot{.incarnation_ = 17, .field_count_ = 1, .group_count_ = 1},
      1);
  image.Finish();
  ChildServer server(image);
  EXPECT_EQ(server.Command({"HLEN", "hash"}), ":1");
  EXPECT_EQ(server.Command({"DBSIZE"}), ":1");
  EXPECT_EQ(server.Command({"HGET", "hash", "field"}),
            std::string(9 * 1024 * 1024, 'v'));
}

TEST(GroupedRecoveryE2e, ObsoleteGroupDoesNotReadAlreadyReclaimedValueExtents) {
  RecordImage image;
  const auto obsolete =
      image.Group("hash", SingleGroup(9 * 1024 * 1024), 1, 0, true);
  image.Group("hash", SingleGroup(), 2);
  image.Root(
      "hash",
      GroupedHashRoot{.incarnation_ = 17, .field_count_ = 1, .group_count_ = 1},
      2);
  image.Finish();
  // Keep the obsolete group's checksummed manifest in the same still-live
  // records block, but make its old value extents truly absent from the scan
  // bitmap. Recovery must select the live group before reading value bodies.
  image.FreeExtents(obsolete);
  ChildServer server(image);
  EXPECT_EQ(server.Command({"HLEN", "hash"}), ":1");
  EXPECT_EQ(server.Command({"HGET", "hash", "field"}), std::string(128, 'v'));
}

TEST(GroupedRecoveryE2e, CheckpointDoesNotReactivateRetiredTransactionTail) {
  RecordImage image(64);
  const GroupedHashRoot root{
      .incarnation_ = 17, .field_count_ = 1, .group_count_ = 1};
  image.Group("hash", SingleGroup(), 1);
  image.Root("hash", root, 1);
  image.Root("hash", root, 1, 7);
  image.Commit(7);
  image.RetireTransactionBlock();
  image.Finish();
  {
    ChildServer server(image, true);
    ASSERT_EQ(server.Command({"HGET", "hash", "field"}), std::string(128, 'v'));
    ASSERT_EQ(server.Wait(true), 0) << server.Log();
    ASSERT_NE(server.Log().find("published shutdown checkpoint generation="),
              std::string::npos)
        << server.Log();
  }
  image.RestoreLegacyTransactionHeader();
  ChildServer recovered(image, true);
  EXPECT_EQ(recovered.Command({"HGET", "hash", "field"}),
            std::string(128, 'v'));
  EXPECT_EQ(recovered.Wait(true), 0) << recovered.Log();
  EXPECT_NE(recovered.Log().find("loaded shutdown checkpoint generation="),
            std::string::npos)
      << recovered.Log();
  // The legacy header must also be gone when startup ignores the optional
  // checkpoint and reconstructs authoritative records from scratch.
  ChildServer cold(image);
  EXPECT_EQ(cold.Command({"HGET", "hash", "field"}), std::string(128, 'v'));
  EXPECT_EQ(cold.Wait(true), 0) << cold.Log();
}

TEST(GroupedRecoveryE2e, CheckpointRestoresGroupedGraphAndExternalPayload) {
  grouped_e2e::ScopedEnvironment overflow("LAVIK_FAIL_READ_BUFFER_ALLOCATION",
                                          "1");
  RecordImage image(64);
  image.Group("hash", SingleGroup(9 * 1024 * 1024), 1, 0, true);
  image.Root(
      "hash",
      GroupedHashRoot{.incarnation_ = 17, .field_count_ = 1, .group_count_ = 1},
      1);
  image.Finish();
  {
    ChildServer server(image, true);
    ASSERT_EQ(server.Command({"HLEN", "hash"}), ":1");
    EXPECT_EQ(server.Wait(true), 0) << server.Log();
    EXPECT_NE(server.Log().find("published shutdown checkpoint generation="),
              std::string::npos)
        << server.Log();
  }
  ChildServer recovered(image, true);
  EXPECT_EQ(recovered.Command({"HLEN", "hash"}), ":1");
  EXPECT_NE(recovered.Log().find("loaded shutdown checkpoint generation="),
            std::string::npos)
      << recovered.Log();
  EXPECT_EQ(recovered.Command({"HGET", "hash", "field"}),
            std::string(9 * 1024 * 1024, 'v'));
}

// Reclaiming a tombstone removes it from the index, not from the disk. New
// writes after a checkpoint restart must still get sequences above it, or the
// next record scan prefers the tombstone and drops them.
TEST(GroupedRecoveryE2e, CheckpointKeepsSequencesAboveReclaimedTombstones) {
  RecordImage image(64);
  // Put the old value in its own block so defrag can retire it without
  // moving the later tombstone out of the checkpoint fixture.
  image.InlineValue("{k}", 1, 1);
  image.FinishBlock(BlockKind::kRecords);
  image.InlineValue("{k}neighbor", 2, 0);
  image.Tombstone("{k}", 3);
  image.Finish();
  const auto info = [](ChildServer& server, std::string_view field) {
    const std::string text = server.Command({"INFO"});
    const std::string name = std::string(field) + ":";
    const auto at = text.find(name);
    Check(at != std::string::npos, "missing INFO field");
    return std::stoull(text.substr(at + name.size()));
  };
  {
    ChildServer server(image, true);
    // A cold scan sees an expired value and rebuilds an unshielded
    // tombstone. The record still protects it until defrag resumes.
    ASSERT_EQ(
        server.Command({"CONFIG", "SET", "tomb-raider-interval-ms", "100"}),
        "+OK");
    const auto until = std::chrono::steady_clock::now() + 20s;
    while (info(server, "tomb_raider_rounds") == 0 &&
           std::chrono::steady_clock::now() < until) {
      std::this_thread::sleep_for(20ms);
    }
    ASSERT_GT(info(server, "tomb_raider_rounds"), 0u);
    ASSERT_EQ(info(server, "tomb_raider_reaped"), 0u);
    ASSERT_EQ(server.Command({"DEFRAG", "RESUME"}), "+OK");
    while (info(server, "tomb_raider_reaped") == 0 &&
           std::chrono::steady_clock::now() < until) {
      std::this_thread::sleep_for(20ms);
    }
    ASSERT_EQ(info(server, "tomb_raider_reaped"), 1u);
    ASSERT_EQ(server.Wait(true), 0) << server.Log();
  }
  {
    ChildServer server(image, true);
    ASSERT_EQ(server.Command({"SET", "{k}", "new"}), "+OK");
    ASSERT_NE(server.Log().find("loaded shutdown checkpoint generation="),
              std::string::npos)
        << server.Log();
    ASSERT_EQ(server.Command({"CONFIG", "SET", "shutdown-checkpoint", "no"}),
              "+OK");
    ASSERT_EQ(server.Wait(true), 0) << server.Log();
  }
  ChildServer scanned(image);
  EXPECT_EQ(scanned.Command({"GET", "{k}"}), "new");
  EXPECT_EQ(scanned.Command({"GET", "{k}neighbor"}), "v");
}

// Transaction ids also name object incarnations and revisions. The records of
// a deleted object keep its ids on disk, so a restart must not hand them out
// again even though no live object mentions them.
TEST(GroupedRecoveryE2e, CheckpointKeepsTransactionIdsOfDeletedObjects) {
  RecordImage image(64);
  image.Finish();
  const std::string value(12000, 'v');
  const auto allocated = [](ChildServer& server) {
    const std::string text = server.Command({"INFO", "everything"});
    constexpr std::string_view kField = "tx_ids_allocated:";
    const auto at = text.find(kField);
    Check(at != std::string::npos, "missing INFO field");
    return std::stoull(text.substr(at + kField.size()));
  };
  std::uint64_t before = 0;
  {
    ChildServer server(image, true);
    for (int i = 0; i < 8; ++i) {
      ASSERT_EQ(server.Command({"SET", "object", value}), "+OK");
    }
    ASSERT_EQ(server.Command({"DEL", "object"}), ":1");
    before = allocated(server);
    ASSERT_GE(before, 8u);
    ASSERT_EQ(server.Wait(true), 0) << server.Log();
  }
  ChildServer restored(image, true);
  EXPECT_GE(allocated(restored), before);
  EXPECT_NE(restored.Log().find("loaded shutdown checkpoint generation="),
            std::string::npos)
      << restored.Log();
}

TEST(GroupedRecoveryE2e, CheckpointAccountsForReassignedPhysicalOwners) {
  RecordImage image(128);
  image.Finish();
  const std::string value(24000, 'v');
  {
    ChildServer server(image, true);
    ASSERT_EQ(server.Command({"SET", "string", value}), "+OK");
    ASSERT_EQ(server.Command({"HSET", "hash", "field", value}), ":1");
    ASSERT_EQ(server.Wait(true), 0) << server.Log();
    ASSERT_NE(server.Log().find("published shutdown checkpoint generation="),
              std::string::npos)
        << server.Log();
  }
  image.ReassignForegroundBlockOwners();
  // Repeat once to also exercise publishing a checkpoint after the remap.
  for (int restart = 0; restart != 2; ++restart) {
    ChildServer recovered(image, true);
    EXPECT_EQ(recovered.Command({"GET", "string"}), value);
    EXPECT_NE(recovered.Log().find("loaded shutdown checkpoint generation="),
              std::string::npos)
        << recovered.Log();
    // A kernel may independently fall back from provided-buffer receive.
    // Only checkpoint recovery falling back to a record scan is a failure.
    EXPECT_EQ(recovered.Log().find("falling back to record scan"),
              std::string::npos)
        << recovered.Log();
    EXPECT_EQ(recovered.Command({"HGET", "hash", "field"}), value);
    EXPECT_EQ(recovered.Command({"SET", "string", value}), "+OK");
    EXPECT_EQ(recovered.Command({"HSET", "hash", "field", value}), ":0");
    EXPECT_EQ(recovered.Wait(true), 0) << recovered.Log();
  }
}

TEST(GroupedRecoveryE2e, CheckpointRestoresAllGroupedTypesWithIndirectKeys) {
  grouped_e2e::ScopedEnvironment overflow("LAVIK_FAIL_READ_BUFFER_ALLOCATION",
                                          "1");
  RecordImage image(128);
  image.Finish();
  const std::string prefix(3000, 'k');
  const std::string value(24000, 'v');
  const std::string hash = prefix + "hash";
  const std::string set = prefix + "set";
  const std::string list = prefix + "list";
  const std::string zset = prefix + "zset";
  const std::string stream = prefix + "stream";
  const std::string string = prefix + "string";
  // This key alone crosses a checkpoint stream chunk and uses key extents.
  const std::string huge_key(9 * 1024 * 1024, 'K');
  std::vector<std::pair<std::string, std::string>> dumps;
  {
    ChildServer server(image, true);
    ASSERT_EQ(server.Command({"SET", string, value}), "+OK");
    ASSERT_EQ(server.Command({"HSET", hash, "f", value}), ":1");
    ASSERT_EQ(server.Command({"SADD", set, value}), ":1");
    ASSERT_EQ(server.Command({"RPUSH", list, value, "tail"}), ":2");
    ASSERT_EQ(server.Command({"ZADD", zset, "1", value, "2", "tail"}), ":2");
    ASSERT_EQ(server.Command({"XADD", stream, "1-0", "f", value}), "1-0");
    ASSERT_EQ(server.Command({"SET", huge_key, "huge-key-value"}), "+OK");
    // An obsolete user record still holds a UUID dependency after deletion.
    ASSERT_EQ(server.Command({"SET", prefix + "deleted", "old"}), "+OK");
    ASSERT_EQ(server.Command({"DEL", prefix + "deleted"}), ":1");
    for (const auto& key : {hash, set, list, zset, stream, string})
      dumps.emplace_back(key, server.Command({"DUMP", key}));
    EXPECT_EQ(server.Wait(true), 0) << server.Log();
    ASSERT_NE(server.Log().find("published shutdown checkpoint generation="),
              std::string::npos)
        << server.Log();
  }
  {
    ChildServer server(image, true);
    EXPECT_EQ(server.Command({"GET", huge_key}), "huge-key-value");
    ASSERT_NE(server.Log().find("loaded shutdown checkpoint generation="),
              std::string::npos)
        << server.Log();
    for (const auto& [key, dump] : dumps)
      EXPECT_EQ(server.Command({"DUMP", key}), dump);
    EXPECT_EQ(server.Command({"ZSCORE", zset, value}), "1");
    EXPECT_EQ(server.Command({"ZRANK", zset, "tail"}), ":1");
    EXPECT_EQ(server.Command({"LINDEX", list, "0"}), value);
    EXPECT_EQ(server.Command({"EXISTS", prefix + "deleted"}), ":0");
    // Exercise restored directory publication and physical accounting, then
    // write another checkpoint before falling back to authoritative scanning.
    EXPECT_EQ(server.Command({"ZADD", zset, "3", value}), ":0");
    EXPECT_EQ(server.Command({"HSET", hash, "g", "new"}), ":1");
    EXPECT_EQ(server.Command({"XADD", stream, "2-0", "g", "new"}), "2-0");
    EXPECT_EQ(server.Command({"LPOP", list}), value);
    EXPECT_EQ(server.Command({"SETRANGE", string, "9000", "changed"}),
              ":24000");
    EXPECT_EQ(server.Wait(true), 0) << server.Log();
    ASSERT_NE(server.Log().find("published shutdown checkpoint generation="),
              std::string::npos)
        << server.Log();
  }
  {
    ChildServer server(image, true);
    EXPECT_EQ(server.Command({"ZSCORE", zset, value}), "3");
    ASSERT_NE(server.Log().find("loaded shutdown checkpoint generation="),
              std::string::npos)
        << server.Log();
    EXPECT_EQ(server.Command({"HGET", hash, "g"}), "new");
    EXPECT_EQ(server.Command({"XLEN", stream}), ":2");
    EXPECT_EQ(server.Command({"LINDEX", list, "0"}), "tail");
    EXPECT_EQ(server.Command({"GETRANGE", string, "9000", "9006"}), "changed");
    EXPECT_EQ(server.Command({"CONFIG", "SET", "shutdown-checkpoint", "no"}),
              "+OK");
    EXPECT_EQ(server.Wait(true), 0) << server.Log();
  }
  ChildServer cold(image);
  EXPECT_EQ(cold.Command({"ZSCORE", zset, value}), "3");
  EXPECT_EQ(cold.Command({"GET", huge_key}), "huge-key-value");
  EXPECT_EQ(cold.Command({"HGET", hash, "g"}), "new");
  EXPECT_EQ(cold.Command({"EXISTS", prefix + "deleted"}), ":0");
}

TEST(GroupedRecoveryE2e,
     CorruptObjectCheckpointFallsBackWithIndirectDependencies) {
  grouped_e2e::ScopedEnvironment overflow("LAVIK_FAIL_READ_BUFFER_ALLOCATION",
                                          "1");
  RecordImage image(128);
  image.Finish();
  const std::string key(3000, 'k');
  const std::string huge_key(9 * 1024 * 1024, 'K');
  const std::string value(24000, 'v');
  {
    ChildServer server(image, true);
    ASSERT_EQ(server.Command({"SET", "inline", "plain"}), "+OK");
    ASSERT_EQ(server.Command({"HSET", key, "field", value}), ":1");
    ASSERT_EQ(server.Command({"SET", huge_key, "large-key"}), "+OK");
    ASSERT_EQ(server.Command({"SET", key + "deleted", "old"}), "+OK");
    ASSERT_EQ(server.Command({"DEL", key + "deleted"}), ":1");
    EXPECT_EQ(server.Wait(true), 0) << server.Log();
    ASSERT_NE(server.Log().find("published shutdown checkpoint generation="),
              std::string::npos)
        << server.Log();
  }
  image.CorruptLastCheckpointObjectChunk();
  ChildServer recovered(image, true);
  EXPECT_EQ(recovered.Command({"GET", "inline"}), "plain");
  EXPECT_NE(recovered.Log().find("falling back to record scan"),
            std::string::npos)
      << recovered.Log();
  EXPECT_EQ(recovered.Command({"HGET", key, "field"}), value);
  EXPECT_EQ(recovered.Command({"GET", huge_key}), "large-key");
  EXPECT_EQ(recovered.Command({"DBSIZE"}), ":3");
  EXPECT_EQ(recovered.Command({"EXISTS", key + "deleted"}), ":0");
}

TEST(GroupedRecoveryE2e, FailedCheckpointPrefetchDrainsBeforeRecoveryReuse) {
#if !LAVIK_FAULTS_ENABLED
  GTEST_SKIP() << "requires prefetch submission failure injection";
#endif
  grouped_e2e::ScopedEnvironment overflow("LAVIK_FAIL_READ_BUFFER_ALLOCATION",
                                          "1");
  for (const auto phase : {"discovery", "body"}) {
    SCOPED_TRACE(phase);
    RecordImage image(128);
    image.Finish();
    const std::string key(9 * 1024 * 1024, 'K');
    {
      ChildServer server(image, true);
      ASSERT_EQ(server.Command({"SET", "inline", "value"}), "+OK");
      ASSERT_EQ(server.Command({"SET", key, "key-extents"}), "+OK");
      ASSERT_EQ(server.Command({"HSET", "hash", "field", "payload"}), ":1");
      ASSERT_EQ(server.Wait(true), 0) << server.Log();
      ASSERT_NE(server.Log().find("published shutdown checkpoint generation="),
                std::string::npos)
          << server.Log();
    }
    {
      // Abandon the slot before its payload completes. A fallback scan sees
      // a valid checkpoint header and cannot rediscover the payload error.
      grouped_e2e::ScopedEnvironment fail(
          "LAVIK_FAIL_CHECKPOINT_PREFETCH_AFTER_SUBMIT", phase);
      grouped_e2e::ScopedEnvironment read_error(
          std::string_view(phase) == "discovery"
              ? "LAVIK_FAIL_CHECKPOINT_PREFIX_READ"
              : "LAVIK_FAIL_CHECKPOINT_BODY_READ",
          "1");
      ChildServer recovered(image, true);
      EXPECT_EQ(recovered.Command({"GET", "inline"}), "value");
      EXPECT_EQ(recovered.Command({"GET", key}), "key-extents");
      EXPECT_EQ(recovered.Command({"HGET", "hash", "field"}), "payload");
      EXPECT_NE(recovered.Log().find(std::string("injected checkpoint ") +
                                     phase + " failure after read submission"),
                std::string::npos)
          << recovered.Log();
      EXPECT_NE(recovered.Log().find("falling back to record scan"),
                std::string::npos)
          << recovered.Log();
      EXPECT_NE(recovered.Command({"INFO", "stats"})
                    .find("storage_quarantined_blocks:1\r\n"),
                std::string::npos)
          << recovered.Log();
      ASSERT_EQ(recovered.Wait(true), 0) << recovered.Log();
    }
    ChildServer restarted(image, true);
    EXPECT_EQ(restarted.Command({"GET", key}), "key-extents");
    EXPECT_NE(restarted.Log().find("loaded shutdown checkpoint generation="),
              std::string::npos)
        << restarted.Log();
  }
}

// The record scan would hand a checkpoint block with a bad sector to new
// values, because it reads only the header of the block.
TEST(GroupedRecoveryE2e, UnreadableCheckpointBlockIsNotReused) {
#if !LAVIK_FAULTS_ENABLED
  GTEST_SKIP() << "requires checkpoint read failure injection";
#endif
  // The quarantine of a device this small holds one block.
  RecordImage image(128);
  image.Finish();
  {
    ChildServer server(image, true);
    ASSERT_EQ(server.Command({"SET", "key", "value"}), "+OK");
    ASSERT_EQ(server.Wait(true), 0) << server.Log();
  }
  {
    grouped_e2e::ScopedEnvironment fail("LAVIK_FAIL_CHECKPOINT_BODY_READ", "1");
    ChildServer recovered(image, true);
    EXPECT_EQ(recovered.Command({"GET", "key"}), "value");
    EXPECT_NE(recovered.Log().find("falling back to record scan"),
              std::string::npos)
        << recovered.Log();
    EXPECT_NE(recovered.Command({"INFO", "stats"})
                  .find("storage_quarantined_blocks:1\r\n"),
              std::string::npos)
        << recovered.Log();
    EXPECT_EQ(recovered.Command({"SET", "key", "changed"}), "+OK");
    ASSERT_EQ(recovered.Wait(true), 0) << recovered.Log();
  }
  ChildServer restarted(image, true);
  EXPECT_EQ(restarted.Command({"GET", "key"}), "changed");
}

TEST(GroupedRecoveryE2e, FailedUuidReplayLeavesOrdinaryRecordsRecoverable) {
#if !LAVIK_FAULTS_ENABLED
  GTEST_SKIP() << "requires prefetch submission failure injection";
#endif
  RecordImage image(64);
  image.Finish();
  const std::string key(3000, 'k');
  {
    ChildServer server(image, true);
    ASSERT_EQ(server.Command({"SET", key, "value"}), "+OK");
    ASSERT_EQ(server.Wait(true), 0) << server.Log();
  }
  {
    // The snapshot is already accepted when UUID replay starts. Fail closed
    // and leave the consumed generation unusable on the next boot.
    grouped_e2e::ScopedEnvironment fail(
        "LAVIK_FAIL_CHECKPOINT_PREFETCH_AFTER_SUBMIT", "references");
    ChildServer failed(image, true);
    EXPECT_NE(failed.Wait(), 0) << failed.Log();
    EXPECT_NE(failed.Log().find("injected checkpoint UUID replay failure"),
              std::string::npos)
        << failed.Log();
  }
  ChildServer restarted(image, true);
  EXPECT_EQ(restarted.Command({"GET", key}), "value");
  EXPECT_EQ(restarted.Log().find("loaded shutdown checkpoint generation="),
            std::string::npos)
      << restarted.Log();
}

TEST(GroupedRecoveryE2e, FlushDbDetachesAndRetiresTheCompleteGraph) {
  for (const auto mode : {"SYNC", "ASYNC"}) {
    SCOPED_TRACE(mode);
    RecordImage image;
    image.Group("hash", SingleGroup(9 * 1024 * 1024), 1, 0, true);
    image.Root("hash",
               GroupedHashRoot{
                   .incarnation_ = 17, .field_count_ = 1, .group_count_ = 1},
               1);
    image.Finish();
    {
      ChildServer server(image);
      ASSERT_EQ(server.Command({"HLEN", "hash"}), ":1");
      EXPECT_EQ(server.Command({"FLUSHDB", mode}), "+OK");
      EXPECT_EQ(server.Command({"DBSIZE"}), ":0");
      EXPECT_EQ(server.Wait(true), 0) << server.Log();
    }
    ChildServer recovered(image);
    EXPECT_EQ(recovered.Command({"DBSIZE"}), ":0");
    EXPECT_EQ(recovered.Command({"HGET", "hash", "field"}), "$-1");
  }
}

TEST(GroupedRecoveryE2e, AuxiliaryAndRootGcCrashKeepTheDurableGraph) {
#if defined(NDEBUG) && !LAVIK_TEST_FAULTS_AVAILABLE
  GTEST_SKIP() << "requires Debug or the explicitly test-instrumented module";
#else
  for (const auto point :
       {"hash-group-defrag-copy-staged", "hash-defrag-copy-staged",
        "defrag-source-retired"}) {
    SCOPED_TRACE(point);
    RecordImage image;
    // Obsolete inline snapshots make this ordinary records block less than
    // half live. Its surviving group is extent-backed and its root shares
    // the same source, so both independent relocation paths must run.
    for (std::uint64_t sequence = 1; sequence < 4; ++sequence) {
      image.Group("hash", SingleGroup(), sequence);
    }
    auto retired = SingleGroup();
    retired.retired_ = true;
    retired.value_.entries_.clear();
    image.Group("hash", retired, 4);
    auto leaf = SingleGroup(9 * 1024 * 1024);
    leaf.id_.bits_ = 1;
    leaf.id_.prefix_ =
        ComputeDigest("field", DigestSeed{}).value_ & (std::uint64_t{1} << 63);
    image.Group("hash", leaf, 4, 0, true);
    leaf.id_.prefix_ ^= std::uint64_t{1} << 63;
    leaf.value_.entries_.clear();
    image.Group("hash", leaf, 4);
    image.Root("hash",
               GroupedHashRoot{
                   .incarnation_ = 17, .field_count_ = 1, .group_count_ = 2},
               4);
    image.Finish();
    {
      ChildServer server(image, false, point, true);
      EXPECT_EQ(server.Wait(), 86) << server.Log();
    }
    ChildServer recovered(image);
    EXPECT_EQ(recovered.Command({"HLEN", "hash"}), ":1");
    EXPECT_EQ(recovered.Command({"HGET", "hash", "field"}),
              std::string(9 * 1024 * 1024, 'v'));
  }
#endif
}
TEST(GroupedRecoveryE2e, CommandBatchCrashNeverPublishesWithoutOuterDecision) {
#if defined(NDEBUG) && !LAVIK_TEST_FAULTS_AVAILABLE
  GTEST_SKIP() << "requires grouped command decision crash points";
#else
  for (const auto point :
       {"group-batch-before-root", "group-root-staged-before-batch-decision",
        "group-batch-queued-before-outer-decision",
        "group-batch-durable-before-outer-decision"}) {
    SCOPED_TRACE(point);
    RecordImage image;
    image.Group("hash", SingleGroup(), 1);
    image.Root("hash",
               GroupedHashRoot{
                   .incarnation_ = 17, .field_count_ = 1, .group_count_ = 1},
               1);
    image.Finish();
    {
      ChildServer server(image, false, point);
      ASSERT_EQ(server.Command({"HLEN", "hash"}), ":1");
      // EVAL supplies an outer atomic transaction; the command's independent
      // decision alone must never authorize its data after restart. The
      // updated page stays above the compact threshold so the grouped command
      // decision hook runs.
      EXPECT_THROW(server.Command({"EVAL",
                                   "return redis.call('HSET',KEYS[1],"
                                   "'field',ARGV[1],'added','new')",
                                   "1", "hash", std::string(9 * 1024, 'c')}),
                   std::runtime_error);
      EXPECT_EQ(server.Wait(), 86) << server.Log();
    }
    ChildServer recovered(image);
    EXPECT_EQ(recovered.Command({"HLEN", "hash"}), ":1");
    EXPECT_EQ(recovered.Command({"HGET", "hash", "field"}),
              std::string(128, 'v'));
    EXPECT_EQ(recovered.Command({"HGET", "hash", "added"}), "$-1");
  }
#endif
}

TEST(GroupedRecoveryE2e, FailedPostRootBatchPoisonsOuterCommit) {
#if defined(NDEBUG) && !LAVIK_TEST_FAULTS_AVAILABLE
  GTEST_SKIP() << "requires grouped command decision failure injection";
#else
  RecordImage image;
  image.Group("hash", SingleGroup(), 1);
  image.Root(
      "hash",
      GroupedHashRoot{.incarnation_ = 17, .field_count_ = 1, .group_count_ = 1},
      1);
  image.Finish();
  {
    ChildServer server(image, false, {}, false, false, "hash");
    ASSERT_EQ(server.Command({"HLEN", "hash"}), ":1");
    // Catch the command error deliberately: script success cannot rescue a
    // failed batch after its root has been staged. The guard participates in
    // the same outer transaction and must not become durable either.
    const auto response = server.Command(
        {"EVAL",
         "redis.call('SET',KEYS[2],'attempted'); "
         "redis.pcall('HSET',KEYS[1],'field',ARGV[1],'added','new'); "
         "return 1",
         "2", "hash", "guard", std::string(9 * 1024, 'c')});
    EXPECT_TRUE(response.starts_with('-')) << response;
    EXPECT_EQ(server.Command({"SET", "hash", "must-fail"}).front(), '-');
    // Failed roots remain installed until restart/rollback, but even metadata
    // must not expose their tentative type, expiry or existence. Exercise all
    // command dispatch forms, not just the storage loader's direct API.
    grouped_e2e::Client metadata(server.port());
    for (const auto* command : {"TYPE", "TTL", "PTTL", "EXPIRETIME",
                                "PEXPIRETIME", "EXISTS", "TOUCH"}) {
      auto reply = metadata.Command({command, "hash"});
      EXPECT_EQ(reply.kind_, '-') << command << ": " << reply.text_;
    }
    auto duplicate = metadata.Command({"EXISTS", "absent", "hash", "hash"});
    EXPECT_EQ(duplicate.kind_, '-') << duplicate.text_;
    ASSERT_EQ(metadata.Command({"MULTI"}).text_, "OK");
    for (const auto* command : {"TYPE", "TTL", "PTTL", "EXISTS"})
      ASSERT_EQ(metadata.Command({command, "hash"}).text_, "QUEUED");
    auto executed = metadata.Command({"EXEC"});
    ASSERT_EQ(executed.kind_, '*') << executed.text_;
    ASSERT_EQ(executed.items_.size(), 4);
    for (const auto& reply : executed.items_)
      EXPECT_EQ(reply.kind_, '-') << reply.text_;
    auto scripted = metadata.Command(
        {"EVAL",
         "local n=0; for _,cmd in ipairs({'TYPE','TTL','PTTL','EXISTS'}) do "
         "local r=redis.pcall(cmd,KEYS[1]); "
         "if type(r)=='table' and r.err then n=n+1 end end; return n",
         "1", "hash"});
    EXPECT_EQ(scripted.kind_, ':') << scripted.text_;
    EXPECT_EQ(scripted.text_, "4");
  }
  ChildServer recovered(image);
  EXPECT_EQ(recovered.Command({"HLEN", "hash"}), ":1");
  EXPECT_EQ(recovered.Command({"HGET", "hash", "field"}),
            std::string(128, 'v'));
  EXPECT_EQ(recovered.Command({"EXISTS", "guard"}), ":0");
#endif
}

TEST(GroupedRecoveryE2e, FailedMultiKeyOverwriteRestoresTheGroupedGraph) {
#if defined(NDEBUG) && !LAVIK_TEST_FAULTS_AVAILABLE
  GTEST_SKIP() << "requires transaction write failure injection";
#else
  for (const bool script : {false, true}) {
    SCOPED_TRACE(script);
    RecordImage image;
    image.Group("hash{undo}", SingleGroup(9 * 1024 * 1024), 1, 0, true);
    image.Root("hash{undo}",
               GroupedHashRoot{
                   .incarnation_ = 17, .field_count_ = 1, .group_count_ = 1},
               1);
    image.Finish();
    {
      ChildServer server(image, true, {}, false, false, {}, "fail{undo}");
      ASSERT_EQ(server.Command({"HLEN", "hash{undo}"}), ":1");
      if (script) {
        // The script catches MSET's failure and commits a subsequent command.
        // Recovery must see the durable compensation, not the staged String
        // that briefly replaced the grouped root inside the failed MSET.
        EXPECT_EQ(server.Command(
                      {"EVAL",
                       "redis.pcall('MSET',KEYS[1],'replacement',KEYS[2],'x'); "
                       "redis.call('SET',KEYS[3],'committed'); return 1",
                       "3", "hash{undo}", "fail{undo}", "guard{undo}"}),
                  ":1");
      } else {
        EXPECT_TRUE(server
                        .Command({"MSET", "hash{undo}", "replacement",
                                  "fail{undo}", "x"})
                        .starts_with('-'));
      }
      EXPECT_EQ(server.Command({"HLEN", "hash{undo}"}), ":1");
      EXPECT_TRUE(server.Command({"HGET", "hash{undo}", "field"}) ==
                  std::string(9 * 1024 * 1024, 'v'));
      EXPECT_EQ(server.Wait(true), 0) << server.Log();
    }
    ChildServer recovered(image);
    EXPECT_TRUE(recovered.Command({"HGET", "hash{undo}", "field"}) ==
                std::string(9 * 1024 * 1024, 'v'));
    EXPECT_EQ(recovered.Command({"EXISTS", "fail{undo}"}), ":0");
    EXPECT_EQ(recovered.Command({"EXISTS", "guard{undo}"}),
              script ? ":1" : ":0");
  }
#endif
}

TEST(GroupedRecoveryE2e, SameCommandRootsUseRevisionBeforePhysicalLsn) {
  RecordImage image;
  auto group = SingleGroup();
  image.Group("hash", group, 10);
  group.value_.entries_[0].value_ = "new-revision";
  image.Group("hash", group, 20);
  image.Root("hash",
             GroupedHashRoot{.incarnation_ = 17,
                             .field_count_ = 1,
                             .group_count_ = 1,
                             .revision_ = 20},
             10);
  // This physical copy of the older root has a larger LSN. Both roots came
  // from one replay command envelope, but only R20 authorizes its new group.
  image.Root("hash",
             GroupedHashRoot{.incarnation_ = 17,
                             .field_count_ = 1,
                             .group_count_ = 1,
                             .revision_ = 10},
             10);
  image.Finish();
  {
    ChildServer server(image, true);
    EXPECT_EQ(server.Command({"HGET", "hash", "field"}), "new-revision");
    // No transaction tags survived in this image. A subsequent real mutation
    // still needs a globally fresh R; startup must seed its id watermark from
    // the selected root and auxiliary metadata rather than tags alone.
    EXPECT_EQ(server.Command({"HSET", "hash", "field", "after-restart"}), ":0");
    EXPECT_EQ(server.Wait(true), 0) << server.Log();
  }
  ChildServer recovered(image);
  EXPECT_EQ(recovered.Command({"HGET", "hash", "field"}), "after-restart");
}

TEST(GroupedRecoveryE2e, RevisionOrderAndAllocatorFloorAreIndependentOfTxids) {
  RecordImage image;
  constexpr std::uint64_t revision = std::uint64_t{1} << 40;
  auto group = SingleGroup();
  group.value_.entries_[0].value_.assign(20 * 1024, 'a');
  image.Group("hash", group, revision, 80);
  auto root = GroupedHashRoot{.incarnation_ = group.incarnation_,
                              .field_count_ = 1,
                              .group_count_ = 1,
                              .revision_ = revision};
  // An earlier-allocated transaction can prepare later and publish a newer
  // revision. Neither its lower txid nor the older root's later physical copy
  // may reverse that order, even within one replay command sequence.
  group.value_.entries_[0].value_.assign(20 * 1024, 'b');
  image.Group("hash", group, revision + 1, 70);
  auto newer = root;
  newer.revision_ = revision + 1;
  image.Root("hash", newer, 10, 70);
  image.Root("hash", root, 10, 80);
  image.Commit(80);
  image.Commit(70);
  image.Finish();
  {
    ChildServer server(image, true);
    EXPECT_EQ(server.Command({"HGET", "hash", "field"}),
              std::string(20 * 1024, 'b'));
    // This stays grouped. A counter seeded from transaction IDs alone would
    // allocate a stale revision and reject the mutation.
    EXPECT_EQ(
        server.Command({"HSET", "hash", "field", std::string(20 * 1024, 'c')}),
        ":0");
    EXPECT_EQ(server.Wait(true), 0) << server.Log();
  }
  {
    ChildServer checkpoint(image, true);
    EXPECT_EQ(checkpoint.Command({"HGET", "hash", "field"}),
              std::string(20 * 1024, 'c'));
    EXPECT_EQ(checkpoint.Command(
                  {"HSET", "hash", "field", std::string(20 * 1024, 'd')}),
              ":0");
    EXPECT_EQ(checkpoint.Wait(true), 0) << checkpoint.Log();
  }
  ChildServer recovered(image);
  EXPECT_EQ(recovered.Command({"HGET", "hash", "field"}),
            std::string(20 * 1024, 'd'));
}

TEST(GroupedRecoveryE2e,
     PublicationLsnFollowsGcDuringForegroundAllocationWait) {
#if defined(NDEBUG) && !LAVIK_TEST_FAULTS_AVAILABLE
  GTEST_SKIP() << "requires deterministic record publication pause";
#else
  RecordImage image;
  for (std::uint64_t sequence = 1; sequence <= 7; ++sequence) {
    image.Group("hash", SingleGroup(), sequence);
  }
  image.Root(
      "hash",
      GroupedHashRoot{.incarnation_ = 17, .field_count_ = 1, .group_count_ = 1},
      7);
  image.Finish();
  ChildServer server(image, false, {}, false, false, {}, {}, "hash");
  ASSERT_EQ(server.Command({"HLEN", "hash"}), ":1");
  auto foreground = std::async(std::launch::async, [&] {
    // Keep the client connected through both log waits and the write pause.
    return server.Command({"SET", "hash", "compact-after-gc"},
                          /*startup_timeout=*/20s, /*receive_timeout=*/60s);
  });
  ASSERT_TRUE(server.WaitForLog("record write publication pause armed"));
  ASSERT_EQ(server.Command({"CONFIG", "SET", "defrag-paused", "no"}), "+OK");
  constexpr std::string_view hash_prefix =
      "record publication test type=5 lsn=";
  const bool relocated = server.WaitForLog(hash_prefix);
  server.ReleaseRecordWrite();
  EXPECT_TRUE(relocated);
  EXPECT_EQ(foreground.get(), "+OK");
  EXPECT_EQ(server.Command({"GET", "hash"}), "compact-after-gc");
  const auto log = server.Log();
  constexpr std::string_view string_prefix =
      "record publication test type=1 lsn=";
  const auto hash_position = log.find(hash_prefix);
  const auto string_position = log.find(string_prefix);
  ASSERT_NE(hash_position, std::string::npos) << log;
  ASSERT_NE(string_position, std::string::npos) << log;
  const auto hash_lsn =
      std::stoull(log.substr(hash_position + hash_prefix.size()));
  const auto string_lsn =
      std::stoull(log.substr(string_position + string_prefix.size()));
  EXPECT_LT(hash_position, string_position);
  EXPECT_LT(hash_lsn, string_lsn);
  EXPECT_EQ(server.Wait(true), 0) << server.Log();
#endif
}

TEST(GroupedRecoveryE2e, TaggedRootDependencyPinsCrossRecoveredPhysicalOwners) {
#if defined(NDEBUG) && !LAVIK_TEST_FAULTS_AVAILABLE
  GTEST_SKIP() << "requires deterministic root dependency pause";
#else
  for (const bool metadata_only : {true, false}) {
    SCOPED_TRACE(metadata_only);
    RecordImage image;
    const std::string key = "hash{bar}";
    ASSERT_EQ(RedisSlot(key) % 2, 1);
    image.Group(key, SingleGroup(), 1, 41);
    image.Root(key,
               GroupedHashRoot{
                   .incarnation_ = 17, .field_count_ = 1, .group_count_ = 1},
               1, 41);
    image.Commit(41);
    image.Finish();
    {
      ChildServer server(image, false, {}, false, false, {}, {}, {}, key);
      ASSERT_EQ(
          server.Command({"CONFIG", "SET", "tx-cleaner-cooldown-ms", "0"}),
          "+OK");
      auto mutation = std::async(std::launch::async, [&] {
        return metadata_only ? server.Command({"PEXPIRE", key, "120000"})
                             : server.Command({"MSET", key, "replacement",
                                               "guard{bar}", "value"});
      });
      // The fixture's old-layout record block is redistributed to physical
      // owner 0, while this key is served by worker 1. The server hook checks
      // the exact root identity in the admitted pin guard, not merely whether
      // another changed group happened to pin the same source block.
      ASSERT_TRUE(server.WaitForLog(
          "group root dependency pause owner=0 key-owner=1 pinned=1",
          &mutation))
          << server.Log() << "\nmutation result: "
          << (mutation.wait_for(0s) == std::future_status::ready
                  ? mutation.get()
                  : "still pending");
      ASSERT_EQ(
          server.Command({"CONFIG", "SET", "tx-cleaner-cooldown-ms", "1"}),
          "+OK");
      EXPECT_EQ(mutation.get(), metadata_only ? ":1" : "+OK");
      bool cleaner_ran = false;
      for (unsigned attempt = 0; attempt < 100; ++attempt) {
        const auto stats = server.Command({"INFO", "STATS"});
        constexpr std::string_view prefix = "tx_cleaner_rounds:";
        const auto position = stats.find(prefix);
        if (position != std::string::npos &&
            std::stoull(stats.substr(position + prefix.size())) != 0) {
          cleaner_ran = true;
          break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
      }
      EXPECT_TRUE(cleaner_ran);
      EXPECT_EQ(server.Wait(true), 0) << server.Log();
    }
    ChildServer recovered(image);
    EXPECT_EQ(metadata_only ? recovered.Command({"HGET", key, "field"})
                            : recovered.Command({"GET", key}),
              metadata_only ? std::string(128, 'v') : "replacement");
    if (metadata_only)
      EXPECT_GT(std::stoll(recovered.Command({"PTTL", key}).substr(1)), 0);
  }
#endif
}

TEST(GroupedRecoveryE2e, FailedOverwriteReleasesTaggedRootOnItsPhysicalOwner) {
#if defined(NDEBUG) && !LAVIK_TEST_FAULTS_AVAILABLE
  GTEST_SKIP() << "requires transaction failure and exact root pin hook";
#else
  RecordImage image;
  const std::string key = "hash{bar}";
  image.Group(key, SingleGroup(), 1, 41);
  image.Root(
      key,
      GroupedHashRoot{.incarnation_ = 17, .field_count_ = 1, .group_count_ = 1},
      1, 41);
  image.Commit(41);
  image.Finish();
  {
    ChildServer server(image, false, {}, false, false, {}, "guard{bar}", {},
                       key);
    ASSERT_EQ(server.Command({"CONFIG", "SET", "tx-cleaner-cooldown-ms", "0"}),
              "+OK");
    auto mutation = std::async(std::launch::async, [&] {
      return server.Command(
          {"MSET", key, "replacement", "guard{bar}", "value"});
    });
    ASSERT_TRUE(server.WaitForLog(
        "group root dependency pause owner=0 key-owner=1 pinned=1", &mutation))
        << server.Log() << "\nmutation result: "
        << (mutation.wait_for(0s) == std::future_status::ready
                ? mutation.get()
                : "still pending");
    // Keep cleaner stopped until rollback has released the actual old-owner
    // pin. Otherwise promotion during the pause could turn the predecessor
    // into an untagged local copy and conceal a wrong-owner unpin bug.
    EXPECT_TRUE(mutation.get().starts_with("-ERR"));
    EXPECT_EQ(server.Command({"HGET", key, "field"}), std::string(128, 'v'));
    ASSERT_EQ(server.Command({"CONFIG", "SET", "tx-cleaner-cooldown-ms", "1"}),
              "+OK");
    EXPECT_EQ(server.Wait(true), 0) << server.Log();
    EXPECT_EQ(server.Log().find("transaction blocks did not quiesce"),
              std::string::npos)
        << server.Log();
  }
  ChildServer recovered(image);
  EXPECT_EQ(recovered.Command({"HGET", key, "field"}), std::string(128, 'v'));
  EXPECT_EQ(recovered.Command({"EXISTS", "guard{bar}"}), ":0");
#endif
}

TEST(GroupedRecoveryE2e, OrderedRetirementSkipsFreedObsoletePageExtents) {
  for (const auto kind :
       {OrderedCollectionKind::kList, OrderedCollectionKind::kSortedSet}) {
    SCOPED_TRACE(static_cast<unsigned>(kind));
    RecordImage image(64);
    OrderedGroupSnapshot page{
        .kind_ = kind,
        .incarnation_ = 17,
        .id_ = 1,
        .entries_ = {
            {.value_ = std::string(9 * 1024 * 1024, 'v'),
             .score_ = kind == OrderedCollectionKind::kList ? 0.0 : 1.0}}};
    const auto obsolete = image.OrderedGroup("ordered", page, 1, 0, true);
    page.retired_ = true;
    page.entries_.clear();
    image.OrderedGroup("ordered", page, 2, 41, false, 91);
    page.id_ = 2;
    page.retired_ = false;
    page.entries_.push_back(
        {.value_ = "new",
         .score_ = kind == OrderedCollectionKind::kList ? 0.0 : 1.0});
    image.OrderedGroup("ordered", page, 2, 41, false, 91);
    // Its outer transaction commits, but this command's batch does not.
    // The later root must inherit R2, not the failed R3 page contents.
    page.entries_[0].value_ = "failed";
    image.OrderedGroup("ordered", page, 3, 42, false, 92);
    image.OrderedRoot("ordered",
                      OrderedCollectionRoot{.kind_ = kind,
                                            .incarnation_ = 17,
                                            .item_count_ = 1,
                                            .first_group_ = 2,
                                            .last_group_ = 2,
                                            .next_group_id_ = 3,
                                            .group_count_ = 1,
                                            .revision_ = 4},
                      4, 42, 0, std::array{OrderedCollectionEntry{"new", 1.0}});
    image.Commit(41);
    image.Commit(91);
    image.Commit(42);
    image.Finish();
    image.FreeExtents(obsolete);
    for (int boot = 0; boot != 3; ++boot) {
      ChildServer server(image, boot < 2);
      if (kind == OrderedCollectionKind::kList) {
        EXPECT_EQ(server.Command({"LLEN", "ordered"}), ":1");
        EXPECT_EQ(server.Command({"LINDEX", "ordered", "0"}), "new");
      } else {
        EXPECT_EQ(server.Command({"ZCARD", "ordered"}), ":1");
        EXPECT_EQ(server.Command({"ZSCORE", "ordered", "new"}), "1");
      }
      if (boot == 1)
        EXPECT_NE(server.Log().find("loaded shutdown checkpoint generation="),
                  std::string::npos)
            << server.Log();
      EXPECT_EQ(server.Wait(true), 0) << server.Log();
      if (boot < 2)
        EXPECT_NE(
            server.Log().find("published shutdown checkpoint generation="),
            std::string::npos)
            << server.Log();
    }
  }
}

TEST(GroupedRecoveryE2e, OrderedOversizedItemChecksEveryLiveExtent) {
  for (const auto kind :
       {OrderedCollectionKind::kList, OrderedCollectionKind::kSortedSet}) {
    for (const bool corrupt : {false, true}) {
      SCOPED_TRACE(static_cast<unsigned>(kind));
      SCOPED_TRACE(corrupt);
      RecordImage image;
      const std::string item(9 * 1024 * 1024, 'v');
      OrderedGroupSnapshot page{
          .kind_ = kind,
          .incarnation_ = 17,
          .id_ = 1,
          .entries_ = {
              {.value_ = item,
               .score_ = kind == OrderedCollectionKind::kList ? 0.0 : 1.0}}};
      const auto extents = image.OrderedGroup("ordered", page, 1, 0, true);
      ASSERT_EQ(extents.size(), 2);
      image.OrderedRoot("ordered",
                        OrderedCollectionRoot{.kind_ = kind,
                                              .incarnation_ = 17,
                                              .item_count_ = 1,
                                              .first_group_ = 1,
                                              .last_group_ = 1,
                                              .next_group_id_ = 2,
                                              .group_count_ = 1,
                                              .revision_ = 1},
                        1, 0, 0, page.entries_);
      image.Finish();
      if (corrupt) image.CorruptExtentBody(extents.back());
      ChildServer server(image);
      if (corrupt) {
        EXPECT_NE(server.Wait(), 0);
        EXPECT_NE(server.Log().find("checksum"), std::string::npos);
      } else if (kind == OrderedCollectionKind::kList) {
        EXPECT_TRUE(server.Command({"LINDEX", "ordered", "0"}) == item);
      } else {
        EXPECT_EQ(server.Command({"ZSCORE", "ordered", item}), "1");
      }
    }
  }
}

TEST(GroupedRecoveryE2e, OrderedGcCrashesPreservePagesMarkersAndRoot) {
#if defined(NDEBUG) && !LAVIK_TEST_FAULTS_AVAILABLE
  GTEST_SKIP() << "requires grouped GC crash points";
#else
  for (const auto kind :
       {OrderedCollectionKind::kList, OrderedCollectionKind::kSortedSet}) {
    for (const auto point :
         {"hash-group-defrag-copy-staged", "grouped-root-defrag-copy-staged",
          "defrag-source-retired"}) {
      SCOPED_TRACE(static_cast<unsigned>(kind));
      SCOPED_TRACE(point);
      RecordImage image;
      OrderedGroupSnapshot page{
          .kind_ = kind,
          .incarnation_ = 17,
          .id_ = 1,
          .entries_ = {
              {.value_ = std::string(128, 'v'),
               .score_ = kind == OrderedCollectionKind::kList ? 0.0 : 1.0}}};
      for (std::uint64_t revision = 1; revision <= 6; ++revision)
        image.OrderedGroup("ordered", page, revision);
      const std::string item(9 * 1024 * 1024, 'v');
      page.id_ = 2;
      page.entries_[0].value_ = item;
      // Put the live extent-backed page before its retirement marker, so the
      // first auxiliary crash hook exercises live-page physical relocation.
      image.OrderedGroup("ordered", page, 7, 0, true);
      page.id_ = 1;
      page.retired_ = true;
      page.entries_.clear();
      image.OrderedGroup("ordered", page, 7);
      image.OrderedRoot("ordered",
                        OrderedCollectionRoot{.kind_ = kind,
                                              .incarnation_ = 17,
                                              .item_count_ = 1,
                                              .first_group_ = 2,
                                              .last_group_ = 2,
                                              .next_group_id_ = 3,
                                              .group_count_ = 1,
                                              .revision_ = 7},
                        7, 0, 0, std::array{OrderedCollectionEntry{item, 1.0}});
      image.Finish();
      {
        ChildServer server(image, false, point, true);
        EXPECT_EQ(server.Wait(), 86) << server.Log();
      }
      ChildServer recovered(image);
      if (kind == OrderedCollectionKind::kList)
        EXPECT_TRUE(recovered.Command({"LINDEX", "ordered", "0"}) == item);
      else
        EXPECT_EQ(recovered.Command({"ZSCORE", "ordered", item}), "1");
    }
  }
#endif
}

TEST(GroupedRecoveryE2e, OrderedBgSavePinsExactPreCutPagesAndExpiration) {
#if defined(NDEBUG) && !LAVIK_TEST_FAULTS_AVAILABLE
  GTEST_SKIP() << "requires deterministic snapshot scan pause";
#else
  for (const auto kind :
       {OrderedCollectionKind::kList, OrderedCollectionKind::kSortedSet}) {
    SCOPED_TRACE(static_cast<unsigned>(kind));
    RecordImage image;
    const std::string key = "ordered{bar}";
    ASSERT_EQ(RedisSlot(key) % 2, 1);
    const std::string item(9 * 1024 * 1024, 'v');
    OrderedGroupSnapshot page{
        .kind_ = kind,
        .incarnation_ = 17,
        .id_ = 1,
        .entries_ = {
            {.value_ = item,
             .score_ = kind == OrderedCollectionKind::kList ? 0.0 : 1.0}}};
    // Retain real transaction tags across the old single-worker image and
    // new two-worker runtime. Root/group dependency pins cannot assume that
    // the current key owner also owns their physical source block.
    image.OrderedGroup(key, page, 1, 41, true);
    image.OrderedRoot(key,
                      OrderedCollectionRoot{.kind_ = kind,
                                            .incarnation_ = 17,
                                            .item_count_ = 1,
                                            .first_group_ = 1,
                                            .last_group_ = 1,
                                            .next_group_id_ = 2,
                                            .group_count_ = 1,
                                            .revision_ = 1},
                      1, 41, 0, page.entries_);
    image.Commit(41);
    image.Finish();
    ChildServer server(image, false, {}, false, true);
    const auto deadline =
        static_cast<std::uint64_t>(
            std::chrono::duration_cast<std::chrono::milliseconds>(
                std::chrono::system_clock::now().time_since_epoch())
                .count()) +
        120000;
    const auto deadline_text = std::to_string(deadline);
    ASSERT_EQ(server.Command({"PEXPIREAT", key, deadline_text}), ":1");
    ASSERT_EQ(server.Command({"BGSAVE"}), "+Background saving started");
    ASSERT_EQ(server.Command({"PERSIST", key}), ":1");
    if (kind == OrderedCollectionKind::kList) {
      ASSERT_EQ(server.Command({"LSET", key, "0", "new"}), "+OK");
    } else {
      ASSERT_EQ(server.Command({"ZREM", key, item}), ":1");
      ASSERT_EQ(server.Command({"ZADD", key, "2", "new"}), ":1");
    }
    ASSERT_TRUE(server.WaitForLog("RDB backup completed:")) << server.Log();
    auto reader = lavik::rdb::FileReader::Open(server.DumpPath());
    ASSERT_TRUE(reader.ok()) << reader.status();
    auto next = reader->Next();
    ASSERT_TRUE(next.ok()) << next.status();
    ASSERT_TRUE(next->has_value());
    EXPECT_EQ((**next).key_, key);
    EXPECT_EQ((**next).value_.expire_at_ms_, deadline);
    auto restored = DecodeOrderedCompactValue(kind, (**next).value_.encoded_,
                                              (**next).value_.logical_size_);
    ASSERT_TRUE(restored.ok()) << restored.status();
    ASSERT_EQ(restored->size(), 1);
    EXPECT_TRUE(restored->front().value_ == item);
    EXPECT_EQ(restored->front().score_,
              kind == OrderedCollectionKind::kList ? 0.0 : 1.0);
    EXPECT_EQ(server.Command({"FLUSHDB", "SYNC"}), "+OK");
    EXPECT_EQ(server.Wait(true), 0) << server.Log();
  }
#endif
}

TEST(GroupedRecoveryE2e, BgSaveRetainsPreCutGroupedValueAcrossReplacement) {
#if defined(NDEBUG) && !LAVIK_TEST_FAULTS_AVAILABLE
  GTEST_SKIP() << "requires deterministic snapshot scan pause";
#else
  RecordImage image;
  image.Group("hash", SingleGroup(9 * 1024 * 1024), 1, 0, true);
  image.Root(
      "hash",
      GroupedHashRoot{.incarnation_ = 17, .field_count_ = 1, .group_count_ = 1},
      1);
  image.Finish();
  ChildServer server(image, false, {}, true, true);
  ASSERT_EQ(server.Command({"HLEN", "hash"}), ":1");
  ASSERT_EQ(server.Command({"BGSAVE"}), "+Background saving started");
  // The first scan is held after the cut. This command must capture and pin
  // the exact old grouped graph before publishing its new grouped revision;
  // no current-by-key lookup may substitute the new value during export.
  ASSERT_EQ(server.Command({"HSET", "hash", "after-cut", "new"}), ":1");
  ASSERT_EQ(server.Command({"HDEL", "hash", "field"}), ":1");
  EXPECT_EQ(server.Command({"HGET", "hash", "field"}), "$-1");
  ASSERT_TRUE(server.WaitForLog("RDB backup completed:")) << server.Log();
  auto reader = lavik::rdb::FileReader::Open(server.DumpPath());
  ASSERT_TRUE(reader.ok()) << reader.status();
  auto next = reader->Next();
  ASSERT_TRUE(next.ok()) << next.status();
  ASSERT_TRUE(next->has_value());
  EXPECT_EQ((**next).key_, "hash");
  EXPECT_EQ((**next).value_.value_type_, ValueType::kHash);
  auto hash = DecodeHashValue((**next).value_.encoded_);
  ASSERT_TRUE(hash.ok()) << hash.status();
  ASSERT_EQ(hash->entries_.size(), 1);
  EXPECT_EQ(hash->entries_[0].field_, "field");
  EXPECT_EQ(hash->entries_[0].value_, std::string(9 * 1024 * 1024, 'v'));
  next = reader->Next();
  ASSERT_TRUE(next.ok()) << next.status();
  EXPECT_FALSE(next->has_value());
  EXPECT_EQ(server.Command({"FLUSHDB", "SYNC"}), "+OK");
  EXPECT_EQ(server.Wait(true), 0) << server.Log();
#endif
}

TEST(GroupedRecoveryE2e,
     FlushDbCancelsPausedGroupedSnapshotWithoutLeakingPins) {
#if defined(NDEBUG) && !LAVIK_TEST_FAULTS_AVAILABLE
  GTEST_SKIP() << "requires deterministic snapshot scan pause";
#else
  RecordImage image;
  image.Group("hash", SingleGroup(9 * 1024 * 1024), 1, 0, true);
  image.Root(
      "hash",
      GroupedHashRoot{.incarnation_ = 17, .field_count_ = 1, .group_count_ = 1},
      1);
  image.Finish();
  ChildServer server(image, false, {}, true, true);
  ASSERT_EQ(server.Command({"HLEN", "hash"}), ":1");
  ASSERT_EQ(server.Command({"BGSAVE"}), "+Background saving started");
  // First capture the complete old auxiliary/extent pin list, then invalidate
  // the cut while its physical reader is still deliberately paused.
  ASSERT_EQ(server.Command({"HSET", "hash", "after-cut", "new"}), ":1");
  EXPECT_EQ(server.Command({"FLUSHDB", "ASYNC"}), "+OK");
  ASSERT_TRUE(server.WaitForLog("RDB backup failed:")) << server.Log();
  EXPECT_EQ(server.Command({"DBSIZE"}), ":0");
  // Draining the same bounded device proves cancellation did not strand pins
  // while detached group reclamation waited for its old snapshot readers.
  EXPECT_EQ(server.Command({"FLUSHDB", "SYNC"}), "+OK");
  EXPECT_EQ(server.Wait(true), 0) << server.Log();
#endif
}
}  // namespace

int main(int argc, char** argv) {
  ::testing::InitGoogleTest(&argc, argv);
  if (argc != 2) return 2;
  server_binary = argv[1];
  return RUN_ALL_TESTS();
}
