/*
 * Copyright (C) 2026 EloqData Inc.
 * SPDX-License-Identifier: Apache-2.0
 */

#include <fcntl.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <optional>
#include <string>
#include <vector>

#include "../src/storage/engine/impl.h"
#include "absl/cleanup/cleanup.h"
#include "bycorf/net/server.h"
#include "gtest/gtest.h"
#include "lavik/error_detail.h"
#include "lavik/metrics.h"
#include "lavik/tx/tx_shard.h"
#include "support/test_data_path.h"

namespace lavik::storage {

TEST(RetiredRecordSpareTest, ReusesOneAllocationWithoutRetainingExtentOwners) {
  ASSERT_TRUE(InitMemoryLimit(1024 * kMiB, 1).ok());
  RetiredRecordSpare spare;
  RetiredRecordSpare::Records first(128), concurrent(8), next;
  auto manifest = std::make_shared<const std::vector<ExtentRef>>();
  first.back().dependent_extents_ = manifest;
  auto* storage = first.data();
  const auto baseline = GetWorkerMemoryStats(0).retained_bytes_;
  const auto bytes = AllocatorUsableSizeForRequest(first.capacity() *
                                                   sizeof(StagedRetiredRecord));
  spare.Offer(first);
  EXPECT_EQ(GetWorkerMemoryStats(0).retained_bytes_, baseline + bytes);
  EXPECT_EQ(manifest.use_count(), 1);
  spare.Offer(concurrent);
  EXPECT_EQ(concurrent.size(), 8u);
  spare.Take(next);
  EXPECT_EQ(GetWorkerMemoryStats(0).retained_bytes_, baseline);
  ASSERT_TRUE(next.empty());
  next.resize(128);
  EXPECT_EQ(next.data(), storage);
  spare.Offer(next);
  spare.Trim(RetiredRecordSpare::Clock::time_point::max());
  EXPECT_EQ(GetWorkerMemoryStats(0).retained_bytes_, baseline);
  spare.Take(next);
  EXPECT_EQ(next.capacity(), 0u);
}

TEST(RetiredRecordSpareTest, SkipsOversizedOrUnadmittedStorage) {
  ASSERT_TRUE(InitMemoryLimit(1024 * kMiB, 1).ok());
  RetiredRecordSpare spare;
  RetiredRecordSpare::Records oversized(
      512 * 1024 / sizeof(StagedRetiredRecord) + 1);
  RetiredRecordSpare::Records next, small(128);
  spare.Offer(oversized);
  spare.Take(next);
  EXPECT_EQ(next.capacity(), 0u);
  ASSERT_TRUE(InitMemoryLimit(1, 1).ok());
  absl::Cleanup restore = [] { (void)InitMemoryLimit(1024 * kMiB, 1); };
  spare.Offer(small);
  spare.Take(next);
  EXPECT_EQ(next.capacity(), 0u);
}

class WriteBufferTestPeer {
 public:
  enum class Scenario {
    kGroupedPublication,
    kGroupedReadUnmetered,
    kGroupedReadAdmissionFailure,
    kGroupedReadCommonView,
    kGroupedRankSingleRead,
    kGroupedReadPlanWait,
    kGroupedReadPlanChanged,
    kProgress,
    kEpochChanged,
    kSourceChanged,
    kNoStaging,
    kCrossDeviceDefrag,
    kShutdownProgress,
    kStoppedFrame,
    kCheckpoint,
    kCheckpointAfterSubmit,
    kCheckpointMissingSlot,
    kRecoveryRead,
    kRecoveryIdentities,
    kRecoveryUuidRehash,
    kRecoveryRehash,
    kDeviceMetadata,
    kRelocationReserve,
    kFinalDefragLimit,
    kStartupCatalog,
    kResumeActiveStreams,
    kRetirementSnapshots,
    kRecordFlushWindow,
    kTombStagingSweep,
    kTombStagingRebind,
    kTombStagingYield,
    kTombStagingCancel,
    kFullDeviceReadError,
    kFullDeviceMixedKeys,
    kFullDeviceSwitchedOff,
    kRecoveredDuringSweep,
    kFullDeviceShortRead,
    kCompactionPause,
    kCompactionCancel,
    kCompactionRecovered,
    kFullDevicePolling,
    kFileLock,
  };

  static std::string StartupCatalog() {
    std::string dump(9 * kMiB + 17, 'a');
    std::fill(dump.begin() + 4 * kMiB, dump.end(), 'z');
    dump.back() = '\0';
    return dump;
  }

  static void CheckStartupCatalog(StorageEngine& storage) {
    auto& impl = *storage.impl_;
    auto& pool = impl.stores_[0]->buffers_;
    ASSERT_FALSE(pool.initialized());
    ASSERT_TRUE(impl.recovered_catalog_dump_.has_value());
    const auto expected = StartupCatalog();
    EXPECT_EQ(*impl.recovered_catalog_dump_, expected);
    auto read = pool.maintenance_read_buffer(MaintenanceReadKind::kDefrag);
    BlockHeader header;
    ASSERT_TRUE(
        DecodeBlockHeaderPages(std::span<const std::byte, kBlockHeaderBytes>(
                                   read.data_, kBlockHeaderBytes),
                               &header));
    EXPECT_EQ(header.kind_, BlockKind::kPayloadExtent);
    EXPECT_EQ(header.extent_index_, 1);
    // Prepare has not started any worker or ordinary pool. The last extent
    // came directly through this future scan image; assembled bytes own heap
    // storage and survive its subsequent reuse.
    std::fill_n(read.data_, read.size_, std::byte{0});
    EXPECT_EQ(*impl.recovered_catalog_dump_, expected);
  }

  static Task<absl::Status> RunRelocationReserve(StorageEngine& storage) {
    auto& impl = *storage.impl_;
    auto& store = impl.CurrentStore();
    while (store.standby_prefetch_pending_)
      co_await bycorf::Yield(*store.worker_);
    auto& allocator = *impl.device_allocators_[0];
    const auto reserve = impl.DefragReserveForDevice(0);
    // One more block than the static reserve would normally be available.
    // With that many relocations in flight, the next one needs it instead.
    while (impl.FreeBlocks(0) > reserve + 1) {
      auto block = co_await impl.AllocateFromDeviceLocal(
          0, AllocationPurpose::kForeground);
      if (!block.ok()) co_return block.status();
      EXPECT_EQ(block->tier_, ReserveTier::kForeground);
    }
    EXPECT_EQ(impl.FreeBlocks(0), reserve + 1);
    allocator.active_relocations_.store(reserve);
    absl::Cleanup reset = [&] { allocator.active_relocations_.store(0); };
    auto ordinary = co_await impl.AllocateFromDeviceLocal(
        0, AllocationPurpose::kForeground);
    EXPECT_TRUE(absl::IsResourceExhausted(ordinary.status()));
    auto relocated =
        co_await impl.AllocateFromDeviceLocal(0, AllocationPurpose::kDefrag);
    if (!relocated.ok()) co_return relocated.status();
    EXPECT_EQ(relocated->tier_, ReserveTier::kDefrag);
    co_return absl::OkStatus();
  }

  static void CheckDefragReclaimDevices() {
    StorageEngine storage({});
    auto& impl = *storage.impl_;
    for (int i = 0; i < 2; ++i)
      impl.device_allocators_.push_back(std::make_unique<DeviceAllocator>());
    auto& first = *impl.device_allocators_[0];
    auto& second = *impl.device_allocators_[1];
    const std::size_t both[] = {0, 1};
    const std::size_t only_first[] = {0};
    const std::size_t only_second[] = {1};
    const auto starved = (std::chrono::steady_clock::now().time_since_epoch() -
                          std::chrono::seconds(1))
                             .count();
    first.defrag_starved_since_.store(starved);
    ASSERT_TRUE(impl.TryAcquireDefragPermit(0));
    ASSERT_TRUE(impl.TryAcquireDefragPermit(1));
    // SPDK writers can have disjoint home devices. A fallback writer can
    // still wait for the second device even if the first cannot make progress.
    EXPECT_FALSE(impl.DefragCanReclaim(only_first));
    EXPECT_TRUE(impl.DefragCanReclaim(only_second));
    EXPECT_TRUE(impl.DefragCanReclaim(both));
    second.defrag_starved_since_.store(starved);
    EXPECT_FALSE(impl.DefragCanReclaim(both));
    second.defrag_starved_since_.store(0);
    second.pending_defrags_.store(1);
    impl.ReleaseDefragPermit(1);
    EXPECT_TRUE(impl.DefragCanReclaim(both));
    EXPECT_EQ(impl.DefragStats().pending_, 1u);
    impl.defrag_config_.paused_.store(true);
    EXPECT_FALSE(impl.DefragCanReclaim(both));
    impl.ReleaseDefragPermit(0);
  }

  static void InitDefragDevices(StorageEngine::Impl& impl) {
    impl.devices_.resize(2);
    impl.devices_[1].id_ = 1;
    impl.defrag_ready_by_device_ =
        std::make_unique<moodycamel::ConcurrentQueue<std::uint16_t>[]>(2);
    for (int i = 0; i < 2; ++i)
      impl.device_allocators_.push_back(std::make_unique<DeviceAllocator>());
  }

  static void CheckDefragBehindOtherDevice() {
    StorageEngine storage({});
    auto& impl = *storage.impl_;
    InitDefragDevices(impl);
    auto store = std::make_unique<StorageEngine::Impl::WorkerStore>();
    const auto a = MakeBlockId(0, 12);
    const auto b = MakeBlockId(1, 12);
    const std::size_t only_b[] = {1};
    impl.QueueDefragBlock(*store, a);
    impl.QueueDefragBlock(*store, b);
    EXPECT_FALSE(impl.DefragCanReclaim(only_b));
    // Only the head has a worker request. A writer confined to B can wait
    // for its block both before and after A starts running.
    auto& first = *impl.device_allocators_[0];
    auto& second = *impl.device_allocators_[1];
    ASSERT_TRUE(impl.PublishDefragRequest(*store, 0, 0));
    EXPECT_TRUE(impl.DefragCanReclaim(only_b));
    ASSERT_TRUE(impl.TryAcquireDefragPermit(0));
    std::uint16_t worker;
    ASSERT_TRUE(impl.defrag_ready_by_device_[0].try_dequeue(worker));
    first.pending_defrags_.fetch_sub(1);
    EXPECT_EQ(impl.PopDefragBlock(*store), a);
    EXPECT_EQ(impl.DefragStats().pending_, 0u);
    EXPECT_TRUE(impl.DefragCanReclaim(only_b));
    impl.defrag_config_.paused_.store(true);
    EXPECT_FALSE(impl.DefragCanReclaim(only_b));
    impl.defrag_config_.paused_.store(false);
    const auto starved = (std::chrono::steady_clock::now().time_since_epoch() -
                          std::chrono::seconds(1))
                             .count();
    first.defrag_starved_since_.store(starved);
    EXPECT_TRUE(impl.DefragCanReclaim(only_b));
    second.defrag_starved_since_.store(starved);
    EXPECT_FALSE(impl.DefragCanReclaim(only_b));
    second.NoteDefragProgress();
    ASSERT_TRUE(impl.TryAcquireDefragPermit(1));
    EXPECT_EQ(impl.PopDefragBlock(*store), b);
    EXPECT_TRUE(impl.DefragCanReclaim(only_b));
    impl.ReleaseDefragPermit(1);
    EXPECT_FALSE(impl.DefragCanReclaim(only_b));
    impl.ReleaseDefragPermit(0);
  }

  static void CheckDefragPublishFailure() {
#if LAVIK_FAULTS_ENABLED
    StorageEngine storage({});
    auto& impl = *storage.impl_;
    InitDefragDevices(impl);
    auto store = std::make_unique<StorageEngine::Impl::WorkerStore>();
    const std::size_t only_b[] = {1};
    // Another worker on A can retry indefinitely. It cannot schedule B.
    ASSERT_TRUE(impl.TryAcquireDefragPermit(0));
    impl.QueueDefragBlock(*store, MakeBlockId(1, 12));
    store->defrag_enqueue_failures_for_test_ = 3;
    EXPECT_FALSE(impl.PublishDefragRequest(*store, 1, 1));
    EXPECT_EQ(store->defrag_enqueue_failures_for_test_, 1u);
    EXPECT_EQ(impl.PendingDefrags(), 0u);
    EXPECT_FALSE(impl.DefragCanReclaim(only_b));

    // The next event retries the original head. Its first attempt fails,
    // then the retry publishes exactly one request for both blocks.
    impl.QueueDefragBlock(*store, MakeBlockId(1, 13));
    ASSERT_TRUE(impl.PublishDefragRequest(*store, 1, 1));
    EXPECT_EQ(impl.PendingDefrags(), 1u);
    EXPECT_TRUE(impl.DefragCanReclaim(only_b));
    ASSERT_TRUE(impl.TryAcquireDefragPermit(1));
    std::uint16_t worker;
    ASSERT_TRUE(impl.defrag_ready_by_device_[1].try_dequeue(worker));
    EXPECT_EQ(worker, 1u);
    EXPECT_FALSE(impl.defrag_ready_by_device_[1].try_dequeue(worker));
    impl.device_allocators_[1]->pending_defrags_.fetch_sub(1);
    EXPECT_EQ(impl.PopDefragBlock(*store), MakeBlockId(1, 12));
    EXPECT_EQ(impl.device_allocators_[1]->queued_defrag_blocks_.load(), 1u);

    // Failure at handoff withdraws the previously visible tail as well.
    store->defrag_enqueue_failures_for_test_ = 2;
    EXPECT_FALSE(impl.PublishDefragRequest(*store, 1, 1));
    impl.ReleaseDefragPermit(1);
    EXPECT_FALSE(impl.DefragCanReclaim(only_b));
    EXPECT_EQ(impl.PendingDefrags(), 0u);
    impl.ReleaseDefragPermit(0);
#else
    GTEST_SKIP() << "requires defrag queue failure injection";
#endif
  }

  static Task<absl::Status> RunFinalDefragLimit(StorageEngine& storage) {
    auto& impl = *storage.impl_;
    const auto ceiling = impl.kDefragLiveLimits.back();
    // Model the window after publication and before the final worker queues
    // its candidates. A waiter must retry without clearing the raiser's flag.
    impl.defrag_live_limit_.store(ceiling);
    impl.defrag_limit_raising_.store(true);
    auto retry = co_await impl.RaiseDefragLiveLimit(ceiling, nullptr);
    EXPECT_TRUE(impl.defrag_limit_raising_.exchange(false));
    if (!retry.ok()) co_return retry.status();
    EXPECT_TRUE(*retry);
    auto exhausted = co_await impl.RaiseDefragLiveLimit(ceiling, nullptr);
    if (!exhausted.ok()) co_return exhausted.status();
    EXPECT_FALSE(*exhausted);
    EXPECT_FALSE(impl.defrag_limit_raising_.load());
    co_return absl::OkStatus();
  }

  static Task<absl::Status> RunDeviceMetadata(StorageEngine& storage) {
    auto& impl = *storage.impl_;
    auto& store = impl.CurrentStore();
    auto& pool = store.buffers_;
    auto status = co_await storage.ConfigureDefrag(
        {.action_ = DefragConfigAction::kPause});
    if (!status.ok()) co_return status;
    while (store.standby_prefetch_pending_)
      co_await bycorf::Yield(*store.worker_);
    std::vector<std::uint16_t> writes;
    std::uint16_t id = 0;
    while (pool.TryAcquireWriteBuffer(&id)) writes.push_back(id);
    absl::Cleanup release = [&] {
      for (auto slot : writes) pool.ReleaseWriteBuffer(slot);
      unsetenv("LAVIK_FAIL_READ_BUFFER_ALLOCATION");
    };
    setenv("LAVIK_FAIL_READ_BUFFER_ALLOCATION", "1", 1);
    std::vector<ReadBufferLease> reads;
    while (pool.available_read_buffers() != 0) {
      auto read = co_await pool.AcquireReadBuffer();
      if (!read.ok()) co_return read.status();
      reads.push_back(std::move(*read));
    }
    const auto retained = WorkerMemoryAccountingBytes(store.worker_->id());
    // Devices retain distinct metadata images but concurrently share their
    // owner's immutable zero header, even with every ordinary slot held.
    if (impl.device_allocators_.size() != 2 ||
        impl.device_allocators_[0]->metadata_write_buffer_.data_ ==
            impl.device_allocators_[1]->metadata_write_buffer_.data_)
      co_return absl::InternalError(
          "devices do not own separate write buffers");
    for (unsigned round = 0; round != 2; ++round) {
      auto exercise_device = [&](std::size_t device) -> Task<absl::Status> {
        absl::Status status;
        auto& allocator = *impl.device_allocators_[device];
        auto* const buffer = allocator.metadata_write_buffer_.data_;
        std::vector<std::uint64_t> blocks;
        std::array<std::byte, kBlockHeaderBytes> header;
        header.fill(std::byte{0x5a});
        for (unsigned i = 0; i != 2; ++i) {
          auto block = co_await impl.AllocateFromDeviceLocal(
              device, AllocationPurpose::kForeground);
          if (!block.ok()) co_return block.status();
          blocks.push_back(block->block_id_);
          status = WriteExactlyAt(impl.devices_[device].path_, header,
                                  LocalBlockOffset(block->block_id_), true);
          if (!status.ok()) co_return status;
        }
        status = co_await impl.ReturnUnarchivedBlocks(blocks);
        if (!status.ok()) co_return status;
        {
          co_await allocator.mutex_.Lock();
          UnlockGuard unlock(&allocator.mutex_, store.worker_);
          std::array<std::byte, kDirectIoAlignment> metadata_before;
          std::copy_n(buffer, metadata_before.size(), metadata_before.begin());
          status = co_await impl.InvalidateActivatedBlockHeadersLocal(device,
                                                                      blocks);
          if (!status.ok()) co_return status;
          if (!std::equal(metadata_before.begin(), metadata_before.end(),
                          buffer))
            co_return absl::InternalError(
                "header clearing modified the metadata workspace");
          status = co_await impl.RefillReadyBlocksLocal(device, allocator);
          if (!status.ok()) co_return status;
        }
        for (auto block : blocks) {
          status = ReadExactlyAt(impl.devices_[device].path_, header,
                                 LocalBlockOffset(block));
          if (!status.ok()) co_return status;
          if (!IsZero(header) ||
              !impl.BitmapBit(allocator, LocalBlockId(block)))
            co_return absl::DataLossError(
                "reactivated block retained its old header");
        }
        StorageEngine::Impl::EpochMutation mutation;
        const auto epoch = allocator.epoch_values_[0] + 1;
        status = co_await impl.PersistEpochValueOnDeviceLocal(device, 0, epoch,
                                                              mutation);
        if (!status.ok()) co_return status;
        const std::array<std::pair<std::size_t, std::uint64_t>, 2> updates{
            {{0, epoch + 1}, {1, allocator.epoch_values_[1] + 1}}};
        status = co_await impl.PersistEpochValuesOnDeviceLocal(device, updates,
                                                               mutation);
        if (!status.ok()) co_return status;
        auto page = ReadMetadataPagePair(
            impl.devices_[device].path_, kEpochMetadataOffset,
            MetadataPageKind::kEpochs, 0, kMetadataPagePayloadBytes);
        if (!page.ok()) co_return page.status();
        for (const auto& [index, expected] : updates) {
          std::uint64_t actual = 0;
          std::memcpy(&actual, page->payload_.data() + index * sizeof(actual),
                      sizeof(actual));
          if (actual != expected)
            co_return absl::DataLossError(
                "device epoch write lost its payload");
        }
        if (buffer != allocator.metadata_write_buffer_.data_)
          co_return absl::InternalError(
              "metadata writes replaced their workspace");
        if (!IsZero(store.zero_header_.bytes()))
          co_return absl::InternalError("zero header was modified");
        co_return absl::OkStatus();
      };
      std::vector<Task<absl::Status>> tasks;
      for (std::size_t device = 0; device != impl.devices_.size(); ++device) {
        auto task = exercise_device(device);
        auto handle = std::move(task).ReleaseHandle();
        tasks.emplace_back(handle);
        handle.resume();
      }
      // Drain every operation before inspecting failures or releasing buffers.
      while (std::any_of(tasks.begin(), tasks.end(),
                         [](const auto& task) { return !task.done(); }))
        co_await bycorf::Yield(*store.worker_);
      for (auto& task : tasks) {
        auto result = std::move(task).TakeResult();
        if (!result.ok()) co_return result;
      }
    }
    if (pool.available_read_buffers() != 0 ||
        pool.available_write_buffers() != 0 ||
        pool.output_buffer_count() != 0 ||
        WorkerMemoryAccountingBytes(store.worker_->id()) != retained)
      co_return absl::InternalError(
          "device metadata borrowed or grew ordinary pools");
    co_return absl::OkStatus();
  }

  static Task<absl::Status> RunRecoveryIdentities(StorageEngine& storage) {
    auto& impl = *storage.impl_;
    auto& store = impl.CurrentStore();
    // Model the prerequisite pass with a forced same-length digest
    // collision and an equal alias. Distinct sequences avoid physical I/O.
    const Digest unique{1}, collision{2};
    store.recovery_.colliding_digests_.insert(collision);
    store.recovery_.key_aliases_.emplace(IndirectKeyId{0, 4},
                                         IndirectKeyId{0, 2});
    std::vector<RecoveryBatch> batches(1);
    auto append = [&](Digest digest, std::uint64_t uuid,
                      std::uint64_t sequence) {
      auto handle = std::make_shared<IndirectKey>();
      handle->id_ = {0, uuid};
      handle->digest_ = digest;
      handle->location_.logical_size_ = kInlineKeyMaxBytes + 1;
      auto& record = batches.front().records_.emplace_back();
      record.digest_ = digest;
      record.indirect_key_ = std::move(handle);
      record.location_ = RecordLocation(
          1, sequence, 1, 0, 1,
          RecordLocation::PackedMetadata::Encode(
              kBlockHeaderBytes, 128, 0, false, true, false, false, false,
              RecordKind::kValue, ValueType::kString));
    };
    append(unique, 1, 1);
    append(unique, 1, 2);
    append(collision, 2, 3);
    append(collision, 3, 4);
    append(collision, 4, 5);
    auto result = co_await impl.ApplyRecoveryBatches(store, &batches);
    if (!result.ok()) co_return result;
    if (store.live_key_count_[0] != 3 ||
        store.recovery_.external_keys_.size() != 2)
      co_return absl::InternalError("incorrect sparse UUID accounting");
    for (const auto& [entry, id] : store.recovery_.external_keys_) {
      const auto expected = id[1] == 2 ? 5u : 4u;
      if (entry->value_.mutation_sequence() != expected)
        co_return absl::InternalError("aliased winner crossed identities");
    }
    co_return absl::OkStatus();
  }

  static Task<absl::Status> RunRecoveryUuidRehash(StorageEngine& storage) {
    auto& impl = *storage.impl_;
    auto& store = impl.CurrentStore();
    auto& index = store.indirect_keys_;
    // Model the KeyRecord scan, ending just as the registry doubles. Later
    // identity lookups are read-only and cannot migrate the remaining buckets.
    constexpr std::size_t kBuckets = 16;
    constexpr std::size_t kKeys = kBuckets * 9 + 1;
    for (std::size_t i = 0; i < kKeys; ++i) {
      auto handle = std::make_shared<IndirectKey>();
      handle->id_ = {0, i + 1};
      const auto key = IndirectKeyIdBytes(handle->id_);
      if (index.Find(ComputeDigest(key), key))
        co_return absl::InternalError("duplicate recovery UUID");
      auto status = impl.InsertIndirectKey(store, handle);
      if (!status.ok()) co_return status;
    }
    if (!index.rehashing())
      co_return absl::InternalError("expected an unfinished UUID expansion");
    auto status = co_await impl.ResolveRecoveryKeyIdentities(store);
    if (!status.ok()) co_return status;
    if (index.rehashing() || index.allocated_bucket_count() != 2 * kBuckets)
      co_return absl::InternalError("recovery retained the old UUID table");
    for (std::size_t i = 0; i < kKeys; ++i) {
      const IndirectKeyId id{0, i + 1};
      auto found = co_await impl.FindIndirectKey(id);
      if (!found.ok() || (*found)->id_ != id)
        co_return absl::InternalError("recovery lost a UUID during rehash");
    }
    co_return absl::OkStatus();
  }

  static Task<absl::Status> RunRecoveryRehash(StorageEngine& storage) {
    auto& impl = *storage.impl_;
    auto& store = impl.CurrentStore();
    // Keep every key in one slot and trigger the first expansion on the
    // last record. No subsequent lookup will help migrate the old table.
    constexpr std::size_t kKeys = RecordIndex::kMinimumBucketCount * 9 + 1;
    std::vector<RecoveryBatch> batches(1);
    for (std::size_t i = 0; i < kKeys; ++i) {
      auto& record = batches.front().records_.emplace_back();
      record.key_ = "{rehash}" + std::to_string(i);
      record.digest_ = ComputeDigest(record.key_);
      record.location_ = RecordLocation(
          1, i + 1, 1, 0, 1,
          RecordLocation::PackedMetadata::Encode(
              kBlockHeaderBytes + i * 128, 128, 0, false, false, false, false,
              false, RecordKind::kValue, ValueType::kString));
    }
    auto result = co_await impl.ApplyRecoveryBatches(store, &batches);
    if (!result.ok()) co_return result;
    auto& index = impl.PartitionForKey(store, "{rehash}0").indexes_[0];
    if (index.rehashing() ||
        index.allocated_bucket_count() != 2 * RecordIndex::kMinimumBucketCount)
      co_return absl::InternalError(
          "recovery left the first resize unfinished");
    for (std::size_t i = 0; i < kKeys; ++i) {
      const auto key = "{rehash}" + std::to_string(i);
      auto* entry = index.Find(ComputeDigest(key), key);
      if (!entry || entry->value_.mutation_sequence() != i + 1)
        co_return absl::InternalError("recovery lost a winner during rehash");
    }
    co_return absl::OkStatus();
  }

  static Task<absl::Status> RunRecoveryRead(StorageEngine& storage) {
    auto& impl = *storage.impl_;
    auto& store = impl.CurrentStore();
    auto& worker = *store.worker_;
    auto status = co_await storage.ConfigureDefrag(
        {.action_ = DefragConfigAction::kPause});
    if (!status.ok()) co_return status;
    auto wrote = co_await storage.Set(0, "recovery-source", "durable-value");
    if (!wrote.ok()) co_return wrote.status();
    impl.SealActiveBlocks(store);
    while (store.flush_running_ || store.standby_prefetch_pending_)
      co_await bycorf::Yield(worker);

    std::vector<std::uint16_t> writes;
    std::uint16_t id = 0;
    while (store.buffers_.TryAcquireWriteBuffer(&id)) writes.push_back(id);
    absl::Cleanup release = [&] {
      for (auto slot : writes) store.buffers_.ReleaseWriteBuffer(slot);
      unsetenv("LAVIK_FAIL_READ_BUFFER_ALLOCATION");
    };
    setenv("LAVIK_FAIL_READ_BUFFER_ALLOCATION", "1", 1);
    std::vector<ReadBufferLease> reads;
    while (store.buffers_.available_read_buffers() != 0) {
      auto acquired = co_await store.buffers_.AcquireReadBuffer();
      if (!acquired.ok()) co_return acquired.status();
      reads.push_back(std::move(*acquired));
    }
    const auto retained = WorkerMemoryAccountingBytes(worker.id());
    {
      std::vector<RecoveryBatch> batches(1);
      std::vector<std::uint64_t> zero_blocks;
      RecoveryVector<RecoveryGroupBlock> group_blocks;
      status = co_await impl.ScanAssignedBlocks(
          store, &batches, &zero_blocks, RecoveryPass::kRoots, group_blocks);
      if (!status.ok()) co_return status;
      if (!group_blocks.empty())
        co_return absl::DataLossError(
            "string record scheduled an unnecessary group scan");
      if (batches[0].records_.size() != 1 ||
          batches[0].records_[0].key_ != "recovery-source")
        co_return absl::DataLossError(
            "recovery did not read the durable record");
    }
    if (store.buffers_.available_read_buffers() != 0 ||
        store.buffers_.available_write_buffers() != 0 ||
        store.buffers_.output_buffer_count() != 0 ||
        WorkerMemoryAccountingBytes(worker.id()) != retained)
      co_return absl::InternalError(
          "recovery allocated or borrowed ordinary buffers");
    co_return absl::OkStatus();
  }

  static Task<absl::Status> RunCheckpoint(StorageEngine& storage,
                                          Scenario scenario) {
    auto& impl = *storage.impl_;
    auto& store = impl.CurrentStore();
    auto& worker = *store.worker_;
    auto paused = co_await storage.ConfigureDefrag(
        {.action_ = DefragConfigAction::kPause});
    if (!paused.ok()) co_return paused;
    if (store.buffers_.available_write_buffers() != 2)
      co_return absl::InternalError("checkpoint fixture needs two free slots");

    std::uint16_t held = 0;
    absl::Cleanup release = [&] {
      if (held != 0) store.buffers_.ReleaseWriteBuffer(held);
    };
    if (scenario == Scenario::kCheckpointMissingSlot &&
        !store.buffers_.TryAcquireWriteBuffer(&held))
      co_return absl::InternalError("could not hold checkpoint fixture slot");

    // This empty shard has no foreground or maintenance writer. Its capacity
    // chunk still submits real direct I/O through the normal checkpoint path.
    const auto status = co_await impl.BuildShutdownCheckpointShard(store, 1);
    if (scenario == Scenario::kCheckpointMissingSlot) {
      if (!absl::IsFailedPrecondition(status) ||
          store.buffers_.available_write_buffers() != 1)
        co_return absl::InternalError(
            "partial checkpoint acquisition did not return its first slot");
      co_return absl::OkStatus();
    }
    if (scenario == Scenario::kCheckpointAfterSubmit) {
      if (status.message() !=
          "injected checkpoint failure after write submission")
        co_return absl::InternalError("checkpoint did not reach failure hook");
      // No yield occurs between submission, injected failure, and this check.
      // The unused slot is returned; the submitted one belongs to completion.
      if (store.buffers_.available_write_buffers() != 1)
        co_return absl::InternalError(
            "abandoned checkpoint returned a slot before I/O completed");
      if (PendingDeviceWrites::Local().oldest_start_ns() == 0)
        co_return absl::InternalError(
            "abandoned checkpoint lost its pending device write");
    } else if (!status.ok()) {
      co_return status;
    }
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (store.buffers_.available_write_buffers() != 2 &&
           std::chrono::steady_clock::now() < deadline)
      co_await bycorf::Yield(worker);
    if (store.buffers_.available_write_buffers() != 2)
      co_return absl::DeadlineExceededError(
          "checkpoint completion did not return its write slot");
    if (PendingDeviceWrites::Local().oldest_start_ns() != 0)
      co_return absl::InternalError(
          "completed checkpoint retained a pending device write");
    co_return absl::OkStatus();
  }

  static Task<absl::Status> RunStoppedFrame(StorageEngine& storage) {
    auto& impl = *storage.impl_;
    auto& store = impl.CurrentStore();
    auto& worker = *store.worker_;
    auto status = co_await storage.ConfigureDefrag(
        {.action_ = DefragConfigAction::kPause});
    if (!status.ok()) co_return status;
    const std::string value(4 * kMiB, 'x');
    StorageEngine::Impl::RecordWriteRequest request{
        .key_ = "active-before-stop",
        .value_ = value,
        .digest_ = ComputeDigest("active-before-stop"),
        .value_type_ = ValueType::kString};
    co_await store.store_state_mutex_.Lock();
    status = co_await impl.WriteRecordLocked(store, request);
    store.store_state_mutex_.Unlock(worker);
    if (!status.ok()) co_return status;
    while (store.standby_prefetch_pending_) co_await bycorf::Yield(worker);
    if (!store.active_block_ || store.flush_running_)
      co_return absl::InternalError("fixture needs an unflushed active block");
    const auto block_id = store.active_block_->block_id_;
    std::uint16_t held = 0;
    if (!store.buffers_.TryAcquireWriteBuffer(&held))
      co_return absl::InternalError("fixture could not hold its spare slot");

    auto borrow = [&]() -> Task<absl::Status> {
      auto acquired = co_await store.buffers_.AcquireWriteBuffer();
      co_return acquired.status();
    };
    auto borrower = borrow();
    auto borrower_handle = std::move(borrower).ReleaseHandle();
    borrower = decltype(borrower)(borrower_handle);
    borrower_handle.resume();

    // The next record cannot fit. Hold its allocation gate so its frame
    // suspends with store state unlocked while the old stream remains active.
    co_await store.active_block_allocation_mutex_.Lock();
    co_await store.store_state_mutex_.Lock();
    request.key_ = "suspended-at-stop";
    request.digest_ = ComputeDigest(request.key_);
    auto writer = impl.WriteRecordLocked(store, request);
    auto writer_handle = std::move(writer).ReleaseHandle();
    writer = decltype(writer)(writer_handle);
    writer_handle.resume();
    worker.RequestStop();
    if (writer.done() || borrower.done() || !store.buffers_.has_write_waiters())
      co_return absl::InternalError("fixture did not suspend both writers");
    writer = {};
    // Teardown leaves queues and staging storage to their worker-lifetime
    // owners. Do not unlock the gate or return slots to destroyed waiters.
    if (!store.active_block_ || store.active_block_->block_id_ != block_id ||
        store.flush_running_ || !store.flush_queue_.empty() ||
        impl.active_flushes_.load(std::memory_order_acquire) != 0)
      co_return absl::InternalError("frame teardown scheduled a storage flush");
    co_return absl::OkStatus();
  }

  static Task<absl::Status> RunRecordFlushWindow(StorageEngine& storage) {
    auto& impl = *storage.impl_;
    auto& store = impl.CurrentStore();
    auto& worker = *store.worker_;
    struct Probe {
      std::optional<std::uint64_t> first;
      AsyncNotification release;
      std::vector<std::uint64_t> published;
    };
    auto probe = std::make_shared<Probe>();
    impl.options_.record_block_flush_ =
        [probe](RecordBlockFlush part) -> Task<absl::Status> {
      if (!probe->first) {
        probe->first = part.source_block_id_;
        co_await probe->release.Wait();
      }
      probe->published.push_back(part.source_block_id_);
      co_return absl::OkStatus();
    };
    const auto wait_until = [&](auto ready) -> Task<bool> {
      const auto deadline =
          std::chrono::steady_clock::now() + std::chrono::seconds(5);
      while (!ready() && std::chrono::steady_clock::now() < deadline)
        co_await bycorf::Yield(worker);
      co_return ready();
    };
    auto first = co_await storage.Set(0, "A", "prefix");
    if (!first.ok()) co_return first.status();
    const auto a = store.active_block_->block_id_;
    impl.RequestFlush(store, a);
    if (!(co_await wait_until([&] { return probe->first.has_value(); })))
      co_return absl::DeadlineExceededError("first publish did not start");
    auto tail = co_await storage.Set(0, "A", "tail");
    if (!tail.ok()) co_return tail.status();
    impl.SealAppendStream(store, store.active_block_);
    for (auto key : {"B", "C", "D"}) {
      auto wrote = co_await storage.Set(0, key, "value");
      if (!wrote.ok()) co_return wrote.status();
      impl.SealAppendStream(store, store.active_block_);
    }
    // With A held, B and C can finish. D has accepted a write but shares
    // A's ring position, even though the pool has spare physical buffers.
    if (!(co_await wait_until([&] {
          return probe->published.size() >= 2 && store.flush_running_ == 1;
        })))
      co_return absl::DeadlineExceededError(
          "B and C did not finish independently");
    EXPECT_EQ(probe->published.size(), 2u);
    EXPECT_TRUE(store.buffers_.available_write_buffers() > 0);
    EXPECT_EQ(store.flush_queue_.size(), 1u);
    // D is ineligible at the head of the queue. The indirect key, tagged
    // value and commit for an independent transaction must all land while A
    // is still held. A per-worker exclusive flush would deadlock here.
    const auto commit_independent = [&]() -> Task<absl::Status> {
      const auto txid = StorageEngine::AllocateWriteTxid();
      TxShardWrites tx;
      storage.InitializeTxWrites(txid, std::span(&tx, 1));
      const std::string indirect_key(3072, 'k');
      auto written = co_await storage.SetLocked(
          0, indirect_key, ComputeDigest(indirect_key), "value", {}, &tx);
      if (!written.ok()) co_return written.status();
      std::vector<TxShardWrites*> shards{&tx};
      co_return co_await storage.CommitTxWrites(txid, std::move(shards));
    };
    auto commit = commit_independent();
    auto commit_handle = std::move(commit).ReleaseHandle();
    commit = decltype(commit)(commit_handle);
    commit_handle.resume();
    const bool independent = co_await wait_until([&] { return commit.done(); });
    if (!independent) probe->release.NotifyAll(worker);
    if (!independent && !(co_await wait_until([&] { return commit.done(); })))
      co_return absl::DeadlineExceededError("transaction did not drain");
    if (!independent)
      co_return absl::DeadlineExceededError(
          "transaction waited for unrelated ordinary data");
    if (auto committed = std::move(commit).TakeResult(); !committed.ok())
      co_return committed;
    auto fifth = storage.Set(0, "E", "value");
    auto handle = std::move(fifth).ReleaseHandle();
    fifth = decltype(fifth)(handle);
    handle.resume();
    EXPECT_FALSE(fifth.done());
    EXPECT_FALSE(store.active_block_.has_value());

    probe->release.NotifyAll(worker);
    if (!(co_await wait_until([&] { return fifth.done(); })))
      co_return absl::DeadlineExceededError("E did not resume after A");
    auto result = std::move(fifth).TakeResult();
    if (!result.ok()) co_return result.status();
    if (!(co_await wait_until([&] { return store.flush_running_ == 0; })))
      co_return absl::DeadlineExceededError("sealed blocks did not drain");
    // A's paused prefix and its sealed tail must both publish before D.
    EXPECT_EQ(std::count(probe->published.begin(), probe->published.end(), a),
              2);
    EXPECT_EQ(probe->published.size(), 5u);
    if (probe->published.size() == 5) {
      EXPECT_EQ(probe->published[2], a);
      EXPECT_EQ(probe->published[3], a);
      EXPECT_NE(probe->published[4], a);
    }
    co_return absl::OkStatus();
  }

  static Task<absl::Status> RunRetirementSnapshots(StorageEngine& storage) {
    const char* gate = std::getenv("LAVIK_FLUSH_SNAPSHOT_PAUSE_FILE");
    if (gate == nullptr)
      co_return absl::InternalError("flush snapshot gate is not configured");
    const std::string gate_path(gate);
    // Release a paused flush before worker shutdown on every error path;
    // the outer fixture's cleanup runs only after the worker has stopped.
    absl::Cleanup release_gate = [&] { ::unlink(gate_path.c_str()); };
    auto& impl = *storage.impl_;
    auto& store = impl.CurrentStore();
    auto& worker = *store.worker_;
    auto status = co_await storage.ConfigureDefrag(
        {.action_ = DefragConfigAction::kPause});
    if (!status.ok()) co_return status;
    constexpr std::string_view key = "retirement-snapshot";
    const auto digest = ComputeDigest(key);
    auto wrote = co_await storage.Set(0, key, "first");
    if (!wrote.ok()) co_return wrote.status();
    auto& index = impl.PartitionForKey(store, key).indexes_[0];
    const auto first = impl.MaterializeIndexLocation(*index.Find(digest, key));
    wrote = co_await storage.Set(0, key, "second");
    if (!wrote.ok()) co_return wrote.status();
    const auto second = impl.MaterializeIndexLocation(*index.Find(digest, key));
    auto* state = impl.FindBlockState(store, second.block_id());
    impl.RequestFlush(store, second.block_id());
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (!state->flush_in_progress_ &&
           std::chrono::steady_clock::now() < deadline)
      co_await bycorf::Yield(worker);
    if (!state->flush_in_progress_)
      co_return absl::DeadlineExceededError("flush snapshot did not start");

    if (state->IsDurable(first) || state->IsDurable(second))
      co_return absl::InternalError(
          "in-flight flush published its prefix early");
    // This TTL transition replaces the entry and adds a second retirement
    // to the same block, beyond the first snapshot's durable boundary.
    wrote = co_await storage.Set(0, key, "third",
                                 {.expire_at_ms_ = UnixTimeMillis() + 60'000});
    if (!wrote.ok()) co_return wrote.status();
    const auto third = impl.MaterializeIndexLocation(*index.Find(digest, key));
    if (first.block_id() != second.block_id() ||
        second.block_id() != third.block_id())
      co_return absl::InternalError("fixture did not reuse the active block");
    if (state->live_bytes_ != first.total_disk_bytes() +
                                  second.total_disk_bytes() +
                                  third.total_disk_bytes())
      co_return absl::InternalError(
          "retired a version before snapshot durability");
    if (::unlink(gate_path.c_str()) != 0)
      co_return absl::InternalError("could not release the flush snapshot");
    const auto drain = [&]() -> Task<absl::Status> {
      const auto until =
          std::chrono::steady_clock::now() + std::chrono::seconds(5);
      while ((store.flush_running_ ||
              impl.active_settlements_.load(std::memory_order_acquire) != 0) &&
             std::chrono::steady_clock::now() < until)
        co_await bycorf::Yield(worker);
      if (store.flush_running_ ||
          impl.active_settlements_.load(std::memory_order_acquire) != 0)
        co_return absl::DeadlineExceededError("flush retirement did not drain");
      if (impl.RuntimeFailureLatched())
        co_return absl::InternalError("flush retirement failed");
      co_return absl::OkStatus();
    };
    status = co_await drain();
    if (!status.ok()) co_return status;
    if (state->live_bytes_ !=
        second.total_disk_bytes() + third.total_disk_bytes())
      co_return absl::InternalError(
          "first snapshot settled the wrong retirement batch");
    if (!state->IsDurable(first) || !state->IsDurable(second) ||
        state->IsDurable(third))
      co_return absl::InternalError(
          "first snapshot published an unflushed tail");

    impl.RequestFlush(store, third.block_id());
    status = co_await drain();
    if (!status.ok()) co_return status;
    if (state->live_bytes_ != third.total_disk_bytes() ||
        !state->IsDurable(third))
      co_return absl::InternalError(
          "tail snapshot did not settle its replacement");
    co_return absl::OkStatus();
  }

  // Fixtures that poison every slot need a full drain independent of normal
  // borrower demand. Issue one request per configured write slot.
  static void YieldAllForTest(StorageEngine::Impl& impl,
                              StorageEngine::Impl::WorkerStore& store) {
    for (std::size_t n = 1; n <= store.buffers_.write_buffer_count(); ++n)
      impl.YieldOneWriteBuffer(store, n);
  }

  static Task<absl::Status> RunResumeActiveStreams(StorageEngine& storage) {
    auto& impl = *storage.impl_;
    auto& store = impl.CurrentStore();
    auto& pool = store.buffers_;
    auto status = co_await storage.ConfigureDefrag(
        {.action_ = DefragConfigAction::kPause});
    if (!status.ok()) co_return status;
    TxShardWrites tx;
    storage.InitializeTxWrites(StorageEngine::AllocateWriteTxid(),
                               std::span(&tx, 1));
    std::array<RecordLocation, 3> first{}, last{};
    std::array<std::uint32_t, 3> header_sequences{};
    const std::array<std::string, 3> keys{
        "ordinary-record", "transaction-record", "0123456789abcdef"};
    const auto active = [&](unsigned stream) -> std::optional<ActiveBlock>& {
      if (stream == 0) return store.active_block_;
      if (stream == 1) return store.active_tx_block_;
      return store.active_indirect_key_block_;
    };
    for (unsigned round = 0; round != 12; ++round) {
      for (unsigned stream = 0; stream != 3; ++stream) {
        const std::string value = "value-" + std::to_string(round);
        RecordLocation location;
        const StorageEngine::Impl::RecordWriteRequest request{
            .key_ = keys[stream],
            .value_ = value,
            .digest_ = ComputeDigest(keys[stream]),
            .mutation_sequence_ = round + 1,
            .written_location_ = &location,
            .tx_ = stream == 1 ? &tx : nullptr,
            .value_type_ = ValueType::kString,
            .indirect_key_record_ = stream == 2,
        };
        co_await store.store_state_mutex_.Lock();
        status = co_await impl.WriteRecordLocked(store, request);
        store.store_state_mutex_.Unlock(*store.worker_);
        if (!status.ok()) co_return status;
        if (round == 0)
          first[stream] = location;
        else if (location.block_id() != first[stream].block_id() ||
                 location.allocation_epoch() !=
                     first[stream].allocation_epoch() ||
                 location.record_offset() <= last[stream].record_offset())
          co_return absl::InternalError(
              "slot pressure discarded an append tail");
        last[stream] = location;
        // Retain the original location, like an indirect-key handle or a
        // grouped record. Reused buffers were poisoned below, so this prefix
        // must come from disk even while the new tail remains in memory.
        for (const auto& saved : {first[stream], location}) {
          auto loaded =
              co_await impl.LoadValueLocal(store, 0, keys[stream], saved, 1);
          if (!loaded.ok()) co_return loaded.status();
          const std::string_view actual(
              reinterpret_cast<const char*>(loaded->value().data()),
              loaded->value().size());
          const std::string expected =
              "value-" + std::to_string(saved.mutation_sequence_ - 1);
          if (actual != expected)
            co_return absl::DataLossError(
                "rebound stream read a stale buffer prefix");
        }
      }
      if (round == 0) {
        // The first request must keep the pinned peer appendable. Rechecking
        // the same demand while its donor is draining cannot pause a peer.
        auto* peer = impl.FindBlockState(store, last[2].block_id());
        peer->PinLocal();
        impl.YieldOneWriteBuffer(store, 1);
        impl.YieldOneWriteBuffer(store, 1);
        if (store.returning_write_buffers_ != 1 || !active(2)->write_buffer_id_)
          co_return absl::InternalError("one waiter paused both streams");
        impl.UnpinBlock(store, *peer, last[2].block_id());

        // A reader can pin the selected donor before flush completion. The
        // borrower must get the other slot without waiting for this pin.
        auto donor =
            std::find_if(last.begin(), last.end(), [&](const auto& loc) {
              auto* state = impl.FindBlockState(store, loc.block_id());
              return impl.StagingFor(store, *state)->yield_requested_;
            });
        if (donor == last.end())
          co_return absl::InternalError("fixture did not select a donor");
        auto* pinned = impl.FindBlockState(store, donor->block_id());
        pinned->PinLocal();
        auto replacement = co_await pool.AcquireWriteBuffer();
        if (!replacement.ok()) co_return replacement.status();
        if (!pinned->release_pending_ ||
            *replacement == impl.StagingFor(store, *pinned)->write_buffer_id_)
          co_return absl::InternalError("FIFO received the reader's slot");
        pool.ReleaseWriteBuffer(*replacement);
        impl.UnpinBlock(store, *pinned, donor->block_id());
      } else {
        YieldAllForTest(impl, store);
      }
      while (store.flush_running_) co_await bycorf::Yield(*store.worker_);
      if (pool.available_write_buffers() != 2 ||
          store.returning_write_buffers_ != 0)
        co_return absl::InternalError(
            "yield did not return both fixed buffers");
      for (unsigned stream = 0; stream != 3; ++stream) {
        auto* state = impl.FindBlockState(store, last[stream].block_id());
        auto* slot = impl.StagingFor(store, *state);
        if (!active(stream) || active(stream)->write_buffer_id_ != 0 || !slot ||
            slot->write_buffer_id_ != 0 || state->in_memory_ ||
            slot->durable_bytes_ != active(stream)->committed_bytes_ ||
            slot->record_count_ != round + 1 ||
            slot->header_sequence_ <= header_sequences[stream])
          co_return absl::InternalError("yield lost cumulative block metadata");
        header_sequences[stream] = slot->header_sequence_;
        impl.MaybeQueueDefrag(store, last[stream].block_id());
        if (state->defrag_queued_)
          co_return absl::InternalError(
              "bufferless active block became reclaimable");
        std::array<std::byte, kBlockHeaderBytes> pages;
        const auto [file, offset] = impl.FileOffset(last[stream].block_id());
        status = ReadExactlyAt(impl.devices_[file].path_, pages, offset);
        if (!status.ok()) co_return status;
        BlockHeader header;
        if (!DecodeBlockHeaderPages(pages, &header) ||
            header.record_count_ != round + 1 ||
            header.max_lsn_ != slot->max_lsn_ ||
            header.committed_bytes_ != slot->durable_bytes_)
          co_return absl::DataLossError(
              "resumed block header lost earlier records");
      }
      // Ensure neither a warm slot nor a previous owner's bytes can disguise
      // a missing disk read after rebinding.
      std::array<std::uint16_t, 2> ids{};
      for (auto& id : ids) {
        if (!pool.TryAcquireWriteBuffer(&id))
          co_return absl::InternalError("fixed buffer remained attached");
        auto buffer = pool.write_buffer(id);
        std::fill_n(buffer.data_, buffer.size_, std::byte{0xa5});
      }
      for (auto id : ids) pool.ReleaseWriteBuffer(id);
    }
    impl.SealActiveBlocks(store);
    for (const auto& location : last) {
      auto* state = impl.FindBlockState(store, location.block_id());
      if (state->staging_slot_ != 0)
        co_return absl::InternalError(
            "sealed bufferless block retained append metadata");
    }
    co_return absl::OkStatus();
  }

  static Task<absl::Status> RunTombStagingSweep(StorageEngine& storage,
                                                Scenario scenario) {
    auto& impl = *storage.impl_;
    auto& store = impl.CurrentStore();
    auto& pool = store.buffers_;
    auto status = co_await storage.ConfigureDefrag(
        {.action_ = DefragConfigAction::kPause});
    if (!status.ok()) co_return status;
    status = co_await storage.CompleteStorageStartup();
    if (!status.ok()) co_return status;
    auto poison_free_buffers = [&]() -> absl::Status {
      std::array<std::uint16_t, 2> ids{};
      absl::Cleanup release = [&] {
        for (auto id : ids)
          if (id != 0) pool.ReleaseWriteBuffer(id);
      };
      for (auto& id : ids) {
        if (!pool.TryAcquireWriteBuffer(&id))
          return absl::InternalError("tomb sweep retained a write buffer");
        auto buffer = pool.write_buffer(id);
        std::fill_n(buffer.data_, buffer.size_, std::byte{0xa5});
      }
      return absl::OkStatus();
    };
    const std::array<std::string, 3> keys{"disk-tomb", "staged-tomb",
                                          std::string(3072, 'k')};
    // The first pair is only on disk after rebinding; the remaining pairs
    // exist only in the new staging tail. Neither range can replace the other.
    for (unsigned i = 0; i != keys.size(); ++i) {
      auto wrote = co_await storage.Set(0, keys[i], "older-value");
      if (!wrote.ok()) co_return wrote.status();
      auto removed = co_await storage.Delete(0, keys[i]);
      if (!removed.ok()) co_return removed.status();
      if (i == 0) {
        if (scenario == Scenario::kTombStagingSweep) {
          // An entirely staged block has no disk prefix to scan or flush.
          status = co_await impl.RunTombRaider();
          if (!status.ok()) co_return status;
          auto* staged =
              impl.FindBlockState(store, store.active_block_->block_id_);
          if (impl.StagingFor(store, *staged)->durable_bytes_ !=
                  kBlockHeaderBytes ||
              staged->pin_count() != 0 || store.flush_running_)
            co_return absl::InternalError(
                "staged-only sweep flushed or retained its buffer");
          auto& partition = impl.PartitionForKey(store, keys[i]);
          auto* tomb =
              partition.indexes_[0].Find(ComputeDigest(keys[i]), keys[i]);
          if (!tomb || tomb->value_.kind() != RecordKind::kTombstone ||
              tomb->value_.unclaimed())
            co_return absl::InternalError(
                "staged-only sweep lost its tombstone");
        }
        YieldAllForTest(impl, store);
        while (store.flush_running_) co_await bycorf::Yield(*store.worker_);
        status = poison_free_buffers();
        if (!status.ok()) co_return status;
      }
    }
    // Force the staged long-key lookup to perform an async disk read. The
    // ordinary tail stays dirty, and scanning it must hold its buffer pin.
    impl.SealAppendStream(store, store.active_indirect_key_block_);
    while (store.flush_running_) co_await bycorf::Yield(*store.worker_);
    if (!store.active_block_)
      co_return absl::InternalError("fixture lost its active record block");
    const auto block_id = store.active_block_->block_id_;
    auto* state = impl.FindBlockState(store, block_id);
    auto* slot = impl.StagingFor(store, *state);
    const auto disk_boundary = slot->durable_bytes_;
    const auto append_boundary = state->committed_bytes_;
    if (disk_boundary <= kBlockHeaderBytes ||
        disk_boundary >= append_boundary ||
        slot->buffer_begin_ != disk_boundary)
      co_return absl::InternalError(
          "fixture needs a disk prefix and a dirty rebound tail");
    const auto rounds = storage.TombRaiderStats().rounds_;
#if LAVIK_FAULTS_ENABLED
    using Point = StorageEngine::Impl::TombRaiderTestPoint;
    bool injected = false;
    bool saw_pin = false;
    bool saw_disk = false;
    auto rebind = [&]() -> Task<absl::Status> {
      auto poisoned = poison_free_buffers();
      if (!poisoned.ok()) co_return poisoned;
      auto wrote =
          co_await storage.Set(0, "after-sweep-boundary", "later-value");
      if (!wrote.ok()) co_return wrote.status();
      auto* current = impl.StagingFor(store, *state);
      if (!store.active_block_ || store.active_block_->block_id_ != block_id ||
          !current || current->buffer_begin_ < append_boundary)
        co_return absl::InternalError(
            "sweep fixture did not rebind its original block");
      co_return absl::OkStatus();
    };
    impl.tomb_raider_test_hook_ = [&](Point point) -> Task<absl::Status> {
      if (point == Point::kAfterStagingPin) {
        saw_pin = true;
        if (state->pin_count() != 1)
          co_return absl::InternalError("staging scan did not pin its source");
      }
      if (point == Point::kAfterSweepRead) {
        saw_disk = true;
        if (state->pin_count() != 0)
          co_return absl::InternalError(
              "staging pin survived into disk scanning");
      }
      const bool fallback = scenario == Scenario::kTombStagingRebind &&
                            point == Point::kAfterSweepSnapshot;
      const bool yielding = (scenario == Scenario::kTombStagingYield ||
                             scenario == Scenario::kTombStagingCancel) &&
                            point == Point::kAfterStagingPin;
      if (fallback || yielding) {
        injected = true;
        YieldAllForTest(impl, store);
        while (store.flush_running_) co_await bycorf::Yield(*store.worker_);
        if (fallback) co_return co_await rebind();
        if (!state->release_pending_ || slot->write_buffer_id_ == 0 ||
            pool.available_write_buffers() != 1)
          co_return absl::InternalError(
              "flush recycled a pinned staging buffer");
        if (scenario == Scenario::kTombStagingCancel)
          co_return absl::CancelledError("injected staging scan cancellation");
      }
      if (scenario == Scenario::kTombStagingYield &&
          point == Point::kAfterStagingSweep) {
        if (state->pin_count() != 0 || state->release_pending_)
          co_return absl::InternalError("staging scan did not release its pin");
        co_return co_await rebind();
      }
      co_return absl::OkStatus();
    };
    absl::Cleanup reset_hook = [&] { impl.tomb_raider_test_hook_ = {}; };
#endif
    status = co_await impl.RunTombRaider();
#if LAVIK_FAULTS_ENABLED
    if (scenario == Scenario::kTombStagingCancel) {
      if (!absl::IsCancelled(status) || state->pin_count() != 0 ||
          state->release_pending_ || pool.available_write_buffers() != 2 ||
          storage.TombRaiderStats().rounds_ != rounds)
        co_return absl::InternalError(
            "aborted staging sweep leaked pins or reaped candidates");
      impl.tomb_raider_test_hook_ = {};
      status = co_await impl.RunTombRaider();
    } else if (!saw_disk ||
               (scenario == Scenario::kTombStagingRebind ? saw_pin
                                                         : !saw_pin)) {
      co_return absl::InternalError(
          "tomb sweep did not use the expected memory/disk ranges");
    }
    if (scenario != Scenario::kTombStagingSweep && !injected)
      co_return absl::InternalError("staging sweep race was not injected");
#endif
    if (!status.ok()) co_return status;
    slot = impl.StagingFor(store, *state);
    if (state->pin_count() != 0 || !slot || !store.active_block_ ||
        store.active_block_->block_id_ != block_id ||
        storage.TombRaiderStats().rounds_ != rounds + 1)
      co_return absl::InternalError(
          "sweep leaked a pin or sealed its source block");
    if (scenario == Scenario::kTombStagingSweep &&
        (slot->durable_bytes_ != disk_boundary || store.flush_running_ ||
         !store.flush_queue_.empty()))
      co_return absl::InternalError("staging sweep forced a flush");
    for (const auto& key : keys) {
      auto& partition = impl.PartitionForKey(store, key);
      auto found = co_await impl.FindVerifiedEntry(store, partition.indexes_[0],
                                                   ComputeDigest(key), key);
      if (!found.ok()) co_return found.status();
      if (!*found || (*found)->value_.kind() != RecordKind::kTombstone ||
          (*found)->value_.unclaimed())
        co_return absl::InternalError(
            "tomb sweep missed an older staged or disk value");
    }
    co_return absl::OkStatus();
  }

  /// A write that a full device refused starts a round. By default, the device
  /// cannot read a block, and the round must end without stopping the server.
  static Task<absl::Status> RunFullDeviceRound(StorageEngine& storage,
                                               Scenario scenario) {
#if LAVIK_FAULTS_ENABLED
    auto& impl = *storage.impl_;
    auto& store = impl.CurrentStore();
    auto status = co_await storage.ConfigureDefrag(
        {.action_ = DefragConfigAction::kPause});
    if (!status.ok()) co_return status;
    status = co_await storage.CompleteStorageStartup();
    if (!status.ok()) co_return status;
    // Together the tombstones need more than a quarter of one block. The tag
    // puts all keys into one partition.
    const std::string tail(2000, 'k');
    for (unsigned i = 0; i != 1500; ++i) {
      const std::string key = "{t}" + std::to_string(i) + tail;
      auto wrote = co_await storage.Set(0, key, "value");
      if (!wrote.ok()) co_return wrote.status();
      auto removed = co_await storage.Delete(0, key);
      if (!removed.ok()) co_return removed.status();
    }
    const bool mixed_keys = scenario == Scenario::kFullDeviceMixedKeys;
    for (unsigned i = 0; mixed_keys && i != 3000; ++i) {
      auto wrote = co_await storage.Set(0, "{t}" + std::to_string(i), "value");
      if (!wrote.ok()) co_return wrote.status();
    }
    impl.SealActiveBlocks(store);
    while (store.flush_running_ || store.standby_prefetch_pending_)
      co_await bycorf::Yield(*store.worker_);

    // Hide the free blocks instead of filling the device.
    auto& allocator = *impl.device_allocators_[0];
    const auto pristine = std::exchange(allocator.next_pristine_,
                                        impl.devices_[0].capacity_blocks_);
    auto ready = std::exchange(allocator.ready_blocks_, {});
    auto cold = std::exchange(allocator.cold_free_, {});
    const auto reserve =
        std::exchange(impl.defrag_reserve_blocks_[0], std::size_t{1});
    using Point = StorageEngine::Impl::TombRaiderTestPoint;
    bool unreadable = scenario == Scenario::kFullDeviceReadError;
    unsigned refused_reads = 0;
    impl.tomb_raider_test_hook_ = [&](Point point) -> Task<absl::Status> {
      if (!unreadable || point != Point::kRecordBlockRead)
        co_return absl::OkStatus();
      ++refused_reads;
      co_return absl::UnknownError("fixture read failure");
    };
    absl::Cleanup restore = [&] {
      impl.tomb_raider_test_hook_ = {};
      allocator.next_pristine_ = pristine;
      allocator.ready_blocks_ = std::move(ready);
      allocator.cold_free_ = std::move(cold);
      impl.defrag_reserve_blocks_[0] = reserve;
    };

    const auto rounds = storage.TombRaiderStats().rounds_;
    const auto tombstones = co_await impl.CountTombstonesLocal(store);
    const auto started = std::chrono::steady_clock::now();
    StorageEngine::Impl::FullDeviceSchedule schedule;
    impl.refused_writes_.fetch_add(1);
    if (mixed_keys) {
      // The short keys that are still there hide how large the tombstones are.
      if (tombstones.disk_bytes_ >= kStorageBlockBytes / 4)
        co_return absl::InternalError("fixture estimate is not too small");
      if (!co_await impl.MakeRoomOnFullDevice(store, schedule))
        co_return absl::InternalError("long tombstones did not start a round");
      co_return absl::OkStatus();
    }
    const bool recover = scenario == Scenario::kRecoveredDuringSweep;
    if (recover || scenario == Scenario::kFullDeviceSwitchedOff) {
      impl.tomb_raider_test_hook_ = [&](Point point) -> Task<absl::Status> {
        if (point != Point::kAfterMark) co_return absl::OkStatus();
        // Paused defrag would prevent the second round as well.
        impl.defrag_config_.paused_.store(false);
        if (recover) {
          // Another allocation fails before an unrelated retirement restores
          // capacity. Completing this round must not swallow that refusal.
          impl.refused_writes_.fetch_add(1);
          allocator.next_pristine_ = pristine;
          allocator.ready_blocks_ = ready;
          allocator.cold_free_ = cold;
          co_return absl::OkStatus();
        }
        auto changed = impl.ApplyTombRaiderConfig(
            {.action_ = TombRaiderConfigAction::kInterval,
             .value_ = 60 * 60 * 1000});
        if (!changed.ok()) co_return changed;
        co_return impl.ApplyTombRaiderConfig(
            {.action_ = TombRaiderConfigAction::kOff});
      };
      const bool ran = co_await impl.MakeRoomOnFullDevice(store, schedule);
      impl.defrag_config_.paused_.store(true);
      if (!ran || storage.TombRaiderStats().rounds_ != rounds + 1 ||
          storage.TombRaiderStats().space_rounds_ != 1)
        co_return absl::InternalError("unexpected pressure follow-up round");
      if (recover &&
          (schedule.refused_writes_ != 1 || impl.refused_writes_.load() != 2))
        co_return absl::InternalError("lost a refusal during the sweep");
      const auto kept = co_await impl.CountTombstonesLocal(store);
      // Otherwise no second round would follow anyway.
      if (kept.count_ <= tombstones.count_ / 2)
        co_return absl::InternalError("fixture round removed the tombstones");
      co_return absl::OkStatus();
    }
    if (scenario == Scenario::kFullDeviceShortRead) {
      // Let the data file end inside the first chunk of the first block.
      const std::uint64_t file_bytes =
          impl.devices_[0].capacity_blocks_ * kStorageBlockBytes;
      std::uint64_t end = file_bytes;
      impl.ForEachOwnedBlock(store, [&](std::uint64_t id, BlockState& state) {
        if (state.kind_ == BlockKind::kRecords)
          end = std::min(end, impl.FileOffset(id).second + kDirectIoAlignment);
      });
      const char* path = impl.options_.data_files_[0].c_str();
      if (::truncate(path, end) != 0)
        co_return absl::ErrnoToStatus(errno, "cannot shorten the data file");
      const bool ran = co_await impl.MakeRoomOnFullDevice(store, schedule);
      if (::truncate(path, file_bytes) != 0)
        co_return absl::ErrnoToStatus(errno, "cannot extend the data file");
      if (!ran || storage.TombRaiderStats().rounds_ != rounds)
        co_return absl::InternalError("fixture round read all blocks");
      if (impl.RuntimeFailureLatched() || store.write_failed_)
        co_return absl::InternalError("a short read stopped the server");
      co_return absl::OkStatus();
    }
    bool ran = co_await impl.MakeRoomOnFullDevice(store, schedule);
    if (!ran || refused_reads != 1)
      co_return absl::InternalError("fixture round did not read its block");
    if (impl.RuntimeFailureLatched() || store.write_failed_)
      co_return absl::InternalError("a round for a full device stopped it");
    const auto kept = co_await impl.CountTombstonesLocal(store);
    if (storage.TombRaiderStats().rounds_ != rounds ||
        kept.count_ != tombstones.count_)
      co_return absl::InternalError("a round removed unproven tombstones");
    if (schedule.next_ - started < std::chrono::seconds(10))
      co_return absl::InternalError("the next round does not wait");

    // Later rounds still run.
    unreadable = false;
    schedule.next_ = {};
    impl.refused_writes_.fetch_add(1);
    ran = co_await impl.MakeRoomOnFullDevice(store, schedule);
    if (!ran || storage.TombRaiderStats().rounds_ != rounds + 1)
      co_return absl::InternalError("no round followed the failed one");
    co_return absl::OkStatus();
#else
    (void)storage;
    (void)scenario;
    co_return absl::UnimplementedError("requires tomb raider hooks");
#endif
  }

  /// A round that compacts must pause after a block that it rewrote and freed.
  /// If a full sync begins, it must not even finish the block.
  static Task<absl::Status> RunCompaction(StorageEngine& storage,
                                          Scenario scenario) {
    auto& impl = *storage.impl_;
    auto& store = impl.CurrentStore();
    auto status = co_await storage.CompleteStorageStartup();
    if (!status.ok()) co_return status;
    if (scenario == Scenario::kFullDevicePolling) {
      StorageEngine::Impl::FullDeviceSchedule schedule;
      const auto reserve = impl.defrag_reserve_blocks_[0];
      absl::Cleanup restore = [&] { impl.defrag_reserve_blocks_[0] = reserve; };
      impl.defrag_reserve_blocks_[0] = impl.FreeBlocks(0);
      impl.refused_writes_.fetch_add(1);
      if (co_await impl.MakeRoomOnFullDevice(store, schedule) ||
          schedule.refused_writes_ != 0)
        co_return absl::InternalError("missed pressure before enough deletes");
      impl.defrag_reserve_blocks_[0] = reserve;
      schedule.next_ = {};
      if (co_await impl.MakeRoomOnFullDevice(store, schedule) ||
          schedule.refused_writes_ != 1)
        co_return absl::InternalError("did not acknowledge restored capacity");
      // Without a new refusal, another poll must skip probing devices.
      impl.defrag_reserve_blocks_[0] = impl.FreeBlocks(0);
      if (co_await impl.MakeRoomOnFullDevice(store, schedule) ||
          schedule.next_ != std::chrono::steady_clock::time_point{})
        co_return absl::InternalError("continued polling after recovery");
      impl.refused_writes_.fetch_add(1);
      if (co_await impl.MakeRoomOnFullDevice(store, schedule) ||
          schedule.next_ == std::chrono::steady_clock::time_point{})
        co_return absl::InternalError("ignored a subsequent refusal");
      co_return absl::OkStatus();
    }
    // One sealed block with too little garbage for defrag.
    const std::string value(4096, 'v');
    for (unsigned i = 0; i != 600; ++i) {
      auto wrote =
          co_await storage.Set(0, "key-" + std::to_string(i % 500), value);
      if (!wrote.ok()) co_return wrote.status();
    }
    if (!store.active_block_)
      co_return absl::InternalError("fixture lost its active record block");
    const auto block_id = store.active_block_->block_id_;
    auto* state = impl.FindBlockState(store, block_id);
    const auto epoch = state->allocation_epoch_;
    impl.SealActiveBlocks(store);
    const auto has_garbage = [&] {
      const std::uint64_t used = state->committed_bytes_ - kBlockHeaderBytes;
      return (used - state->live_bytes_) * 10 >= used;
    };
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(30);
    while (store.flush_running_ || state->in_memory_ || !has_garbage()) {
      if (std::chrono::steady_clock::now() >= deadline)
        co_return absl::DeadlineExceededError("fixture block was not sealed");
      co_await bycorf::Yield(*store.worker_);
    }
    if (state->defrag_queued_)
      co_return absl::InternalError("defrag took the block of the fixture");
    // The round pauses once for each block.
    unsigned blocks = 0;
    impl.ForEachOwnedBlock(store, [&](std::uint64_t, BlockState& owned) {
      if ((owned.kind_ == BlockKind::kRecords ||
           owned.kind_ == BlockKind::kTransaction) &&
          owned.committed_bytes_ > kBlockHeaderBytes)
        ++blocks;
    });

    const auto reserve = impl.defrag_reserve_blocks_[0];
    absl::Cleanup restore = [&] { impl.defrag_reserve_blocks_[0] = reserve; };
    if (scenario == Scenario::kCompactionRecovered) {
      // A second, denser block would be moved at the next threshold.
      for (unsigned i = 0; i != 520; ++i) {
        auto wrote =
            co_await storage.Set(0, "dense-" + std::to_string(i % 500), value);
        if (!wrote.ok()) co_return wrote.status();
      }
      if (!store.active_block_)
        co_return absl::InternalError("fixture lost the denser block");
      const auto dense = store.active_block_->block_id_;
      const auto dense_epoch =
          impl.FindBlockState(store, dense)->allocation_epoch_;
      impl.SealActiveBlocks(store);
      while (store.flush_running_ ||
             impl.FindBlockState(store, dense)->in_memory_) {
        if (std::chrono::steady_clock::now() >= deadline)
          co_return absl::DeadlineExceededError("denser block was not sealed");
        co_await bycorf::Yield(*store.worker_);
      }
      impl.defrag_reserve_blocks_[0] = impl.FreeBlocks(0);
      impl.defrag_config_.record_sleep_us_.store(100);
      bool ended = false;
      bool released = false;
      const auto recover = [&]() -> Task<absl::Status> {
        while (!ended) {
          const auto* active = impl.FindBlockState(store, block_id);
          if (!active || active->allocation_epoch_ != epoch ||
              active->defragging_)
            break;
          co_await bycorf::Yield(*store.worker_);
        }
        // Model an unrelated retirement while the first block is in flight.
        impl.defrag_reserve_blocks_[0] = reserve;
        released = true;
        co_return absl::OkStatus();
      };
      store.worker_->SpawnBackground(recover());
      const auto rounds = storage.TombRaiderStats().rounds_;
      status = co_await impl.RunTombRaider(/*compact=*/true);
      ended = true;
      while (!released) co_await bycorf::Yield(*store.worker_);
      if (!status.ok()) co_return status;
      const auto* first = impl.FindBlockState(store, block_id);
      const auto* second = impl.FindBlockState(store, dense);
      if ((first && first->allocation_epoch_ == epoch) || !second ||
          second->allocation_epoch_ != dense_epoch ||
          storage.TombRaiderStats().rounds_ != rounds + 1)
        co_return absl::InternalError(
            "defrag did not stop at recovered capacity or sweep did not "
            "finish");
      co_return absl::OkStatus();
    }

    impl.defrag_reserve_blocks_[0] = impl.FreeBlocks(0);
    if (scenario == Scenario::kCompactionCancel) {
      // Suspends the pass after each record.
      impl.defrag_config_.record_sleep_us_.store(1000);
      bool round_ended = false;
      std::optional<absl::Status> full_sync;
      const auto begin_full_sync = [&]() -> Task<absl::Status> {
        while (!state->defragging_ && !round_ended)
          co_await bycorf::Yield(*store.worker_);
        const auto token = co_await impl.BeginPopulationChange(1);
        absl::Status cancelled = token.status();
        if (token.ok())
          cancelled = co_await impl.CancelPopulationChange(*token);
        full_sync = cancelled;
        co_return cancelled;
      };
      store.worker_->SpawnBackground(begin_full_sync());
      status = co_await impl.RunTombRaider(/*compact=*/true);
      round_ended = true;
      while (!full_sync) co_await bycorf::Yield(*store.worker_);
      if (!status.ok()) co_return status;
      if (!full_sync->ok()) co_return *full_sync;
      state = impl.FindBlockState(store, block_id);
      if (state == nullptr || state->allocation_epoch_ != epoch ||
          state->defragging_)
        co_return absl::InternalError("the full sync waited for the block");
      co_return absl::OkStatus();
    }

    constexpr auto kPause = std::chrono::milliseconds(1000);
    impl.tomb_raider_config_.block_sleep_ms_.store(kPause.count());
    const auto started = std::chrono::steady_clock::now();
    status = co_await impl.RunTombRaider(/*compact=*/true);
    if (!status.ok()) co_return status;
    const auto elapsed = std::chrono::steady_clock::now() - started;
    state = impl.FindBlockState(store, block_id);
    if (state != nullptr && state->allocation_epoch_ == epoch)
      co_return absl::InternalError("the round did not free the block");
    if (elapsed < blocks * kPause)
      co_return absl::InternalError("the round did not pause after the block");
    co_return absl::OkStatus();
  }

  static Task<absl::Status> RunGroupedPublication(StorageEngine& storage) {
    auto& impl = *storage.impl_;
    auto& store = impl.CurrentStore();
    constexpr std::string_view key = "prepared-same-key";
    std::vector<std::string> names;
    names.reserve(1024);
    std::vector<ScoredMemberView> seed;
    for (unsigned i = 0; i < 1024; ++i) {
      names.push_back(std::to_string(i) + std::string(128, 'm'));
      seed.push_back({names.back(), double(i)});
    }
    auto seeded = co_await storage.ExecuteSortedSet(
        0, key, {.kind_ = SortedSetOperationKind::kAdd, .entries_ = seed});
    if (!seeded.ok()) co_return seeded.status();
    const auto digest = ComputeDigest(key);
    std::array<std::string, 2> changed_members;
    std::array<double, 2> expected;
    {
      auto lock = co_await tx::CurrentTxShard().AcquireKey(
          0, tx::FingerprintOf(digest), tx::LockMode::kExclusive);
      co_await store.store_state_mutex_.Lock();
      UnlockGuard unlock(&store.store_state_mutex_, store.worker_);
      auto& partition = impl.PartitionForKey(store, key);
      const auto before = partition.grouped_objects_[0].CurrentForMutation(key);
      if (!before || before->ordered_directory().groups().size() < 4)
        co_return absl::InternalError(
            "fixture did not create separate ordered pages");
      const auto& directory = before->ordered_directory();
      std::array<OrderedCollectionMutationPlan, 2> plans;
      std::array<StorageEngine::Impl::SortedSetMemberMutation, 2> members;
      for (unsigned i = 0; i < 2; ++i) {
        const auto id = i == 0 ? directory.root().first_group_
                               : directory.root().last_group_;
        auto loaded = co_await impl.LoadOrderedGroupSnapshot(
            store, partition, 0, key, digest, before, id, false);
        if (!loaded.ok()) co_return loaded.status();
        auto& page = loaded->snapshot_;
        auto selected = page.entries_.begin();
        if (i != 0) {
          const auto first =
              directory.member_directory()->Find(changed_members[0])->id_;
          selected = std::find_if(
              page.entries_.begin(), page.entries_.end(),
              [&](const auto& entry) {
                return directory.member_directory()->Find(entry.value_)->id_ !=
                       first;
              });
          if (selected == page.entries_.end())
            co_return absl::InternalError(
                "fixture has no independent member leaf");
        }
        selected->score_ += 0.125;
        changed_members[i] = selected->value_;
        expected[i] = selected->score_;
        plans[i].root_ = directory.root();
        plans[i].expected_sequence_ = before->revision();
        plans[i].changed_ = true;
        plans[i].writes_.push_back(std::move(page));
        auto prepared = co_await impl.PrepareSortedSetMembers(
            store, partition, 0, key, digest, before, plans[i]);
        if (!prepared.ok()) co_return prepared.status();
        members[i] = std::move(*prepared);
      }
      // Both private plans name the same old root. Publish the second first;
      // the first must retain its changed page and decision in the final root.
      std::uint64_t revision = before->revision();
      for (unsigned i : {1, 0}) {
        absl::Status status;
        if (i == 1) {
          store.store_state_mutex_.Unlock(*store.worker_);
          while (store.tx_commit_runner_)
            co_await bycorf::Yield(*store.worker_);
          co_await store.store_state_mutex_.Lock();
          YieldAllForTest(impl, store);
          store.store_state_mutex_.Unlock(*store.worker_);
          while (store.flush_running_ || !store.flush_queue_.empty())
            co_await bycorf::Yield(*store.worker_);
          co_await store.store_state_mutex_.Lock();
          std::vector<std::uint16_t> held;
          std::uint16_t slot = 0;
          while (store.buffers_.TryAcquireWriteBuffer(&slot))
            held.push_back(slot);
          if (held.empty())
            co_return absl::InternalError("fixture has no free write slots");
          const auto next_id = tx::TxRuntime::Get()->next_txid_.load();
          auto pending = impl.CommitGroupedOrderedMutationLocked(
              store, partition, 0, key, digest, before, std::move(plans[i]), 0,
              nullptr, nullptr, nullptr, &members[i]);
          auto handle = std::move(pending).ReleaseHandle();
          pending = decltype(pending)(handle);
          handle.resume();
          const bool waited =
              !pending.done() && store.buffers_.has_write_waiters();
          // Admission allocated the transaction ID, but the unavailable staging
          // slot must keep revision allocation and all graph changes pending.
          const bool deferred_revision =
              tx::TxRuntime::Get()->next_txid_.load() == next_id + 1;
          const bool unchanged = partition.grouped_objects_[0]
                                     .CurrentForMutation(key)
                                     ->revision() == revision;
          for (auto id : held) store.buffers_.ReleaseWriteBuffer(id);
          while (!pending.done()) co_await bycorf::Yield(*store.worker_);
          status = std::move(pending).TakeResult();
          if (!waited || !deferred_revision || !unchanged)
            co_return absl::InternalError(
                "prepared batch assigned publication order before capacity");
        } else {
          status = co_await impl.CommitGroupedOrderedMutationLocked(
              store, partition, 0, key, digest, before, std::move(plans[i]), 0,
              nullptr, nullptr, nullptr, &members[i]);
        }
        if (!status.ok()) co_return status;
        const auto current =
            partition.grouped_objects_[0].CurrentForMutation(key);
        if (current->revision() <= revision ||
            current->ordered_directory().root().item_count_ != 1024)
          co_return absl::InternalError(
              "merged publication lost version/count");
        revision = current->revision();
      }
    }
    std::array<std::string_view, 2> requested{changed_members[0],
                                              changed_members[1]};
    auto result = co_await storage.ExecuteSortedSet(
        0, key,
        {.kind_ = SortedSetOperationKind::kScores, .members_ = requested});
    if (!result.ok()) co_return result.status();
    if (result->scores_.size() != 2 || result->scores_[0] != expected[0] ||
        result->scores_[1] != expected[1])
      co_return absl::InternalError("merged publication lost a member update");
    auto range = co_await storage.ExecuteSortedSet(
        0, key, {.kind_ = SortedSetOperationKind::kRange});
    if (!range.ok()) co_return range.status();
    for (unsigned i = 0; i < 2; ++i) {
      auto found = std::find_if(
          range->members_.begin(), range->members_.end(),
          [&](const auto& item) { return item.member_ == changed_members[i]; });
      if (found == range->members_.end() || found->score_ != expected[i])
        co_return absl::InternalError(
            "merged publication lost an ordered update");
    }
    while (store.tx_commit_runner_) co_await bycorf::Yield(*store.worker_);
    if (impl.RuntimeFailureLatched())
      co_return absl::InternalError("merged publication commit failed");
    co_return absl::OkStatus();
  }

  /// Seeds a multi-leaf ZSET on the fixture's owner worker to check unmetered
  /// reads, rejected admission followed by retry, or one view across lock
  /// waits. Manually started coroutines are drained before their borrowed
  /// inputs die.
  static Task<absl::Status> RunGroupedRead(StorageEngine& storage,
                                           Scenario scenario) {
    auto& impl = *storage.impl_;
    auto& store = impl.CurrentStore();
    constexpr std::string_view key = "grouped-score-read";
    std::vector<std::string> names;
    names.reserve(1024);
    std::vector<ScoredMemberView> seed;
    for (unsigned i = 0; i < 1024; ++i) {
      names.push_back(std::to_string(i) + std::string(128, 'm'));
      seed.push_back({names.back(), double(i)});
    }
    auto seeded = co_await storage.ExecuteSortedSet(
        0, key, {.kind_ = SortedSetOperationKind::kAdd, .entries_ = seed});
    if (!seeded.ok()) co_return seeded.status();
    while (store.tx_commit_runner_) co_await bycorf::Yield(*store.worker_);
    const auto digest = ComputeDigest(key);
    const auto object = impl.PartitionForKey(store, key)
                            .grouped_objects_[0]
                            .CurrentForMutation(key);
    if (!object || !object->has_member_index())
      co_return absl::InternalError("fixture did not create member leaves");

    if (scenario == Scenario::kGroupedReadPlanWait ||
        scenario == Scenario::kGroupedReadPlanChanged) {
      const auto& directory = object->ordered_directory();
      const auto middle = directory.groups().size() / 2;
      if (middle < 3)
        co_return absl::InternalError("fixture needs separate range pages");
      const auto rank = directory.CountBefore(middle + 1) - 1;
      auto parent = co_await tx::CurrentTxShard().AcquireKey(
          0, tx::FingerprintOf(digest), tx::LockMode::kIntentExclusive);
      if (!store.group_locks_)
        store.group_locks_ = std::make_unique<GroupedLockTable>(*store.worker_);
      auto gate = store.group_locks_->MakeLockSet(
          {0, tx::FingerprintOf(digest), object->incarnation()});
      co_await gate.Acquire(
          {GroupedLockIndex::kOrdered, {directory.groups()[middle].id_, 0}},
          GroupedLockMode::kExclusive);
      SortedSetOperation query{.kind_ = SortedSetOperationKind::kRange,
                               .first_ = static_cast<std::int64_t>(rank),
                               .last_ = static_cast<std::int64_t>(rank)};
      auto read = storage.ExecuteSortedSet(0, key, query);
      auto handle = std::move(read).ReleaseHandle();
      read = decltype(read)(handle);
      handle.resume();
      EXPECT_FALSE(read.done());
      const bool changed = scenario == Scenario::kGroupedReadPlanChanged;
      absl::Status mutation_status;
      if (changed) {
        // Removing an unrelated prefix member moves this rank from the
        // locked page's last entry to the next page. The resumed reader must
        // reject its old coverage and obtain the current whole-key view.
        const std::array<std::string_view, 1> removed{names.front()};
        auto result = co_await storage.ExecuteSortedSet(
            0, key,
            {.kind_ = SortedSetOperationKind::kRemove,
             .members_ = removed,
             .prepare_unlocked_ = true});
        if (!result.ok())
          mutation_status = result.status();
        else
          EXPECT_EQ(result->changed_, 1);
      }
      gate.Reset();
      parent.Reset();
      while (!read.done()) co_await bycorf::Yield(*store.worker_);
      auto result = std::move(read).TakeResult();
      if (!mutation_status.ok()) co_return mutation_status;
      if (!result.ok()) co_return result.status();
      EXPECT_EQ(result->length_, names.size() - changed);
      EXPECT_EQ(result->member_count(), 1);
      if (result->member_count() == 1)
        EXPECT_EQ(result->member_view(0).member_, names[rank + changed]);
      EXPECT_EQ(store.group_locks_->size(), 0);
      co_return absl::OkStatus();
    }

    if (scenario == Scenario::kGroupedRankSingleRead) {
      auto paused = co_await storage.ConfigureDefrag(
          {.action_ = DefragConfigAction::kPause});
      if (!paused.ok()) co_return paused;
      // Drain staging so each member/ordered payload requires physical IO.
      // Background cleaners are disabled by the fixture; the short parent
      // key and resident directory require no separate key/root reads.
      YieldAllForTest(impl, store);
      while (store.flush_running_ || !store.flush_queue_.empty())
        co_await bycorf::Yield(*store.worker_);
      for (unsigned index : {0u, 900u, 1024u}) {
        const bool present = index < names.size();
        const std::array<std::string_view, 1> requested{
            present ? std::string_view(names[index]) : "missing"};
        for (bool reverse : {false, true}) {
          const auto before =
              co_await CollectWorkerMetrics(CommandMetricsDetail::kNone);
          auto read = co_await storage.ExecuteSortedSet(
              0, key,
              {.kind_ = SortedSetOperationKind::kRank,
               .members_ = requested,
               .reverse_ = reverse});
          if (!read.ok()) co_return read.status();
          const auto after =
              co_await CollectWorkerMetrics(CommandMetricsDetail::kNone);
          EXPECT_EQ(after.storage_reads_.operations_ -
                        before.storage_reads_.operations_,
                    present ? 2 : 1)
              << "index=" << index << " reverse=" << reverse;
          EXPECT_EQ(read->length_, 1024);
          if (present) {
            EXPECT_EQ(read->rank_, reverse ? 1023 - index : index);
            EXPECT_EQ(read->rank_score_, index);
          } else {
            EXPECT_FALSE(read->rank_);
            EXPECT_FALSE(read->rank_score_);
          }
        }
      }
      co_return absl::OkStatus();
    }

    if (scenario == Scenario::kGroupedReadCommonView) {
      unsigned other = 900;
      auto first = object->directory().Find(names[0])->id_;
      while (other < names.size() &&
             object->directory().Find(names[other])->id_ == first)
        ++other;
      if (other == names.size())
        co_return absl::InternalError("fixture has no disjoint member leaf");
      std::array<std::string_view, 2> members{names[0], names[other]};
      std::array<double, 2> scores{0, double(other)};
      auto last = object->directory().Find(members[1])->id_;
      if (last < first) {
        std::swap(first, last);
        std::swap(members[0], members[1]);
        std::swap(scores[0], scores[1]);
      }
      auto parent = co_await tx::CurrentTxShard().AcquireKey(
          0, tx::FingerprintOf(digest), tx::LockMode::kIntentExclusive);
      if (!store.group_locks_)
        store.group_locks_ = std::make_unique<GroupedLockTable>(*store.worker_);
      const GroupedLockObject identity{0, tx::FingerprintOf(digest),
                                       object->incarnation()};
      auto gate = store.group_locks_->MakeLockSet(identity);
      co_await gate.Acquire({GroupedLockIndex::kMember, last},
                            GroupedLockMode::kExclusive);
      const std::array<ScoredMemberView, 1> later{
          {{members[1], scores[1] + 0.25}}};
      const std::array<ScoredMemberView, 1> earlier{
          {{members[0], scores[0] + 0.5}}};
      // Reverse request order also checks identity sorting and duplicate
      // projection. Named operations outlive every suspended coroutine.
      const std::array<std::string_view, 3> requested{members[1], members[0],
                                                      members[1]};
      SortedSetOperation later_op{.kind_ = SortedSetOperationKind::kAdd,
                                  .entries_ = later,
                                  .prepare_unlocked_ = true};
      SortedSetOperation earlier_op{.kind_ = SortedSetOperationKind::kAdd,
                                    .entries_ = earlier,
                                    .prepare_unlocked_ = true};
      SortedSetOperation read_op{.kind_ = SortedSetOperationKind::kScores,
                                 .members_ = requested};
      auto start = [](auto task) {
        auto handle = std::move(task).ReleaseHandle();
        task = decltype(task)(handle);
        handle.resume();
        return task;
      };
      // Queue the later writer before the reader. Neither can reach page IO
      // while the gate holds that leaf. The reader must retain the earlier
      // leaf while waiting, fencing a second real point writer on it.
      co_await store.store_state_mutex_.Lock();
      store.store_state_mutex_.Unlock(*store.worker_);
      auto later_write = start(storage.ExecuteSortedSet(0, key, later_op));
      auto read = start(storage.ExecuteSortedSet(0, key, read_op));
      EXPECT_FALSE(later_write.done());
      EXPECT_FALSE(read.done());
      {
        auto probe = store.group_locks_->MakeLockSet(identity);
        auto acquire = probe.Acquire({GroupedLockIndex::kMember, first},
                                     GroupedLockMode::kExclusive);
        const bool available = acquire.await_ready();
        EXPECT_FALSE(available) << "reader released its earlier leaf";
        if (available) acquire.await_resume();
      }
      auto earlier_write = start(storage.ExecuteSortedSet(0, key, earlier_op));
      EXPECT_FALSE(earlier_write.done());
      gate.Reset();
      while (!later_write.done() || !read.done() || !earlier_write.done())
        co_await bycorf::Yield(*store.worker_);
      auto later_result = std::move(later_write).TakeResult();
      auto read_result = std::move(read).TakeResult();
      auto earlier_result = std::move(earlier_write).TakeResult();
      if (!later_result.ok()) co_return later_result.status();
      if (!read_result.ok()) co_return read_result.status();
      if (!earlier_result.ok()) co_return earlier_result.status();
      const std::vector<std::optional<double>> expected{
          scores[1] + 0.25, scores[0], scores[1] + 0.25};
      EXPECT_EQ(read_result->scores_, expected);
      parent.Reset();
      auto current = co_await storage.ExecuteSortedSet(0, key, read_op);
      if (!current.ok()) co_return current.status();
      EXPECT_EQ(current->scores_,
                (std::vector<std::optional<double>>{
                    scores[1] + 0.25, scores[0] + 0.5, scores[1] + 0.25}));
      co_return absl::OkStatus();
    }

    const std::array<std::string_view, 4> members{names[0], names[900],
                                                  names[0], "missing"};
    if (scenario == Scenario::kGroupedReadAdmissionFailure) {
      // Acquire the parent first so the only failing admission is the real
      // member-lock plan, not key-lock or fixture construction.
      auto parent = co_await tx::CurrentTxShard().AcquireKey(
          0, tx::FingerprintOf(digest), tx::LockMode::kIntentShared);
      const auto before = GetMemoryStats();
      absl::Status rejected;
      {
        absl::Cleanup restore = [&] {
          (void)InitMemoryLimit(before.max_bytes_, 1);
        };
        const auto limited = InitMemoryLimit(1, 1);
        if (!limited.ok()) co_return limited;
        auto result = co_await impl.TryConcurrentSortedSetRead(
            0, key, digest,
            {.kind_ = SortedSetOperationKind::kScores, .members_ = members});
        if (result.ok())
          co_return absl::InternalError("read plan ignored its memory limit");
        rejected = result.status();
      }
      EXPECT_EQ(GetErrorDetail(rejected), ErrorDetail::kMemoryLimit)
          << rejected;
      EXPECT_EQ(rejected.message(), "OOM Sorted Set group read plan");
      const auto after = GetMemoryStats();
      EXPECT_EQ(after.rejected_commands_, before.rejected_commands_ + 1);
      EXPECT_EQ(after.admission_pending_bytes_,
                before.admission_pending_bytes_);
    }
    // Exercise both the direct ZSCORE projection and the batched lookup plan.
    // The retry after failed admission also proves key/store state was
    // released.
    for (std::size_t count : {1u, 4u}) {
      auto read = co_await storage.ExecuteSortedSet(
          0, key,
          {.kind_ = SortedSetOperationKind::kScores,
           .members_ = std::span(members).first(count)});
      if (!read.ok()) co_return read.status();
      const std::vector<std::optional<double>> expected{0, 900, 0,
                                                        std::nullopt};
      EXPECT_EQ(read->scores_,
                (std::vector<std::optional<double>>{expected.begin(),
                                                    expected.begin() + count}));
    }
    if (scenario == Scenario::kGroupedReadUnmetered) {
      // Exercise both inline and heap-backed lock plans before the memory
      // limiter is initialized; an unmetered reservation reports zero bytes.
      for (std::int64_t last : {1, 1023}) {
        auto range = co_await storage.ExecuteSortedSet(
            0, key, {.kind_ = SortedSetOperationKind::kRange, .last_ = last});
        if (!range.ok()) co_return range.status();
        EXPECT_EQ(range->member_count(), last + 1);
      }
    }
    co_return absl::OkStatus();
  }

  /// Runs on the prepared storage owner's worker; failures reach the service
  /// result. Specialized scenarios manage their own holds, while the relocation
  /// cases below deliberately exhaust buffers and hold the allocation gate.
  // A ring outlives its killed process until the last request ended. Until then
  // it has to keep others out, although the lock is gone.
  static absl::Status CheckRingKeepsOthersOut(StorageEngine& storage) {
    auto& options = storage.impl_->options_;
    options.data_file_locks_.reset();
    const auto other =
        DataFileLocks::Acquire(options.data_files_, std::chrono::seconds(0));
    return absl::IsFailedPrecondition(other.status())
               ? absl::OkStatus()
               : absl::InternalError(
                     "the data file is free while a ring uses it");
  }

  static Task<absl::Status> Run(StorageEngine& storage, Scenario scenario) {
    if (scenario == Scenario::kFileLock)
      co_return CheckRingKeepsOthersOut(storage);
    if (scenario == Scenario::kGroupedPublication)
      co_return co_await RunGroupedPublication(storage);
    if (scenario == Scenario::kGroupedReadUnmetered ||
        scenario == Scenario::kGroupedReadAdmissionFailure ||
        scenario == Scenario::kGroupedReadCommonView ||
        scenario == Scenario::kGroupedRankSingleRead ||
        scenario == Scenario::kGroupedReadPlanWait ||
        scenario == Scenario::kGroupedReadPlanChanged)
      co_return co_await RunGroupedRead(storage, scenario);
    if (scenario == Scenario::kResumeActiveStreams)
      co_return co_await RunResumeActiveStreams(storage);
    if (scenario == Scenario::kRecordFlushWindow)
      co_return co_await RunRecordFlushWindow(storage);
    if (scenario == Scenario::kRetirementSnapshots)
      co_return co_await RunRetirementSnapshots(storage);
    if (scenario == Scenario::kTombStagingSweep ||
        scenario == Scenario::kTombStagingRebind ||
        scenario == Scenario::kTombStagingYield ||
        scenario == Scenario::kTombStagingCancel)
      co_return co_await RunTombStagingSweep(storage, scenario);
    if (scenario == Scenario::kFullDeviceReadError ||
        scenario == Scenario::kFullDeviceMixedKeys ||
        scenario == Scenario::kFullDeviceSwitchedOff ||
        scenario == Scenario::kRecoveredDuringSweep ||
        scenario == Scenario::kFullDeviceShortRead)
      co_return co_await RunFullDeviceRound(storage, scenario);
    if (scenario == Scenario::kFullDevicePolling ||
        scenario == Scenario::kCompactionRecovered ||
        scenario == Scenario::kCompactionPause ||
        scenario == Scenario::kCompactionCancel)
      co_return co_await RunCompaction(storage, scenario);
    if (scenario == Scenario::kStoppedFrame)
      co_return co_await RunStoppedFrame(storage);
    if (scenario == Scenario::kStartupCatalog) {
      auto committed = co_await storage.CommitFunctionCatalog(StartupCatalog());
      co_return committed.status();
    }
    if (scenario == Scenario::kDeviceMetadata)
      co_return co_await RunDeviceMetadata(storage);
    if (scenario == Scenario::kRelocationReserve)
      co_return co_await RunRelocationReserve(storage);
    if (scenario == Scenario::kFinalDefragLimit)
      co_return co_await RunFinalDefragLimit(storage);
    if (scenario == Scenario::kRecoveryIdentities)
      co_return co_await RunRecoveryIdentities(storage);
    if (scenario == Scenario::kRecoveryUuidRehash)
      co_return co_await RunRecoveryUuidRehash(storage);
    if (scenario == Scenario::kRecoveryRehash)
      co_return co_await RunRecoveryRehash(storage);
    if (scenario == Scenario::kRecoveryRead)
      co_return co_await RunRecoveryRead(storage);
    if (scenario == Scenario::kCheckpoint ||
        scenario == Scenario::kCheckpointAfterSubmit ||
        scenario == Scenario::kCheckpointMissingSlot)
      co_return co_await RunCheckpoint(storage, scenario);
    auto& impl = *storage.impl_;
    auto& store = impl.CurrentStore();
    auto& worker = *store.worker_;
    auto status = co_await storage.ConfigureDefrag(
        {.action_ = DefragConfigAction::kPause});
    if (!status.ok()) co_return status;
    constexpr std::string_view key = "relocation-fifo-source";
    constexpr std::string_view value = "original-value";
    auto wrote = co_await storage.Set(0, key, value);
    if (!wrote.ok()) co_return wrote.status();
    auto& partition = impl.PartitionForKey(store, key);
    auto& index = partition.indexes_[0];
    const auto digest = ComputeDigest(key);
    auto* entry = index.Find(digest, key);
    if (entry == nullptr) co_return absl::InternalError("missing source");
    const auto source = impl.MaterializeIndexLocation(*entry);
    RecordHeader record;
    std::string_view decoded_key;
    const auto buffer = impl.StagingBufferFor(
        store, *impl.FindBlockState(store, source.block_id()));
    if (!DecodeRecordHeader(
            {buffer.data_ + source.record_offset(), source.total_disk_bytes()},
            &record, &decoded_key))
      co_return absl::InternalError("invalid source record");
    impl.SealActiveBlocks(store);
    while (store.flush_running_ || store.standby_prefetch_pending_)
      co_await bycorf::Yield(worker);

    if (scenario == Scenario::kCrossDeviceDefrag) {
      const auto from = impl.DeviceIndexForBlock(source.block_id());
      const auto to = 1 - from;
      if (store.standby_block_ &&
          impl.DeviceIndexForBlock(store.standby_block_->block_id_) != to) {
        status = co_await impl.ReturnReservedBlock(*store.standby_block_);
        if (!status.ok()) co_return status;
        store.standby_block_.reset();
      }
      if (!store.standby_block_) {
        auto dest = co_await impl.AllocateFromDeviceLocal(
            to, AllocationPurpose::kDefrag);
        if (!dest.ok()) co_return dest.status();
        store.standby_block_ = *dest;
      }
      // Stop after the copy. Returning the source would itself reset the
      // timestamp and mask a missed cross-device progress notification.
      auto& since = impl.device_allocators_[from]->defrag_starved_since_;
      since.store((std::chrono::steady_clock::now().time_since_epoch() -
                   std::chrono::seconds(1))
                      .count());
      auto& state = *impl.FindBlockState(store, source.block_id());
      state.CloseRemotePins();
      state.defragging_ = true;
      const auto [file, offset] = impl.FileOffset(source.block_id());
      status = co_await impl.SalvageBlockRecords(
          store, source.block_id(), state, file, offset,
          store.buffers_.maintenance_read_buffer(MaintenanceReadKind::kDefrag));
      state.defragging_ = false;
      if (!status.ok()) co_return status;
      const auto current =
          impl.MaterializeIndexLocation(*index.Find(digest, key));
      EXPECT_EQ(impl.DeviceIndexForBlock(current.block_id()), to);
      EXPECT_TRUE(state.allocated_);
      EXPECT_EQ(since.load(), 0);
      co_return co_await impl.CleanBlockLocked(store, source.block_id());
    }

    // Keep a ready physical allocation, then hold the foreground allocation
    // gate throughout the relocation. A maintenance writer must never join
    // that gate: its owner can itself be waiting for defrag to reclaim space.
    if (!store.standby_block_) {
      co_await store.store_state_mutex_.Lock();
      auto reserved = co_await impl.AcquireWriteBlock(
          store, AllocationPurpose::kDefrag, true);
      store.store_state_mutex_.Unlock(worker);
      if (!reserved.ok()) co_return reserved.status();
      store.standby_block_ = *reserved;
    }

    std::vector<std::uint16_t> held;
    const auto keep_free = scenario == Scenario::kNoStaging ? 0u : 1u;
    while (store.buffers_.available_write_buffers() > keep_free) {
      std::uint16_t id = 0;
      if (!store.buffers_.TryAcquireWriteBuffer(&id))
        co_return absl::InternalError("could not hold fixture write slot");
      held.push_back(id);
    }
    absl::Cleanup release_slots = [&] {
      for (const auto id : held) store.buffers_.ReleaseWriteBuffer(id);
    };
    if (scenario != Scenario::kNoStaging) {
      wrote = co_await storage.Set(0, "occupy-last-write-slot", "payload");
      if (!wrote.ok()) co_return wrote.status();
      while (store.standby_prefetch_pending_) co_await bycorf::Yield(worker);
      if (!store.standby_block_)
        co_return absl::InternalError("fixture has no standby block");
      // Queue real flush I/O, but start relocation before the worker runs it.
      impl.SealActiveBlocks(store);
    }
    co_await store.active_block_allocation_mutex_.Lock();
    absl::Cleanup release_gate = [&] {
      store.active_block_allocation_mutex_.Unlock(worker);
    };
    const auto retained = WorkerMemoryAccountingBytes(worker.id());
    auto relocation = impl.RelocateIfCurrent(0, key, value, record, source);
    auto handle = std::move(relocation).ReleaseHandle();
    relocation = decltype(relocation)(handle);
    handle.resume();
    if (relocation.done() || !store.buffers_.has_write_waiters())
      co_return absl::InternalError(
          "relocation did not queue for a fixed slot");

    // Acquiring store state proves the waiter released it. Change the exact
    // population or physical source while it sleeps, then let real flush
    // complete. Neither stale source may overwrite the new state.
    co_await store.store_state_mutex_.Lock();
    if (scenario == Scenario::kEpochChanged) ++partition.replication_epoch_;
    if (scenario == Scenario::kSourceChanged) {
      auto replacement = source;
      // Allocation epochs come from BlockState when a compact index location
      // is materialized. Change the indexed offset to model a newer physical
      // record; merely changing a temporary RecordLocation epoch has no effect.
      replacement.metadata_ = RecordLocation::PackedMetadata::Encode(
          source.record_offset() + kRecordAlignment, source.total_disk_bytes(),
          source.block_owner(), false, false, source.shielding(), false, false,
          source.kind(), source.value_type());
      auto changed = impl.ReplaceIndexLocation(store, index, entry, digest,
                                               replacement, nullptr);
      if (!changed.ok()) {
        store.store_state_mutex_.Unlock(worker);
        co_return changed.status();
      }
    }
    store.store_state_mutex_.Unlock(worker);

    // This trailing borrower only progresses if relocation yields its newly
    // installed stream even on stale-source exits. It cannot steal the first
    // flush's slot from the already queued relocation.
    auto acquire_after = [&]() -> Task<absl::Status> {
      auto acquired = co_await store.buffers_.AcquireWriteBuffer();
      if (!acquired.ok()) co_return acquired.status();
      if (!relocation.done())
        co_return absl::InternalError("late writer overtook relocation");
      store.buffers_.ReleaseWriteBuffer(*acquired);
      co_return absl::OkStatus();
    };
    auto trailing = acquire_after();
    auto trailing_handle = std::move(trailing).ReleaseHandle();
    trailing = decltype(trailing)(trailing_handle);
    trailing_handle.resume();
    if (scenario == Scenario::kShutdownProgress)
      impl.shutdown_flush_requested_.store(true, std::memory_order_release);
    absl::Cleanup restore_shutdown = [&] {
      if (scenario == Scenario::kShutdownProgress)
        impl.shutdown_flush_requested_.store(false, std::memory_order_release);
    };
    if (scenario == Scenario::kNoStaging) {
      // An in-flight extent writer can own a slot without a staging entry.
      // Relocation must wait for its return just like any other FIFO borrower.
      store.buffers_.ReleaseWriteBuffer(held.back());
      held.pop_back();
    }
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while ((!relocation.done() || !trailing.done()) &&
           std::chrono::steady_clock::now() < deadline)
      co_await bycorf::Yield(worker);
    if (!relocation.done() || !trailing.done())
      co_return absl::DeadlineExceededError("write-slot handoff stalled");
    auto result = std::move(relocation).TakeResult();
    if (!result.ok()) co_return result.status();
    status = std::move(trailing).TakeResult();
    if (!status.ok()) co_return status;
    const bool moves_source = scenario == Scenario::kProgress ||
                              scenario == Scenario::kNoStaging ||
                              scenario == Scenario::kShutdownProgress;
    if (result->has_value() != moves_source)
      co_return absl::InternalError("unexpected relocation publication");
    const auto current =
        impl.MaterializeIndexLocation(*index.Find(digest, key));
    if (moves_source && current.SamePhysicalRecord(source))
      co_return absl::InternalError("relocation did not move the source");
    if (scenario == Scenario::kEpochChanged &&
        !current.SamePhysicalRecord(source))
      co_return absl::InternalError("relocation crossed a population change");
    if (scenario == Scenario::kSourceChanged &&
        current.record_offset() != source.record_offset() + kRecordAlignment)
      co_return absl::InternalError("relocation overwrote a changed source");
    if (store.buffers_.has_write_waiters() ||
        store.buffers_.available_write_buffers() != 1)
      co_return absl::InternalError(
          "write slot was not returned after handoff");
    if (WorkerMemoryAccountingBytes(worker.id()) >= retained + 8 * kMiB)
      co_return absl::InternalError("relocation grew the target buffer pool");
    co_return absl::OkStatus();
  }
};

namespace {
class WriteBufferService final : public bycorf::Service {
 public:
  WriteBufferService(StorageEngine& storage,
                     WriteBufferTestPeer::Scenario scenario)
      : storage_(storage), scenario_(scenario) {}
  void Prepare(unsigned) override {}
  Task<absl::Status> Run(bycorf::Worker& worker,
                         bycorf::ServiceContext) override {
    BindMemoryAccountingShard(worker.id());
    tx::TxRuntime::Get()->shard(worker.id()).Bind(worker);
    result_ = co_await storage_.InitializeWorker(worker);
    if (result_.ok())
      result_ = co_await WriteBufferTestPeer::Run(storage_, scenario_);
    worker.RequestStop();
    co_return result_;
  }
  void Stop() noexcept override {}
  void FinalizeWorker(bycorf::Worker& worker) noexcept override {
    storage_.FinalizeWorker(worker);
  }
  StorageEngine& storage_;
  WriteBufferTestPeer::Scenario scenario_;
  absl::Status result_ = absl::UnknownError("service did not run");
};

class StorageWriteBufferTest
    : public testing::TestWithParam<WriteBufferTestPeer::Scenario> {};

/// Owns disposable disk files and a single-worker service through shutdown.
/// The unmetered scenario requires a fresh process with no installed limit;
/// other scenarios initialize accounting. Restores injected environment state
/// and removes fixture files only after the service has stopped.
void RunWriteBufferScenario(WriteBufferTestPeer::Scenario scenario,
                            unsigned devices = 1) {
  constexpr const char* fault = "LAVIK_FAIL_CHECKPOINT_AFTER_SUBMIT";
  std::optional<std::string> previous;
  if (const char* value = std::getenv(fault)) previous = value;
  absl::Cleanup restore = [&] {
    if (previous)
      ::setenv(fault, previous->c_str(), 1);
    else
      ::unsetenv(fault);
  };
  if (scenario == WriteBufferTestPeer::Scenario::kCheckpointAfterSubmit) {
#if !LAVIK_FAULTS_ENABLED
    GTEST_SKIP() << "requires checkpoint submission failure injection";
#endif
    ASSERT_EQ(::setenv(fault, "1", 1), 0);
  } else {
    ASSERT_EQ(::unsetenv(fault), 0);
  }
  constexpr const char* snapshot_gate = "LAVIK_FLUSH_SNAPSHOT_PAUSE_FILE";
  const bool pause_snapshot =
      scenario == WriteBufferTestPeer::Scenario::kRetirementSnapshots;
  const auto gate_path = test::TestDataPath(
      "lavik-write-fifo-" + std::to_string(getpid()) + ".flush-gate");
  std::optional<std::string> previous_gate;
  if (const char* value = std::getenv(snapshot_gate)) previous_gate = value;
  absl::Cleanup restore_gate = [&] {
    if (!pause_snapshot) return;
    ::unlink(gate_path.c_str());
    if (previous_gate)
      ::setenv(snapshot_gate, previous_gate->c_str(), 1);
    else
      ::unsetenv(snapshot_gate);
  };
  if (pause_snapshot) {
    const int fd = open(gate_path.c_str(), O_WRONLY | O_CREAT | O_EXCL, 0600);
    ASSERT_GE(fd, 0);
    close(fd);
    ASSERT_EQ(::setenv(snapshot_gate, gate_path.c_str(), 1), 0);
  }
  std::vector<std::string> paths;
  absl::Cleanup remove = [&] {
    for (const auto& path : paths) unlink(path.c_str());
  };
  for (unsigned device = 0; device != devices; ++device) {
    auto path =
        test::TestDataPath("lavik-write-fifo-" + std::to_string(getpid()) +
                           "-" + std::to_string(device) + ".data");
    const int fd =
        open(path.c_str(), O_RDWR | O_CREAT | O_EXCL | O_CLOEXEC, 0600);
    ASSERT_GE(fd, 0);
    paths.push_back(std::move(path));
    const int sized = ftruncate(fd, 256 * kMiB);
    close(fd);
    ASSERT_EQ(sized, 0);
  }
  InitWorkerMetrics(1);
  if (scenario == WriteBufferTestPeer::Scenario::kGroupedReadUnmetered)
    ASSERT_EQ(GetMemoryStats().max_bytes_, 0);
  else
    ASSERT_TRUE(InitMemoryLimit(1024 * kMiB, 1).ok());
  if (tx::TxRuntime::Get() == nullptr) tx::TxRuntime::Create(1);
  auto locks = DataFileLocks::Acquire(paths, std::chrono::milliseconds(0));
  ASSERT_TRUE(locks.ok()) << locks.status();
  StorageEngineOptions options;
  options.data_files_ = paths;
  options.data_file_locks_ = *locks;
  options.database_count_ = 1;
  options.expiration_authority_ = false;
  options.tomb_raider_interval_ms_ = 0;
  options.tx_cleaner_cooldown_ms_ = 0;
  options.buffers_.storage_write_buffer_count_ = 2;
  if (scenario == WriteBufferTestPeer::Scenario::kRecordFlushWindow) {
    options.flush_depth_ = 3;
    options.buffers_.storage_write_buffer_count_ = 6;
    options.defrag_paused_ = true;
  }
  if (scenario == WriteBufferTestPeer::Scenario::kRecordFlushWindow ||
      scenario == WriteBufferTestPeer::Scenario::kShutdownProgress ||
      scenario == WriteBufferTestPeer::Scenario::kStoppedFrame ||
      scenario == WriteBufferTestPeer::Scenario::kResumeActiveStreams ||
      scenario == WriteBufferTestPeer::Scenario::kRetirementSnapshots ||
      scenario == WriteBufferTestPeer::Scenario::kTombStagingSweep ||
      scenario == WriteBufferTestPeer::Scenario::kTombStagingRebind ||
      scenario == WriteBufferTestPeer::Scenario::kTombStagingYield ||
      scenario == WriteBufferTestPeer::Scenario::kTombStagingCancel) {
    // Let the fixture or a waiting writer request each flush; the periodic
    // loop must not advance it or consume its synthetic shutdown request.
    options.flush_max_ms_ = 60 * 60 * 1000;
    options.flush_size_bytes_ = kStorageBlockBytes;
  }
  if (scenario == WriteBufferTestPeer::Scenario::kFileLock) locks->reset();
  StorageEngine storage(std::move(options));
  ASSERT_TRUE(storage.Prepare(1).ok());
  WriteBufferService service(storage, scenario);
  bycorf::Server server;
  server.AddService(&service);
  bycorf::ServerOptions runtime;
  runtime.thread_count_ = 1;
  runtime.pin_workers_ = false;
  runtime.recv_buffer_count_ = 0;
  ASSERT_TRUE(server.Start(runtime).ok());
  server.WaitUntilStopped();
  EXPECT_TRUE(service.result_.ok()) << service.result_;
  if (scenario == WriteBufferTestPeer::Scenario::kStartupCatalog &&
      service.result_.ok()) {
    StorageEngineOptions reopened;
    reopened.data_files_ = paths;
    reopened.data_file_locks_ = *locks;
    reopened.database_count_ = 1;
    StorageEngine recovered(std::move(reopened));
    ASSERT_TRUE(recovered.Prepare(1).ok());
    WriteBufferTestPeer::CheckStartupCatalog(recovered);
  }
}

TEST_P(StorageWriteBufferTest,
       RelocationWaitsWithoutHoldingStoreOrAllocationGate) {
  RunWriteBufferScenario(GetParam());
}

TEST(StorageWriteBufferResumeTest,
     PreparedSameKeyPlansMergeWithoutLosingEitherGraph) {
  RunWriteBufferScenario(WriteBufferTestPeer::Scenario::kGroupedPublication);
}

/// Re-exec keeps the global memory limiter uninitialized even if earlier tests
/// installed a process-wide limit. The child reports assertion failures before
/// exiting so an unexpected OOM remains diagnosable by the parent.
TEST(StorageGroupedReadDeathTest, UnmeteredScoreAndRangeReads) {
  GTEST_FLAG_SET(death_test_style, "threadsafe");
  ASSERT_EXIT(
      {
        RunWriteBufferScenario(
            WriteBufferTestPeer::Scenario::kGroupedReadUnmetered);
        const auto* result =
            testing::UnitTest::GetInstance()->current_test_info()->result();
        for (int i = 0; i < result->total_part_count(); ++i)
          if (result->GetTestPartResult(i).failed())
            std::fprintf(stderr, "%s\n",
                         result->GetTestPartResult(i).message());
        _exit(testing::Test::HasFailure() ? 1 : 0);
      },
      testing::ExitedWithCode(0), "");
}

/// A rejected lock plan counts once and releases its resources so a subsequent
/// score read can acquire the same key and store state successfully.
TEST(StorageGroupedReadTest, FailedPlanCountsRejectionAndReleasesState) {
  RunWriteBufferScenario(
      WriteBufferTestPeer::Scenario::kGroupedReadAdmissionFailure);
}

/// A reader waiting behind the later-leaf writer must fence an earlier-leaf
/// writer until it has captured both scores from the same protected view.
TEST(StorageGroupedReadTest, RetainsEarlierLeafWhileWaitingForLaterWriter) {
  RunWriteBufferScenario(WriteBufferTestPeer::Scenario::kGroupedReadCommonView);
}

TEST(StorageGroupedReadTest, RanksReadEachRequiredPayloadOnce) {
  RunWriteBufferScenario(WriteBufferTestPeer::Scenario::kGroupedRankSingleRead);
}

TEST(StorageGroupedReadTest, RangeLockWaitRetainsUnchangedPlan) {
  RunWriteBufferScenario(WriteBufferTestPeer::Scenario::kGroupedReadPlanWait);
}

TEST(StorageGroupedReadTest, RangeLockWaitRevalidatesChangedCoverage) {
  RunWriteBufferScenario(
      WriteBufferTestPeer::Scenario::kGroupedReadPlanChanged);
}

TEST(StorageWriteBufferResumeTest, ThreeStreamsReuseTwoBuffersWithoutSealing) {
  RunWriteBufferScenario(WriteBufferTestPeer::Scenario::kResumeActiveStreams);
}

TEST(StorageWriteBufferResumeTest, RolloverWaitsForTheExactPredecessorsTail) {
  RunWriteBufferScenario(WriteBufferTestPeer::Scenario::kRecordFlushWindow);
}

TEST(StorageWriteBufferResumeTest, RetirementsFollowTheirOwnFlushSnapshot) {
#if !LAVIK_FAULTS_ENABLED
  GTEST_SKIP() << "requires a deterministic snapshot pause";
#endif
  RunWriteBufferScenario(WriteBufferTestPeer::Scenario::kRetirementSnapshots);
}

TEST(StorageWriteBufferResumeTest, TombSweepScansStagingThenDiskWithoutFlush) {
  RunWriteBufferScenario(WriteBufferTestPeer::Scenario::kTombStagingSweep);
}

TEST(StorageWriteBufferResumeTest, TombSweepReadsDiskIfCapturedSlotWasRebound) {
#if !LAVIK_FAULTS_ENABLED
  GTEST_SKIP() << "requires staging sweep interleaving hooks";
#endif
  RunWriteBufferScenario(WriteBufferTestPeer::Scenario::kTombStagingRebind);
}

TEST(StorageWriteBufferResumeTest, TombSweepPinsTailThroughFlushAndRebind) {
#if !LAVIK_FAULTS_ENABLED
  GTEST_SKIP() << "requires staging sweep interleaving hooks";
#endif
  RunWriteBufferScenario(WriteBufferTestPeer::Scenario::kTombStagingYield);
}

TEST(StorageWriteBufferResumeTest, TombSweepCancellationReleasesStagingPin) {
#if !LAVIK_FAULTS_ENABLED
  GTEST_SKIP() << "requires staging sweep interleaving hooks";
#endif
  RunWriteBufferScenario(WriteBufferTestPeer::Scenario::kTombStagingCancel);
}

TEST(StorageFullDeviceTest, ReadErrorEndsTheRoundButNotTheServer) {
#if !LAVIK_FAULTS_ENABLED
  GTEST_SKIP() << "requires tomb raider hooks";
#endif
  RunWriteBufferScenario(WriteBufferTestPeer::Scenario::kFullDeviceReadError);
}

TEST(StorageFullDeviceTest, ShortLiveKeysDoNotHideLongTombstones) {
#if !LAVIK_FAULTS_ENABLED
  GTEST_SKIP() << "requires tomb raider hooks";
#endif
  RunWriteBufferScenario(WriteBufferTestPeer::Scenario::kFullDeviceMixedKeys);
}

TEST(StorageFullDeviceTest, OffDuringARoundKeepsTheNextOneFromStarting) {
#if !LAVIK_FAULTS_ENABLED
  GTEST_SKIP() << "requires tomb raider hooks";
#endif
  RunWriteBufferScenario(WriteBufferTestPeer::Scenario::kFullDeviceSwitchedOff);
}

TEST(StorageFullDeviceTest, RecoveryDuringSweepSkipsDefragAndKeepsNewRefusal) {
#if !LAVIK_FAULTS_ENABLED
  GTEST_SKIP() << "requires tomb raider hooks";
#endif
  RunWriteBufferScenario(WriteBufferTestPeer::Scenario::kRecoveredDuringSweep);
}

TEST(StorageFullDeviceTest, ShortReadEndsTheRoundButNotTheServer) {
#if !LAVIK_FAULTS_ENABLED
  GTEST_SKIP() << "requires tomb raider hooks";
#endif
  RunWriteBufferScenario(WriteBufferTestPeer::Scenario::kFullDeviceShortRead);
}

TEST(StorageFullDeviceTest, StopsPollingUntilTheNextRefusal) {
  RunWriteBufferScenario(WriteBufferTestPeer::Scenario::kFullDevicePolling);
}

TEST(StorageFullDeviceTest, RecoveryStopsDefragAndCompletesTheSweep) {
  RunWriteBufferScenario(WriteBufferTestPeer::Scenario::kCompactionRecovered);
}

TEST(StorageFullDeviceTest, RoundPausesAfterACompactedBlock) {
  RunWriteBufferScenario(WriteBufferTestPeer::Scenario::kCompactionPause);
}

TEST(StorageFullDeviceTest, FullSyncDoesNotWaitForACompactedBlock) {
  RunWriteBufferScenario(WriteBufferTestPeer::Scenario::kCompactionCancel);
}

TEST(StorageWriteBufferShutdownTest, StoppedFrameDoesNotSealActiveStream) {
  RunWriteBufferScenario(WriteBufferTestPeer::Scenario::kStoppedFrame);
}

TEST(StorageWriteBufferShutdownTest, GracefulShutdownPreservesFifoProgress) {
  RunWriteBufferScenario(WriteBufferTestPeer::Scenario::kShutdownProgress);
}

class StorageCheckpointBufferTest
    : public testing::TestWithParam<WriteBufferTestPeer::Scenario> {};

TEST(StorageRecoveryBufferTest, OnlyCollidingLongKeysNeedWinnerIdentities) {
  RunWriteBufferScenario(WriteBufferTestPeer::Scenario::kRecoveryIdentities);
}

TEST(StorageRecoveryBufferTest, ReleasesOldUuidBucketsBeforeRootScan) {
  RunWriteBufferScenario(WriteBufferTestPeer::Scenario::kRecoveryUuidRehash);
}

TEST(StorageRecoveryBufferTest, LastInsertFinishesPrimaryIndexExpansion) {
  RunWriteBufferScenario(WriteBufferTestPeer::Scenario::kRecoveryRehash);
}

TEST(StorageRecoveryBufferTest, ScansWithoutOrdinarySlotsOrOverflow) {
#if !LAVIK_FAULTS_ENABLED
  GTEST_SKIP() << "requires allocation failure injection";
#endif
  RunWriteBufferScenario(WriteBufferTestPeer::Scenario::kRecoveryRead);
}

TEST(StorageAllocationTest, SharedStreamRespectsActiveRelocationReserve) {
  RunWriteBufferScenario(WriteBufferTestPeer::Scenario::kRelocationReserve);
}

TEST(StorageAllocationTest, RetriesWhileFinalDefragCandidatesAreQueued) {
  RunWriteBufferScenario(WriteBufferTestPeer::Scenario::kFinalDefragLimit);
}

TEST(StorageAllocationTest, DefragProgressIsScopedToEligibleDevices) {
  WriteBufferTestPeer::CheckDefragReclaimDevices();
}

TEST(StorageAllocationTest, SeesDefragBehindAnotherDevicesQueueHead) {
  WriteBufferTestPeer::CheckDefragBehindOtherDevice();
}

TEST(StorageAllocationTest, FailedDefragPublishCannotWaitOnOtherDevice) {
  WriteBufferTestPeer::CheckDefragPublishFailure();
}

TEST(StorageAllocationTest, CrossDeviceRelocationClearsSourceStarvation) {
  RunWriteBufferScenario(WriteBufferTestPeer::Scenario::kCrossDeviceDefrag, 2);
}

TEST(DeviceMetadataBufferTest, ReusesBuffersWithOrdinaryPoolsExhausted) {
#if !LAVIK_FAULTS_ENABLED
  GTEST_SKIP() << "requires allocation failure injection";
#endif
  RunWriteBufferScenario(WriteBufferTestPeer::Scenario::kDeviceMetadata, 2);
}

TEST(StorageFileLockTest, RingKeepsOthersOutWithoutTheLock) {
  RunWriteBufferScenario(WriteBufferTestPeer::Scenario::kFileLock);
}

TEST(StartupScratchTest, CatalogExtentsReusePreparedMaintenanceReadBuffer) {
  RunWriteBufferScenario(WriteBufferTestPeer::Scenario::kStartupCatalog);
}

TEST(StartupScratchTest, SpdkMetadataRequiresExplicitScratch) {
  std::array<std::byte, kDirectIoAlignment> page{};
  constexpr const char* path = "spdk://0000:01:00.0/1";
  EXPECT_TRUE(absl::IsFailedPrecondition(ReadExactlyAt(path, page, 0)));
  EXPECT_TRUE(absl::IsFailedPrecondition(WriteExactlyAt(path, page, 0, true)));
}

TEST(DeviceMetadataBufferTest, AllocationFailureAndOwnerAccounting) {
#if !LAVIK_FAULTS_ENABLED
  GTEST_SKIP() << "requires allocation failure injection";
#endif
  ASSERT_TRUE(InitMemoryLimit(1024 * kMiB, 2).ok());
  const auto first_before = WorkerMemoryAccountingBytes(0);
  const auto second_before = WorkerMemoryAccountingBytes(1);
  ASSERT_EQ(setenv("LAVIK_FAIL_DEVICE_METADATA_BUFFER_ALLOCATION", "1", 1), 0);
  absl::Cleanup restore = [] {
    unsetenv("LAVIK_FAIL_DEVICE_METADATA_BUFFER_ALLOCATION");
  };
  {
    DeviceAllocator first, second;
    second.owner_ = 1;
    ASSERT_TRUE(first.InitMetadataWriteBuffer(0).ok());
    auto* const data = first.metadata_write_buffer_.data_;
    EXPECT_EQ(reinterpret_cast<std::uintptr_t>(data) % kDirectIoAlignment, 0);
    ASSERT_TRUE(first.InitMetadataWriteBuffer(0).ok());
    EXPECT_EQ(first.metadata_write_buffer_.data_, data);
    EXPECT_EQ(WorkerMemoryAccountingBytes(0), first_before + kBlockHeaderBytes);
    auto failed = second.InitMetadataWriteBuffer(1);
    EXPECT_TRUE(absl::IsResourceExhausted(failed));
    EXPECT_NE(failed.message().find("device 1 metadata write buffer"),
              std::string::npos);
    EXPECT_NE(failed.message().find("8192 bytes (aligned)"), std::string::npos);
    EXPECT_EQ(second.metadata_write_buffer_.data_, nullptr);
    EXPECT_EQ(WorkerMemoryAccountingBytes(1), second_before);
    ASSERT_EQ(unsetenv("LAVIK_FAIL_DEVICE_METADATA_BUFFER_ALLOCATION"), 0);
    ASSERT_TRUE(second.InitMetadataWriteBuffer(1).ok());
    EXPECT_NE(second.metadata_write_buffer_.data_, data);
    EXPECT_EQ(WorkerMemoryAccountingBytes(1),
              second_before + kBlockHeaderBytes);
  }
  EXPECT_EQ(WorkerMemoryAccountingBytes(0), first_before);
  EXPECT_EQ(WorkerMemoryAccountingBytes(1), second_before);
}

TEST(ZeroHeaderBufferTest, AllocationFailureAndOwnerAccounting) {
#if !LAVIK_FAULTS_ENABLED
  GTEST_SKIP() << "requires allocation failure injection";
#endif
  ASSERT_TRUE(InitMemoryLimit(1024 * kMiB, 2).ok());
  const auto first_before = WorkerMemoryAccountingBytes(0);
  const auto second_before = WorkerMemoryAccountingBytes(1);
  ASSERT_EQ(setenv("LAVIK_FAIL_ZERO_HEADER_BUFFER_ALLOCATION", "1", 1), 0);
  absl::Cleanup restore = [] {
    unsetenv("LAVIK_FAIL_ZERO_HEADER_BUFFER_ALLOCATION");
  };
  {
    ZeroHeaderBuffer first, second;
    ASSERT_TRUE(first.Init(0).ok());
    const auto* data = first.bytes().data();
    EXPECT_EQ(reinterpret_cast<std::uintptr_t>(data) % kDirectIoAlignment, 0);
    EXPECT_TRUE(IsZero(first.bytes()));
    ASSERT_TRUE(first.Init(0).ok());
    EXPECT_EQ(first.bytes().data(), data);
    EXPECT_EQ(WorkerMemoryAccountingBytes(0), first_before + kBlockHeaderBytes);
    const auto failed = second.Init(1);
    EXPECT_TRUE(absl::IsResourceExhausted(failed));
    EXPECT_NE(failed.message().find("worker 1 zero header buffer"),
              std::string::npos);
    EXPECT_FALSE(second.initialized());
    EXPECT_EQ(WorkerMemoryAccountingBytes(1), second_before);
    ASSERT_EQ(unsetenv("LAVIK_FAIL_ZERO_HEADER_BUFFER_ALLOCATION"), 0);
    ASSERT_TRUE(second.Init(1).ok());
    EXPECT_NE(second.bytes().data(), data);
    EXPECT_TRUE(IsZero(second.bytes()));
    EXPECT_EQ(WorkerMemoryAccountingBytes(1),
              second_before + kBlockHeaderBytes);
  }
  EXPECT_EQ(WorkerMemoryAccountingBytes(0), first_before);
  EXPECT_EQ(WorkerMemoryAccountingBytes(1), second_before);
}

TEST_P(StorageCheckpointBufferTest, KeepsBorrowedSlotsUntilIoCompletes) {
  RunWriteBufferScenario(GetParam());
}

INSTANTIATE_TEST_SUITE_P(
    Shutdown, StorageCheckpointBufferTest,
    testing::Values(WriteBufferTestPeer::Scenario::kCheckpoint,
                    WriteBufferTestPeer::Scenario::kCheckpointAfterSubmit,
                    WriteBufferTestPeer::Scenario::kCheckpointMissingSlot));

INSTANTIATE_TEST_SUITE_P(
    DefragFifo, StorageWriteBufferTest,
    testing::Values(WriteBufferTestPeer::Scenario::kProgress,
                    WriteBufferTestPeer::Scenario::kEpochChanged,
                    WriteBufferTestPeer::Scenario::kSourceChanged,
                    WriteBufferTestPeer::Scenario::kNoStaging));
}  // namespace
}  // namespace lavik::storage
