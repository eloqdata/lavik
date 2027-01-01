/*
 * Copyright (C) 2026 EloqData Inc.
 * SPDX-License-Identifier: Apache-2.0
 */

#include <sys/eventfd.h>

#include "../src/storage/engine/impl.h"
#include "gtest/gtest.h"
#include "support/read_buffer_fault.h"

namespace lavik::storage {

// Build a tiny published index and deliver deterministic CQEs without issuing
// disk I/O. The network e2e covers real submission; this fixture can invalidate
// admission exactly between snapshot and completion, and inspect every lease.
class RemoteGetTestPeer : public testing::Test {
 protected:
  using Awaitable = StorageEngine::RemoteReadAwaitable;

  virtual std::size_t ReadSlotBytes() const { return 12 * kKiB; }
  virtual unsigned ReadChunks() const { return 1; }
  virtual unsigned OwnerId() const { return 1; }

  void SetUp() override {
    saved_context_ = std::move(bycorf::MutableThisWorker());
    wake_fd_ = eventfd(0, EFD_CLOEXEC | EFD_NONBLOCK);
    ASSERT_GE(wake_fd_, 0);
    cross_core_.mailbox(0).wake_fd_ = wake_fd_;
    worker_.BindCrossCore(0, &cross_core_);
    owner_.BindCrossCore(1, &cross_core_);
    bycorf::SetThisWorker(0, &cross_core_, &worker_);
    auto status = worker_.Init({.recv_buffer_count_ = 0});
    ASSERT_TRUE(status.ok()) << status;
    auto& engine = *storage_.impl_;
    engine.worker_count_ = 2;
    engine.stores_.push_back(
        std::make_unique<StorageEngine::Impl::WorkerStore>());
    engine.stores_.push_back(
        std::make_unique<StorageEngine::Impl::WorkerStore>());
    engine.stores_[0]->engine_ = &engine;
    engine.stores_[0]->worker_ = &worker_;
    auto& source = *engine.stores_[OwnerId()];
    source.engine_ = &engine;
    source.worker_ = OwnerId() == 0 ? &worker_ : &owner_;
    source.partitions_.resize(1);
    source.partitions_[0].id_ = OwnerId();
    source.index_bases_[0] = &index_;
    source.partitions_[0].indexes_ = {&source.index_bases_, 0};
    source.partitions_[0].grouped_objects_ = {&source.grouped_bases_, 0};
    source.published_indexes_[0].store(&index_);
    source.remote_reads_ready_.store(true);
    source.remote_population_generation_.store(2);
    engine.db_epochs_[0].store(1);
    engine.remote_replication_epochs_[OwnerId()].store(1);
    engine.devices_.push_back(StorageDevice{.capacity_blocks_ = 2});
    engine.block_state_lookup_.push_back({&block_, 1, 2});
    auto allocator = std::make_unique<DeviceAllocator>();
    allocator->read_failed_ = std::vector<std::atomic<bool>>(2);
    engine.device_allocators_.push_back(std::move(allocator));
    engine.stores_[0]->files_.push_back(bycorf::FixedFile{});
    block_.Reset(OwnerId(), 7);
    block_.PublishDurableBytes(kStorageBlockBytes);
    block_.allocated_ = true;

    RegisteredBufferPoolOptions options;
    options.storage_write_buffer_count_ = 2;
    options.read_slot_bytes_ = ReadSlotBytes();
    options.registered_bytes_ = 2 * options.write_buffer_bytes_ +
                                options.read_slot_bytes_ * ReadChunks();
    ASSERT_TRUE(Pool().Init(worker_, options).ok());
    ASSERT_EQ(Pool().available_read_buffers(), ReadChunks());

    for (unsigned i = 0;; ++i) {
      key_ = "remote-" + std::to_string(i);
      if (RedisSlot(key_) == OwnerId()) break;
    }
    auto arena = std::make_shared<ScanHashMapEntryArena>(63);
    ASSERT_TRUE(arena->PreallocateDirectory());
    index_ = RecordIndex(std::move(arena));
    header_.header_bytes_ = RecordHeaderBytes(key_.size());
    header_.key_bytes_ = key_.size();
    header_.value_type_ = ValueType::kString;
    header_.logical_size_ = value_.size();
    header_.payload_bytes_ = value_.size();
    header_.total_disk_bytes_ =
        AlignRecord(header_.header_bytes_ + value_.size());
    header_.allocation_epoch_ = 7;
    header_.mutation_sequence_ = 9;
    header_.payload_checksum_ = Crc32c(std::as_bytes(std::span(value_)));
    const auto metadata = RecordLocation::PackedMetadata::Encode(
        kBlockHeaderBytes + 8, header_.total_disk_bytes_, OwnerId(), false,
        false, false, false, false, RecordKind::kValue, ValueType::kString);
    ASSERT_NE(
        index_.InsertNew(ComputeDigest(key_), key_,
                         RecordLocation(1, 9, 7, 0, value_.size(), metadata)),
        nullptr);
    index_.EnableConcurrentReads();
  }

  void TearDown() override {
    worker_.Shutdown();
    storage_.impl_.reset();
    if (wake_fd_ >= 0) close(wake_fd_);
    bycorf::MutableThisWorker() = std::move(saved_context_);
  }

  auto& Engine() { return *storage_.impl_; }
  auto& Source() { return *Engine().stores_[OwnerId()]; }
  void SetDatabaseCount(std::uint8_t count) {
    Engine().options_.database_count_ = count;
  }
  void PrepareLazyDatabase() {
    ASSERT_TRUE(InitMemoryLimit(1024 * kMiB, 2).ok());
    auto& source = Source();
    source.record_index_entry_arena_ = std::make_shared<ScanHashMapEntryArena>(
        63, /*externally_admitted=*/true);
    ASSERT_TRUE(source.record_index_entry_arena_->PreallocateDirectory());
  }
  void ChangeLazyIntent(const tx::KeyRef& key, bool close) {
    StorageEngine::Impl::ChangeReadIntent(&Source(), key, close);
  }
  bool LazyIntentReady(const tx::KeyRef& key) {
    return StorageEngine::Impl::ReadIntentReady(&Source(), key);
  }
  void SeedLazyDatabase(std::uint8_t db) {
    ASSERT_NE(Source().index_bases_[db]->InsertNew(
                  ComputeDigest("seed"), "seed",
                  Engine().MaterializeIndexLocation(
                      *index_.Find(ComputeDigest(key_), key_))),
              nullptr);
  }

  RegisteredBufferPool& Pool() { return storage_.impl_->stores_[0]->buffers_; }
  auto Read() {
    return storage_.TryRemoteRead(0, key_, 1, ValueType::kString, false,
                                  &trace_);
  }

  auto DirectRead() {
    return storage_.TryCompactRead(0, key_, OwnerId(), header_.value_type_,
                                   false, &trace_);
  }

  void Publish(ValueType type, bool grouped = false, bool staged = false,
               bool external = false) {
    block_.durable_bytes_.store(staged ? kBlockHeaderBytes
                                       : kStorageBlockBytes);
    header_.value_type_ = type;
    header_.logical_size_ = type == ValueType::kString ? value_.size() : 2;
    const auto metadata = RecordLocation::PackedMetadata::Encode(
        kBlockHeaderBytes + 8, header_.total_disk_bytes_, OwnerId(), external,
        false, false, false, false, RecordKind::kValue, type, false, grouped);
    auto writer = index_.CloseAllReaders();
    auto* entry = index_.Find(ComputeDigest(key_), key_);
    ASSERT_NE(entry, nullptr);
    const RecordLocation location(1, 9, 7, 0, header_.logical_size_, metadata);
    if (entry->can_assign(location)) {
      entry->assign(location);
    } else {
      RecordIndex::Entry* replaced = nullptr;
      ASSERT_NE(
          index_.ReplaceValue(entry, location, ComputeDigest(key_), &replaced),
          nullptr);
      index_.DestroyDetached(replaced);
    }
  }

  void CheckSnapshotAcrossBufferYield() {
    auto& engine = *storage_.impl_;
    auto& store = *engine.stores_[0];
    const auto available = Pool().available_write_buffers();
    block_.Reset(0, 7);
    block_.allocated_ = true;
    block_.committed_bytes_ = kBlockHeaderBytes + 4096;
    block_.live_bytes_ = 4096;
    store.active_block_ = ActiveBlock{.block_id_ = 1, .allocation_epoch_ = 7};
    block_.staging_slot_ = store.staging_slots_.size();
    auto& slot = store.staging_slots_.emplace_back();
    ASSERT_TRUE(Pool().TryAcquireWriteBuffer(&slot.write_buffer_id_));
    ASSERT_TRUE(engine.TryPinSnapshotBlock(store, block_));

    engine.ReleaseFlushedStagingBuffer(store, block_, 1);
    EXPECT_EQ(Pool().available_write_buffers(), available);
    ASSERT_NE(block_.staging_slot_, 0);
    EXPECT_EQ(slot.snapshot_pins_, 1);
    EXPECT_EQ(block_.pin_count(), 0);

    // A second return must not transfer the same reference twice.
    ASSERT_TRUE(Pool().TryAcquireWriteBuffer(&slot.write_buffer_id_));
    engine.ReleaseFlushedStagingBuffer(store, block_, 1);
    engine.SealAppendStream(store, store.active_block_);
    EXPECT_EQ(block_.staging_slot_, 0);
    ASSERT_EQ(block_.pin_count(), 1);
    engine.UnpinSnapshotBlock(store, block_, 1);
    EXPECT_EQ(block_.pin_count(), 0);
    EXPECT_EQ(Pool().available_write_buffers(), available);
  }

  enum class UnpinPoint { kBeforeRelease, kAfterCount, kAfterRelease };

  void CheckFlushedBufferRelease(UnpinPoint point, bool snapshot = false) {
    auto& engine = *storage_.impl_;
    auto& store = *engine.stores_[0];
    const auto available = Pool().available_write_buffers();
    block_.Reset(0, 7);
    block_.allocated_ = true;
    block_.committed_bytes_ = kBlockHeaderBytes + 4096;
    block_.live_bytes_ =
        4096;  // No defrag: only the flush may return this slot.
    block_.staging_slot_ = store.staging_slots_.size();
    store.staging_slots_.emplace_back();
    ASSERT_TRUE(Pool().TryAcquireWriteBuffer(
        &store.staging_slots_.back().write_buffer_id_));
    ASSERT_EQ(Pool().available_write_buffers(), available - 1);
    if (snapshot) {
      // Logical references must survive sealing even if the last actual
      // reader releases its pin from another worker.
      ASSERT_TRUE(engine.TryPinSnapshotBlock(store, block_));
      ASSERT_TRUE(engine.TryPinSnapshotBlock(store, block_));
      ASSERT_TRUE(engine.TryPinSnapshotBlock(store, block_));
      engine.UnpinSnapshotBlock(store, block_, 1);
      EXPECT_EQ(store.staging_slots_.back().snapshot_pins_, 2);
    }
    ASSERT_TRUE(block_.TryRemotePin());
    auto unpin = [&] {
      bycorf::SetThisWorker(1, &cross_core_, &owner_);
      engine.UnpinRemoteBlock(block_, 0, 1);
      bycorf::SetThisWorker(0, &cross_core_, &worker_);
    };
    if (point == UnpinPoint::kBeforeRelease) unpin();
#if LAVIK_FAULTS_ENABLED
    bool injected = false;
    if (point == UnpinPoint::kAfterCount) {
      engine.staging_release_count_test_hook_ = [&] {
        injected = true;
        unpin();
      };
    }
#endif
    engine.ReleaseFlushedStagingBuffer(store, block_, 1);
#if LAVIK_FAULTS_ENABLED
    engine.staging_release_count_test_hook_ = {};
    if (point == UnpinPoint::kAfterCount) {
      ASSERT_TRUE(injected);
      EXPECT_EQ(block_.pin_count(), 0);
    }
#endif
    if (point != UnpinPoint::kBeforeRelease) {
      EXPECT_TRUE(block_.release_pending_);
      EXPECT_FALSE(block_.TryRemotePin());
      EXPECT_EQ(Pool().available_write_buffers(), available - 1);
      if (point == UnpinPoint::kAfterRelease) unpin();
      // A one-way notification alone must finish the release; no later local
      // read/unpin or maintenance pass is allowed to rescue a lost wakeup.
      const auto until =
          std::chrono::steady_clock::now() + std::chrono::seconds(5);
      while (block_.release_pending_ &&
             std::chrono::steady_clock::now() < until)
        worker_.RunOnce(false);
    }
    if (snapshot) {
      ASSERT_EQ(Pool().available_write_buffers(), available);
      ASSERT_EQ(block_.staging_slot_, 0);
      ASSERT_EQ(block_.pin_count(), 2);
      engine.UnpinSnapshotBlock(store, block_, 1);
      EXPECT_EQ(block_.pin_count(), 1);
      engine.UnpinSnapshotBlock(store, block_, 1);
    }
    EXPECT_EQ(block_.pin_count(), 0);
    EXPECT_FALSE(block_.release_pending_);
    EXPECT_EQ(block_.staging_slot_, 0);
    EXPECT_EQ(Pool().available_write_buffers(), available);
  }

  void FillRecord(Awaitable& read) {
    ASSERT_TRUE(read.io_.has_value());
    const auto io = read.lease_.io_buffer();
    auto record =
        std::span(io.data_ + read.record_headroom_, header_.total_disk_bytes_);
    header_.db_epoch_ = read.db_epoch_;
    header_.replication_epoch_ = read.replication_epoch_;
    ASSERT_TRUE(
        EncodeRecordHeader(header_, key_, record.first(header_.header_bytes_)));
    std::memcpy(record.data() + header_.header_bytes_, value_.data(),
                value_.size());
  }

  void Complete(Awaitable& read, int bytes = -1) {
    ASSERT_NO_FATAL_FAILURE(FillRecord(read));
    // This fixture skips SQ submission; seed its timestamp before exercising
    // the production completion and population-validation paths.
    if (read.trace_) read.trace_->io_submit_ns_ = read.trace_->NowNanos();
    // No awaiting handle was registered: Complete stores the result, and the
    // worker ignores the empty continuation. await_resume is otherwise real.
    read.io_->Complete(worker_, bytes == -1 ? read.read_bytes_ : bytes, 0);
  }

  std::unique_ptr<Awaitable> NewRead(ReadLatencyTrace* trace = nullptr) {
    return std::unique_ptr<Awaitable>(new Awaitable(
        *storage_.impl_, 0, key_, 1, header_.value_type_, false, trace));
  }
  ReadFlightRegistry& Flights() {
    return *storage_.impl_->stores_[0]->read_flights_;
  }
  auto FlightAdmissionCounts() const {
    const auto& store = *storage_.impl_->stores_[0];
    return std::pair{store.read_flight_eligible_attempts_,
                     store.read_flight_metadata_failed_
                         ? store.read_flight_eligible_attempts_
                         : 0};
  }
  bycorf::IoCompletion* StartFlight(Awaitable& read) {
    FillRecord(read);
    auto& io = *read.io_;
    auto admission = io.registry_->Start(io.Key(), io.hash_, read.lease_,
                                         read.pin_.owns_, io);
    EXPECT_EQ(admission.outcome, ReadFlightRegistry::Outcome::kStarted);
    if (read.trace_) {
      read.trace_->disk_read_ = true;
      read.trace_->io_submit_ns_ = read.trace_->NowNanos();
    }
    return admission.tag;
  }
  void RecheckFlight(Awaitable& read) {
    auto& io = *read.io_;
    const auto admission = io.registry_->Start(io.Key(), io.hash_, read.lease_,
                                               read.pin_.owns_, io);
    ASSERT_EQ(admission.outcome, ReadFlightRegistry::Outcome::kJoined);
    io.Joined();
  }
  // Whether a device read error was remembered for the block; forgets it.
  bool TakeReadFailed() {
    return storage_.impl_->device_allocators_[0]->read_failed_[1].exchange(
        false);
  }
  bool HasBuffer(Awaitable& read) { return read.lease_.valid(); }
  void ChangeExpectedKey(Awaitable& read, std::string_view key) {
    read.key_ = key;
  }
  std::size_t ReadBytes(Awaitable& read) { return read.read_bytes_; }

  void Invalidate(unsigned which) {
    auto& engine = *storage_.impl_;
    switch (which) {
      case 0:
        Source().remote_population_generation_.fetch_add(2);
        break;
      case 1:
        engine.db_epochs_[0].fetch_add(1);
        break;
      case 2:
        engine.remote_replication_epochs_[OwnerId()].fetch_add(1);
        break;
      case 3:
        engine.replica_loading_.store(true);
        break;
      case 4:
        engine.replica_recovery_fenced_.store(true);
        break;
      case 5:
        engine.request_serving_fenced_until_restart_.store(true);
        break;
    }
  }

  void ResetFences() {
    auto& engine = *storage_.impl_;
    engine.replica_loading_.store(false);
    engine.replica_recovery_fenced_.store(false);
    engine.request_serving_fenced_until_restart_.store(false);
  }

  bycorf::CurrentWorker saved_context_;
  bycorf::CrossCore cross_core_{2};
  int wake_fd_ = -1;
  bycorf::Worker worker_;
  bycorf::Worker owner_;
  RecordIndex index_;
  BlockState block_;
  StorageEngine storage_{StorageEngineOptions{}};
  std::string key_;
  std::string value_ = "remote value";
  RecordHeader header_;
  ReadLatencyTrace trace_;
};

class LocalCompactReadTest : public RemoteGetTestPeer {
 protected:
  unsigned OwnerId() const override { return 0; }
};

TEST_F(LocalCompactReadTest, DurableHashUsesDirectReadAndOwnsCompletedBytes) {
  Publish(ValueType::kHash);
  {
    auto remote_only = storage_.TryRemoteRead(0, key_, 0, ValueType::kHash);
    ASSERT_TRUE(remote_only.await_ready());
    EXPECT_FALSE(remote_only.await_resume());
  }
  Awaitable::Result result;
  {
    auto read = DirectRead();
    ASSERT_FALSE(read.await_ready());
    EXPECT_EQ(block_.pin_count(), 1);
    // The logical read precedes a later writer. Only the physical pin remains
    // through I/O; its bytes survive the awaitable's local last-pin release.
    auto writer = index_.CloseAllReaders();
    EXPECT_TRUE(writer.ready());
    Complete(read);
    result = read.await_resume();
    ASSERT_TRUE(result && result->ok());
    EXPECT_EQ(result->value().view().encoded_, value_);
    EXPECT_EQ(result->value().view().logical_size_, 2);
  }
  EXPECT_EQ(block_.pin_count(), 0);
  EXPECT_EQ(Pool().available_read_buffers(), 0);
  result.reset();
  EXPECT_EQ(Pool().available_read_buffers(), 1);
}

TEST_F(LocalCompactReadTest, WriterIntentPreventsDirectAdmission) {
  Publish(ValueType::kHash);
  const auto fp = tx::FingerprintOf(ComputeDigest(key_));
  index_.CloseReadIntent(fp);
  {
    auto read = DirectRead();
    EXPECT_TRUE(read.await_ready());
    EXPECT_FALSE(read.await_resume());
    EXPECT_EQ(block_.pin_count(), 0);
  }
  index_.ReleaseReadIntent(fp);
}

TEST_F(LocalCompactReadTest, AbandonedReadReleasesLocalPinAndBuffer) {
  Publish(ValueType::kHash);
  {
    auto read = DirectRead();
    ASSERT_FALSE(read.await_ready());
    EXPECT_EQ(block_.pin_count(), 1);
  }
  EXPECT_EQ(block_.pin_count(), 0);
  EXPECT_EQ(Pool().available_read_buffers(), 1);
}

TEST_F(RemoteGetTestPeer, UnallocatedDatabaseFallsBackWithoutActivation) {
  PrepareLazyDatabase();
  Source().index_bases_[0] = nullptr;
  Source().published_indexes_[0].store(nullptr);
  for (std::uint8_t db : {0, 15}) {
    auto read = storage_.TryRemoteRead(db, key_, 1, ValueType::kString);
    ASSERT_TRUE(read.await_ready());
    EXPECT_FALSE(read.await_resume().has_value());
    EXPECT_EQ(Source().index_bases_[db], nullptr);
    EXPECT_EQ(Source().grouped_bases_[db], nullptr);
    const tx::KeyRef key{
        .fp_ = tx::FingerprintOf(ComputeDigest(key_)), .db_ = db, .slot_ = 1};
    ChangeLazyIntent(key, true);
    EXPECT_TRUE(LazyIntentReady(key));
    ChangeLazyIntent(key, false);
    EXPECT_EQ(Source().index_bases_[db], nullptr);
  }
}

TEST_F(RemoteGetTestPeer,
       FirstActivationRetainsAllPreviouslyRegisteredIntents) {
  PrepareLazyDatabase();
  const tx::KeyRef key{.fp_ = tx::FingerprintOf(ComputeDigest(key_)),
                       .mode_ = tx::LockMode::kExclusive,
                       .db_ = 15,
                       .slot_ = 1};
  ChangeLazyIntent(key, true);
  ChangeLazyIntent(key, true);
  ASSERT_TRUE(Engine().EnsureDatabaseIndexes(Source(), 15).ok());
  auto* const address = Source().index_bases_[15];
  ASSERT_NE(address, nullptr);
  ASSERT_NE(Source().grouped_bases_[15], nullptr);
  // Bucketless maps also decline remote admission. Populate another key so
  // the miss below specifically exercises publication of reader stripes.
  SeedLazyDatabase(15);
  EXPECT_EQ(Source().index_bases_[14], nullptr);
  EXPECT_EQ(Source().published_indexes_[15].load(), nullptr);
  auto read = storage_.TryRemoteRead(15, key_, 1, ValueType::kString);
  ASSERT_TRUE(read.await_ready());
  EXPECT_FALSE(read.await_resume().has_value());
  ChangeLazyIntent(key, false);
  EXPECT_EQ(Source().published_indexes_[15].load(), nullptr);
  // An intent arriving after allocation must join the same closed interval.
  ChangeLazyIntent(key, true);
  ChangeLazyIntent(key, false);
  EXPECT_EQ(Source().published_indexes_[15].load(), nullptr);
  ChangeLazyIntent(key, false);
  EXPECT_EQ(Source().published_indexes_[15].load(), address);
  auto miss = storage_.TryRemoteRead(15, key_, 1, ValueType::kString);
  ASSERT_TRUE(miss.await_ready());
  auto result = miss.await_resume();
  ASSERT_TRUE(result.has_value());
  EXPECT_TRUE(absl::IsNotFound(result->status()));
  ASSERT_TRUE(Engine().EnsureDatabaseIndexes(Source(), 15).ok());
  EXPECT_EQ(Source().index_bases_[15], address);
  // Once published, the ordinary stripe closure protocol resumes.
  ChangeLazyIntent(key, true);
  auto closed = storage_.TryRemoteRead(15, key_, 1, ValueType::kString);
  ASSERT_TRUE(closed.await_ready());
  EXPECT_FALSE(closed.await_resume().has_value());
  ChangeLazyIntent(key, false);
}

TEST_F(RemoteGetTestPeer, DatabaseActivationAdmissionFailureIsRetryable) {
  PrepareLazyDatabase();
  ASSERT_TRUE(InitMemoryLimit(1, 2).ok());
  const auto rejected = Engine().EnsureDatabaseIndexes(Source(), 15);
  // Restore the shared test budget even if the assertions below fail.
  ASSERT_TRUE(InitMemoryLimit(1024 * kMiB, 2).ok());
  EXPECT_TRUE(absl::IsResourceExhausted(rejected));
  EXPECT_EQ(Source().index_bases_[15], nullptr);
  EXPECT_EQ(Source().grouped_bases_[15], nullptr);
  EXPECT_EQ(Source().published_indexes_[15].load(), nullptr);
  EXPECT_TRUE(Source().database_indexes_[15].primary_.empty());
  EXPECT_TRUE(Source().database_indexes_[15].grouped_.empty());
  ASSERT_TRUE(Engine().EnsureDatabaseIndexes(Source(), 15).ok());
  EXPECT_NE(Source().published_indexes_[15].load(), nullptr);
}

TEST_F(RemoteGetTestPeer, DisabledDatabaseCannotBeActivated) {
  PrepareLazyDatabase();
  SetDatabaseCount(1);
  EXPECT_TRUE(
      absl::IsInvalidArgument(Engine().EnsureDatabaseIndexes(Source(), 1)));
  EXPECT_EQ(Source().index_bases_[1], nullptr);
  EXPECT_EQ(Source().grouped_bases_[1], nullptr);
}

TEST_F(RemoteGetTestPeer, SynchronousMissAndClosedIndexFallback) {
  {
    auto read = storage_.TryRemoteRead(0, "absent", 1, ValueType::kString,
                                       false, &trace_);
    ASSERT_TRUE(read.await_ready());
    auto result = read.await_resume();
    ASSERT_TRUE(result.has_value());
    EXPECT_TRUE(absl::IsNotFound(result->status()));
    EXPECT_NE(trace_.lookup_done_ns_, 0);
    EXPECT_FALSE(trace_.disk_read_);
  }
  auto writer = index_.CloseAllReaders();
  auto read = Read();
  ASSERT_TRUE(read.await_ready());
  EXPECT_FALSE(read.await_resume().has_value());
  EXPECT_EQ(block_.pin_count(), 0);
}

TEST_F(RemoteGetTestPeer, UnawaitedReadReleasesPinAndBuffer) {
  {
    auto read = Read();
    EXPECT_FALSE(read.await_ready());
    EXPECT_EQ(block_.pin_count(), 1);
    EXPECT_EQ(Pool().available_read_buffers(), 0);
  }
  EXPECT_EQ(block_.pin_count(), 0);
  EXPECT_EQ(Pool().available_read_buffers(), 1);
}

TEST_F(RemoteGetTestPeer,
       ExhaustedPoolAllocationFailureFallsBackWithoutWaiting) {
#if !LAVIK_FAULTS_ENABLED
  GTEST_SKIP() << "requires read buffer allocation failure injection";
#endif
  lavik::test::ScopedReadBufferAllocationFailure failure;
  {
    auto held = Pool().AcquireReadBuffer().await_resume();
    ASSERT_TRUE(held.ok());
    auto read = Read();
    ASSERT_TRUE(read.await_ready());
    EXPECT_FALSE(read.await_resume().has_value());
  }
  EXPECT_EQ(block_.pin_count(), 0);
  EXPECT_EQ(Pool().available_read_buffers(), 1);
}

class RemoteSmallSlotTest : public RemoteGetTestPeer {
 protected:
  std::size_t ReadSlotBytes() const override { return 12 * kKiB; }
};

TEST_F(RemoteSmallSlotTest, OversizedAllocationFailureFallsBackToOwner) {
#if !LAVIK_FAULTS_ENABLED
  GTEST_SKIP() << "requires read buffer allocation failure injection";
#endif
  // A smaller configured slot can make even a compact record oversized.
  // Use a compact-sized payload and include its alignment/header overhead.
  value_.assign(16 * kKiB - 1, 'v');
  header_.payload_bytes_ = value_.size();
  header_.total_disk_bytes_ =
      AlignRecord(header_.header_bytes_ + value_.size());
  header_.payload_checksum_ = Crc32c(std::as_bytes(std::span(value_)));
  Publish(ValueType::kString);
  lavik::test::ScopedReadBufferAllocationFailure failure;
  {
    auto read = Read();
    ASSERT_TRUE(read.await_ready());
    EXPECT_FALSE(read.await_resume().has_value());
  }
  EXPECT_EQ(block_.pin_count(), 0);
  EXPECT_EQ(Pool().available_read_buffers(), 1);
}

TEST_F(RemoteGetTestPeer, ExhaustedPoolDefersToOwnerWithoutGrowingDmaMemory) {
  auto held = Pool().AcquireReadBuffer().await_resume();
  ASSERT_TRUE(held.ok());
  {
    auto read = Read();
    ASSERT_TRUE(read.await_ready());
    EXPECT_FALSE(read.await_resume().has_value());
    EXPECT_EQ(Pool().output_buffer_count(), 0);
  }
  EXPECT_EQ(block_.pin_count(), 0);
  held->Reset();
  EXPECT_EQ(Pool().available_read_buffers(), 1);
}

TEST_F(RemoteGetTestPeer, CompletionTransfersReplyLeaseAndReleasesPin) {
  Awaitable::Result result;
  {
    auto read = Read();
    ASSERT_FALSE(read.await_ready());
    ASSERT_NO_FATAL_FAILURE(Complete(read));
    EXPECT_NE(trace_.lookup_done_ns_, 0);
    EXPECT_NE(trace_.buffer_acquired_ns_, 0);
    const auto completed = trace_.io_complete_ns_;
    EXPECT_NE(completed, 0);
    result = read.await_resume();
    EXPECT_EQ(trace_.io_complete_ns_, completed);
    EXPECT_GE(trace_.decode_done_ns_, completed);
    ASSERT_TRUE(result.has_value());
    ASSERT_TRUE(result->ok()) << result->status();
    EXPECT_EQ(result->value().view().encoded_, value_);
  }
  EXPECT_EQ(block_.pin_count(), 0);
  EXPECT_EQ(Pool().available_read_buffers(), 0);
  result.reset();
  EXPECT_EQ(Pool().available_read_buffers(), 1);
}

TEST_F(RemoteGetTestPeer, CollectionPayloadsRetainMetadataAndLease) {
  for (auto type : {ValueType::kHash, ValueType::kSet, ValueType::kList,
                    ValueType::kSortedSet, ValueType::kStream}) {
    Publish(type);
    Awaitable::Result result;
    {
      auto read = storage_.TryRemoteRead(0, key_, 1, type);
      ASSERT_FALSE(read.await_ready()) << static_cast<int>(type);
      EXPECT_EQ(block_.pin_count(), 1);
      // The index reader has already drained; the pin alone protects I/O.
      auto writer = index_.CloseAllReaders();
      ASSERT_NO_FATAL_FAILURE(Complete(read));
      result = read.await_resume();
      ASSERT_TRUE(result && result->ok());
      EXPECT_EQ(result->value().view().encoded_, value_);
      EXPECT_EQ(result->value().view().logical_size_, 2);
    }
    EXPECT_EQ(block_.pin_count(), 0);
    EXPECT_EQ(Pool().available_read_buffers(), 0);
    result.reset();
    EXPECT_EQ(Pool().available_read_buffers(), 1);
  }
}

TEST_F(RemoteGetTestPeer, OnlyCompleteRecordsInTheDurablePrefixUseDirectIO) {
  const auto end = kBlockHeaderBytes + 8 + header_.total_disk_bytes_;
  block_.Reset(OwnerId(), 7);
  block_.allocated_ = true;
  for (auto boundary : {std::size_t{0}, end - 1, end, end + 1}) {
    block_.PublishDurableBytes(boundary);
    auto read = Read();
    if (boundary < end) {
      ASSERT_TRUE(read.await_ready());
      EXPECT_FALSE(read.await_resume());
      EXPECT_EQ(block_.pin_count(), 0);
    } else {
      ASSERT_FALSE(read.await_ready());
      ASSERT_NO_FATAL_FAILURE(Complete(read));
      auto result = read.await_resume();
      ASSERT_TRUE(result && result->ok());
    }
  }
}

TEST_F(RemoteGetTestPeer, MetadataDoesNotAcquirePinOrBuffer) {
  for (auto type : {ValueType::kHash, ValueType::kSet, ValueType::kList,
                    ValueType::kSortedSet, ValueType::kStream}) {
    Publish(type);
    auto held = Pool().AcquireReadBuffer().await_resume();
    ASSERT_TRUE(held.ok());
    auto read = storage_.TryRemoteRead(0, key_, 1, type, true);
    ASSERT_TRUE(read.await_ready());
    auto result = read.await_resume();
    ASSERT_TRUE(result && result->ok());
    EXPECT_EQ(result->value().view().logical_size_, 2);
    EXPECT_TRUE(result->value().view().encoded_.empty());
    EXPECT_EQ(block_.pin_count(), 0);
  }
}

TEST_F(RemoteGetTestPeer, UnsupportedRepresentationsAndWrongTypeFallBack) {
  for (auto type : {ValueType::kHash, ValueType::kSet, ValueType::kList,
                    ValueType::kSortedSet, ValueType::kStream}) {
    for (unsigned representation = 0; representation < 4; ++representation) {
      Publish(type, representation == 1, representation == 2,
              representation == 3);
      auto read = storage_.TryRemoteRead(
          0, key_, 1, representation == 0 ? ValueType::kString : type);
      ASSERT_TRUE(read.await_ready());
      EXPECT_FALSE(read.await_resume());
      EXPECT_EQ(block_.pin_count(), 0);
      EXPECT_EQ(Pool().available_read_buffers(), 1);
    }
  }
}

TEST_F(RemoteGetTestPeer, InlinePinCopiesReplyBeforeIndexDetach) {
  const auto keys = PinnedString::Keys();
  const auto bytes = PinnedString::Bytes();
  const auto digest = ComputeDigest(key_);
  value_ = std::string("\x00\x01\x80\xff\x00\x00\xff", 7);
  block_.durable_bytes_.store(kBlockHeaderBytes);
  const auto metadata = RecordLocation::PackedMetadata::Encode(
      kBlockHeaderBytes + 8, header_.total_disk_bytes_, OwnerId(), false, false,
      false, false, false, RecordKind::kValue, ValueType::kString);
  const RecordLocation location(1, 9, 7, 0, value_.size(), metadata);
  {
    auto writer = index_.CloseAllReaders();
    auto* old = index_.Find(digest, key_);
    RecordIndex::Entry* retired = nullptr;
    auto* entry =
        index_.ReplaceValue(old, IndexUpdate(location, true), digest, &retired);
    ASSERT_NE(entry, nullptr);
    ASSERT_EQ(retired, old);
    index_.DestroyDetached(retired);
    auto pin = PinnedString::Allocate(value_.size());
    ASSERT_TRUE(pin.get().is_inline());
    std::memcpy(pin.data(), value_.data(), value_.size());
    entry->value_.SetPin(std::move(pin));
  }
  EXPECT_EQ(PinnedString::Keys(), keys + 1);
  EXPECT_EQ(PinnedString::Bytes(), bytes);
  DiskValue reply;
  {
    auto read = Read();
    ASSERT_TRUE(read.await_ready());
    auto result = read.await_resume();
    ASSERT_TRUE(result && result->ok());
    auto detached = index_.Detach();
    detached.Clear();
    EXPECT_EQ(PinnedString::Keys(), keys);
    EXPECT_EQ(block_.pin_count(), 0);
    EXPECT_EQ(Pool().available_read_buffers(), 1);
    auto& buffer = result->value().lease_;
    EXPECT_TRUE(buffer.shared());
    EXPECT_FALSE(buffer.retains_read_arena());
    auto clone = buffer.CloneOnOwner();
    ASSERT_TRUE(clone);
    EXPECT_NE(clone->bytes().data(), buffer.bytes().data());
    buffer.Reset();
    EXPECT_FALSE(buffer.valid());
    buffer = std::move(*clone);
    EXPECT_FALSE(clone->valid());
    auto encoded = std::move(result->value()).IntoDiskValue();
    ASSERT_TRUE(encoded.ok()) << encoded.status();
    reply = std::move(*encoded);
  }
  std::string wire;
  reply.AppendNetworkBytes(wire);
  EXPECT_EQ(wire, "$7\r\n" + value_ + "\r\n");
}

TEST_F(RemoteGetTestPeer, PinnedStringBypassesDeviceAndSurvivesDetach) {
  const auto keys = PinnedString::Keys();
  const auto bytes = PinnedString::Bytes();
  const auto digest = ComputeDigest(key_);
  const auto metadata = RecordLocation::PackedMetadata::Encode(
      kBlockHeaderBytes + 8, header_.total_disk_bytes_, OwnerId(), false, false,
      false, false, false, RecordKind::kValue, ValueType::kString, false, true);
  const RecordLocation location(1, 9, 7, 0, value_.size(), metadata);
  auto decision = std::make_shared<GroupedCommitDecision>(1);
  {
    auto writer = index_.CloseAllReaders();
    RecordIndex::Entry* retired = nullptr;
    auto* entry =
        index_.ReplaceValue(index_.Find(digest, key_),
                            IndexUpdate(location, true), digest, &retired);
    ASSERT_NE(entry, nullptr);
    ASSERT_NE(retired, nullptr);
    index_.DestroyDetached(retired);
    auto pin = PinnedString::Allocate(value_.size(), /*grouped=*/true);
    ASSERT_TRUE(pin);
    std::memcpy(pin.data(), value_.data(), value_.size());
    pin.heap()->decision() = decision;
    entry->value_.SetPin(std::move(pin));
  }
  EXPECT_EQ(PinnedString::Keys(), keys + 1);
  for (auto state : {GroupedCommitDecision::State::kPending,
                     GroupedCommitDecision::State::kFailed}) {
    decision->state_.store(state);
    auto rejected = Read();
    ASSERT_TRUE(rejected.await_ready());
    EXPECT_FALSE(rejected.await_resume());
  }
  decision->state_.store(GroupedCommitDecision::State::kDurable);
  {
    auto read = Read();
    ASSERT_TRUE(read.await_ready());
    EXPECT_EQ(block_.pin_count(), 0);
    EXPECT_EQ(Pool().available_read_buffers(), 1);
    auto result = read.await_resume();
    ASSERT_TRUE(result && result->ok());
    EXPECT_TRUE(result->value().lease_.shared());
    EXPECT_FALSE(result->value().lease_.retains_read_arena());
    auto detached = index_.Detach();
    detached.Clear();
    EXPECT_EQ(PinnedString::Keys(), keys);
    EXPECT_GT(PinnedString::Bytes(), bytes);
    EXPECT_EQ(result->value().view().encoded_, value_);
  }
  EXPECT_EQ(PinnedString::Bytes(), bytes);
}

TEST_F(RemoteGetTestPeer, StringReplyTransfersLeaseWithoutCopying) {
  std::optional<DiskValue> reply;
  {
    auto read = Read();
    ASSERT_NO_FATAL_FAILURE(Complete(read));
    auto result = read.await_resume();
    ASSERT_TRUE(result && result->ok());
    const auto payload = result->value().view().encoded_;
    auto encoded = std::move(result->value()).IntoDiskValue();
    ASSERT_TRUE(encoded.ok()) << encoded.status();
    EXPECT_EQ(reinterpret_cast<const char*>(encoded->value_bytes().data()),
              payload.data());
    reply.emplace(std::move(*encoded));
  }
  EXPECT_EQ(block_.pin_count(), 0);
  EXPECT_EQ(Pool().available_read_buffers(), 0);
  reply.reset();
  EXPECT_EQ(Pool().available_read_buffers(), 1);
}

TEST_F(RemoteGetTestPeer, PopulationChangesDiscardCompletedRead) {
  // Reset only test admission so each independent invalidation starts with a
  // fresh snapshot; production serving fences remain irreversible.
  for (unsigned which = 0; which < 6; ++which) {
    {
      const auto completed_reads = trace_.io_timing_.count;
      auto read = Read();
      ASSERT_FALSE(read.await_ready()) << which;
      ASSERT_NO_FATAL_FAILURE(Complete(read));
      Invalidate(which);
      EXPECT_FALSE(read.await_resume().has_value()) << which;
      // A discarded result still consumed one physical I/O. An owner retry
      // must retain that cost rather than erase it from command diagnostics.
      EXPECT_EQ(trace_.io_timing_.count, completed_reads + 1);
    }
    EXPECT_EQ(block_.pin_count(), 0);
    EXPECT_EQ(Pool().available_read_buffers(), 1);
    // Epoch changes persist and are snapshotted by the next read.
    ResetFences();
  }
}

TEST_F(RemoteGetTestPeer, CorruptShortAndFailedReadsReleaseResources) {
  for (int completion : {0, -EIO, 4096}) {
    {
      auto read = Read();
      ASSERT_FALSE(read.await_ready());
      header_.payload_checksum_ ^= 1;
      ASSERT_NO_FATAL_FAILURE(Complete(read, completion));
      header_.payload_checksum_ ^= 1;
      auto result = read.await_resume();
      ASSERT_TRUE(result.has_value());
      EXPECT_FALSE(result->ok());
    }
    EXPECT_EQ(TakeReadFailed(), completion == -EIO);
    EXPECT_EQ(block_.pin_count(), 0);
    EXPECT_EQ(Pool().available_read_buffers(), 1);
  }
}

TEST_F(RemoteGetTestPeer, ReadsRecordWithoutCrc) {
  header_.no_crc_ = true;
  header_.payload_checksum_ ^= 1;
  {
    auto read = Read();
    ASSERT_FALSE(read.await_ready());
    ASSERT_NO_FATAL_FAILURE(Complete(read));
    auto result = read.await_resume();
    ASSERT_TRUE(result.has_value());
    ASSERT_TRUE(result->ok()) << result->status();
    EXPECT_EQ(result->value().view().encoded_, value_);
  }
  EXPECT_EQ(block_.pin_count(), 0);
  EXPECT_EQ(Pool().available_read_buffers(), 1);
}

TEST_F(RemoteGetTestPeer, SnapshotPinTransfersOnlyWhenTheSlotIsDetached) {
  CheckSnapshotAcrossBufferYield();
}

TEST_F(RemoteGetTestPeer, SnapshotRetainsAllocationButReturnsFlushedBuffer) {
  ASSERT_NO_FATAL_FAILURE(
      CheckFlushedBufferRelease(UnpinPoint::kBeforeRelease, true));
  ASSERT_NO_FATAL_FAILURE(
      CheckFlushedBufferRelease(UnpinPoint::kAfterRelease, true));
#if LAVIK_FAULTS_ENABLED
  ASSERT_NO_FATAL_FAILURE(
      CheckFlushedBufferRelease(UnpinPoint::kAfterCount, true));
#endif
}

TEST_F(RemoteGetTestPeer, FlushReturnsStagingBufferAcrossLastRemoteUnpin) {
  ASSERT_NO_FATAL_FAILURE(
      CheckFlushedBufferRelease(UnpinPoint::kBeforeRelease));
  ASSERT_NO_FATAL_FAILURE(CheckFlushedBufferRelease(UnpinPoint::kAfterRelease));
#if LAVIK_FAULTS_ENABLED
  // The owner has observed one pin, but the reader exits before it can mark
  // release_pending_. Moving CloseRemotePins after the count strands the slot
  // here: the reader saw an open gate and did not post a notification.
  ASSERT_NO_FATAL_FAILURE(CheckFlushedBufferRelease(UnpinPoint::kAfterCount));
#endif
}

class RemoteFlightTest : public RemoteGetTestPeer {
 protected:
  unsigned ReadChunks() const override { return 8; }
};

TEST_F(RemoteFlightTest, SameWorkerSharesOneReadAndImmutableReply) {
  ReadLatencyTrace leader_trace, follower_trace;
  auto leader = NewRead(&leader_trace);
  const auto bytes = ReadBytes(*leader);
  auto* tag = StartFlight(*leader);
  ASSERT_NE(tag, nullptr);
  auto follower = NewRead(&follower_trace);
  EXPECT_FALSE(HasBuffer(*follower));
  EXPECT_EQ(block_.pin_count(), 1);
  EXPECT_EQ(Flights().size(), 1);
  EXPECT_EQ(Pool().available_read_buffers(), ReadChunks() - 1);
  tag->Complete(worker_, bytes, 0);
  EXPECT_EQ(Flights().size(), 0);
  EXPECT_EQ(block_.pin_count(), 0);
  EXPECT_TRUE(leader->await_ready());
  EXPECT_TRUE(follower->await_ready());
  auto first = leader->await_resume();
  auto second = follower->await_resume();
  ASSERT_TRUE(first && first->ok());
  ASSERT_TRUE(second && second->ok());
  EXPECT_TRUE(first->value().lease_.shared());
  EXPECT_EQ(first->value().view().encoded_.data(),
            second->value().view().encoded_.data());
  auto reply1 = std::move(first->value()).IntoDiskValue();
  auto reply2 = std::move(second->value()).IntoDiskValue();
  ASSERT_TRUE(reply1.ok());
  ASSERT_TRUE(reply2.ok());
  std::array<std::byte, 32> header1{}, header2{};
  auto parts1 = reply1->network_parts(header1);
  auto parts2 = reply2->network_parts(header2);
  EXPECT_NE(parts1[0].data(), parts2[0].data());
  EXPECT_EQ(parts1[1].data(), parts2[1].data());
  EXPECT_EQ(std::string_view(reinterpret_cast<const char*>(parts1[1].data()),
                             parts1[1].size()),
            value_);
  std::string wire1, wire2;
  reply1->AppendNetworkBytes(wire1);
  reply2->AppendNetworkBytes(wire2);
  EXPECT_EQ(wire1,
            "$" + std::to_string(value_.size()) + "\r\n" + value_ + "\r\n");
  EXPECT_EQ(wire1, wire2);
  EXPECT_EQ(leader_trace.io_timing_.count, 1);
  EXPECT_EQ(follower_trace.io_timing_.count, 0);
  EXPECT_EQ(follower_trace.flight_wait_timing_.count, 1);
  EXPECT_FALSE(follower_trace.disk_read_);
  EXPECT_EQ(Flights().stats().leaders, 1);
  EXPECT_EQ(Flights().stats().joins, 1);
}

TEST_F(RemoteFlightTest, RechecksDelayedSubmissionAndRetiresBeforeNextRead) {
  auto leader = NewRead();
  auto follower = NewRead();  // Both were prepared while the table was empty.
  auto* tag = StartFlight(*leader);
  ASSERT_NE(tag, nullptr);
  RecheckFlight(*follower);
  EXPECT_FALSE(HasBuffer(*follower));
  EXPECT_EQ(block_.pin_count(), 1);
  tag->Complete(worker_, ReadBytes(*leader), 0);
  auto first = leader->await_resume();
  auto second = follower->await_resume();
  ASSERT_TRUE(first && first->ok() && second && second->ok());
  auto next =
      NewRead();  // Results can still be in socket send; no result cache.
  EXPECT_TRUE(HasBuffer(*next));
  EXPECT_EQ(Flights().size(), 0);
  EXPECT_EQ(block_.pin_count(), 1);
}

TEST_F(RemoteFlightTest, LeaderCancellationDoesNotCancelProducerOrFollower) {
  auto leader = NewRead();
  const auto bytes = ReadBytes(*leader);
  auto* tag = StartFlight(*leader);
  ASSERT_NE(tag, nullptr);
  auto follower = NewRead();
  leader.reset();
  EXPECT_EQ(block_.pin_count(), 1);
  EXPECT_EQ(Flights().size(), 1);
  tag->Complete(worker_, bytes, 0);
  auto result = follower->await_resume();
  ASSERT_TRUE(result && result->ok());
  EXPECT_EQ(result->value().view().encoded_, value_);
  EXPECT_FALSE(result->value().lease_.shared());  // Only one live consumer.
  EXPECT_EQ(block_.pin_count(), 0);
}

TEST_F(RemoteFlightTest, AllCancelledProducerLivesThroughCompletion) {
  auto leader = NewRead();
  const auto bytes = ReadBytes(*leader);
  auto* tag = StartFlight(*leader);
  ASSERT_NE(tag, nullptr);
  auto follower = NewRead();
  leader.reset();
  follower.reset();
  EXPECT_EQ(block_.pin_count(), 1);
  EXPECT_EQ(Pool().available_read_buffers(), ReadChunks() - 1);
  tag->Complete(worker_, bytes, 0);
  EXPECT_EQ(Flights().size(), 0);
  EXPECT_EQ(block_.pin_count(), 0);
  EXPECT_EQ(Pool().available_read_buffers(), ReadChunks());
}

TEST_F(RemoteFlightTest, EachConsumerValidatesCurrentPopulationAfterWake) {
  for (unsigned fence = 0; fence != 6; ++fence) {
    ResetFences();
    auto leader = NewRead();
    auto* tag = StartFlight(*leader);
    ASSERT_NE(tag, nullptr);
    auto follower = NewRead();
    tag->Complete(worker_, ReadBytes(*leader), 0);
    auto first = leader->await_resume();
    ASSERT_TRUE(first && first->ok());
    Invalidate(fence);
    EXPECT_FALSE(follower->await_resume());
  }
}

TEST_F(RemoteFlightTest, SharedBytesDoNotShareTheFirstConsumersValidation) {
  auto leader = NewRead();
  auto* tag = StartFlight(*leader);
  ASSERT_NE(tag, nullptr);
  auto follower = NewRead();
  ChangeExpectedKey(*follower, "different-logical-key");
  tag->Complete(worker_, ReadBytes(*leader), 0);
  auto first = leader->await_resume();
  ASSERT_TRUE(first && first->ok());
  EXPECT_FALSE(follower->await_resume());
}

TEST_F(RemoteFlightTest, ShortReadAndIoErrorReachEveryConsumer) {
  for (int completion : {-EIO, 1}) {
    auto leader = NewRead();
    auto* tag = StartFlight(*leader);
    ASSERT_NE(tag, nullptr);
    auto follower = NewRead();
    tag->Complete(worker_, completion, 0);
    auto first = leader->await_resume();
    auto second = follower->await_resume();
    ASSERT_TRUE(first && second);
    EXPECT_FALSE(first->ok());
    EXPECT_EQ(first->status(), second->status());
    EXPECT_EQ(Flights().size(), 0);
  }
}

TEST_F(RemoteFlightTest, DeviceErrorIsRememberedWhenThePinIsReleased) {
  // The owner can free the block as soon as the pin is gone. The mark must not
  // wait until a consumer runs, and there may be no consumer left.
  for (const int completion : {-EIO, -ECANCELED}) {
    for (unsigned consumers = 0; consumers != 3; ++consumers) {
      auto leader = NewRead();
      auto* tag = StartFlight(*leader);
      ASSERT_NE(tag, nullptr);
      auto follower = NewRead();
      if (consumers < 2) follower.reset();
      if (consumers < 1) leader.reset();
      tag->Complete(worker_, completion, 0);
      EXPECT_EQ(block_.pin_count(), 0);
      // A cancelled request says nothing about the medium.
      EXPECT_EQ(TakeReadFailed(), completion == -EIO)
          << completion << " with " << consumers << " consumers";
    }
  }
}

TEST_F(RemoteFlightTest, DifferentEpochDoesNotJoin) {
  auto leader = NewRead();
  auto* tag = StartFlight(*leader);
  ASSERT_NE(tag, nullptr);
  Invalidate(2);
  auto follower = NewRead();
  EXPECT_TRUE(HasBuffer(*follower));
  EXPECT_EQ(Flights().stats().joins, 0);
  tag->Complete(worker_, ReadBytes(*leader), 0);
  EXPECT_FALSE(leader->await_resume());
  Complete(*follower);
  auto result = follower->await_resume();
  ASSERT_TRUE(result && result->ok());
}

TEST_F(RemoteFlightTest, FramingFailureReleasesExclusiveResultImmediately) {
  auto read = NewRead();
  auto* tag = StartFlight(*read);
  ASSERT_NE(tag, nullptr);
  tag->Complete(worker_, ReadBytes(*read), 0);
  auto result = read->await_resume();
  ASSERT_TRUE(result && result->ok());
  result->value().value_offset_ = 0;
  auto reply = std::move(result->value()).IntoDiskValue();
  EXPECT_FALSE(reply.ok());
  // The rvalue conversion consumes ownership even on a malformed value view.
  // Keeping the failed source object alive must not hold scarce arena space.
  EXPECT_EQ(Pool().available_read_buffers(), ReadChunks());
}

TEST_F(RemoteFlightTest, RegistryMemoryAdmissionFailureKeepsExclusiveRead) {
  ASSERT_TRUE(InitMemoryLimit(1, 2).ok());
  auto read = NewRead();
  ASSERT_TRUE(InitMemoryLimit(1024 * kMiB, 2).ok());
  ASSERT_FALSE(read->await_ready());
  EXPECT_TRUE(HasBuffer(*read));
  ASSERT_NO_FATAL_FAILURE(Complete(*read));
  auto result = read->await_resume();
  ASSERT_TRUE(result && result->ok());
  EXPECT_EQ(result->value().view().encoded_, value_);
  EXPECT_FALSE(result->value().lease_.shared());
  EXPECT_EQ(FlightAdmissionCounts(),
            (std::pair<std::uint64_t, std::uint64_t>{1, 1}));
  // Optional registry allocation is attempted once. Later eligible reads still
  // bypass and remain observable after the memory limit is restored.
  auto next = NewRead();
  EXPECT_EQ(FlightAdmissionCounts(),
            (std::pair<std::uint64_t, std::uint64_t>{2, 2}));
  ASSERT_NO_FATAL_FAILURE(Complete(*next));
  auto next_result = next->await_resume();
  ASSERT_TRUE(next_result && next_result->ok());
}

TEST_F(RemoteFlightTest, SynchronousRejectionRestoresOriginalOwnership) {
  auto leader = NewRead();
  ASSERT_FALSE(leader->await_ready());
  // Shutdown without RequestStop leaves registry admission open, but makes
  // the real backend reject submission synchronously. Exercise the production
  // await_suspend rollback rather than calling the registry's Reject directly.
  worker_.Shutdown();
  ASSERT_FALSE(worker_.stop_requested());
  EXPECT_FALSE(leader->await_suspend(std::noop_coroutine()));
  EXPECT_EQ(Flights().stats().leaders, 1);
  EXPECT_EQ(Flights().stats().rejected, 1);
  EXPECT_TRUE(HasBuffer(*leader));
  EXPECT_EQ(Flights().size(), 0);
  EXPECT_EQ(block_.pin_count(), 1);
  leader.reset();
  EXPECT_EQ(block_.pin_count(), 0);
  EXPECT_EQ(Pool().available_read_buffers(), ReadChunks());
}

TEST_F(RemoteFlightTest, QuiescedShutdownReclaimsCancelledPhysicalRead) {
  auto leader = NewRead();
  ASSERT_NE(StartFlight(*leader), nullptr);
  auto follower = NewRead();
  worker_.RequestStop();
  worker_.Shutdown();  // No further DMA or completion can touch the stable tag.
  leader.reset();
  follower
      .reset();  // Models the runtime's all-worker frame-reclamation barrier.
  Flights().FinalizeQuiesced();
  Pool().FinalizeReadSharing();
  EXPECT_EQ(block_.pin_count(), 0);
  EXPECT_EQ(Flights().size(), 0);
  EXPECT_EQ(Pool().available_read_buffers(), ReadChunks());
}

}  // namespace lavik::storage
