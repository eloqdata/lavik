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

#include <fcntl.h>
#include <unistd.h>

#include "../src/storage/engine/impl.h"
#include "../src/storage/engine/slot_import.h"
#include "bycorf/net/server.h"
#include "gtest/gtest.h"
#include "lavik/metrics.h"
#include "lavik/storage/engine.h"
#include "support/test_data_path.h"

namespace lavik::storage {
namespace {

using namespace std::chrono_literals;
using Phase = SlotImportPhase;

std::string Key(std::uint16_t slot) {
  for (unsigned i = 0;; ++i) {
    auto candidate = std::to_string(i);
    if (RedisSlot(candidate) == slot) return candidate;
  }
}

SlotImportClaim Batch(std::uint64_t storage_id) {
  SlotImportClaim claim;
  claim.id_ = {
      .cluster_root_ = {1},
      .genesis_commit_index_ = 7,
      .operation_id_ = {2},
      .resize_seq_ = 1,
      .batch_id_ = 1,
      .attempt_ = 1,
      .source_group_ = "a",
      .target_group_ = "b",
      .target_assignment_ = {3},
      .plan_digest_ = {4},
      .storage_set_id_ = storage_id,
      .claim_index_ = 20,
  };
  for (unsigned slot = 8000; slot <= 8191; ++slot) claim.slots_.push_back(slot);
  return claim;
}

SlotImportView View() {
  SlotImportView view;
  view.local_assignment_ = {3};
  view.staging_bytes_ = kMiB;
  for (unsigned slot = 0; slot < 8192; ++slot) view.source_owned_.set(slot);
  for (unsigned slot = 8192; slot < 16384; ++slot)
    view.target_manifest_.set(slot);
  return view;
}

std::string_view AsText(std::span<const std::byte> bytes) {
  return {reinterpret_cast<const char*>(bytes.data()), bytes.size()};
}

}  // namespace

class SlotImportTestPeer {
 public:
  static Task<absl::Status> Seed(StorageEngine& engine) {
    std::vector<std::pair<std::size_t, std::uint64_t>> epochs{
        {0, 10},
        {kLogicalDatabaseCount + 8000, 17},
        {kLogicalDatabaseCount + 9000, 25}};
    return SeedValues(engine, std::move(epochs));
  }

  static Task<absl::Status> SeedValues(
      StorageEngine& engine,
      std::vector<std::pair<std::size_t, std::uint64_t>> epochs) {
    co_return co_await engine.impl_->PersistEpochValues(epochs);
  }

  static void Mirrors(StorageEngine& engine, std::uint64_t epoch) {
    auto& e = *engine.impl_;
    EXPECT_EQ(engine.DbEpoch(0), 10u);
    for (const auto& device : e.device_allocators_) {
      EXPECT_EQ(device->durable_epoch_values_[0], 10u);
      EXPECT_EQ(device->durable_epoch_values_[kLogicalDatabaseCount + 8000],
                epoch);
      EXPECT_EQ(device->durable_epoch_values_[kLogicalDatabaseCount + 9000],
                25u);
    }
  }

  static Task<absl::Status> Physical(StorageEngine& engine,
                                     std::string_view key, bool present) {
    auto& e = *engine.impl_;
    auto& store = e.CurrentStore();
    auto& p = e.PartitionForKey(store, key);
    const auto digest = ComputeDigest(key);
    auto* index = p.indexes_.Physical(0);
    auto* entry = index ? index->Find(digest, key) : nullptr;
    if (!present) {
      EXPECT_EQ(entry, nullptr);
      co_return absl::OkStatus();
    }
    if (!entry) co_return absl::NotFoundError("missing hidden import");
    EXPECT_EQ(p.live_key_count_[0], 1u);
    auto data = co_await e.LoadValue(store, p, 0, key, digest,
                                     e.MaterializeIndexLocation(*entry),
                                     e.ExtentsFor(store, entry));
    if (!data.ok()) co_return data.status();
    EXPECT_EQ(AsText(data->value()), "hello");
    co_return absl::OkStatus();
  }

  using Candidate = StorageEngine::Impl::WorkerStore::ExpireCandidate;

  static Candidate QueuedExpiration(StorageEngine& s) {
    auto& e = *s.impl_;
    s.SetExpirationAuthority(true);
    auto key = Key(8002);
    auto grant = e.CurrentExpirationAuthority(e.CurrentStore());
    EXPECT_TRUE(grant);
    return Candidate{.partition_id_ = 8002,
                     .digest_ = ComputeDigest(key),
                     .mutation_sequence_ = 5,
                     .expire_at_ms_ = 1,
                     .key_ = std::move(key),
                     .expiration_authority_ = std::move(grant)};
  }

  static Task<absl::Status> Deliver(StorageEngine& s, Candidate candidate) {
    auto& e = *s.impl_;
    return e.ExpireCandidate(e.CurrentStore(), std::move(candidate));
  }

  static Task<absl::Status> OtherOwner(StorageEngine& s, const SlotImportId& id,
                                       bool write) {
    auto& e = *s.impl_;
    const auto key = Key(8001);
    auto& p = e.PartitionForKey(e.CurrentStore(), key);
    SnapshotRecord value;
    value.key_ = key;
    value.value_ = "hello";
    value.logical_size_ = 5;
    value.mutation_sequence_ = 5;
    value.value_type_ = ValueType::kString;
    if (write) {
      auto status = co_await s.ApplyImportRecord(id, 8001, 2, value);
      if (!status.ok()) co_return status;
      status = co_await Physical(s, key, true);
      if (!status.ok()) co_return status;
      SnapshotRecord remove;
      remove.key_ = key;
      remove.kind_ = SnapshotRecord::Kind::kDelete;
      remove.mutation_sequence_ = 6;
      status = co_await s.ApplyImportRecord(id, 8001, 2, remove);
      if (!status.ok()) co_return status;
    }
    // A delayed baseline cannot undo an imported delete, including after
    // cold recovery on an owner other than the journal writer.
    auto status = co_await s.ApplyImportRecord(id, 8001, 2, value);
    if (!status.ok()) co_return status;
    auto* entry = p.indexes_[0].Find(ComputeDigest(key), key);
    if (!entry) co_return absl::NotFoundError("missing hidden tombstone");
    EXPECT_EQ(entry->value_.kind(), RecordKind::kTombstone);
    EXPECT_EQ(entry->value_.mutation_sequence_, 6u);
    EXPECT_EQ(p.live_key_count_[0], 0u);
    EXPECT_EQ(s.LocalSize(0), 0u);
    co_return absl::OkStatus();
  }

  static Task<absl::Status> PauseOldPrefix(StorageEngine& storage) {
    auto& e = *storage.impl_;
    auto& store = e.CurrentStore();
    const auto block = store.active_block_->block_id_;
    auto* state = e.FindBlockState(store, block);
    e.RequestFlush(store, block);
    auto until = std::chrono::steady_clock::now() + 10s;
    while (!state->flush_in_progress_) {
      if (std::chrono::steady_clock::now() >= until)
        co_return absl::DeadlineExceededError("test prefix did not start");
      co_await bycorf::Yield(*store.worker_);
    }
    co_return absl::OkStatus();
  }

  static void Codec() {
    StorageEngine::Impl::DurableSystemState state;
    state.generation_ = 1;
    auto legacy = StorageEngine::Impl::EncodeSystemStateManifest(state);
    ASSERT_TRUE(legacy.ok());
    ASSERT_EQ(legacy->size(), 96u);
    EXPECT_FALSE(
        StorageEngine::Impl::DecodeSystemStateManifest(*legacy)->slot_import_);
    auto m = std::make_shared<SlotImportManifest>();
    m->claim_ = Batch(5);
    m->db_epoch_ = 10;
    m->reserved_epochs_.resize(m->claim_.slots_.size(), 18);
    state.slot_import_ = m;
    auto encoded = StorageEngine::Impl::EncodeSystemStateManifest(state);
    ASSERT_TRUE(encoded.ok());
    auto decoded = StorageEngine::Impl::DecodeSystemStateManifest(*encoded);
    ASSERT_TRUE(decoded.ok());
    EXPECT_EQ(*decoded->slot_import_, *m);
    for (std::size_t size = 96; size < encoded->size(); ++size)
      EXPECT_FALSE(StorageEngine::Impl::DecodeSystemStateManifest(
                       std::string_view(*encoded).substr(0, size))
                       .ok())
          << size;
    EXPECT_FALSE(
        StorageEngine::Impl::DecodeSystemStateManifest(*encoded + "!").ok());
    m->phase_ = Phase::kRetired;
    m->abort_index_ = 30;
    auto retired = StorageEngine::Impl::EncodeSystemStateManifest(state);
    ASSERT_TRUE(retired.ok());
    retired->resize(retired->size() - 8 * m->reserved_epochs_.size());
    EXPECT_FALSE(StorageEngine::Impl::DecodeSystemStateManifest(*retired).ok());
    m->reserved_epochs_[0] = UINT64_MAX;
    EXPECT_FALSE(StorageEngine::Impl::EncodeSystemStateManifest(state).ok());
  }
};

namespace {

enum class Action {
  kSeed,
  kPreflight,
  kClaim,
  kImport,
  kHidden,
  kAbort,
  kRetired,
  kEarlyAbort,
  kEarlyReplay,
  kConflict,
  kEpochDrift,
  kDataLoss,
  kRetryTerminal,
  kUnclaimed
};

class ImportService final : public bycorf::Service {
 public:
  ImportService(StorageEngine& storage, Action action)
      : storage_(storage), action_(action) {}
  void Prepare(unsigned) override {}
  void Stop() noexcept override {}
  void FinalizeWorker(bycorf::Worker& worker) noexcept override {
    storage_.FinalizeWorker(worker);
  }

  Task<absl::Status> Run(bycorf::Worker& worker,
                         bycorf::ServiceContext) override {
    BindMemoryAccountingShard(worker.id());
    tx::TxRuntime::Get()->shard(worker.id()).Bind(worker);
    auto init = co_await storage_.InitializeWorker(worker);
    if (!init.ok()) {
      std::cerr << init << std::endl;
      std::_Exit(51);
    }
    ready_.fetch_add(1, std::memory_order_release);
    if (worker.id() == 0) {
      while (ready_.load(std::memory_order_acquire) != 2)
        (co_await bycorf::SleepFor(worker, 1ms)).IgnoreError();
      result_ = co_await Exercise();
      finished_.store(true, std::memory_order_release);
    } else {
      while (!finished_.load(std::memory_order_acquire))
        (co_await bycorf::SleepFor(worker, 1ms)).IgnoreError();
    }
    worker.RequestStop();
    co_return absl::OkStatus();
  }

  Task<absl::Status> Exercise() {
    auto& s = storage_;
    if (action_ == Action::kSeed) {
      auto empty = Batch(s.StorageSetId());
      auto uninitialized = co_await s.ClaimImportPartitions(empty, View());
      EXPECT_FALSE(uninitialized.ok());
      auto catalog = co_await s.CommitFunctionCatalog("target-catalog");
      if (!catalog.ok()) co_return catalog.status();
      co_return co_await SlotImportTestPeer::Seed(s);
    }
    auto claim = Batch(s.StorageSetId());
    auto view = View();
    auto state = s.GetImportState();
    if (action_ == Action::kUnclaimed) {
      EXPECT_FALSE(state);
      SlotImportTestPeer::Mirrors(s, 17);
      co_return absl::OkStatus();
    }
    if (action_ == Action::kEarlyAbort)
      co_return co_await s.AbortImportPartitions(claim, 30);
    if (action_ == Action::kEarlyReplay) {
      auto late = co_await s.ClaimImportPartitions(claim, view);
      EXPECT_FALSE(late.ok());
      SlotImportTestPeer::Mirrors(s, 17);
      co_return co_await s.AbortImportPartitions(claim, 30);
    }
    const auto active = Key(9000);
    const auto hidden = Key(8000);
    auto status = absl::OkStatus();
    if (action_ == Action::kConflict) {
      auto occupied =
          co_await bycorf::SubmitTaskTo(1, [&s]() -> Task<absl::Status> {
            auto key = Key(8191);
            auto write = co_await s.Set(0, key, "occupied");
            co_return write.status();
          });
      if (!occupied.ok()) co_return occupied;
      status = co_await s.ClaimImportPartitions(claim, view);
      EXPECT_FALSE(status.ok());
      EXPECT_FALSE(s.GetImportState());
      SlotImportTestPeer::Mirrors(s, 17);
      // Worker zero had already acquired all of its slots.
      auto write = co_await s.Set(0, hidden, "restored");
      co_return write.status();
    }
    if (action_ == Action::kPreflight || action_ == Action::kImport) {
      auto write = co_await s.Set(0, active, "100");
      if (!write.ok()) co_return write.status();
    }
    if (action_ == Action::kPreflight) {
      auto bad = claim;
      bad.slots_.push_back(8191);
      status = co_await s.ClaimImportPartitions(bad, view);
      EXPECT_FALSE(status.ok());
      bad = claim;
      view.local_assignment_[0]++;
      status = co_await s.ClaimImportPartitions(claim, view);
      EXPECT_FALSE(status.ok());
      view = View();
      view.source_owned_.reset(8191);
      status = co_await s.ClaimImportPartitions(claim, view);
      EXPECT_FALSE(status.ok());
      view = View();
      bad.slots_.push_back(9000);
      view.source_owned_.set(9000);
      view.target_manifest_.reset(9000);
      status = co_await s.ClaimImportPartitions(bad, view);
      EXPECT_FALSE(status.ok());
      EXPECT_FALSE(s.GetImportState());
      SlotImportTestPeer::Mirrors(s, 17);
      view = View();
      view.staging_bytes_ = UINT64_MAX;
      status = co_await s.ClaimImportPartitions(claim, view);
      EXPECT_FALSE(status.ok());
      view = View();
      view.target_manifest_.set(8001);
      status = co_await s.ClaimImportPartitions(claim, view);
      EXPECT_FALSE(status.ok());
      view = View();
      bad = claim;
      bad.id_.storage_set_id_++;
      status = co_await s.ClaimImportPartitions(bad, view);
      EXPECT_FALSE(status.ok());
      SlotImportTestPeer::Mirrors(s, 17);
    }
    if (action_ == Action::kRetired) {
      if (!state || state->phase_ != Phase::kRetired)
        co_return absl::InternalError("retirement missing");
      SlotImportTestPeer::Mirrors(s, 19);
      for (unsigned i = 0; i < 100; ++i) {
        status = co_await s.AbortImportPartitions(claim, 30);
        if (!status.ok()) co_return status;
      }
      status = co_await s.ClaimImportPartitions(claim, view);
      EXPECT_FALSE(status.ok());
      auto next = claim;
      next.id_.resize_seq_++;
      next.id_.claim_index_ = 40;
      next.id_.operation_id_[0]++;
      status = co_await s.ClaimImportPartitions(next, view);
      if (!status.ok()) co_return status;
      status = co_await s.AbortImportPartitions(claim, 30);
      EXPECT_FALSE(status.ok());
      EXPECT_FALSE(s.ValidateImportTarget(claim.id_, 8000, 18).ok());
      EXPECT_TRUE(s.ValidateImportTarget(next.id_, 8000, 20).ok());
      SnapshotRecord stale;
      stale.kind_ = SnapshotRecord::Kind::kDelete;
      stale.mutation_sequence_ = 99;
      stale.key_ = hidden;
      status = co_await s.ApplyImportRecord(claim.id_, 8000, 20, stale);
      EXPECT_FALSE(status.ok());
      SlotImportTestPeer::Mirrors(s, 20);
      status = co_await SlotImportTestPeer::Physical(s, hidden, false);
      if (!status.ok()) co_return status;
    } else {
      SlotImportTestPeer::Candidate queued;
      if (action_ == Action::kImport) {
        queued = SlotImportTestPeer::QueuedExpiration(s);
        auto full = s.BeginFullSyncSession(41);
        if (!full.ok()) co_return full.status();
        // A subscribed partition blocks its own reservation, but an
        // unrelated native subscriber on this worker can stay active.
        EXPECT_TRUE(s.BeginPartitionReplication(41, 8000, 1).ok());
        EXPECT_FALSE((co_await s.ClaimImportPartitions(claim, view)).ok());
        s.EndPartitionReplication(41, 8000);
        EXPECT_TRUE(s.BeginPartitionReplication(41, 9000, 1).ok());
      }
      for (unsigned i = 0; i < 100; ++i) {
        status = co_await s.ClaimImportPartitions(claim, view);
        if (!status.ok()) co_return status;
      }
      SlotImportTestPeer::Mirrors(s, 18);
      EXPECT_TRUE(s.ValidateImportTarget(claim.id_, 8000, 18).ok());
      auto bad = claim;
      bad.slots_.pop_back();
      status = co_await s.ClaimImportPartitions(bad, view);
      EXPECT_FALSE(status.ok());
      if (action_ == Action::kPreflight || action_ == Action::kClaim)
        co_return absl::OkStatus();
      if (action_ == Action::kEpochDrift) {
        std::vector<std::pair<std::size_t, std::uint64_t>> epochs{
            {kLogicalDatabaseCount + 8000, 19}};
        co_return co_await SlotImportTestPeer::SeedValues(s, std::move(epochs));
      }
      SnapshotRecord record;
      record.key_ = hidden;
      record.value_ = "hello";
      record.logical_size_ = 5;
      record.mutation_sequence_ = 5;
      record.value_type_ = ValueType::kString;
      if (action_ == Action::kImport) {
        // Freeze an earlier flush with just the first business write.
        // The new tail is below the ordinary automatic flush threshold.
        if (std::getenv("LAVIK_FLUSH_SNAPSHOT_PAUSE_FILE")) {
          status = co_await SlotImportTestPeer::PauseOldPrefix(s);
          if (!status.ok()) co_return status;
        }
        status = co_await s.ApplyImportRecord(claim.id_, 8000, 18, record);
        if (!status.ok()) co_return status;
        status = co_await s.ApplyImportRecord(claim.id_, 8000, 18, record);
        if (!status.ok()) co_return status;
        auto expired = record;
        expired.key_ = Key(8002);
        expired.expire_at_ms_ = 1;
        status = co_await s.ApplyImportRecord(claim.id_, 8002, 2, expired);
        if (!status.ok()) co_return status;
        status = co_await SlotImportTestPeer::Deliver(s, std::move(queued));
        if (!status.ok()) co_return status;
        auto write = co_await s.Set(0, active, "200");
        if (!write.ok()) co_return write.status();
        if (const auto* path = std::getenv("LAVIK_FLUSH_SNAPSHOT_PAUSE_FILE"))
          EXPECT_EQ(unlink(path), 0);
      }
      status = co_await bycorf::SubmitTaskTo(1, [&s, &claim, this] {
        return SlotImportTestPeer::OtherOwner(s, claim.id_,
                                              action_ == Action::kImport);
      });
      if (!status.ok()) co_return status;
      if (action_ == Action::kImport) {
        DurabilityFrontier frontier{"test", {1, 1}};
        status = co_await s.MakeDurable(frontier, {});
        if (!status.ok()) co_return status;
      }
      // Business expiration, including the startup pass, cannot delete
      // a hidden record and manufacture a new mutation for it.
      const auto expired_key = Key(8002);
      status = co_await SlotImportTestPeer::Physical(s, expired_key, true);
      if (!status.ok()) co_return status;
      status = co_await SlotImportTestPeer::Physical(s, hidden, true);
      if (!status.ok()) co_return status;
      status = co_await s.ApplyImportRecord(claim.id_, 8000, 17, record);
      EXPECT_FALSE(status.ok());
      auto wrong = claim.id_;
      wrong.plan_digest_[0]++;
      status = co_await s.ApplyImportRecord(wrong, 8000, 18, record);
      EXPECT_FALSE(status.ok());
      record.key_ = active;
      status = co_await s.ApplyImportRecord(claim.id_, 8000, 18, record);
      EXPECT_FALSE(status.ok());
      auto write = co_await s.Set(0, hidden, "bad");
      EXPECT_FALSE(write.ok());
      status = co_await s.FlushDbDetach(0);
      EXPECT_FALSE(status.ok());
      status = co_await s.FlushAllDetach();
      EXPECT_FALSE(status.ok());
      status = co_await s.BeginReplicaFullSync(1);
      EXPECT_FALSE(status.ok());
      if (action_ == Action::kImport) {
        EXPECT_TRUE(s.FullSyncSessionValid(41));
        s.EndFullSyncSession(41);
      }
      EXPECT_TRUE(s.BeginFullSyncSession(42).ok());
      EXPECT_FALSE(s.BeginPartitionReplication(42, 8000, 1).ok());
      EXPECT_TRUE(s.BeginPartitionReplication(42, 9000, 1).ok());
      EXPECT_TRUE(s.BeginPartitionDbReplication(42, 9000, 0).ok());
      auto page = co_await s.SnapshotPartition(42, 9000, 0, 0, 16);
      if (!page.ok()) co_return page.status();
      EXPECT_EQ(page->records_.size(), 1u);
      EXPECT_EQ(page->records_.at(0).key_, active);
      EXPECT_EQ(page->records_.at(0).value_, "200");
      s.EndFullSyncSession(42);
      EXPECT_FALSE(s.BeginRdbSnapshot(42, 1).ok());
      auto remote =
          co_await bycorf::SubmitTaskTo(1, [&s, &hidden]() -> Task<bool> {
            auto value = co_await s.TryRemoteRead(0, hidden, 8000);
            co_return !value || !value->ok();
          });
      EXPECT_TRUE(remote);
    }
    auto value = co_await s.Get(0, active);
    if (!value.ok()) co_return value.status();
    EXPECT_EQ(AsText(value->value_bytes()), "200");
    auto absent = co_await s.Get(0, hidden);
    EXPECT_TRUE(absl::IsNotFound(absent.status()));
    EXPECT_EQ(s.LocalSize(0), 1u);
    auto batch = co_await s.ScanPartition(8000, 0, 0, 100);
    EXPECT_TRUE(batch.ok() && batch->keys_.empty());
    auto random = co_await s.RandomKeyLocal(0);
    EXPECT_TRUE(random.ok() && *random == active);
    if (action_ == Action::kRetryTerminal) {
      // The first root write of generation 4 fails before any device
      // publishes it. The hidden index has already been detached once.
      EXPECT_EQ(setenv("LAVIK_FAIL_SYSTEM_STATE_ROOT_ONCE", "0:4", 1), 0);
      status = co_await s.AbortImportPartitions(claim, 30);
      unsetenv("LAVIK_FAIL_SYSTEM_STATE_ROOT_ONCE");
      EXPECT_FALSE(status.ok());
      auto pending = s.GetImportState();
      if (!pending || pending->phase_ != Phase::kRetiring)
        co_return absl::InternalError("expected pending terminal commit");
      EXPECT_FALSE(s.ValidateImportTarget(claim.id_, 8000, 18).ok());
      auto blocked = co_await s.Set(0, hidden, "blocked");
      EXPECT_FALSE(blocked.ok());
      status = co_await s.AbortImportPartitions(claim, 30);
      if (!status.ok()) co_return status;
      SlotImportTestPeer::Mirrors(s, 19);
      co_return absl::OkStatus();
    }
    if (action_ == Action::kAbort)
      co_return co_await s.AbortImportPartitions(claim, 30);
    co_return absl::OkStatus();
  }
  StorageEngine& storage_;
  Action action_;
  std::atomic<unsigned> ready_{0};
  std::atomic<bool> finished_{false};
  absl::Status result_ = absl::UnknownError("service did not run");
};

void RunChild(const std::vector<std::string>& files, Action action,
              const char* crash) {
  if (crash)
    setenv("LAVIK_CRASH_POINT", crash, 1);
  else
    unsetenv("LAVIK_CRASH_POINT");
  InitWorkerMetrics(2);
  ASSERT_TRUE(InitMemoryLimit(1024 * kMiB, 2).ok());
  tx::TxRuntime::Create(2);
  StorageEngineOptions options;
  options.data_files_ = files;
  options.database_count_ = 1;
  options.tomb_raider_interval_ms_ = 0;
  options.buffers_.registered_bytes_ = 64 * kMiB;
  options.defrag_paused_ = true;
  options.flush_max_ms_ = 60 * 60 * 1000;
  StorageEngine storage(std::move(options));
  auto prepared = storage.Prepare(2);
  if (action == Action::kDataLoss) {
    EXPECT_TRUE(absl::IsDataLoss(prepared)) << prepared;
    return;
  }
  if (!prepared.ok()) std::cerr << prepared << std::endl;
  ASSERT_TRUE(prepared.ok()) << prepared;
  ImportService service(storage, action);
  bycorf::Server server;
  server.AddService(&service);
  bycorf::ServerOptions runtime;
  runtime.thread_count_ = 2;
  runtime.pin_workers_ = false;
  runtime.recv_buffer_count_ = 0;
  auto started = server.Start(runtime);
  ASSERT_TRUE(started.ok()) << started;
  server.WaitUntilStopped();
  if (!service.result_.ok()) std::cerr << service.result_ << std::endl;
  EXPECT_TRUE(service.result_.ok()) << service.result_;
}

class SlotImportTest : public testing::Test {
 protected:
  void SetUp() override {
    for (int dev = 0; dev < 2; ++dev) {
      std::string path =
          test::TestDataPath("slot-import-" + std::to_string(getpid()) + "-" +
                             std::to_string(dev) + ".data");
      auto fd = open(path.c_str(), O_CREAT | O_EXCL | O_RDWR, 0600);
      ASSERT_GE(fd, 0);
      files_.push_back(path);
      auto result = ftruncate(fd, 256 * kMiB);
      close(fd);
      ASSERT_EQ(result, 0);
    }
    Boot(Action::kSeed);
  }
  void TearDown() override {
    for (const auto& path : files_) unlink(path.c_str());
  }

  void Boot(Action action, const char* crash = nullptr) {
    SCOPED_TRACE(crash ? crash : std::to_string(static_cast<int>(action)));
    // The child owns its own TxRuntime and crash selector. No shutdown
    // checkpoint is required for either the old DB or the hidden record.
    ASSERT_EXIT(
        {
          RunChild(files_, action, crash);
          std::_Exit(testing::Test::HasFailure() ? 1 : 0);
        },
        testing::ExitedWithCode(crash ? 86 : 0), "");
  }
  std::vector<std::string> files_;
};

TEST(SlotImportCodec, ChecksBoundariesAndLegacyAbsentSuffix) {
  SlotImportTestPeer::Codec();
}

TEST_F(SlotImportTest, WholeBatchPreflightAndIdempotentClaim) {
  Boot(Action::kPreflight);
}

TEST_F(SlotImportTest, LastSlotConflictUnwindsAllWorkers) {
  Boot(Action::kConflict);
}

TEST_F(SlotImportTest, RecoveryRejectsUnexplainedEpochAdvance) {
  Boot(Action::kEpochDrift);
  Boot(Action::kDataLoss);
}

TEST_F(SlotImportTest, ColdScanHidesImportAndPreservesBusinessWrites) {
  Boot(Action::kImport);
  Boot(Action::kHidden);
  Boot(Action::kAbort);
  Boot(Action::kRetired);
}

TEST_F(SlotImportTest, AbortOvertakesClaim) {
  Boot(Action::kEarlyAbort);
  Boot(Action::kEarlyReplay);
}

#if LAVIK_FAULTS_ENABLED
TEST_F(SlotImportTest, DurableWaitIncludesWritesBeyondInFlightPrefix) {
  const auto gate = files_.front() + ".hold";
  const int fd = open(gate.c_str(), O_CREAT | O_EXCL | O_WRONLY, 0600);
  ASSERT_GE(fd, 0);
  close(fd);
  ASSERT_EQ(setenv("LAVIK_FLUSH_SNAPSHOT_PAUSE_FILE", gate.c_str(), 1), 0);
  Boot(Action::kImport);
  unsetenv("LAVIK_FLUSH_SNAPSHOT_PAUSE_FILE");
  unlink(gate.c_str());
  Boot(Action::kHidden);
}

TEST_F(SlotImportTest, TerminalFailureKeepsSlotsHiddenUntilRetry) {
  Boot(Action::kImport);
  Boot(Action::kRetryTerminal);
  Boot(Action::kRetired);
}

TEST_F(SlotImportTest, PartialRetirementRootRecoversImporting) {
  Boot(Action::kImport);
  Boot(Action::kAbort, "system-state-device-root-durable");
  Boot(Action::kHidden);
  Boot(Action::kAbort);
  Boot(Action::kRetired);
}

TEST_F(SlotImportTest, PartialSystemRootDoesNotPublishAClaim) {
  Boot(Action::kClaim, "system-state-device-root-durable");
  Boot(Action::kUnclaimed);
}

class ImportClaimCrash : public SlotImportTest,
                         public testing::WithParamInterface<const char*> {};
TEST_P(ImportClaimCrash, RepairsOnlyMissingDeviceEpochs) {
  Boot(Action::kClaim, GetParam());
  Boot(Action::kClaim);
}
INSTANTIATE_TEST_SUITE_P(SlotImport, ImportClaimCrash,
                         testing::Values("slot-import-claim-durable",
                                         "slot-import-first-claim-device",
                                         "slot-import-epochs-durable"));

class ImportAbortCrash : public SlotImportTest,
                         public testing::WithParamInterface<const char*> {};
TEST_P(ImportAbortCrash, RetiresOnceAndNeverReplaysThePreviousAttempt) {
  Boot(Action::kImport);
  Boot(Action::kAbort, GetParam());
  Boot(Action::kRetired);
}
INSTANTIATE_TEST_SUITE_P(SlotImport, ImportAbortCrash,
                         testing::Values("slot-import-retire-intent",
                                         "slot-import-first-retire-device",
                                         "slot-import-retire-epochs",
                                         "slot-import-detached",
                                         "slot-import-retired-durable"));
#endif

}  // namespace
}  // namespace lavik::storage
