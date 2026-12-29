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
#include <gtest/gtest.h>
#include <sys/stat.h>
#include <unistd.h>

#include <chrono>
#include <cstdint>
#include <filesystem>
#include <span>
#include <string>
#include <utility>
#include <vector>

#include "../src/storage/engine/impl.h"
#include "bycorf/net/server.h"
#include "lavik/memory.h"
#include "lavik/metrics.h"
#include "lavik/storage/engine.h"
#include "lavik/tx/tx_shard.h"
#include "support/test_data_path.h"

namespace lavik::storage {

class ExpirationAuthorityTestPeer {
 public:
  using WorkerCache = StorageEngine::Impl::WorkerStore;

  static bool HasDatabaseIndexes(StorageEngine& storage, unsigned worker,
                                 std::uint8_t db) {
    auto& store = *storage.impl_->stores_[worker];
    return store.index_bases_[db] != nullptr &&
           store.grouped_bases_[db] != nullptr;
  }

  // Prepare-time accounting tests run before worker threads exist; the arrays
  // remain unpublished and retain their future worker's allocation domain.
  static absl::Status ActivateDatabaseIndexes(StorageEngine& storage,
                                              unsigned worker,
                                              std::uint8_t db) {
    return storage.impl_->EnsureDatabaseIndexes(*storage.impl_->stores_[worker],
                                                db);
  }

  static RecordIndex& IndexFor(StorageEngine& storage, std::string_view key) {
    auto* impl = storage.impl_.get();
    return impl->PartitionForKey(impl->CurrentStore(), key).indexes_[0];
  }

  static std::shared_ptr<const void> CachedGrant(const StorageEngine& storage,
                                                 WorkerCache& cache) {
    return storage.impl_->CurrentExpirationAuthority(cache);
  }

  static std::uint64_t PublicationVersion(const StorageEngine& storage) {
    return storage.impl_->expiration_authority_version_.load(
        std::memory_order_acquire);
  }

  static std::shared_ptr<const void> CurrentGrant(
      const StorageEngine& storage) {
    return std::static_pointer_cast<const void>(
        storage.impl_->active_expiration_authority_.load(
            std::memory_order_acquire));
  }

  static absl::Status ValidateGrant(const std::shared_ptr<const void>& grant) {
    return StorageEngine::Impl::ValidateExpirationAuthority(grant.get());
  }

  static bool IsCancellation(const absl::Status& status) {
    return StorageEngine::Impl::IsExpirationAuthorityCancellation(status);
  }

  static absl::Status RevokedGrantStatus() {
    StorageEngine::Impl::ExpirationAuthorityGrant grant(
        std::chrono::nanoseconds::max());
    grant.active_.store(false, std::memory_order_release);
    return StorageEngine::Impl::ValidateExpirationAuthority(&grant);
  }

  static absl::Status VerifyStaleQueueBudget(StorageEngine& storage) {
    auto* impl = storage.impl_.get();
    auto& store = impl->CurrentStore();
    if (!store.expired_candidates_.empty()) {
      return absl::FailedPreconditionError(
          "stale queue test did not start with an empty queue");
    }
    auto stale = impl->CurrentExpirationAuthority(store);
    if (stale == nullptr) {
      return absl::FailedPreconditionError(
          "stale queue test has no initial authority");
    }
    absl::Status replaced = storage.SetExpirationAuthorityUntil(
        std::chrono::nanoseconds::max() - std::chrono::nanoseconds(1));
    if (!replaced.ok()) return replaced;
    auto current = impl->CurrentExpirationAuthority(store);
    if (current == nullptr || current == stale) {
      return absl::FailedPreconditionError(
          "stale queue test did not replace its exact authority");
    }
    constexpr std::size_t kStaleCount = 2;
    for (std::size_t index = 0; index < kStaleCount; ++index) {
      StorageEngine::Impl::WorkerStore::ExpireCandidate candidate;
      candidate.expiration_authority_ = stale;
      store.expired_candidates_.push_back(std::move(candidate));
    }
    StorageEngine::Impl::WorkerStore::ExpireCandidate candidate;
    candidate.expiration_authority_ = current;
    store.expired_candidates_.push_back(std::move(candidate));

    if (impl->DiscardStaleExpirationCandidates(store, 0) != 0 ||
        store.expired_candidates_.size() != kStaleCount + 1) {
      store.expired_candidates_.clear();
      return absl::FailedPreconditionError(
          "zero remaining budget consumed a stale expiration candidate");
    }
    const std::size_t first = impl->DiscardStaleExpirationCandidates(store, 1);
    const bool retained_stale =
        store.expired_candidates_.size() == kStaleCount &&
        store.expired_candidates_.front().expiration_authority_ == stale;
    const std::size_t second = impl->DiscardStaleExpirationCandidates(store, 1);
    const bool preserved_current =
        store.expired_candidates_.size() == 1 &&
        store.expired_candidates_.front().expiration_authority_ == current;
    store.expired_candidates_.clear();
    if (first != 1 || !retained_stale || second != 1 || !preserved_current) {
      return absl::FailedPreconditionError(
          "stale exact grants did not consume the candidate budget");
    }
    return absl::OkStatus();
  }

#if LAVIK_FAULTS_ENABLED
  using Point = StorageEngine::Impl::ExpirationTestPoint;
  using Hook = StorageEngine::Impl::ExpirationTestHook;

  static void SetHook(StorageEngine& storage, Hook hook) {
    storage.impl_->expiration_test_hook_ = std::move(hook);
  }

  // Exposes the state between the two steps of a flush: its epoch is
  // published, and the index is not detached yet.
  static void AdvanceEpochOnly(StorageEngine& storage, std::uint8_t db_id,
                               std::int64_t steps) {
    storage.impl_->db_epochs_[db_id].fetch_add(steps);
  }

  static bycorf::Task<absl::Status> ResumeAndExpireFront(
      StorageEngine& storage) {
    auto& store = storage.impl_->CurrentStore();
    if (store.expired_candidates_.empty()) {
      co_return absl::NotFoundError("no queued expiration candidate");
    }
    auto candidate = std::move(store.expired_candidates_.front());
    store.expired_candidates_.pop_front();
    storage.impl_->ResumeExpiration();
    co_return co_await storage.impl_->ExpireCandidate(store,
                                                      std::move(candidate));
  }

  static bycorf::Task<absl::Status> ExpireWhileKeyLocked(
      StorageEngine& storage, std::function<absl::Status()> transition) {
    auto* impl = storage.impl_.get();
    auto& store = impl->CurrentStore();
    if (store.expired_candidates_.empty())
      co_return absl::NotFoundError("no queued expiration candidate");
    auto candidate = std::move(store.expired_candidates_.front());
    store.expired_candidates_.pop_front();
    auto hold = co_await tx::CurrentTxShard().AcquireKey(
        candidate.db_id_, tx::FingerprintOf(candidate.digest_),
        tx::LockMode::kExclusive);
    auto task = impl->ExpireCandidate(store, std::move(candidate));
    auto handle = std::move(task).ReleaseHandle();
    task = bycorf::Task<absl::Status>(handle);
    bycorf::AsyncNotification completed;
    task.SetCompletionCallback(&completed, [](void* context, auto) noexcept {
      static_cast<bycorf::AsyncNotification*>(context)->NotifyAll(
          *bycorf::ThisWorker().self_);
    });
    // Start the real delete while holding its key. It must pass the early
    // authority check and suspend at AcquireKey before the transition runs.
    impl->ResumeExpiration();
    handle.resume();
    const bool suspended = !task.done();
    auto paused = co_await impl->QuiesceExpiration();
    auto changed = suspended
                       ? transition()
                       : absl::FailedPreconditionError(
                             "expiration did not suspend behind the held key");
    // Refresh the worker cache while the pending mutation retains the old
    // local control block. This must neither dangle nor reauthorize that work.
    (void)impl->CurrentExpirationAuthority(store);
    hold.Reset();
    while (!task.done()) co_await completed.Wait();
    if (!paused.ok()) co_return paused;
    if (!changed.ok()) co_return changed;
    co_return std::move(task).TakeResult();
  }
#endif
};

}  // namespace lavik::storage

namespace {

constexpr std::uint64_t kMiB = 1024 * 1024;

#define ASSERT_CHECK(condition, message) ASSERT_TRUE(condition) << message

bool CreateFile(const std::string& path, std::uint64_t bytes) {
  const int fd =
      ::open(path.c_str(), O_RDWR | O_CREAT | O_EXCL | O_CLOEXEC, 0600);
  if (fd < 0) {
    return false;
  }
  const int allocated = ::posix_fallocate(fd, 0, static_cast<off_t>(bytes));
  return ::close(fd) == 0 && allocated == 0;
}

bool GrowFile(const std::string& path, std::uint64_t bytes) {
  const int fd = ::open(path.c_str(), O_RDWR | O_CLOEXEC);
  if (fd < 0) {
    return false;
  }
  const int allocated = ::posix_fallocate(fd, 0, static_cast<off_t>(bytes));
  const int close_error = ::close(fd);
  return allocated == 0 && close_error == 0;
}

std::uint64_t FileSize(const std::string& path) {
  struct stat info{};
  return ::stat(path.c_str(), &info) == 0
             ? static_cast<std::uint64_t>(info.st_size)
             : 0;
}

absl::Status Prepare(const std::vector<std::string>& paths,
                     bool reset = false) {
  lavik::storage::StorageEngineOptions options;
  options.data_files_ = paths;
  options.reset_data_files_ = reset;
  lavik::storage::StorageEngine engine(std::move(options));
  return engine.Prepare(1);
}

struct Cleanup {
  std::vector<std::string> paths_;
  ~Cleanup() {
    for (const std::string& path : paths_) {
      (void)::unlink(path.c_str());
    }
  }
};

constexpr std::chrono::nanoseconds FarFutureExpirationDeadline() {
  // Permanent authority is represented by max(); max()-1 remains a finite
  // capability without making deterministic tests depend on wall scheduling.
  return std::chrono::nanoseconds::max() - std::chrono::nanoseconds(1);
}

class FiniteExpirationAuthorityService final : public bycorf::Service {
 public:
  FiniteExpirationAuthorityService(lavik::storage::StorageEngine* storage,
                                   bycorf::Server* server)
      : storage_(storage), server_(server) {}

  void Prepare(unsigned thread_count) override {
    if (thread_count != 1) {
      result_ = absl::FailedPreconditionError(
          "finite expiration authority test requires one worker");
    }
  }

  bycorf::Task<absl::Status> Run(bycorf::Worker& worker,
                                 bycorf::ServiceContext) override {
    lavik::BindMemoryAccountingShard(worker.id());
    lavik::tx::TxRuntime::Get()->shard(worker.id()).Bind(worker);
    result_ = co_await storage_->InitializeWorker(worker);
    if (!result_.ok()) co_return Finish();

    result_ = co_await storage_->QuiesceExpiration();
    if (!result_.ok()) co_return Finish();
    expiration_paused_ = true;

    result_ = co_await ExerciseIndexReaderDrain(worker);
    if (!result_.ok()) co_return Finish();

    result_ =
        storage_->SetExpirationAuthorityUntil(FarFutureExpirationDeadline());
    if (!result_.ok()) co_return Finish();
    const absl::Status tomb_raider = co_await storage_->ConfigureTombRaider(
        lavik::storage::TombRaiderConfigUpdate{
            .action_ = lavik::storage::TombRaiderConfigAction::kInterval,
            .value_ = 60'000});
    if (!tomb_raider.ok() || !storage_->TombRaiderStats().enabled_) {
      result_ = absl::FailedPreconditionError(
          "Tomb Raider configuration must not require expiration authority");
      co_return Finish();
    }
    // Cancellation cleanup obeys the same per-cycle work budget as actual and
    // failed deletion attempts; a zero remaining budget is a strict no-op.
    result_ =
        lavik::storage::ExpirationAuthorityTestPeer::VerifyStaleQueueBudget(
            *storage_);
    if (!result_.ok()) co_return Finish();
    result_ =
        storage_->SetExpirationAuthorityUntil(FarFutureExpirationDeadline());
    if (!result_.ok()) co_return Finish();
#if LAVIK_FAULTS_ENABLED
    result_ = co_await ExerciseDurableFinalPrecondition();
    if (!result_.ok()) co_return Finish();
    result_ = co_await ExerciseUnrelatedDurableFailure();
    if (!result_.ok()) co_return Finish();
    result_ = co_await ExerciseDiskFullFallbackPrecondition();
    if (!result_.ok()) co_return Finish();
    result_ = co_await ExerciseCurrentGrant();
    if (!result_.ok()) co_return Finish();
    result_ = co_await ExerciseFlushedGroupedValue();
    if (!result_.ok()) co_return Finish();
    result_ = co_await ExerciseCachedGrantTransitions();
    if (!result_.ok()) co_return Finish();
    result_ = co_await ExercisePendingTransactionFallback();
#endif
    co_return Finish();
  }

  void Stop() noexcept override {}

  void FinalizeWorker(bycorf::Worker& worker) noexcept override {
    storage_->FinalizeWorker(worker);
  }

  const absl::Status& result() const noexcept { return result_; }

 private:
  struct ReaderDrainProbe {
    std::atomic<bool> finished{false};
    bool owner_progress = false;
  };

  static bycorf::Task<absl::Status> ReleaseBlockedReader(
      bycorf::Worker* worker, lavik::storage::RecordIndex* index,
      lavik::storage::Digest digest, std::shared_ptr<ReaderDrainProbe> probe,
      lavik::storage::ScanHashMapReadGuard reader) {
    while (!probe->finished.load()) {
      if ((index->read_states()[digest.value_ & 31].state_.load() &
           lavik::storage::ScanHashMapReadState::kClosed) != 0) {
        probe->owner_progress = true;
        reader.Reset();
        co_return absl::OkStatus();
      }
      co_await bycorf::Yield(*worker);
    }
    co_return absl::OkStatus();
  }

  bycorf::Task<absl::Status> ExerciseIndexReaderDrain(bycorf::Worker& worker) {
    constexpr std::string_view key = "index-reader-drain";
    auto seeded = co_await storage_->Set(0, key, "before");
    if (!seeded.ok()) co_return seeded.status();
    auto& index =
        lavik::storage::ExpirationAuthorityTestPeer::IndexFor(*storage_, key);
    const auto digest = lavik::storage::ComputeDigest(key);
    auto probe = std::make_shared<ReaderDrainProbe>();
    auto reader = index.TryRead(digest);
    if (!reader) co_return absl::InternalError("test reader admission failed");
    worker.Spawn(ReleaseBlockedReader(&worker, &index, digest, probe,
                                      std::move(reader)));
    auto replaced = co_await storage_->Set(0, key, "after");
    probe->finished.store(true);
    if (!replaced.ok()) co_return replaced.status();
    if (!probe->owner_progress)
      co_return absl::InternalError(
          "index writer did not yield while draining readers");
    auto loaded = co_await storage_->Get(0, key);
    if (!loaded.ok()) co_return loaded.status();
    const auto bytes = loaded->value_bytes();
    if (std::string_view(reinterpret_cast<const char*>(bytes.data()),
                         bytes.size()) != "after")
      co_return absl::InternalError(
          "index writer did not publish after reader drain");
    auto removed = co_await storage_->Delete(0, key);
    co_return removed.status();
  }

  bycorf::Task<absl::Status> SeedExpired(std::string_view key,
                                         std::string_view value = "value") {
    auto seeded = co_await storage_->Set(
        0, key, value, lavik::storage::SetOptions{.expire_at_ms_ = 1});
    if (!seeded.ok()) co_return seeded.status();
    co_return co_await QueueExpired(key);
  }

#if LAVIK_FAULTS_ENABLED
  bycorf::Task<absl::Status> ExerciseDurableFinalPrecondition() {
    constexpr std::string_view kKey = "expiration-final-{foo}";
    absl::Status prepared = co_await SeedExpired(kKey);
    if (!prepared.ok()) co_return prepared;
    bool reached_final_append = false;
    lavik::storage::ExpirationAuthorityTestPeer::SetHook(
        *storage_, [&](auto point) -> std::optional<absl::Status> {
          if (point == lavik::storage::ExpirationAuthorityTestPeer::Point::
                           kBeforeDurableAppend) {
            reached_final_append = true;
            storage_->SetExpirationAuthority(false);
          }
          return std::nullopt;
        });
    expiration_paused_ = false;
    const absl::Status expired = co_await lavik::storage::
        ExpirationAuthorityTestPeer::ResumeAndExpireFront(*storage_);
    lavik::storage::ExpirationAuthorityTestPeer::SetHook(*storage_, {});
    absl::Status paused = co_await storage_->QuiesceExpiration();
    expiration_paused_ = paused.ok();
    if (!paused.ok()) co_return paused;
    if (!expired.ok() || !reached_final_append || storage_->LocalSize(0) != 1) {
      co_return absl::FailedPreconditionError(
          "revocation at the durable publication cut was not cancelled");
    }
    co_return storage_->SetExpirationAuthorityUntil(
        FarFutureExpirationDeadline());
  }

  bycorf::Task<absl::Status> ExerciseUnrelatedDurableFailure() {
    constexpr std::string_view kKey = "expiration-internal-{foo}";
    absl::Status prepared = co_await SeedExpired(kKey);
    if (!prepared.ok()) co_return prepared;
    bool injected = false;
    lavik::storage::ExpirationAuthorityTestPeer::SetHook(
        *storage_, [&](auto point) -> std::optional<absl::Status> {
          if (point != lavik::storage::ExpirationAuthorityTestPeer::Point::
                           kBeforeDurableAppend) {
            return std::nullopt;
          }
          injected = true;
          storage_->SetExpirationAuthority(false);
          return absl::InternalError("injected unrelated append failure");
        });
    expiration_paused_ = false;
    const absl::Status expired = co_await lavik::storage::
        ExpirationAuthorityTestPeer::ResumeAndExpireFront(*storage_);
    lavik::storage::ExpirationAuthorityTestPeer::SetHook(*storage_, {});
    absl::Status paused = co_await storage_->QuiesceExpiration();
    expiration_paused_ = paused.ok();
    if (!paused.ok()) co_return paused;
    if (!injected || expired.code() != absl::StatusCode::kInternal ||
        storage_->LocalSize(0) != 2) {
      co_return absl::FailedPreconditionError(
          "authority revocation swallowed an unrelated append failure");
    }
    co_return storage_->SetExpirationAuthorityUntil(
        FarFutureExpirationDeadline());
  }

  bycorf::Task<absl::Status> ExerciseFlushedGroupedValue() {
    using Peer = lavik::storage::ExpirationAuthorityTestPeer;
    constexpr std::string_view kKey = "expiration-flushed-{foo}";
    const std::uint64_t size = storage_->LocalSize(0);
    absl::Status prepared =
        co_await SeedExpired(kKey, std::string(64 * 1024, 'v'));
    if (!prepared.ok()) co_return prepared;
    Peer::AdvanceEpochOnly(*storage_, 0, 1);
    expiration_paused_ = false;
    const absl::Status expired = co_await Peer::ResumeAndExpireFront(*storage_);
    Peer::AdvanceEpochOnly(*storage_, 0, -1);
    absl::Status paused = co_await storage_->QuiesceExpiration();
    expiration_paused_ = paused.ok();
    if (!paused.ok()) co_return paused;
    if (!expired.ok()) co_return expired;
    if (storage_->LocalSize(0) != size + 1) {
      co_return absl::FailedPreconditionError(
          "expiration changed an index that a flush is about to detach");
    }
    auto removed = co_await storage_->Delete(0, kKey);
    co_return removed.status();
  }

  bycorf::Task<absl::Status> ExerciseDiskFullFallbackPrecondition() {
    constexpr std::string_view kKey = "expiration-fallback-{foo}";
    absl::Status prepared = co_await SeedExpired(kKey);
    if (!prepared.ok()) co_return prepared;
    bool forced_disk_full = false;
    bool reached_fallback = false;
    lavik::storage::ExpirationAuthorityTestPeer::SetHook(
        *storage_, [&](auto point) -> std::optional<absl::Status> {
          using Point = lavik::storage::ExpirationAuthorityTestPeer::Point;
          if (point == Point::kBeforeDurableAppend) {
            forced_disk_full = true;
            return absl::ResourceExhaustedError("injected full device");
          }
          reached_fallback = true;
          storage_->SetExpirationAuthority(false);
          return std::nullopt;
        });
    expiration_paused_ = false;
    const absl::Status expired = co_await lavik::storage::
        ExpirationAuthorityTestPeer::ResumeAndExpireFront(*storage_);
    lavik::storage::ExpirationAuthorityTestPeer::SetHook(*storage_, {});
    absl::Status paused = co_await storage_->QuiesceExpiration();
    expiration_paused_ = paused.ok();
    if (!paused.ok()) co_return paused;
    if (!expired.ok() || !forced_disk_full || !reached_fallback ||
        storage_->LocalSize(0) != 3) {
      co_return absl::FailedPreconditionError(
          "disk-full fallback did not recheck exact expiration authority");
    }
    co_return absl::OkStatus();
  }

  bycorf::Task<absl::Status> ExerciseCurrentGrant() {
    constexpr std::string_view kKey = "expiration-current-{foo}";
    absl::Status granted =
        storage_->SetExpirationAuthorityUntil(FarFutureExpirationDeadline());
    if (!granted.ok()) co_return granted;
    absl::Status prepared = co_await SeedExpired(kKey);
    if (!prepared.ok()) co_return prepared;
    expiration_paused_ = false;
    const absl::Status expired = co_await lavik::storage::
        ExpirationAuthorityTestPeer::ResumeAndExpireFront(*storage_);
    absl::Status paused = co_await storage_->QuiesceExpiration();
    expiration_paused_ = paused.ok();
    if (!paused.ok()) co_return paused;
    if (!expired.ok() || storage_->LocalSize(0) != 3) {
      co_return absl::FailedPreconditionError(
          "candidate carrying the current grant was not expired");
    }
    co_return absl::OkStatus();
  }

  bycorf::Task<absl::Status> ExerciseCachedGrantTransitions() {
    using Peer = lavik::storage::ExpirationAuthorityTestPeer;
    for (unsigned scenario = 0; scenario != 3; ++scenario) {
      const auto deadline =
          FarFutureExpirationDeadline() - std::chrono::seconds(1);
      auto lease = std::make_shared<lavik::LeaseDeadline>(deadline);
      auto granted = storage_->SetExpirationAuthorityUntil(lease);
      if (!granted.ok()) co_return granted;
      auto prepared = co_await SeedExpired("expiration-cache-{foo}-" +
                                           std::to_string(scenario));
      if (!prepared.ok()) co_return prepared;
      const auto before = storage_->LocalSize(0);
      absl::Status expired;
      if (scenario == 0) {
        // A queued local alias cannot survive authority revocation as a
        // permission to delete, even though it still owns the grant object.
        storage_->SetExpirationAuthority(false);
        expiration_paused_ = false;
        expired = co_await Peer::ResumeAndExpireFront(*storage_);
        auto paused = co_await storage_->QuiesceExpiration();
        expiration_paused_ = paused.ok();
        if (!paused.ok()) co_return paused;
      } else {
        expired = co_await Peer::ExpireWhileKeyLocked(*storage_, [&] {
          if (scenario == 1)
            return storage_->SetExpirationAuthorityUntil(
                FarFutureExpirationDeadline());
          return lease->Renew(deadline - std::chrono::seconds(1),
                              FarFutureExpirationDeadline())
                     ? absl::OkStatus()
                     : absl::FailedPreconditionError(
                           "shared lease renewal failed");
        });
      }
      if (!expired.ok()) co_return expired;
      const auto expected = before - (scenario == 2 ? 1 : 0);
      if (storage_->LocalSize(0) != expected)
        co_return absl::FailedPreconditionError(
            "cached expiration grant changed mutation authorization");
    }
    co_return absl::OkStatus();
  }

  // Without space for a tombstone, an expired value leaves the index only when
  // a crash can no longer undo the transaction that wrote it.
  bycorf::Task<absl::Status> ExercisePendingTransactionFallback() {
    using Peer = lavik::storage::ExpirationAuthorityTestPeer;
    constexpr std::string_view kKey = "expiration-pending-{foo}";
    absl::Status status =
        storage_->SetExpirationAuthorityUntil(FarFutureExpirationDeadline());
    if (!status.ok()) co_return status;
    const auto txid = lavik::storage::StorageEngine::AllocateWriteTxid();
    lavik::storage::TxShardWrites tx;
    storage_->InitializeTxWrites(txid, std::span(&tx, 1));
    auto written = co_await storage_->SetLocked(
        0, kKey, lavik::storage::ComputeDigest(kKey), "value",
        lavik::storage::SetOptions{.expire_at_ms_ = 1}, &tx);
    if (!written.ok()) co_return written.status();
    const auto before = storage_->LocalSize(0);
    for (const bool pending : {true, false}) {
      if (!pending) {
        const auto lease = tx.transaction_lease_;
        std::vector<lavik::storage::TxShardWrites*> shards{&tx};
        status = co_await storage_->CommitTxWrites(txid, std::move(shards));
        if (!status.ok()) co_return status;
        while (!lease->durable_.load(std::memory_order_acquire))
          co_await bycorf::Yield(*bycorf::ThisWorker().self_);
      }
      status = co_await QueueExpired(kKey);
      if (!status.ok()) co_return status;
      Peer::SetHook(*storage_, [](auto point) -> std::optional<absl::Status> {
        if (point != Peer::Point::kBeforeDurableAppend) return std::nullopt;
        return absl::ResourceExhaustedError("injected full device");
      });
      const absl::Status expired = co_await Peer::ExpireWhileKeyLocked(
          *storage_, [] { return absl::OkStatus(); });
      Peer::SetHook(*storage_, {});
      if (absl::IsResourceExhausted(expired) != pending ||
          expired.ok() == pending ||
          storage_->LocalSize(0) != before - (pending ? 0 : 1))
        co_return absl::FailedPreconditionError(
            pending ? "disk-full fallback dropped a value of a pending "
                      "transaction"
                    : "disk-full fallback kept a value of a durable "
                      "transaction");
    }
    co_return absl::OkStatus();
  }
#endif

  bycorf::Task<absl::Status> QueueExpired(std::string_view key) {
    auto result = co_await storage_->Get(0, key);
    if (result.ok() || result.status().code() != absl::StatusCode::kNotFound) {
      co_return absl::FailedPreconditionError(
          "expired candidate was not logically absent");
    }
    co_return absl::OkStatus();
  }

  absl::Status Finish() {
#if LAVIK_FAULTS_ENABLED
    lavik::storage::ExpirationAuthorityTestPeer::SetHook(*storage_, {});
#endif
    ResumeExpiration();
    server_->RequestStop();
    return result_;
  }

  void ResumeExpiration() {
    if (!expiration_paused_) return;
    storage_->ResumeExpiration();
    expiration_paused_ = false;
  }

  lavik::storage::StorageEngine* storage_ = nullptr;
  bycorf::Server* server_ = nullptr;
  bool expiration_paused_ = false;
  absl::Status result_ =
      absl::UnknownError("finite expiration authority test did not run");
};

}  // namespace

TEST(StorageReplicationTest, RejectsDisabledDatabaseCounts) {
  lavik::storage::StorageEngineOptions options;
  options.database_count_ = 1;
  lavik::storage::StorageEngine engine(std::move(options));

  // Reject an invalid range before touching worker/session state. In
  // particular, the standalone default must not silently become DB0-only.
  for (const std::uint8_t count : {0, 2, 16}) {
    const auto result = engine.BeginPartitionReplication(1, 0, count);
    EXPECT_EQ(result.status().code(), absl::StatusCode::kInvalidArgument);
  }
}

TEST(StorageEngineRuntimeFailureTest,
     PermanentRequestFenceAlsoPublishesTheMonitorLatch) {
  lavik::storage::StorageEngine engine({});
  EXPECT_FALSE(engine.ReplicaRecoveryFenced());
  EXPECT_FALSE(engine.RuntimeFailureLatched());

  engine.FenceRequestServingUntilRestart();

  EXPECT_TRUE(engine.ReplicaRecoveryFenced());
  EXPECT_TRUE(engine.RuntimeFailureLatched());
}

TEST(StorageExpirationAuthorityTest, RejectsElapsedFiniteAuthority) {
  lavik::storage::StorageEngine engine({});

  const absl::Status status =
      engine.SetExpirationAuthorityUntil(std::chrono::nanoseconds::zero());

  EXPECT_EQ(status.code(), absl::StatusCode::kDeadlineExceeded);
}

TEST(StorageExpirationAuthorityTest,
     RecognizesOnlyMarkedAuthorityCancellation) {
  const absl::Status cancelled =
      lavik::storage::ExpirationAuthorityTestPeer::RevokedGrantStatus();

  EXPECT_TRUE(
      lavik::storage::ExpirationAuthorityTestPeer::IsCancellation(cancelled));
  EXPECT_FALSE(lavik::storage::ExpirationAuthorityTestPeer::IsCancellation(
      absl::InternalError("unrelated storage failure")));
  EXPECT_FALSE(lavik::storage::ExpirationAuthorityTestPeer::IsCancellation(
      absl::DataLossError("unrelated storage corruption")));
  EXPECT_FALSE(lavik::storage::ExpirationAuthorityTestPeer::IsCancellation(
      absl::FailedPreconditionError("unmarked precondition")));
}

TEST(StorageExpirationAuthorityTest,
     SharedRenewalPreservesCapturedMutationCapability) {
  using namespace std::chrono_literals;
  using Peer = lavik::storage::ExpirationAuthorityTestPeer;
  lavik::storage::StorageEngine engine({});
  const auto deadline = FarFutureExpirationDeadline() - 1s;
  const auto lease = std::make_shared<lavik::LeaseDeadline>(deadline);
  ASSERT_TRUE(engine.SetExpirationAuthorityUntil(lease).ok());
  auto captured = Peer::CurrentGrant(engine);
  ASSERT_TRUE(Peer::ValidateGrant(captured).ok());
  EXPECT_TRUE(lease->Renew(deadline - 1s, deadline + 1s));
  EXPECT_EQ(captured, Peer::CurrentGrant(engine));
  EXPECT_TRUE(Peer::ValidateGrant(captured).ok());
  lease->Revoke();
  EXPECT_TRUE(Peer::IsCancellation(Peer::ValidateGrant(captured)));
  ASSERT_TRUE(
      engine.SetExpirationAuthorityUntil(FarFutureExpirationDeadline()).ok());
  EXPECT_TRUE(Peer::IsCancellation(Peer::ValidateGrant(captured)));
  EXPECT_TRUE(Peer::ValidateGrant(Peer::CurrentGrant(engine)).ok());
}

TEST(StorageExpirationAuthorityTest, LocalRoleLossRevokesSharedLease) {
  lavik::storage::StorageEngine engine({});
  const auto lease =
      std::make_shared<lavik::LeaseDeadline>(FarFutureExpirationDeadline());
  ASSERT_TRUE(engine.SetExpirationAuthorityUntil(lease).ok());
  engine.SetExpirationAuthority(false);
  EXPECT_FALSE(lease->valid_at(std::chrono::nanoseconds(1)));
  EXPECT_FALSE(
      lease->Renew(std::chrono::nanoseconds(1), FarFutureExpirationDeadline()));
}

TEST(StorageExpirationAuthorityTest, WorkersOwnSeparateCachedControlBlocks) {
  using Peer = lavik::storage::ExpirationAuthorityTestPeer;
  lavik::storage::StorageEngine engine({});
  Peer::WorkerCache worker0, worker1;
  auto global = Peer::CurrentGrant(engine);
  auto local0 = Peer::CachedGrant(engine, worker0);
  auto local1 = Peer::CachedGrant(engine, worker1);
  ASSERT_NE(local0, nullptr);
  EXPECT_EQ(local0.get(), global.get());
  EXPECT_EQ(local1.get(), global.get());
  EXPECT_TRUE(local0.owner_before(local1) || local1.owner_before(local0));
  EXPECT_TRUE(local0.owner_before(global) || global.owner_before(local0));
  const auto global_refs = global.use_count();
  std::vector<std::shared_ptr<const void>> candidates;
  for (unsigned i = 0; i != 64; ++i)
    candidates.push_back(Peer::CachedGrant(engine, worker0));
  EXPECT_EQ(global.use_count(), global_refs);
  EXPECT_FALSE(local0.owner_before(candidates.back()));
  EXPECT_FALSE(candidates.back().owner_before(local0));

  engine.SetExpirationAuthority(false);
  EXPECT_EQ(Peer::CachedGrant(engine, worker0), nullptr);
  EXPECT_EQ(Peer::CachedGrant(engine, worker1), nullptr);
  EXPECT_TRUE(Peer::IsCancellation(Peer::ValidateGrant(candidates.front())));
  engine.SetExpirationAuthority(true);
  auto replacement = Peer::CachedGrant(engine, worker0);
  ASSERT_NE(replacement, nullptr);
  EXPECT_NE(replacement.get(), local0.get());
  EXPECT_TRUE(Peer::IsCancellation(Peer::ValidateGrant(local0)));
  EXPECT_TRUE(Peer::ValidateGrant(replacement).ok());
}

TEST(StorageExpirationAuthorityTest,
     SharedRenewalKeepsWorkerCacheAndLiveChecks) {
  using namespace std::chrono_literals;
  using Peer = lavik::storage::ExpirationAuthorityTestPeer;
  lavik::storage::StorageEngineOptions options;
  options.expiration_authority_ = false;
  lavik::storage::StorageEngine engine(std::move(options));
  Peer::WorkerCache cache;
  EXPECT_EQ(Peer::CachedGrant(engine, cache), nullptr);
  const auto deadline = FarFutureExpirationDeadline() - 1s;
  auto lease = std::make_shared<lavik::LeaseDeadline>(deadline);
  ASSERT_TRUE(engine.SetExpirationAuthorityUntil(lease).ok());
  auto captured = Peer::CachedGrant(engine, cache);
  ASSERT_NE(captured, nullptr);
  const auto version = Peer::PublicationVersion(engine);
  ASSERT_TRUE(lease->Renew(deadline - 1s, deadline + 1s));
  EXPECT_EQ(Peer::PublicationVersion(engine), version);
  auto renewed = Peer::CachedGrant(engine, cache);
  EXPECT_EQ(renewed.get(), captured.get());
  EXPECT_FALSE(renewed.owner_before(captured));
  EXPECT_FALSE(captured.owner_before(renewed));
  // Even without cache invalidation, the captured epoch's terminal expiry
  // must be observed by both cache hits and already queued mutation guards.
  EXPECT_FALSE(lease->valid_at(FarFutureExpirationDeadline()));
  EXPECT_EQ(Peer::PublicationVersion(engine), version);
  EXPECT_EQ(Peer::CachedGrant(engine, cache), nullptr);
  EXPECT_TRUE(Peer::IsCancellation(Peer::ValidateGrant(captured)));
}

TEST(StorageExpirationAuthorityTest, LegacyPermanentGrantIsIdempotent) {
  lavik::storage::StorageEngineOptions options;
  options.expiration_authority_ = false;
  lavik::storage::StorageEngine engine(std::move(options));

  engine.SetExpirationAuthority(true);
  auto first =
      lavik::storage::ExpirationAuthorityTestPeer::CurrentGrant(engine);
  ASSERT_NE(first, nullptr);
  engine.SetExpirationAuthority(true);
  auto repeated =
      lavik::storage::ExpirationAuthorityTestPeer::CurrentGrant(engine);

  EXPECT_EQ(first.get(), repeated.get());

  engine.SetExpirationAuthority(false);
  engine.SetExpirationAuthority(true);
  auto reenabled =
      lavik::storage::ExpirationAuthorityTestPeer::CurrentGrant(engine);
  EXPECT_NE(first.get(), reenabled.get());

  ASSERT_TRUE(
      engine.SetExpirationAuthorityUntil(FarFutureExpirationDeadline()).ok());
  auto finite =
      lavik::storage::ExpirationAuthorityTestPeer::CurrentGrant(engine);
  engine.SetExpirationAuthority(true);
  auto permanent =
      lavik::storage::ExpirationAuthorityTestPeer::CurrentGrant(engine);
  EXPECT_NE(finite.get(), permanent.get());
}

TEST(StorageExpirationAuthorityTest,
     FiniteAuthorityIsExactCancellableAndIndependentOfTombRaider) {
  const std::string path = lavik::test::TestDataPath(
      "lavik-expiration-authority-" + std::to_string(::getpid()) + ".data");
  Cleanup cleanup{{path}};
  ASSERT_CHECK(CreateFile(path, 96 * kMiB),
               "failed to create expiration-authority storage file");

  lavik::storage::StorageEngineOptions options;
  options.data_files_ = {path};
  options.buffers_.registered_bytes_ = 64 * kMiB;
  options.expiration_authority_ = false;
  options.tomb_raider_interval_ms_ = 0;
  options.tx_cleaner_cooldown_ms_ = 0;
  lavik::storage::StorageEngine storage(std::move(options));
  lavik::InitWorkerMetrics(1);
  ASSERT_TRUE(lavik::InitMemoryLimit(1024 * kMiB, 1).ok());
  ASSERT_TRUE(storage.Prepare(1).ok());
  if (lavik::tx::TxRuntime::Get() == nullptr) lavik::tx::TxRuntime::Create(1);

  bycorf::Server server;
  FiniteExpirationAuthorityService service(&storage, &server);
  server.AddService(&service);
  bycorf::ServerOptions runtime;
  runtime.thread_count_ = 1;
  runtime.pin_workers_ = false;
  runtime.recv_buffer_count_ = 0;
  ASSERT_TRUE(server.Start(runtime).ok());
  server.WaitUntilStopped();
  EXPECT_TRUE(service.result().ok()) << service.result();
}

TEST(StorageCapacityTest, LazyIndexesAreChargedOnlyOnActivation) {
  const std::string path = lavik::test::TestDataPath(
      "lavik-index-accounting-" + std::to_string(::getpid()) + ".data");
  Cleanup cleanup{{path}};
  ASSERT_TRUE(CreateFile(path, 96 * kMiB));
  ASSERT_TRUE(lavik::InitMemoryLimit(2048 * kMiB, 2).ok());
  const auto first_baseline = lavik::WorkerMemoryAccountingBytes(0);
  const auto second_baseline = lavik::WorkerMemoryAccountingBytes(1);
  std::optional<std::array<std::int64_t, 2>> empty_charges;
  for (unsigned databases : {1u, 16u}) {
    SCOPED_TRACE(databases);
    {
      lavik::storage::StorageEngineOptions options;
      options.data_files_ = {path};
      options.database_count_ = databases;
      lavik::storage::StorageEngine storage(std::move(options));
      ASSERT_TRUE(storage.Prepare(2).ok());
      using Peer = lavik::storage::ExpirationAuthorityTestPeer;
      const std::array<std::int64_t, 2> empty{
          lavik::WorkerMemoryAccountingBytes(0) - first_baseline,
          lavik::WorkerMemoryAccountingBytes(1) - second_baseline};
      // Enabling sixteen logical DBs retains the same empty footprint as one.
      // Neither DB0 nor a nonzero DB materializes merely during Prepare.
      if (empty_charges) EXPECT_EQ(empty, *empty_charges);
      empty_charges = empty;
      for (unsigned worker = 0; worker < 2; ++worker) {
        for (unsigned db = 0; db < databases; ++db)
          EXPECT_FALSE(Peer::HasDatabaseIndexes(storage, worker, db));
        const auto before = lavik::WorkerMemoryAccountingBytes(worker);
        ASSERT_TRUE(
            Peer::ActivateDatabaseIndexes(storage, worker, databases - 1).ok());
        EXPECT_TRUE(Peer::HasDatabaseIndexes(storage, worker, databases - 1));
        if (databases > 1)
          EXPECT_FALSE(Peer::HasDatabaseIndexes(storage, worker, 0));
        const auto minimum_bytes = lavik::storage::kLogicalStorageShards / 2 *
                                   (sizeof(lavik::storage::RecordIndex) +
                                    sizeof(lavik::storage::GroupedObjectIndex));
        EXPECT_GE(lavik::WorkerMemoryAccountingBytes(worker) - before,
                  minimum_bytes);
      }
      // Even an empty database's fixed footprint must fit the full
      // recovery budget before the online policy can take effect.
      ASSERT_TRUE(lavik::InitMemoryLimit(32 * kMiB, 2).ok());
      lavik::RecoveryMemoryBudget recovery;
      EXPECT_TRUE(absl::IsResourceExhausted(recovery.Finish()));
      ASSERT_TRUE(lavik::InitMemoryLimit(2048 * kMiB, 2).ok());
      EXPECT_TRUE(recovery.Finish().ok());
    }
    EXPECT_EQ(lavik::WorkerMemoryAccountingBytes(0), first_baseline);
    EXPECT_EQ(lavik::WorkerMemoryAccountingBytes(1), second_baseline);
  }
}

TEST(StorageCapacityTest, ValidatesAndPreservesDeviceCapacities) {
  const std::string prefix = lavik::test::TestDataPath(
      "lavik-storage-capacity-" + std::to_string(::getpid()));
  Cleanup cleanup;

  const std::string unequal_a = prefix + "-unequal-a.data";
  const std::string unequal_b = prefix + "-unequal-b.data";
  cleanup.paths_.push_back(unequal_a);
  cleanup.paths_.push_back(unequal_b);
  ASSERT_CHECK(
      CreateFile(unequal_a, 88 * kMiB) && CreateFile(unequal_b, 96 * kMiB),
      "failed to create unequal-capacity files");
  ASSERT_CHECK(Prepare({unequal_a, unequal_b}).ok(),
               "unequal fresh device capacities were rejected");
  ASSERT_CHECK(
      FileSize(unequal_a) == 88 * kMiB && FileSize(unequal_b) == 96 * kMiB,
      "storage prepare changed regular-file sizes");

  ASSERT_CHECK(GrowFile(unequal_b, 104 * kMiB),
               "failed to grow initialized test file");
  ASSERT_CHECK(Prepare({unequal_a, unequal_b}).ok(),
               "larger backing file did not preserve labeled capacity");
  ASSERT_CHECK(
      ::truncate(unequal_a.c_str(), static_cast<off_t>(80 * kMiB)) == 0 &&
          !Prepare({unequal_a, unequal_b}).ok(),
      "backing file smaller than its label was accepted");

  const std::string too_small = prefix + "-small.data";
  cleanup.paths_.push_back(too_small);
  ASSERT_CHECK(CreateFile(too_small, 72 * kMiB) && !Prepare({too_small}).ok(),
               "single-device file with no foreground block was accepted");

  const std::string minimum = prefix + "-minimum.data";
  cleanup.paths_.push_back(minimum);
  ASSERT_CHECK(CreateFile(minimum, 80 * kMiB) && Prepare({minimum}).ok() &&
                   Prepare({minimum}, true).ok(),
               "80 MiB single-device minimum was rejected");

  const std::string unaligned = prefix + "-unaligned.data";
  cleanup.paths_.push_back(unaligned);
  ASSERT_CHECK(
      CreateFile(unaligned, 80 * kMiB + 4096) && !Prepare({unaligned}).ok(),
      "unaligned fresh regular file was accepted");

  const std::string missing = prefix + "-missing.data";
  ASSERT_CHECK(!Prepare({missing}).ok(), "missing storage path was created");
}

TEST(StorageCapacityTest, ZeroFlushDepthRejectsResetBeforeTouchingMetadata) {
  using namespace lavik::storage;
  const auto path = lavik::test::TestDataPath(
      "lavik-invalid-depth-" + std::to_string(::getpid()) + ".data");
  Cleanup cleanup{{path}};
  ASSERT_TRUE(CreateFile(path, 10 * kStorageBlockBytes));
  ASSERT_TRUE(Prepare({path}).ok());
  std::vector<std::byte> before(kStorageBlockBytes), after(kStorageBlockBytes);
  ASSERT_TRUE(ReadExactlyAt(path, before, 0).ok());

  StorageEngineOptions options;
  options.data_files_ = {path};
  options.reset_data_files_ = true;
  options.flush_depth_ = 0;
  StorageEngine engine(std::move(options));
  EXPECT_TRUE(absl::IsInvalidArgument(engine.Prepare(1)));
  ASSERT_TRUE(ReadExactlyAt(path, after, 0).ok());
  EXPECT_EQ(after, before);
}

TEST(StorageCapacityTest, RetriesInterruptedDeviceLabelUpgrade) {
  using namespace lavik::storage;
  const std::string path = lavik::test::TestDataPath(
      "lavik-label-upgrade-" + std::to_string(::getpid()) + ".data");
  Cleanup cleanup{{path}};
  ASSERT_TRUE(CreateFile(path, 10 * kStorageBlockBytes));
  ASSERT_TRUE(Prepare({path}).ok());
  std::array<std::byte, kDirectIoAlignment> page{};
  ASSERT_TRUE(ReadExactlyAt(path, page, kDeviceLabelOffset).ok());
  DeviceLabel original;
  ASSERT_TRUE(DecodeDeviceLabel(page, &original));
  original.version_ = kStorageFormatVersionLegacyV1;
  ASSERT_TRUE(WriteDeviceLabel(path, original).ok());

  // A rejected configuration must leave the original label usable by v1.
  {
    StorageEngineOptions options;
    options.data_files_ = {path};
    options.flush_size_bytes_ = 1;
    StorageEngine engine(std::move(options));
    ASSERT_FALSE(engine.Prepare(1).ok());
  }
  ASSERT_TRUE(ReadExactlyAt(path, page, kDeviceLabelOffset).ok());
  DeviceLabel decoded;
  ASSERT_TRUE(DecodeDeviceLabel(page, &decoded));
  ASSERT_EQ(decoded.version_, kStorageFormatVersionLegacyV1);

  // Interrupt between writing the primary's version and its checksum.
  const auto backup_offset =
      std::uint64_t{DataBlockBegin(original.capacity_blocks_)} *
          kStorageBlockBytes -
      kDirectIoAlignment;
  auto backup = page;
  const auto backup_magic = ~kDeviceLabelMagic;
  std::memcpy(backup.data(), &backup_magic, sizeof(backup_magic));
  ASSERT_TRUE(WriteExactlyAt(path, backup, backup_offset, true).ok());
  std::memcpy(page.data() + offsetof(DeviceLabel, version_),
              &kStorageFormatVersion, sizeof(kStorageFormatVersion));
  ASSERT_FALSE(DecodeDeviceLabel(page, &decoded));
  ASSERT_TRUE(WriteExactlyAt(path, page, kDeviceLabelOffset, true).ok());
  ASSERT_TRUE(GrowFile(path, 11 * kStorageBlockBytes));
  ASSERT_TRUE(Prepare({path}).ok());

  ASSERT_TRUE(ReadExactlyAt(path, page, kDeviceLabelOffset).ok());
  ASSERT_TRUE(DecodeDeviceLabel(page, &decoded));
  EXPECT_EQ(decoded.version_, kStorageFormatVersion);
  EXPECT_EQ(decoded.storage_set_id_, original.storage_set_id_);
  EXPECT_EQ(decoded.device_id_, original.device_id_);
  EXPECT_EQ(decoded.capacity_blocks_, original.capacity_blocks_);
  EXPECT_EQ(decoded.device_count_, original.device_count_);
  ASSERT_TRUE(ReadExactlyAt(path, page, backup_offset).ok());
  EXPECT_TRUE(IsZero(page));
}

TEST(StorageCapacityTest, ResumesInterruptedFirstTimeLabeling) {
  using namespace lavik::storage;
  const std::string prefix = lavik::test::TestDataPath(
      "lavik-label-bootstrap-" + std::to_string(::getpid()));
  const std::array<std::byte, kDirectIoAlignment> blank{};

  // A retired device can have a blank label but still carry valid epochs
  // from the former set and a damaged system-state root.
  auto seed_old_metadata = [](const std::string& path) {
    std::array<std::byte, kMetadataPagePayloadBytes> payload;
    payload.fill(std::byte{0x5a});
    std::array<std::byte, kDirectIoAlignment> page;
    EncodeMetadataPage(MetadataPageKind::kEpochs, 0, 99, payload, page);
    ASSERT_TRUE(
        WriteExactlyAt(path, page,
                       MetadataPageSlotOffset(kEpochMetadataOffset, 0, 1), true)
            .ok());
    page.fill(std::byte{0xff});
    ASSERT_TRUE(
        WriteExactlyAt(path, page, kSystemStateMetadataOffset, true).ok());
  };

  for (const auto written : {1u, 2u}) {
    SCOPED_TRACE(written);
    Cleanup cleanup{{prefix + "-0", prefix + "-1", prefix + "-2"}};
    const auto& paths = cleanup.paths_;
    for (const auto& path : paths) {
      ASSERT_TRUE(CreateFile(path, 10 * kStorageBlockBytes));
      ASSERT_NO_FATAL_FAILURE(seed_old_metadata(path));
    }
    // Capture the labels written by real bootstrap before the final member
    // count is published, then reproduce a stop after each possible prefix.
    {
      StorageEngineOptions options;
      options.data_files_ = paths;
      options.flush_size_bytes_ = 1;
      StorageEngine engine(std::move(options));
      ASSERT_TRUE(absl::IsInvalidArgument(engine.Prepare(1)));
    }
    for (std::size_t i = written; i < paths.size(); ++i) {
      ASSERT_TRUE(
          WriteExactlyAt(paths[i], blank, kDeviceLabelOffset, true).ok());
      ASSERT_NO_FATAL_FAILURE(seed_old_metadata(paths[i]));
    }
    std::array<std::byte, kDirectIoAlignment> page;
    DeviceLabel first;
    ASSERT_TRUE(ReadExactlyAt(paths.front(), page, kDeviceLabelOffset).ok());
    ASSERT_TRUE(DecodeDeviceLabel(page, &first));
    ASSERT_TRUE(Prepare(paths).ok());
    for (std::size_t i = 0; i < paths.size(); ++i) {
      DeviceLabel label;
      ASSERT_TRUE(ReadExactlyAt(paths[i], page, kDeviceLabelOffset).ok());
      ASSERT_TRUE(DecodeDeviceLabel(page, &label));
      EXPECT_EQ(label.storage_set_id_, first.storage_set_id_);
      EXPECT_EQ(label.device_id_, i);
      EXPECT_EQ(label.device_count_, paths.size());
      auto epochs = ReadMetadataPagePair(paths[i], kEpochMetadataOffset,
                                         MetadataPageKind::kEpochs, 0,
                                         kMetadataPagePayloadBytes);
      ASSERT_TRUE(epochs.ok()) << epochs.status();
      std::uint64_t db_epoch;
      std::memcpy(&db_epoch, epochs->payload_.data(), sizeof(db_epoch));
      // Fresh all-zero pages represent the initial epoch; expansion persists
      // that epoch explicitly on each added device.
      EXPECT_EQ(db_epoch, i < written ? 0u : 1u);
    }
    ASSERT_TRUE(
        WriteExactlyAt(paths.back(), blank, kDeviceLabelOffset, true).ok());
    EXPECT_TRUE(absl::IsFailedPrecondition(Prepare(paths)));
  }
}

TEST(StorageCapacityTest, ExpandsAnInitializedStorageSet) {
  const std::string prefix = lavik::test::TestDataPath(
      "lavik-storage-expansion-" + std::to_string(::getpid()));
  Cleanup cleanup;
  const std::string original = prefix + "-original.data";
  const std::string added = prefix + "-added.data";
  cleanup.paths_ = {original, added};

  ASSERT_CHECK(CreateFile(original, 88 * kMiB),
               "failed to create original storage file");
  ASSERT_CHECK(Prepare({original}).ok(),
               "failed to initialize original storage set");
  ASSERT_CHECK(CreateFile(added, 88 * kMiB),
               "failed to create added storage file");
  ASSERT_CHECK(Prepare({added, original}).ok(),
               "failed to expand initialized storage set");
  ASSERT_CHECK(Prepare({original, added}).ok(),
               "expanded storage set did not reopen in a new argument order");
  ASSERT_CHECK(!Prepare({original}).ok(),
               "expanded storage set reopened with a missing member");
}

TEST(StorageCapacityTest, RejectsForeignDeviceDuringExpansion) {
  const std::string prefix = lavik::test::TestDataPath(
      "lavik-storage-foreign-" + std::to_string(::getpid()));
  Cleanup cleanup;
  const std::string first = prefix + "-first.data";
  const std::string foreign = prefix + "-foreign.data";
  cleanup.paths_ = {first, foreign};

  ASSERT_CHECK(CreateFile(first, 88 * kMiB) && CreateFile(foreign, 88 * kMiB),
               "failed to create foreign-device test files");
  ASSERT_CHECK(Prepare({first}).ok() && Prepare({foreign}).ok(),
               "failed to initialize independent storage sets");
  ASSERT_CHECK(!Prepare({first, foreign}).ok(),
               "foreign initialized device was accepted as an expansion");
  ASSERT_CHECK(Prepare({first, foreign}, true).ok(),
               "explicit storage reset did not replace foreign device sets");
  ASSERT_CHECK(Prepare({foreign, first}).ok(),
               "reset storage set could not be reopened");
}
