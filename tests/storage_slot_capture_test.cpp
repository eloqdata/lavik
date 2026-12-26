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

#include "../src/redis/blocking_wait.h"
#include "../src/storage/engine/impl.h"
#include "../src/storage/engine/slot_capture.h"
#include "bycorf/net/server.h"
#include "gtest/gtest.h"
#include "lavik/command.h"
#include "lavik/metrics.h"
#include "lavik/session.h"
#include "lavik/storage/engine.h"
#include "lavik/storage/slot_capture.h"
#include "support/slot_command.h"
#include "support/test_data_path.h"

namespace lavik::storage {

// Exercise the real owner-local expiration path without relying on when the
// background sampler happens to visit the selected partition.
class ExpirationAuthorityTestPeer {
 public:
  static auto& SystemLock(StorageEngine& engine) {
    return engine.impl_->system_state_mutex_;
  }
  static auto PauseCount(StorageEngine& engine) {
    return engine.impl_->ExpirationPauseCount();
  }
  static auto& Local(StorageEngine& engine) {
    return engine.impl_->CurrentStore();
  }

  static auto HoldMutation(StorageEngine& engine, std::uint16_t slot) {
    auto& e = *engine.impl_;
    return StorageEngine::Impl::WorkerStore::PartitionStore::MutationGuard(
        &e.PartitionFor(e.CurrentStore(), slot));
  }

  static Task<absl::Status> Expire(StorageEngine& engine,
                                   const std::string& key,
                                   std::uint64_t sequence,
                                   std::uint64_t deadline, bool disk_full) {
    auto& e = *engine.impl_;
    engine.SetExpirationAuthority(true);
    auto& store = e.CurrentStore();
    StorageEngine::Impl::WorkerStore::ExpireCandidate candidate{
        .partition_id_ = RedisSlot(key),
        .digest_ = ComputeDigest(key),
        .mutation_sequence_ = sequence,
        .expire_at_ms_ = deadline,
        .key_ = key,
        .expiration_authority_ = e.CurrentExpirationAuthority(store)};
#if LAVIK_FAULTS_ENABLED
    bool fallback = false;
    using Point = StorageEngine::Impl::ExpirationTestPoint;
    if (disk_full) {
      e.expiration_test_hook_ =
          [&](Point point) -> std::optional<absl::Status> {
        if (point == Point::kBeforeDurableAppend)
          return absl::ResourceExhaustedError("test disk full");
        fallback = true;
        return std::nullopt;
      };
    }
#endif
    auto result = co_await e.ExpireCandidate(store, std::move(candidate));
#if LAVIK_FAULTS_ENABLED
    e.expiration_test_hook_ = {};
    EXPECT_EQ(fallback, disk_full);
#else
    EXPECT_FALSE(disk_full);
#endif
    co_return result;
  }
};

namespace {

using namespace std::chrono_literals;
using slot_test::Dispatch;
using Source = SlotCaptureSource;
using Kind = SlotCaptureKind;

std::string Key(std::uint16_t slot) {
  for (unsigned i = 0;; ++i) {
    auto candidate = std::to_string(i);
    if (RedisSlot(candidate) == slot) return candidate;
  }
}

SlotCapturePlan Plan() {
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
      .storage_set_id_ = 71,
      .claim_index_ = 20,
  };
  for (unsigned slot = 8000; slot <= 8191; ++slot) claim.slots_.push_back(slot);
  SlotCapturePlan plan;
  // These tests assert exact pre-cut images and every intermediate write.
  plan.rolling_snapshot_ = false;
  plan.claim_ = std::move(claim);
  plan.source_assignment_[0] = 7;
  for (unsigned slot = 0; slot < 8192; ++slot) plan.source_owned_.set(slot);
  plan.log_bytes_ = 4 * kMiB;
  plan.staging_bytes_ = 4 * kMiB;
  plan.bytes_per_second_ = 1024 * kMiB;
  plan.max_write_pause_ms_ = 2000;
  return plan;
}

SlotCaptureView View() {
  SlotCaptureView view{.local_assignment_ = {7}, .boot_ = {8}, .history_ = {9}};
  for (unsigned slot = 0; slot < 8192; ++slot) view.owned_.set(slot);
  view.manifest_ = view.owned_;
  return view;
}

enum class Action {
  kCut,
  kExecRollback,
  kRestoreList,
  kCommandUndo,
  kGroupedUndo,
  kCancelLockOrder,
  kPauseDeadline,
  kScopedDrain,
  kPressureAck,
  kPressureNativeExec,
  kDormantCredit,
  kSlotCreditTimeout,
  kPublisherDeadline,
  kPublisherUnblock,
  kPublisherError,
  kPublisherDisconnect,
  kGrantRace,
  kGrantedUnblock,
  kStreamUnblock,
  kFullUnblock,
  kInitialUnblock,
  kPressureTimeout,
  kPressureCancel,
  kTransaction,
  kTransactionDuringScan,
  kInterleave,
  kRolling,
  kFullFirst,
  kLargeBaseline,
  kOversized,
  kOwners,
  kConflict,
  kOverflow,
  kShadowOverflow,
  kExpiry,
  kDiskFull,
  kCancel,
  kCrash,
  kRestart,
  kGrouped
};

Task<absl::Status> Put(StorageEngine& s, const std::string& key,
                       std::string_view value, std::uint64_t ttl = 0) {
  auto result = co_await s.Set(0, key, value, {.expire_at_ms_ = ttl});
  co_return result.status();
}

// An in-process consumer observes the same retry and whole-frame boundaries
// that a transport must implement. Indices advance only after a matching Ack.
Task<absl::StatusOr<std::unique_ptr<SlotCaptureFrame>>> Take(
    StorageEngine& s, const SlotCaptureToken& token, Kind kind,
    unsigned flow = 0) {
  auto frame = co_await Source::Peek(s, token, flow);
  if (!frame.ok()) co_return frame.status();
  if (!*frame || (*frame)->kind_ != kind)
    co_return absl::InternalError(
        "expected capture kind " + std::to_string(static_cast<unsigned>(kind)) +
        ", received " +
        (*frame ? std::to_string(static_cast<unsigned>((*frame)->kind_))
                : "no frame"));
  auto number = (*frame)->number_;
  EXPECT_EQ((*frame)->flow_, flow);
  EXPECT_FALSE(Source::Ack(s, token, flow, number + 1).ok());
  auto retry = co_await Source::Peek(s, token, flow);
  if (!retry.ok()) co_return retry.status();
  EXPECT_EQ(*frame, *retry);
  auto copy = std::make_unique<SlotCaptureFrame>(**frame);
  auto ack = Source::Ack(s, token, flow, number);
  if (!ack.ok()) co_return ack;
  EXPECT_TRUE(Source::Ack(s, token, flow, number).ok());
  co_return copy;
}

template <class Ready>
Task<absl::Status> WaitUntil(Ready ready) {
  auto& worker = *bycorf::ThisWorker().self_;
  const auto end = std::chrono::steady_clock::now() + 5s;
  while (!ready()) {
    if (std::chrono::steady_clock::now() >= end) std::_Exit(59);
    auto st = co_await bycorf::SleepFor(worker, 1ms);
    if (!st.ok()) co_return st;
  }
  co_return absl::OkStatus();
}

class CaptureService final : public bycorf::Service {
 public:
  CaptureService(StorageEngine& storage, Action action)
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

  Task<absl::Status> Transaction(const SlotCaptureToken& token, bool rollback) {
    auto& s = storage_;
    const auto tag = "{" + Key(8000) + "}";
    std::string first_key;
    if (action_ == Action::kTransactionDuringScan) {
      auto first = co_await Take(s, token, Kind::kSnapshot);
      if (!first.ok()) co_return first.status();
      const auto& old = (*first)->records_.at(0);
      first_key = old.key_;
      EXPECT_EQ(old.value_, "old");
    }
    const auto id = StorageEngine::AllocateWriteTxid();
    TxShardWrites tx;
    s.InitializeTxWrites(id, std::span(&tx, 1));
    tx.collect_undo_ = true;
    for (const auto& key : {tag + "a", tag + "b"}) {
      auto write =
          co_await s.SetLocked(0, key, ComputeDigest(key),
                               rollback ? "rollback" : "committed", {}, &tx);
      if (!write.ok()) co_return write.status();
      auto p = Source::Progress(s, token, 0);
      if (!p.ok()) co_return p.status();
      EXPECT_EQ(p->pending_transactions_, 1u);
      if (!first_key.empty()) {
        // Advance the scan while the first key has an undecided write.
        // Both sides of this cursor must see the pre-transaction image.
        auto other = co_await Take(s, token, Kind::kSnapshot);
        if (!other.ok()) co_return other.status();
        const auto& old = (*other)->records_.at(0);
        EXPECT_NE(old.key_, first_key);
        EXPECT_EQ(old.value_, "old");
        auto end = co_await Take(s, token, Kind::kSnapshotEnd);
        if (!end.ok()) co_return end.status();
        first_key.clear();
      }
      auto early = co_await Source::Peek(s, token, 0);
      if (!early.ok()) co_return early.status();
      EXPECT_FALSE(*early);
    }
    auto finished = co_await s.FinishTxLocal(tx, rollback);
    if (!finished.ok()) co_return finished;
    if (rollback) {
      auto pending = co_await Source::Peek(s, token, 0);
      if (!pending.ok()) co_return pending.status();
      EXPECT_FALSE(*pending);
      co_return absl::OkStatus();
    }
    std::vector<TxShardWrites*> shards{&tx};
    auto committed = co_await s.CommitTxWrites(id, std::move(shards));
    if (!committed.ok()) co_return committed;
    auto next = co_await Take(s, token, Kind::kDelta);
    if (!next.ok()) co_return next.status();
    const auto& event = **next;
    EXPECT_EQ(event.txid_, id);
    EXPECT_EQ(event.next_, event.first_ + 1);
    if (event.records_.size() != 2)
      co_return absl::DataLossError("partial transaction");
    EXPECT_EQ(event.records_[0].key_, tag + "a");
    EXPECT_EQ(event.records_[1].key_, tag + "b");
    for (const auto& v : event.records_) EXPECT_EQ(v.value_, "committed");
    co_return absl::OkStatus();
  }

  Task<absl::Status> Interleave(const SlotCaptureToken& token) {
    auto& s = storage_;
    const auto hot = Key(8000), cold = Key(8002);
    // A later partition commits first. It cannot block the hot slot,
    // advance via Skip, or overwrite its own baseline before handoff.
    auto status = co_await Put(s, cold, "cold-after");
    if (!status.ok()) co_return status;
    status = co_await Put(s, Key(7998), "unrelated");
    if (!status.ok()) co_return status;
    auto pending = Source::Progress(s, token, 0);
    if (!pending.ok()) co_return pending.status();
    EXPECT_GT(pending->retained_bytes_, 0u);
    auto first = co_await Take(s, token, Kind::kSnapshot);
    if (!first.ok()) co_return first.status();
    EXPECT_EQ((*first)->records_.front().key_, hot);

    // More than the entire log budget crosses the wire before SnapshotEnd.
    // Keep a hot event ready, so the cold key can surface only if the
    // scheduler also bounds the consecutive delta burst.
    bool scanned = false;
    for (unsigned i = 0; i < 12; ++i) {
      auto value = std::string(1024, 'a' + i);
      status = co_await Put(s, hot, value);
      if (!status.ok()) co_return status;
      // The first hot event uses the first selected position. The
      // intervening unrelated write is the only legal Skip.
      if (i == 1) {
        auto skip = co_await Take(s, token, Kind::kSkip);
        if (!skip.ok()) co_return skip.status();
        EXPECT_EQ((*skip)->first_, 1u);
        EXPECT_EQ((*skip)->next_, 2u);
      }
      auto next = co_await Source::Peek(s, token, 0);
      if (!next.ok()) co_return next.status();
      if (*next && (*next)->kind_ == Kind::kSnapshot) {
        auto baseline = co_await Take(s, token, Kind::kSnapshot);
        if (!baseline.ok()) co_return baseline.status();
        EXPECT_GT(i, 0u);
        EXPECT_FALSE(scanned);
        EXPECT_EQ((*baseline)->records_.front().key_, cold);
        EXPECT_EQ((*baseline)->records_.front().value_, "cold-before");
        EXPECT_EQ((*baseline)->first_, i + 1);
        EXPECT_EQ((*baseline)->next_, i + 1);
        scanned = true;
      }
      auto delta = co_await Take(s, token, Kind::kDelta);
      if (!delta.ok()) co_return delta.status();
      EXPECT_EQ((*delta)->records_.front().key_, hot);
      EXPECT_TRUE((*delta)->records_.front().value_ == value);
      EXPECT_GT((*delta)->snapshot_limit_, 8000);
      EXPECT_LE((*delta)->snapshot_limit_, 8002);
      auto p = Source::Progress(s, token, 0);
      if (!p.ok()) co_return p.status();
      EXPECT_FALSE(p->snapshot_complete_);
      EXPECT_EQ(p->acknowledged_position_, i == 0 ? 1u : i + 2);
      EXPECT_EQ(p->produced_position_, i + 3);
      EXPECT_EQ(p->retained_bytes_, pending->retained_bytes_);
    }
    EXPECT_TRUE(scanned);
    auto delta = co_await Take(s, token, Kind::kDelta);
    if (!delta.ok()) co_return delta.status();
    EXPECT_EQ((*delta)->records_.front().key_, cold);
    EXPECT_EQ((*delta)->records_.front().value_, "cold-after");
    auto end = co_await Take(s, token, Kind::kSnapshotEnd);
    if (!end.ok()) co_return end.status();
    EXPECT_EQ((*end)->next_, 14u);
    co_return absl::OkStatus();
  }

  Task<absl::Status> ConcurrentWrites(const SlotCaptureCut& cut) {
    auto& s = storage_;
    const auto& token = cut.token_;
    const auto key = Key(8000);
    const auto other = Key(7998);
    const auto deadline = cut.time_ms_ + 100000;
    auto status = co_await Put(s, key, "101", deadline);
    if (!status.ok()) co_return status;
    for (unsigned i = 0; i < 5; ++i) {
      status = co_await Put(s, other, "unrelated");
      if (!status.ok()) co_return status;
    }
    auto removed = co_await s.Delete(0, key);
    if (!removed.ok()) co_return removed.status();
    EXPECT_TRUE(*removed);
    auto baseline = co_await Take(s, token, Kind::kSnapshot);
    if (!baseline.ok()) co_return baseline.status();
    const auto& old = (*baseline)->records_.at(0);
    EXPECT_EQ(old.key_, key);
    EXPECT_EQ(old.value_, "100");
    EXPECT_EQ(old.mutation_sequence_, cut.baseline_.front());
    EXPECT_EQ(old.db_epoch_, cut.db_epoch_);
    status = co_await Put(s, key, "recreated");
    if (!status.ok()) co_return status;
    auto delta = co_await Take(s, token, Kind::kDelta);
    if (!delta.ok()) co_return delta.status();
    const auto& value = (*delta)->records_.at(0);
    EXPECT_EQ(value.key_, key);
    EXPECT_EQ(value.value_, "101");
    EXPECT_EQ(value.expire_at_ms_, deadline);
    EXPECT_GT(value.mutation_sequence_, old.mutation_sequence_);
    EXPECT_EQ((*delta)->first_, 0u);
    auto skipped = co_await Take(s, token, Kind::kSkip);
    if (!skipped.ok()) co_return skipped.status();
    EXPECT_TRUE((*skipped)->records_.empty());
    EXPECT_EQ((*skipped)->first_, 1u);
    EXPECT_EQ((*skipped)->next_, 6u);
    auto tomb = co_await Take(s, token, Kind::kDelta);
    if (!tomb.ok()) co_return tomb.status();
    EXPECT_EQ((*tomb)->records_.at(0).kind_, SnapshotRecord::Kind::kDelete);
    EXPECT_EQ((*tomb)->records_.at(0).key_, key);
    auto last = co_await Take(s, token, Kind::kDelta);
    if (!last.ok()) co_return last.status();
    EXPECT_EQ((*last)->records_.at(0).value_, "recreated");
    EXPECT_EQ((*last)->next_, 8u);
    auto end = co_await Take(s, token, Kind::kSnapshotEnd);
    if (!end.ok()) co_return end.status();
    auto empty = co_await Source::Peek(s, token, 0);
    if (!empty.ok()) co_return empty.status();
    EXPECT_FALSE(*empty);
    co_return absl::OkStatus();
  }

  Task<absl::Status> RestoreList(const SlotCaptureToken& token) {
    ConnectionContext client;
    client.conn_id_ = 105;
    const auto tag = "{" + Key(8000) + "}";
    EXPECT_EQ(
        (co_await Dispatch(client, "RPUSH", Key(7998), "x", "y")).value_or(""),
        ":2\r\n");
    auto skipped = co_await Take(storage_, token, Kind::kSkip);
    if (!skipped.ok()) co_return skipped.status();
    auto dump = co_await Dispatch(client, "DUMP", Key(7998));
    if (!dump.ok()) co_return dump.status();
    auto header = dump->find("\r\n");
    if (!dump->starts_with("$") || header == std::string::npos ||
        dump->size() <= header + 4)
      co_return absl::InternalError("missing list dump");
    auto payload = dump->substr(header + 2, dump->size() - header - 4);
    for (bool exec : {false, true}) {
      auto key = tag + (exec ? "queued" : "direct");
      if (exec) {
        EXPECT_EQ((co_await Dispatch(client, "MULTI")).value_or(""), "+OK\r\n");
        EXPECT_EQ((co_await Dispatch(client, "SET", tag + "prefix", "before"))
                      .value_or(""),
                  "+QUEUED\r\n");
      }
      auto restored = co_await Dispatch(client, "RESTORE", key, "0", payload);
      EXPECT_EQ(restored.value_or(""), exec ? "+QUEUED\r\n" : "+OK\r\n");
      if (exec)
        EXPECT_EQ((co_await Dispatch(client, "EXEC")).value_or(""),
                  "*2\r\n+OK\r\n+OK\r\n");
      auto delta = co_await Take(storage_, token, Kind::kDelta);
      if (!delta.ok()) co_return delta.status();
      const auto& records = (*delta)->records_;
      EXPECT_EQ(records.size(), exec ? 2u : 1u);
      if (exec) {
        EXPECT_EQ(records.at(0).key_, tag + "prefix");
        EXPECT_EQ(records.at(0).value_, "before");
      }
      EXPECT_EQ(records.at(exec ? 1 : 0).key_, key);
      EXPECT_EQ(records.at(exec ? 1 : 0).kind_, SnapshotRecord::Kind::kValue);
    }
    co_return absl::OkStatus();
  }

  Task<absl::Status> ExecRollback(const SlotCaptureToken& token) {
    auto& s = storage_;
    const auto tag = "{" + Key(8000) + "}";
    ConnectionContext client;
    EXPECT_EQ((co_await Dispatch(client, "MULTI")).value_or("dispatch error"),
              "+OK\r\n");
    EXPECT_EQ((co_await Dispatch(client, "SET", tag + "a", "committed"))
                  .value_or("dispatch error"),
              "+QUEUED\r\n");
    EXPECT_EQ((co_await Dispatch(client, "LMOVE", tag + "a", tag + "b", "LEFT",
                                 "RIGHT"))
                  .value_or("dispatch error"),
              "+QUEUED\r\n");
    auto reply = co_await Dispatch(client, "EXEC");
    if (!reply.ok()) co_return reply.status();
    EXPECT_TRUE(reply->starts_with("*2\r\n+OK\r\n-WRONGTYPE")) << *reply;
    auto delta = co_await Take(s, token, Kind::kDelta);
    if (!delta.ok()) co_return delta.status();
    EXPECT_EQ((*delta)->records_.size(), 1u);
    EXPECT_EQ((*delta)->records_.at(0).key_, tag + "a");
    EXPECT_EQ((*delta)->records_.at(0).value_, "committed");
    co_return absl::OkStatus();
  }

  Task<absl::Status> CommandUndo(const SlotCaptureToken& token) {
    auto& s = storage_;
    const auto tag = "{" + Key(8000) + "}";
    const std::string a = tag + "a", b = tag + "b";
    const auto id = StorageEngine::AllocateWriteTxid();
    TxShardWrites tx;
    s.InitializeTxWrites(id, std::span(&tx, 1));
    tx.collect_undo_ = true;
    const std::string prefix =
        action_ == Action::kGroupedUndo ? std::string(kMiB, 'g') : "prefix";
    auto first = co_await s.SetLocked(0, a, ComputeDigest(a), prefix, {}, &tx);
    if (!first.ok()) co_return first.status();
    auto st = co_await s.DiscardTxUndoLocal(id);
    if (!st.ok()) co_return st;
    auto before = Source::Progress(s, token, 0);
    if (!before.ok()) co_return before.status();
    EXPECT_GT(before->retained_bytes_, 0u);
    // A failed child can already have modified a key from a previous
    // successful child. Its compensating append must not become a delta.
    auto overwritten =
        co_await s.SetLocked(0, a, ComputeDigest(a), "undo me", {}, &tx);
    if (!overwritten.ok()) co_return overwritten.status();
    tx.collect_undo_ = false;
    st = co_await s.RollbackTxLocal(id, &tx);
    if (!st.ok()) co_return st;
    auto after = Source::Progress(s, token, 0);
    if (!after.ok()) co_return after.status();
    EXPECT_EQ(after->retained_bytes_, before->retained_bytes_);
    tx.collect_undo_ = true;
    auto last = co_await s.SetLocked(0, b, ComputeDigest(b), "suffix", {}, &tx);
    if (!last.ok()) co_return last.status();
    st = co_await s.FinishTxLocal(tx);
    if (!st.ok()) co_return st;
    std::vector<TxShardWrites*> shards{&tx};
    st = co_await s.CommitTxWrites(id, std::move(shards));
    if (!st.ok()) co_return st;
    auto delta = co_await Take(s, token, Kind::kDelta);
    if (!delta.ok()) co_return delta.status();
    EXPECT_EQ((*delta)->records_.size(), 2u);
    EXPECT_EQ((*delta)->records_.at(0).value_.size(), prefix.size());
    EXPECT_TRUE((*delta)->records_.at(0).value_ == prefix);
    EXPECT_EQ((*delta)->records_.at(1).value_, "suffix");
    co_return absl::OkStatus();
  }

  Task<absl::Status> PauseDeadline() {
    auto& s = storage_;
    auto& system = ExpirationAuthorityTestPeer::SystemLock(s);
    auto& store = ExpirationAuthorityTestPeer::Local(s);
    auto& worker = *bycorf::ThisWorker().self_;
    auto plan = Plan();
    plan.max_write_pause_ms_ = 5;
    auto check = [&] {
      EXPECT_FALSE(Source::Active(s));
      EXPECT_FALSE(s.SlotTransferPaused());
      EXPECT_EQ(ExpirationAuthorityTestPeer::PauseCount(s), 0u);
      if (TryBeginCommandDbOperation(0))
        EndCommandDbOperation(0);
      else
        ADD_FAILURE() << "DB gate left closed after a failed cut";
    };
    // Deliberately do not release any blocker until Begin has returned.
    // A queued lock acquisition or unbounded expiration wait would hang.
    co_await system.Lock();
    auto locked = co_await Source::Begin(s, plan, View());
    EXPECT_TRUE(absl::IsUnavailable(locked.status())) << locked.status();
    check();
    system.Unlock(worker);
    {
      auto expiry = ExpirationAuthorityTestPeer::HoldMutation(s, 8000);
      auto draining = co_await Source::Begin(s, plan, View());
      EXPECT_TRUE(absl::IsDeadlineExceeded(draining.status()))
          << draining.status();
      check();
    }
    co_await store.store_state_mutex_.Lock();
    auto writing = co_await Source::Begin(s, plan, View());
    EXPECT_TRUE(absl::IsUnavailable(writing.status())) << writing.status();
    check();
    store.store_state_mutex_.Unlock(worker);
    co_return absl::OkStatus();
  }

  Task<absl::Status> ScopedDrain() {
    auto& s = storage_;
    auto plan = Plan();
    plan.claim_.slots_ = {8000, 8002, 8191};
    // An active expiry on the same worker and an unrelated database
    // request cannot prevent the filtered cut or lose their admission.
    auto unrelated = ExpirationAuthorityTestPeer::HoldMutation(s, 7998);
    auto get = BuildCommandRequest(RespCommand{.args_ = {"GET", Key(7999)}}, 0);
    if (!get.ok()) co_return get.status();
    SlotCommandGuard command;
    EXPECT_TRUE(command.Enter(*get));
    EXPECT_TRUE(TryBeginCommandDbOperation(0));
    std::optional<absl::StatusOr<SlotCaptureCut>> cut;
    auto begin = [&]() -> Task<absl::Status> {
      cut.emplace(co_await Source::Begin(s, plan, View()));
      co_return absl::OkStatus();
    };
    ConnectionContext client;
    {
      // A delayed selected expiration keeps the cut open. A real client
      // on the same worker can still read and write the hole in this plan.
      auto selected = ExpirationAuthorityTestPeer::HoldMutation(s, 8000);
      bycorf::ThisWorker().self_->Spawn(begin());
      EXPECT_TRUE((co_await WaitUntil([&] {
                    return cut.has_value() || s.SlotTransferPaused(8000);
                  })).ok());
      EXPECT_FALSE(cut.has_value());
      EXPECT_FALSE(s.SlotTransferPaused(8001));
      EXPECT_TRUE(s.SlotTransferPaused(8002));
      EXPECT_TRUE((co_await Dispatch(client, "GET", Key(8000)))
                      .value_or("")
                      .starts_with("-TRYAGAIN"));
      EXPECT_EQ(
          (co_await Dispatch(client, "SET", Key(8001), "live")).value_or(""),
          "+OK\r\n");
      EXPECT_EQ((co_await Dispatch(client, "GET", Key(8001))).value_or(""),
                "$4\r\nlive\r\n");
      EXPECT_EQ(
          (co_await Dispatch(client, "SET", Key(7998), "ok")).value_or(""),
          "+OK\r\n");
    }
    EXPECT_TRUE((co_await WaitUntil([&] { return cut.has_value(); })).ok());
    EndCommandDbOperation(0);
    if (!cut->ok()) co_return cut->status();
    EXPECT_FALSE(s.SlotTransferPaused());
    EXPECT_EQ(
        (co_await Dispatch(client, "SET", Key(8000), "again")).value_or(""),
        "+OK\r\n");
    co_return co_await Source::Cancel(s, (*cut)->token_);
  }

  Task<absl::Status> DormantCredit(const SlotCaptureToken& token) {
    auto& s = storage_;
    for (const auto* name : {"BLPOP", "BZPOPMAX"}) {
      ConnectionContext client;
      client.conn_id_ = 42;
      bool done = false;
      auto block = [&]() -> Task<absl::Status> {
        auto reply = co_await Dispatch(client, name, Key(8000), "0");
        EXPECT_TRUE(reply.ok()) << reply.status();
        if (reply.ok()) EXPECT_TRUE(reply->starts_with("-UNBLOCKED")) << *reply;
        done = true;
        co_return absl::OkStatus();
      };
      bycorf::ThisWorker().self_->Spawn(block());
      EXPECT_TRUE((co_await WaitUntil([&] {
                    return done ||
                           (!CommandDbOperationsActive() &&
                            UnblockClientOnCurrentWorker(
                                client.conn_id_, ClientUnblockMode::kError));
                  })).ok());
      // Unblock enqueues the waiter on this same worker. Until we yield,
      // it has not resumed and cannot yet release a command-scoped credit.
      EXPECT_FALSE(done);
      auto p = Source::Progress(s, token, 0);
      EXPECT_TRUE(p.ok()) << p.status();
      if (p.ok()) EXPECT_EQ(p->admitted_bytes_, 0u);
      EXPECT_TRUE((co_await WaitUntil([&] { return done; })).ok());
    }
    co_return absl::OkStatus();
  }

  Task<absl::Status> CancelPublisherWait(const SlotCaptureToken& token) {
    auto& s = storage_;
    auto& local = ExpirationAuthorityTestPeer::Local(s);
    const bool stream = action_ == Action::kStreamUnblock;
    const bool full = action_ == Action::kFullUnblock;
    const bool initial = action_ == Action::kInitialUnblock;
    const bool race =
        action_ == Action::kGrantRace || action_ == Action::kGrantedUnblock;
    const bool timeout = action_ == Action::kPublisherDeadline;
    // BLPOP and XREADGROUP reserve all participants. A producer on owner
    // one can commit and wake the client while owner zero stays saturated.
    const auto key = Key(8001);
    ConnectionContext producer, client, control;
    client.conn_id_ = 42;
    if (stream) {
      EXPECT_EQ((co_await Dispatch(producer, "XGROUP", "CREATE", key, "g", "0",
                                   "MKSTREAM"))
                    .value_or(""),
                "+OK\r\n");
    }
    if (full) {
      auto cancelled = co_await Source::Cancel(s, token);
      if (!cancelled.ok()) co_return cancelled;
    }
    auto enable = [&s] { return s.EnableReplicationLog(17, 8 * kMiB); };
    auto st = co_await enable();
    if (!st.ok()) co_return st;
    st = co_await bycorf::SubmitTaskTo(1, enable);
    if (!st.ok()) co_return st;
    if (full) {
      auto session = s.BeginFullSyncSession(71);
      if (!session.ok()) co_return session.status();
    }

    auto& worker = *bycorf::ThisWorker().self_;
    std::optional<std::string> reply;
    auto block = [&]() -> Task<absl::Status> {
      if (stream) {
        reply = (co_await Dispatch(client, "XREADGROUP", "GROUP", "g", "c",
                                   "BLOCK", "0", "STREAMS", key, ">"))
                    .value_or("");
      } else {
        reply = (co_await Dispatch(client, "BLPOP", key, timeout ? "1" : "0"))
                    .value_or("");
      }
      co_return absl::OkStatus();
    };
    const auto started = std::chrono::steady_clock::now();
    auto start_client = [&]() -> Task<absl::Status> {
      worker.Spawn(block());
      // A local intent can be queued before the other worker reports
      // contention. CLIENT UNBLOCK applies once the client is registered.
      while (!(co_await CollectWorkerMetrics()).blocked_clients_ && !reply) {
        if (std::chrono::steady_clock::now() - started > 5s) std::_Exit(65);
        (co_await bycorf::SleepFor(worker, 1ms)).IgnoreError();
      }
      EXPECT_FALSE(reply.has_value());
      co_return absl::OkStatus();
    };
    if (!initial) co_await start_client();
    const auto bytes =
        s.LocalReplicationLogInfo().publish_queue_capacity_bytes_;
    auto held = co_await s.AcquireReplicationPublisherAdmission(bytes);
    if (!held.ok()) co_return held.status();
    if (full) {
      // Keep only FULL exhausted so the wait must use its own notification.
      ReplicationPublisherAdmission native;
      native.log_epoch_ = std::exchange(held->log_epoch_, 0);
      s.ReleaseReplicationPublisherAdmission(native, bytes);
    }
    bool produced = false;
    auto write = [&]() -> Task<absl::Status> {
      if (stream) {
        EXPECT_EQ((co_await Dispatch(producer, "XADD", key, "1-0", "f", "v"))
                      .value_or(""),
                  "$3\r\n1-0\r\n");
      } else {
        EXPECT_EQ(
            (co_await Dispatch(producer, "LPUSH", key, "item")).value_or(""),
            ":1\r\n");
      }
      produced = true;
      co_return absl::OkStatus();
    };
    if (initial) {
      co_await write();
      co_await start_client();
    } else {
      worker.Spawn(write());
    }
    EXPECT_TRUE((co_await WaitUntil([&] {
                  return reply ||
                         (local.replication_publisher_waiters_head_ &&
                          (!full || local.fullsync_publisher_capacity_waits_));
                })).ok());
    EXPECT_FALSE(reply.has_value());
    const auto cancelled_at = std::chrono::steady_clock::now();
    if (race) {
      s.ReleaseReplicationPublisherAdmission(*held, bytes);
      if (action_ == Action::kGrantedUnblock) {
        // Finish unlinks the local intent after all grants. It enqueues
        // this observer before the command worker can join the finish
        // round, so the client cancels with real outstanding tokens.
        co_await local.replication_publisher_admission_ready_.Wait();
        EXPECT_GT(local.replication_log_.publisher_admitted_bytes_, 0u);
      }
      EXPECT_TRUE(
          UnblockClientOnCurrentWorker(42, ClientUnblockMode::kTimeout));
    } else if (action_ == Action::kPublisherDisconnect) {
      EXPECT_TRUE(CancelBlockedClientOnCurrentWorker(42));
    } else if (!timeout) {
      EXPECT_EQ(
          (co_await Dispatch(
               control, "CLIENT", "UNBLOCK", "42",
               action_ == Action::kPublisherUnblock ? "TIMEOUT" : "ERROR"))
              .value_or(""),
          ":1\r\n");
    }
    EXPECT_TRUE((co_await WaitUntil([&] { return reply && produced; })).ok());
    auto now = std::chrono::steady_clock::now();
    if (timeout) {
      EXPECT_GE(now - started, 900ms);
      EXPECT_LT(now - started, 2500ms);
    } else {
      EXPECT_LT(now - cancelled_at, 1s);
    }
    if (timeout || race || action_ == Action::kPublisherUnblock)
      EXPECT_EQ(*reply, "*-1\r\n");
    else if (action_ == Action::kPublisherDisconnect)
      EXPECT_TRUE(reply->starts_with("-ERR blocking List wait cancelled"))
          << *reply;
    else
      EXPECT_EQ(*reply, "-UNBLOCKED client unblocked via CLIENT UNBLOCK\r\n");
    EXPECT_FALSE(CancelBlockedClientOnCurrentWorker(42));
    EXPECT_EQ((co_await CollectWorkerMetrics()).blocked_clients_, 0u);
    EXPECT_EQ(local.replication_publisher_waiters_head_, nullptr);
    if (!race) s.ReleaseReplicationPublisherAdmission(*held, bytes);
    if (full) {
      EXPECT_EQ(s.LocalReplicationLogInfo().fullsync_publisher_admitted_bytes_,
                0u);
      s.EndFullSyncSession(71);
    } else {
      auto p = Source::Progress(s, token, 0);
      if (!p.ok()) co_return p.status();
      EXPECT_EQ(p->admitted_bytes_, 0u);
    }
    auto clean = [&s] {
      const auto& owner = ExpirationAuthorityTestPeer::Local(s);
      return !owner.replication_publisher_waiters_head_ &&
             !owner.replication_publisher_waiters_tail_ &&
             !owner.replication_log_.publisher_admitted_bytes_ &&
             !owner.replication_log_.publisher_admitted_items_;
    };
    EXPECT_TRUE(clean());
    EXPECT_TRUE(co_await bycorf::SubmitTo(1, clean));
    if (stream) {
      auto pending = co_await Dispatch(control, "XPENDING", key, "g");
      EXPECT_TRUE(pending.value_or("").starts_with("*4\r\n:0\r\n"));
      auto next = co_await Dispatch(control, "XREADGROUP", "GROUP", "g", "c",
                                    "STREAMS", key, ">");
      EXPECT_NE(next.value_or("").find("1-0"), std::string::npos);
    } else {
      EXPECT_EQ((co_await Dispatch(control, "LPOP", key)).value_or(""),
                "$4\r\nitem\r\n");
    }
    if (full) co_return absl::OkStatus();
    co_return co_await Source::Cancel(s, token);
  }

  Task<absl::Status> SlotCreditTimeout(const SlotCaptureToken& token) {
    auto& s = storage_;
    ConnectionContext client;
    client.conn_id_ = 42;
    {
      Source::WriteAdmission held;
      EXPECT_TRUE(held.Select(s, 8000));
      auto status = co_await held.Acquire(Plan().log_bytes_, 1);
      if (!status.ok()) co_return status;
      const auto start = std::chrono::steady_clock::now();
      EXPECT_EQ(
          (co_await Dispatch(client, "BLPOP", Key(8000), "0.1")).value_or(""),
          "*-1\r\n");
      EXPECT_LT(std::chrono::steady_clock::now() - start, 1s);
      auto p = Source::Progress(s, token, 0);
      if (!p.ok()) co_return p.status();
      EXPECT_GT(p->backpressure_waits_, 0u);
    }
    EXPECT_EQ(
        (co_await Dispatch(client, "SET", Key(8000), "alive")).value_or(""),
        "+OK\r\n");
    auto delta = co_await Take(s, token, Kind::kDelta);
    if (!delta.ok()) co_return delta.status();
    EXPECT_EQ((*delta)->records_.at(0).value_, "alive");
    co_return co_await Source::Cancel(s, token);
  }

  Task<absl::Status> Pressure(const SlotCaptureToken& token) {
    auto& s = storage_;
    auto key = Key(8000);
    auto other = Key(7998);
    const bool native = action_ == Action::kPressureNativeExec;
    const bool ack = native || action_ == Action::kPressureAck;
    if (native) {
      auto st = co_await s.EnableReplicationLog(17, 8 * kMiB);
      if (!st.ok()) co_return st;
    }
    ConnectionContext first, second;
    EXPECT_EQ((co_await Dispatch(first, "SET", key, std::string(2600, 'a')))
                  .value_or("dispatch error"),
              "+OK\r\n");
    // Native publication runs asynchronously after the command reply.
    const auto published = [&](std::uint64_t lsn) {
      return WaitUntil(
          [&, lsn] { return s.LocalReplicationLogInfo().tail_lsn_ >= lsn; });
    };
    if (native) {
      EXPECT_TRUE((co_await published(1)).ok());
      EXPECT_EQ((co_await Dispatch(second, "MULTI")).value_or(""), "+OK\r\n");
      EXPECT_EQ((co_await Dispatch(second, "SET", key, std::string(2600, 'b')))
                    .value_or(""),
                "+QUEUED\r\n");
    }
    bool done = false;
    auto send = [&]() -> Task<absl::Status> {
      if (native) {
        EXPECT_EQ((co_await Dispatch(second, "EXEC")).value_or(""),
                  "*1\r\n+OK\r\n");
      } else {
        EXPECT_EQ(
            (co_await Dispatch(second, "SET", key, std::string(2600, 'b')))
                .value_or(""),
            "+OK\r\n");
      }
      done = true;
      co_return absl::OkStatus();
    };
    bycorf::ThisWorker().self_->Spawn(send());
    EXPECT_TRUE((co_await WaitUntil([&] {
                  auto p = Source::Progress(s, token, 0);
                  return done || (p.ok() && p->backpressure_waits_ != 0);
                })).ok());
    EXPECT_FALSE(done);
    EXPECT_FALSE(CommandDbOperationsActive());
    // Same worker, separate slot. Neither key locks nor the native
    // publisher FIFO should sit behind a slow migration receiver.
    EXPECT_EQ((co_await Dispatch(first, "SET", other, "free"))
                  .value_or("dispatch error"),
              "+OK\r\n");
    EXPECT_FALSE(done);
    if (native) {
      EXPECT_TRUE((co_await published(2)).ok());
      EXPECT_FALSE(done);
    }
    if (ack) {
      auto delta = co_await Take(s, token, Kind::kDelta);
      EXPECT_TRUE(delta.ok()) << delta.status();
      if (delta.ok())
        EXPECT_EQ((*delta)->records_.at(0).value_, std::string(2600, 'a'));
    } else if (action_ == Action::kPressureCancel) {
      EXPECT_TRUE((co_await Source::Cancel(s, token)).ok());
    }
    EXPECT_TRUE((co_await WaitUntil([&] { return done; })).ok());
    auto actual = co_await s.Get(0, key);
    if (!actual.ok()) co_return actual.status();
    EXPECT_EQ(actual->value_bytes().size(), 2600u);
    EXPECT_TRUE(std::ranges::all_of(actual->value_bytes(), [](std::byte x) {
      return x == std::byte{'b'};
    }));
    if (action_ == Action::kPressureCancel) co_return absl::OkStatus();
    auto p = Source::Progress(s, token, 0);
    if (action_ == Action::kPressureTimeout) {
      EXPECT_TRUE(absl::IsResourceExhausted(p.status())) << p.status();
      co_return co_await Source::Cancel(s, token);
    }
    if (!p.ok()) co_return p.status();
    EXPECT_EQ(p->backpressure_waits_, 1u);
    EXPECT_EQ(p->admitted_bytes_, 0u);
    if (native) EXPECT_TRUE((co_await published(3)).ok());
    auto skip = co_await Take(s, token, Kind::kSkip);
    if (!skip.ok()) co_return skip.status();
    auto delta = co_await Take(s, token, Kind::kDelta);
    if (!delta.ok()) co_return delta.status();
    EXPECT_EQ((*delta)->records_.at(0).value_, std::string(2600, 'b'));
    if (native) {
      auto info = s.LocalReplicationLogInfo();
      EXPECT_EQ(info.tail_lsn_, 3u);
      EXPECT_EQ(info.backpressure_waits_, 0u);
      EXPECT_EQ(info.fullsync_backpressure_waits_, 0u);
      EXPECT_EQ(info.fullsync_publisher_admitted_bytes_, 0u);
      co_return co_await s.DisableReplicationLog();
    }
    co_return absl::OkStatus();
  }

#if LAVIK_FAULTS_ENABLED
  Task<absl::Status> CancelLockOrder(const SlotCaptureToken& token) {
    auto& s = storage_;
    auto& worker = *bycorf::ThisWorker().self_;
    auto& system = ExpirationAuthorityTestPeer::SystemLock(s);
    auto& store = ExpirationAuthorityTestPeer::Local(s);
    ConnectionContext client;
    EXPECT_EQ((co_await Dispatch(client, "MULTI")).value_or("dispatch error"),
              "+OK\r\n");
    EXPECT_EQ((co_await Dispatch(client, "SET", "{" + Key(8000) + "}a", "new"))
                  .value_or("dispatch error"),
              "+QUEUED\r\n");
    EXPECT_EQ((co_await Dispatch(client, "FUNCTION", "FLUSH"))
                  .value_or("dispatch error"),
              "+QUEUED\r\n");
    bool exec_done = false, read_done = false, cancel_done = false;
    auto execute = [&]() -> Task<absl::Status> {
      auto result = co_await Dispatch(client, "EXEC");
      EXPECT_TRUE(result.ok()) << result.status();
      if (result.ok())
        EXPECT_TRUE(result->starts_with("*2\r\n+OK\r\n")) << *result;
      exec_done = true;
      co_return absl::OkStatus();
    };
    auto read = [&]() -> Task<absl::Status> {
      auto result = co_await Source::Peek(s, token, 0);
      EXPECT_FALSE(result.ok());
      read_done = true;
      co_return absl::OkStatus();
    };
    auto cancel = [&]() -> Task<absl::Status> {
      auto result = co_await Source::Cancel(s, token);
      EXPECT_TRUE(result.ok()) << result;
      cancel_done = true;
      co_return absl::OkStatus();
    };
    // Pause EXEC after SET owns the key and before FUNCTION FLUSH stages
    // its catalog. The reader must already be waiting for that exact key.
    worker.Spawn(execute());
    EXPECT_TRUE((co_await WaitUntil([&] {
                  auto p = Source::Progress(s, token, 0);
                  return exec_done || (p.ok() && p->pending_transactions_ == 1);
                })).ok());
    EXPECT_FALSE(exec_done);
    worker.Spawn(read());
    EXPECT_TRUE((co_await WaitUntil([&] {
                  return read_done || store.rdb_snapshot_->readers_ != 0;
                })).ok());
    EXPECT_FALSE(read_done);
    worker.Spawn(cancel());
    EXPECT_TRUE((co_await WaitUntil([&] {
                  return !Source::Progress(s, token, 0).ok();
                })).ok());
    EXPECT_FALSE(cancel_done);
    EXPECT_TRUE(Source::Active(s));
    if (TrySlotCutLock(system))
      system.Unlock(worker);
    else
      ADD_FAILURE() << "Cancel holds the lock needed by EXEC";
    auto duplicate = co_await Source::Begin(s, Plan(), View());
    EXPECT_FALSE(duplicate.ok());
    EXPECT_EQ(
        unlink(std::getenv("LAVIK_FUNCTION_CATALOG_BEFORE_STAGE_HOLD_FILE")),
        0);
    EXPECT_TRUE((co_await WaitUntil([&] {
                  return exec_done && read_done && cancel_done;
                })).ok());
    EXPECT_FALSE(Source::Active(s));
    co_return absl::OkStatus();
  }
#endif

  Task<absl::Status> FullFirst() {
    auto& s = storage_;
    constexpr std::uint64_t id = 91;
    const auto key = Key(8000);
    auto status = co_await Put(s, key, std::string(3 * kMiB, 'v'));
    if (!status.ok()) co_return status;
    auto full = s.BeginFullSyncSession(id);
    if (!full.ok()) co_return full.status();
    auto start = s.BeginPartitionReplication(id, 8000, 1);
    if (!start.ok()) co_return start.status();
    status = s.BeginPartitionDbReplication(id, 8000, 0);
    if (!status.ok()) co_return status;
    auto page = co_await s.SnapshotPartition(id, 8000, 0, 0, 16);
    if (!page.ok()) co_return page.status();
    const auto source = page->records_.at(0).source_id_;
    EXPECT_NE(source, 0u);

    auto plan = Plan();
    plan.rolling_snapshot_ = true;
    plan.staging_bytes_ = 16 * kMiB;
    auto cut = co_await Source::Begin(s, plan, View());
    if (!cut.ok()) co_return cut.status();
    auto first = co_await Take(s, cut->token_, Kind::kSnapshot);
    if (!first.ok()) co_return first.status();
    EXPECT_EQ((*first)->records_.at(0).kind_,
              SnapshotRecord::Kind::kValueBegin);
    // Both scans have a pinned version. Cancelling the slot stream must
    // leave the native pin readable, even after a foreground overwrite.
    status = co_await Put(s, key, "new");
    if (!status.ok()) co_return status;
    status = co_await Source::Cancel(s, cut->token_);
    if (!status.ok()) co_return status;
    auto chunk = co_await s.ReadFullSyncValueChunk(id, 8000, source, 0, 32);
    if (!chunk.ok()) co_return chunk.status();
    EXPECT_EQ(*chunk, std::string(32, 'v'));
    s.AcknowledgePartitionSnapshotRecords(id, 8000, page->records_);
    EXPECT_TRUE(s.FullSyncSessionValid(id));
    auto items = s.PeekFullSyncPublishItems(id, 2);
    if (!items.ok()) co_return items.status();
    EXPECT_EQ(items->size(), 1u);
    s.EndFullSyncSession(id);
    co_return absl::OkStatus();
  }

  Task<absl::Status> Rolling() {
    auto& s = storage_;
    auto plan = Plan();
    plan.rolling_snapshot_ = true;
    plan.claim_.slots_ = {8000, 8002};
    plan.log_bytes_ = 8192;
    const auto tag = "{" + Key(8000) + "}";
    const auto cold = Key(8002);
    const auto fresh = tag + "fresh";
    constexpr unsigned keys = 160;
    for (unsigned i = 0; i < keys; ++i) {
      auto st = co_await Put(s, tag + std::to_string(i), "old");
      if (!st.ok()) co_return st;
    }
    auto cut = co_await Source::Begin(s, plan, View());
    if (!cut.ok()) co_return cut.status();
    const auto& token = cut->token_;
    EXPECT_FALSE(s.BeginRdbSnapshot(92, 1).ok());
    for (unsigned i = 1; i <= 12; ++i) {
      auto st = co_await Put(s, cold, std::string(1024, 'a' + i));
      if (!st.ok()) co_return st;
    }
    auto first = co_await Take(s, token, Kind::kSnapshot);
    if (!first.ok()) co_return first.status();
    auto hot = (*first)->records_.front().key_;
    // Deliberately collide with the migration generation on the same worker
    // and partition. Each scan must retain its own replacement until ACK.
    const auto id = token.generation_;
    auto full = s.BeginFullSyncSession(id);
    if (!full.ok()) co_return full.status();
    auto start = s.BeginPartitionReplication(id, 8000, 1);
    if (!start.ok()) co_return start.status();
    auto native = s.BeginPartitionDbReplication(id, 8000, 0);
    if (!native.ok()) co_return native;
    for (unsigned i = 1; i <= 12; ++i) {
      auto st = co_await Put(s, fresh, std::string(1024, 'a' + i));
      if (!st.ok()) co_return st;
    }
    auto overrides = co_await s.ReadPartitionFullSyncOverrides(id, 8000, 1);
    if (!overrides.ok()) co_return overrides.status();
    EXPECT_EQ(overrides->records_.at(0).key_, fresh);
    EXPECT_EQ(overrides->records_.at(0).value_, std::string(1024, 'm'));
    s.AcknowledgePartitionFullSyncOverrides(id, 8000, overrides->records_);
    auto progress = Source::Progress(s, token, 0);
    if (!progress.ok()) co_return progress.status();
    EXPECT_EQ(progress->retained_bytes_, 0u);
    auto st = co_await Put(s, hot, "updated");
    if (!st.ok()) co_return st;
    // Cross the scan cursor in one decision. The unseen key already
    // owns an override, which this transaction must supersede.
    const auto unseen = tag + "unseen";
    st = co_await Put(s, unseen, "before");
    if (!st.ok()) co_return st;
    const auto txid = StorageEngine::AllocateWriteTxid();
    TxShardWrites tx;
    s.InitializeTxWrites(txid, std::span(&tx, 1));
    tx.collect_undo_ = true;
    for (const auto& key : {hot, unseen}) {
      auto set =
          co_await s.SetLocked(0, key, ComputeDigest(key), "together", {}, &tx);
      if (!set.ok()) co_return set.status();
    }
    st = co_await s.FinishTxLocal(tx, false);
    if (!st.ok()) co_return st;
    std::vector<TxShardWrites*> shards{&tx};
    st = co_await s.CommitTxWrites(txid, std::move(shards));
    if (!st.ok()) co_return st;
    // Native FULL has not scanned either key. The same transaction that
    // produces one ordered slot delta replaces both native after-images.
    auto tx_images = co_await s.ReadPartitionFullSyncOverrides(id, 8000, 3);
    if (!tx_images.ok()) co_return tx_images.status();
    EXPECT_EQ(tx_images->records_.size(), 2u);
    EXPECT_EQ(tx_images->records_.at(0).key_, hot);
    EXPECT_EQ(tx_images->records_.at(1).key_, unseen);
    for (const auto& image : tx_images->records_)
      EXPECT_EQ(image.value_, "together");
    s.EndFullSyncSession(id);
    unsigned snapshots = 1, replacements = 0, deltas = 0, later = 0;
    for (;;) {
      auto next = co_await Source::Peek(s, token, 0);
      if (!next.ok()) co_return next.status();
      if (!*next) break;
      const auto kind = (*next)->kind_;
      if (kind == Kind::kDelta) {
        const auto& r = (*next)->records_.front();
        EXPECT_EQ(r.key_, hot);
        if (!deltas) {
          EXPECT_EQ(r.value_, "updated");
        } else {
          EXPECT_EQ((*next)->txid_, txid);
          EXPECT_EQ((*next)->records_.size(), 2u);
          EXPECT_EQ((*next)->records_.back().key_, unseen);
          EXPECT_EQ((*next)->records_.back().value_, "together");
          EXPECT_EQ(r.value_, "together");
        }
        EXPECT_LT(snapshots, keys);
        EXPECT_EQ((*next)->snapshot_limit_, 8000);
        ++deltas;
      } else if (kind == Kind::kReplacement) {
        const auto& r = (*next)->records_.front();
        EXPECT_EQ(r.key_, fresh);
        // The ACK for a stale override cannot remove its successor.
        if (!replacements) {
          EXPECT_EQ(r.value_, std::string(1024, 'm'));
          st = co_await Put(s, fresh, "newer");
          if (!st.ok()) co_return st;
        } else {
          EXPECT_EQ(r.value_, "newer");
        }
        ++replacements;
      } else if (kind == Kind::kSnapshot) {
        const auto& r = (*next)->records_.front();
        if (r.key_ == cold) {
          EXPECT_EQ(r.value_, std::string(1024, 'm'));
          ++later;
        } else {
          EXPECT_EQ(r.value_, "old");
          ++snapshots;
        }
      }
      auto read = co_await Take(s, token, kind);
      if (!read.ok()) co_return read.status();
    }
    EXPECT_EQ(snapshots, keys);
    EXPECT_EQ(replacements, 2u);
    EXPECT_EQ(deltas, 2u);
    EXPECT_EQ(later, 1u);
    st = co_await Source::Cancel(s, token);
    if (!st.ok()) co_return st;
    EXPECT_TRUE(s.BeginRdbSnapshot(93, 1).ok());
    co_return co_await s.EndRdbSnapshot(93);
  }

  Task<absl::Status> Exercise() {
    if (action_ == Action::kRolling) co_return co_await Rolling();
    if (action_ == Action::kFullFirst) co_return co_await FullFirst();
    auto& s = storage_;
    auto plan = Plan();
    auto view = View();
    const auto key = Key(8000);
    absl::Status status;
    std::uint64_t expires = 0;
    const auto tag = "{" + key + "}";
    if (action_ == Action::kScopedDrain) co_return co_await ScopedDrain();
    if (action_ == Action::kPauseDeadline) {
      status = co_await PauseDeadline();
      if (!status.ok()) co_return status;
    }
    if (action_ == Action::kCancelLockOrder) {
      status = co_await Put(s, tag + "a", "old");
      if (!status.ok()) co_return status;
    }
    const bool pressure = action_ == Action::kPressureAck ||
                          action_ == Action::kPressureNativeExec ||
                          action_ == Action::kPressureCancel ||
                          action_ == Action::kPressureTimeout;
    if (pressure) plan.log_bytes_ = 4096;
    if (action_ == Action::kPressureTimeout) plan.max_write_pause_ms_ = 100;
    std::string binary, large;
    if (action_ == Action::kLargeBaseline || action_ == Action::kOversized) {
      binary = tag + std::string(kInlineKeyMaxBytes + 100, '\0');
      large.assign(kMiB, 'f');
      large[large.size() / 2] = '\0';
      if (action_ == Action::kOversized) plan.staging_bytes_ = 64 * 1024;
      status = co_await Put(s, binary, large);
      if (!status.ok()) co_return status;
    }
    if (action_ == Action::kTransactionDuringScan) {
      for (const auto& name : {tag + "a", tag + "b"}) {
        status = co_await Put(s, name, "old");
        if (!status.ok()) co_return status;
      }
    }
    if (action_ == Action::kExpiry || action_ == Action::kDiskFull) {
      // First-write allocation and device initialization can take longer
      // than the TTL on a busy host. Warm a different slot before starting
      // the clock so the tested key has no predecessor to shield.
      status = co_await Put(s, Key(7998), "warm");
      if (!status.ok()) co_return status;
      expires = UnixTimeMillis() + 1500;
      status = co_await Put(s, key, "live-at-cut", expires);
      if (!status.ok()) co_return status;
    }
    if (action_ == Action::kInterleave) {
      plan.log_bytes_ = 4096;
      status = co_await Put(s, key, "hot-before");
      if (!status.ok()) co_return status;
      status = co_await Put(s, Key(8002), "cold-before");
      if (!status.ok()) co_return status;
    }
    if (action_ == Action::kCut) {
      status = co_await Put(s, key, "100");
      if (!status.ok()) co_return status;
      status = co_await Put(s, Key(7998), "must not be scanned");
      if (!status.ok()) co_return status;
    }
    if (action_ == Action::kConflict) {
      auto wrong = view;
      wrong.local_assignment_[0]++;
      auto bad = co_await Source::Begin(s, plan, wrong);
      EXPECT_FALSE(bad.ok());
      wrong = view;
      wrong.manifest_.reset(8191);
      bad = co_await Source::Begin(s, plan, wrong);
      EXPECT_FALSE(bad.ok());
      wrong = view;
      wrong.manifest_.reset(7999);
      wrong.owned_.reset(7999);
      bad = co_await Source::Begin(s, plan, wrong);
      EXPECT_FALSE(bad.ok());
      {
        auto get =
            BuildCommandRequest(RespCommand{.args_ = {"GET", Key(8000)}}, 0);
        if (!get.ok()) co_return get.status();
        SlotCommandGuard command;
        EXPECT_TRUE(command.Enter(*get));
        auto brief = plan;
        brief.max_write_pause_ms_ = 5;
        bad = co_await Source::Begin(s, brief, view);
        EXPECT_TRUE(absl::IsDeadlineExceeded(bad.status()));
        EXPECT_FALSE(s.SlotTransferPaused());
      }
      status = co_await bycorf::SubmitTo(
          1, [&s] { return s.BeginRdbSnapshot(80, 1); });
      if (!status.ok()) co_return status;
      bad = co_await Source::Begin(s, plan, view);
      EXPECT_FALSE(bad.ok());
      // A failed second owner must unwind the already registered first one.
      EXPECT_TRUE(s.BeginRdbSnapshot(81, 1).ok());
      status = co_await s.EndRdbSnapshot(81);
      if (!status.ok()) co_return status;
      status = co_await bycorf::SubmitTaskTo(
          1, [&s] { return s.EndRdbSnapshot(80); });
      if (!status.ok()) co_return status;
    }
    if (action_ == Action::kOverflow) plan.log_bytes_ = 32;
    if (action_ == Action::kShadowOverflow) plan.staging_bytes_ = 32;
    if (action_ == Action::kRestart) view.boot_[0]++;
    auto started = co_await Source::Begin(s, plan, view);
    if (!started.ok()) co_return started.status();
    const auto& token = started->token_;
    EXPECT_EQ(started->baseline_.size(), 192u);
    EXPECT_EQ(started->flows_, 2u);
    auto retried = co_await Source::Begin(s, plan, view);
    if (!retried.ok()) co_return retried.status();
    EXPECT_EQ(*started, *retried);
    auto stale = token;
    stale.history_[0]++;
    EXPECT_FALSE(Source::Progress(s, stale, 0).ok());
    EXPECT_FALSE(Source::Progress(s, token, 1).ok());
#if LAVIK_FAULTS_ENABLED
    if (action_ == Action::kCancelLockOrder)
      co_return co_await CancelLockOrder(token);
#endif
    const bool undo =
        action_ == Action::kCommandUndo || action_ == Action::kGroupedUndo;
    switch (action_) {
      case Action::kSlotCreditTimeout: {
        auto end = co_await Take(s, token, Kind::kSnapshotEnd);
        if (!end.ok()) co_return end.status();
        co_return co_await SlotCreditTimeout(token);
      }
      case Action::kPublisherDeadline:
      case Action::kPublisherUnblock:
      case Action::kPublisherError:
      case Action::kPublisherDisconnect:
      case Action::kGrantRace:
      case Action::kGrantedUnblock:
      case Action::kStreamUnblock:
      case Action::kFullUnblock:
      case Action::kInitialUnblock:
        co_return co_await CancelPublisherWait(token);
      default:
        break;
    }
    if (action_ == Action::kDormantCredit) {
      status = co_await DormantCredit(token);
      if (!status.ok()) co_return status;
    } else if (pressure || undo || action_ == Action::kExecRollback ||
               action_ == Action::kRestoreList) {
      auto end = co_await Take(s, token, Kind::kSnapshotEnd);
      if (!end.ok()) co_return end.status();
      if (pressure) {
        status = co_await Pressure(token);
        if (action_ == Action::kPressureTimeout ||
            action_ == Action::kPressureCancel)
          co_return status;
      } else if (undo) {
        status = co_await CommandUndo(token);
      } else if (action_ == Action::kRestoreList) {
        status = co_await RestoreList(token);
      } else {
        status = co_await ExecRollback(token);
      }
      if (!status.ok()) co_return status;
    } else if (action_ == Action::kInterleave) {
      status = co_await Interleave(token);
      if (!status.ok()) co_return status;
    } else if (action_ == Action::kCut) {
      status = co_await ConcurrentWrites(*started);
      if (!status.ok()) co_return status;
    } else if (action_ == Action::kConflict) {
      EXPECT_TRUE(s.BeginFullSyncSession(50).ok());
      s.EndFullSyncSession(50);
      EXPECT_FALSE(s.BeginRdbSnapshot(51, 1).ok());
      auto db = co_await s.FlushDbDetach(0);
      EXPECT_FALSE(db.ok());
      auto full = co_await s.BeginReplicaFullSync(52);
      EXPECT_FALSE(full.ok());
      auto catalog = co_await s.CommitFunctionCatalog("conflicting");
      EXPECT_FALSE(catalog.ok());
      auto snapshot = co_await s.EndRdbSnapshot(token.generation_);
      EXPECT_FALSE(snapshot.ok());
      EXPECT_TRUE(Source::Progress(s, token, 0).ok());
    } else if (action_ == Action::kOverflow || action_ == Action::kGrouped ||
               action_ == Action::kShadowOverflow) {
      const auto value =
          std::string(action_ == Action::kGrouped ? kMiB : 96, 'v');
      status = co_await Put(s, key, value);
      if (!status.ok()) co_return status;
      auto actual = co_await s.Get(0, key);
      if (!actual.ok()) co_return actual.status();
      EXPECT_EQ(actual->value_bytes().size(), value.size());
      if (action_ == Action::kGrouped) {
        auto frame = co_await Take(s, token, Kind::kDelta);
        if (!frame.ok()) co_return frame.status();
        EXPECT_TRUE((*frame)->records_.at(0).value_ == value);
        auto end = co_await Take(s, token, Kind::kSnapshotEnd);
        if (!end.ok()) co_return end.status();
        co_return co_await Source::Cancel(s, token);
      }
      auto p = Source::Progress(s, token, 0);
      EXPECT_FALSE(p.ok());
      EXPECT_TRUE(absl::IsResourceExhausted(p.status()));
      auto peer = co_await bycorf::SubmitTo(
          1, [&s, &token] { return Source::Progress(s, token, 1).status(); });
      EXPECT_EQ(peer, p.status());
      co_return co_await Source::Cancel(s, token);
    } else if (action_ == Action::kCrash) {
      status = co_await Put(s, key, "durable");
      if (!status.ok()) co_return status;
      DurabilityFrontier frontier{"test", {1, 1}};
      status = co_await s.MakeDurable(frontier, {});
      if (!status.ok()) co_return status;
      std::_Exit(86);
    } else if (action_ == Action::kRestart) {
      auto previous = token;
      previous.boot_[0]--;
      EXPECT_FALSE(Source::Ack(s, previous, 0, 1).ok());
      auto old = co_await Take(s, token, Kind::kSnapshot);
      if (!old.ok()) co_return old.status();
      EXPECT_EQ((*old)->records_.at(0).value_, "durable");
    } else if (action_ == Action::kOwners) {
      auto peer = [&s, &token]() -> Task<absl::Status> {
        const auto key = Key(8001);
        auto written = co_await Put(s, key, "worker-one");
        if (!written.ok()) co_return written;
        auto frame = co_await Take(s, token, Kind::kDelta, 1);
        if (!frame.ok()) co_return frame.status();
        EXPECT_EQ((*frame)->records_.at(0).value_, "worker-one");
        auto end = co_await Take(s, token, Kind::kSnapshotEnd, 1);
        if (!end.ok()) co_return end.status();
        co_return absl::OkStatus();
      };
      status = co_await bycorf::SubmitTaskTo(1, peer);
      if (!status.ok()) co_return status;
      auto end = co_await Take(s, token, Kind::kSnapshotEnd);
      if (!end.ok()) co_return end.status();
    } else if (action_ == Action::kLargeBaseline) {
      const auto after = std::string("a\0b", 3);
      status = co_await Put(s, binary, after);
      if (!status.ok()) co_return status;
      auto image = co_await Take(s, token, Kind::kSnapshot);
      if (!image.ok()) co_return image.status();
      const auto& v = (*image)->records_.at(0);
      EXPECT_EQ(v.key_, binary);
      EXPECT_EQ(v.value_.size(), large.size());
      EXPECT_TRUE(v.value_ == large);
      auto delta = co_await Take(s, token, Kind::kDelta);
      if (!delta.ok()) co_return delta.status();
      EXPECT_EQ((*delta)->records_.at(0).key_, binary);
      EXPECT_EQ((*delta)->records_.at(0).value_, after);
      auto end = co_await Take(s, token, Kind::kSnapshotEnd);
      if (!end.ok()) co_return end.status();
    } else if (action_ == Action::kOversized) {
      auto image = co_await Source::Peek(s, token, 0);
      EXPECT_TRUE(absl::IsResourceExhausted(image.status())) << image.status();
      EXPECT_FALSE(Source::Progress(s, token, 0).ok());
      status = co_await Source::Cancel(s, token);
      if (!status.ok()) co_return status;
      auto current = co_await s.Get(0, binary);
      if (!current.ok()) co_return current.status();
      EXPECT_EQ(current->value_bytes().size(), large.size());
      co_return absl::OkStatus();
    } else if (action_ == Action::kTransactionDuringScan) {
      status = co_await Transaction(token, false);
      if (!status.ok()) co_return status;
    } else if (action_ == Action::kTransaction) {
      auto end = co_await Take(s, token, Kind::kSnapshotEnd);
      if (!end.ok()) co_return end.status();
      status = co_await Transaction(token, false);
      if (!status.ok()) co_return status;
      status = co_await Transaction(token, true);
      if (!status.ok()) co_return status;
    } else if (action_ == Action::kExpiry || action_ == Action::kDiskFull) {
      if (started->time_ms_ >= expires)
        co_return absl::DeadlineExceededError(
            "key expired before the test cut");
      while (UnixTimeMillis() <= expires) {
        status = co_await bycorf::SleepFor(*bycorf::ThisWorker().self_, 5ms);
        if (!status.ok()) co_return status;
      }
      status = co_await ExpirationAuthorityTestPeer::Expire(
          s, key, started->baseline_.front(), expires,
          action_ == Action::kDiskFull);
      if (!status.ok()) co_return status;
      auto old = co_await Take(s, token, Kind::kSnapshot);
      if (!old.ok()) co_return old.status();
      EXPECT_EQ((*old)->records_.at(0).value_, "live-at-cut");
      EXPECT_EQ((*old)->records_.at(0).expire_at_ms_, expires);
      auto tomb = co_await Take(s, token, Kind::kDelta);
      if (!tomb.ok()) co_return tomb.status();
      EXPECT_EQ((*tomb)->records_.at(0).kind_, SnapshotRecord::Kind::kDelete);
      EXPECT_EQ((*tomb)->records_.at(0).key_, key);
      auto end = co_await Take(s, token, Kind::kSnapshotEnd);
      if (!end.ok()) co_return end.status();
    } else if (action_ == Action::kCancel) {
      auto held = co_await Source::Peek(s, token, 0);
      if (!held.ok()) co_return held.status();
      const auto number = (*held)->number_;
      status = co_await Source::Cancel(s, token);
      if (!status.ok()) co_return status;
      status = co_await Source::Cancel(s, token);
      if (!status.ok()) co_return status;
      auto late = co_await Source::Begin(s, plan, view);
      EXPECT_FALSE(late.ok());
      ++plan.claim_.id_.resize_seq_;
      ++plan.claim_.id_.claim_index_;
      ++plan.claim_.id_.operation_id_[0];
      auto next = co_await Source::Begin(s, plan, view);
      if (!next.ok()) co_return next.status();
      EXPECT_FALSE(Source::Ack(s, token, 0, number).ok());
      status = co_await Source::Cancel(s, token);
      EXPECT_FALSE(status.ok());
      EXPECT_TRUE(Source::Progress(s, next->token_, 0).ok());
      co_return co_await Source::Cancel(s, next->token_);
    }
    auto p = Source::Progress(s, token, 0);
    if (!p.ok()) co_return p.status();
    EXPECT_EQ(p->retained_bytes_, 0);
    EXPECT_EQ(p->pending_transactions_, 0);
    EXPECT_EQ(p->produced_position_, p->acknowledged_position_);
    status = co_await Source::Cancel(s, token);
    if (!status.ok()) co_return status;
    EXPECT_FALSE(Source::Progress(s, token, 0).ok());
    EXPECT_TRUE(s.BeginRdbSnapshot(82, 1).ok());
    co_return co_await s.EndRdbSnapshot(82);
  }

  StorageEngine& storage_;
  Action action_;
  std::atomic<unsigned> ready_{0};
  std::atomic<bool> finished_{false};
  absl::Status result_ = absl::UnknownError("service did not run");
};

void RunChild(const std::vector<std::string>& files, Action action) {
  unsetenv("LAVIK_CRASH_POINT");
  SetServerInfo("127.0.0.1", 0, 2, "");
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
  InitStorage(&storage, nullptr);
  auto prepared = storage.Prepare(2);
  if (!prepared.ok()) std::cerr << prepared << std::endl;
  ASSERT_TRUE(prepared.ok()) << prepared;
  CaptureService service(storage, action);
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

class SlotCaptureTest : public testing::Test {
 protected:
  void SetUp() override {
    for (int dev = 0; dev < 2; ++dev) {
      std::string path =
          test::TestDataPath("slot-capture-" + std::to_string(getpid()) + "-" +
                             std::to_string(dev) + ".data");
      auto fd = open(path.c_str(), O_CREAT | O_EXCL | O_RDWR, 0600);
      ASSERT_GE(fd, 0);
      files_.push_back(path);
      auto result = ftruncate(fd, 256 * kMiB);
      close(fd);
      ASSERT_EQ(result, 0);
    }
  }
  void TearDown() override {
    for (const auto& path : files_) {
      unlink(path.c_str());
      unlink((path + ".hold").c_str());
    }
  }

  void Boot(Action action) {
    SCOPED_TRACE(std::to_string(static_cast<int>(action)));
    // Each cold start needs its own Bycorf workers and TxRuntime.
    ASSERT_EXIT(
        {
          alarm(25);
          if (action == Action::kCancelLockOrder)
            setenv("LAVIK_FUNCTION_CATALOG_BEFORE_STAGE_HOLD_FILE",
                   (files_.front() + ".hold").c_str(), 1);
          RunChild(files_, action);
          if (testing::Test::HasFailure()) {
            const auto* result =
                testing::UnitTest::GetInstance()->current_test_info()->result();
            for (int i = 0; i < result->total_part_count(); ++i)
              std::cerr << result->GetTestPartResult(i) << std::endl;
          }
          std::_Exit(testing::Test::HasFailure() ? 1 : 0);
        },
        testing::ExitedWithCode(action == Action::kCrash ? 86 : 0), "");
  }
  std::vector<std::string> files_;
};

#if LAVIK_FAULTS_ENABLED
TEST_F(SlotCaptureTest, CancelLetsExecReleaseSnapshotKey) {
  auto fd =
      open((files_.front() + ".hold").c_str(), O_CREAT | O_EXCL | O_RDWR, 0600);
  ASSERT_GE(fd, 0);
  close(fd);
  Boot(Action::kCancelLockOrder);
}
#endif
TEST_F(SlotCaptureTest, RestoreListCapturesOneImageAndKeepsExecPrefix) {
  Boot(Action::kRestoreList);
}
TEST_F(SlotCaptureTest, FailedExecChildRetainsEarlierSet) {
  Boot(Action::kExecRollback);
}
TEST_F(SlotCaptureTest, PartialCommandRollbackReleasesOnlyItsBytes) {
  Boot(Action::kCommandUndo);
}
TEST_F(SlotCaptureTest, PartialCommandRollbackRestoresGroupedPrefix) {
  Boot(Action::kGroupedUndo);
}
TEST_F(SlotCaptureTest, InitialCutOnlyDrainsSelectedSlotsAcrossWorkers) {
  Boot(Action::kScopedDrain);
}
TEST_F(SlotCaptureTest, PauseDeadlineReopensGatesBeforeBlockerReleases) {
  Boot(Action::kPauseDeadline);
}
TEST_F(SlotCaptureTest, PressureWaitsForAckWithoutBlockingOtherSlots) {
  Boot(Action::kPressureAck);
}
TEST_F(SlotCaptureTest, BlockingPopReleasesCreditBeforeSleep) {
  Boot(Action::kDormantCredit);
}
TEST_F(SlotCaptureTest, BlockingPopDeadlineCancelsPublisherWait) {
  Boot(Action::kPublisherDeadline);
}
TEST_F(SlotCaptureTest, ClientUnblockTimeoutCancelsPublisherWait) {
  Boot(Action::kPublisherUnblock);
}
TEST_F(SlotCaptureTest, ClientUnblockErrorCancelsPublisherWait) {
  Boot(Action::kPublisherError);
}
TEST_F(SlotCaptureTest, DisconnectCancelsPublisherWait) {
  Boot(Action::kPublisherDisconnect);
}
TEST_F(SlotCaptureTest, UnblockRacingPublisherReadinessPreservesItem) {
  Boot(Action::kGrantRace);
}
TEST_F(SlotCaptureTest, UnblockAfterPublisherGrantReturnsAllTokens) {
  Boot(Action::kGrantedUnblock);
}
TEST_F(SlotCaptureTest, StreamUnblockPreservesGroupCursor) {
  Boot(Action::kStreamUnblock);
}
TEST_F(SlotCaptureTest, UnblockCancelsFullPublisherWait) {
  Boot(Action::kFullUnblock);
}
TEST_F(SlotCaptureTest, UnblockBeforeFirstKeyAttemptPreservesItem) {
  Boot(Action::kInitialUnblock);
}
TEST_F(SlotCaptureTest, BlockingTimeoutLeavesMigrationActive) {
  Boot(Action::kSlotCreditTimeout);
}
TEST_F(SlotCaptureTest, PressureBeforeExecLeavesNativePublisherAvailable) {
  Boot(Action::kPressureNativeExec);
}
TEST_F(SlotCaptureTest, PressureTimeoutPreservesClientWrite) {
  Boot(Action::kPressureTimeout);
}
TEST_F(SlotCaptureTest, PressureCancellationPreservesClientWrite) {
  Boot(Action::kPressureCancel);
}
TEST_F(SlotCaptureTest, OverwriteDeleteRecreateAndUnrelatedGap) {
  Boot(Action::kCut);
}
TEST_F(SlotCaptureTest, CommitIsOneFrameRollbackIsInvisible) {
  Boot(Action::kTransaction);
}
TEST_F(SlotCaptureTest, CancellingSlotScanPreservesNativeFullPinAndTail) {
  Boot(Action::kFullFirst);
}
TEST_F(SlotCaptureTest, RollingSnapshotCoalescesAndTailsInsideOneSlot) {
  Boot(Action::kRolling);
}
TEST_F(SlotCaptureTest, HotSlotReleasesCreditBeforeColdSnapshotCompletes) {
  Boot(Action::kInterleave);
}
TEST_F(SlotCaptureTest, TransactionSpansTheSnapshotCursor) {
  Boot(Action::kTransactionDuringScan);
}
TEST_F(SlotCaptureTest, BinaryLongKeyAndLargePreCutString) {
  Boot(Action::kLargeBaseline);
}
TEST_F(SlotCaptureTest, OversizedBaselineReleasesThePinnedString) {
  Boot(Action::kOversized);
}
TEST_F(SlotCaptureTest, EmptyAndNonemptyOwnersAdvanceSeparately) {
  Boot(Action::kOwners);
}
TEST_F(SlotCaptureTest, ConflictsUnwindAnIncompleteCut) {
  Boot(Action::kConflict);
}
TEST_F(SlotCaptureTest, OverflowStopsAllFlowsButAllowsClientWrite) {
  Boot(Action::kOverflow);
}
TEST_F(SlotCaptureTest, AbsoluteExpiryKeepsTheCutAndPublishesADelete) {
  Boot(Action::kExpiry);
}
#if LAVIK_FAULTS_ENABLED
TEST_F(SlotCaptureTest, DiskFullExpiryStillPreservesTheBeforeImage) {
  Boot(Action::kDiskFull);
}
#endif
TEST_F(SlotCaptureTest, ShadowBudgetCannotBlockAClientWrite) {
  Boot(Action::kShadowOverflow);
}
TEST_F(SlotCaptureTest, OldAcksCannotConsumeANewCut) { Boot(Action::kCancel); }
TEST_F(SlotCaptureTest, RestartRequiresFreshBaseline) {
  Boot(Action::kCrash);
  Boot(Action::kRestart);
}
TEST_F(SlotCaptureTest, GroupedRootsNeverEscapeAsLogicalRecords) {
  Boot(Action::kGrouped);
}
}  // namespace
}  // namespace lavik::storage
