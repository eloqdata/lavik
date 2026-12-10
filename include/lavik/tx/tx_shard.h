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

#pragma once
#include <array>
#include <atomic>
#include <cassert>
#include <coroutine>
#include <cstdint>
#include <deque>
#include <memory>
#include <span>
#include <utility>

#include "absl/container/flat_hash_map.h"
#include "absl/container/inlined_vector.h"
#include "bycorf/runtime/sync.h"
#include "lavik/latency_diagnostics.h"
#include "lavik/storage/format.h"
#include "lavik/tx/intent_lock.h"
#include "lavik/tx/tx_queue.h"

namespace bycorf {
class Worker;
}  // namespace bycorf

namespace lavik::tx {

// Per-worker transaction scheduling context: the VLL lock tables (one per
// logical DB), the txid-ordered queue, and the poll loop that starts the
// queue head once it is hold-compatible. All state is single-threaded on the
// owning worker. Storage admission hooks close atomic index reader stripes
// for each intent; drain notifications return here to resume eligible work.
// TxRuntime::next_txid is touched only by contended or multi-shard
// acquisitions.
class TxShard {
 public:
  class Awaiter;

  // RAII over an acquired key set: releases holds and intents and re-polls
  // the queue on destruction. Owns its copy of the key refs.
  class Guard {
   public:
    Guard() = default;
    Guard(TxShard* shard, std::span<const KeyRef> keys)
        : shard_(shard), keys_(keys.begin(), keys.end()) {}

    Guard(const Guard&) = delete;
    Guard& operator=(const Guard&) = delete;

    Guard(Guard&& other) noexcept
        : shard_(std::exchange(other.shard_, nullptr)),
          keys_(std::move(other.keys_)) {}

    Guard& operator=(Guard&& other) noexcept {
      if (this != &other) {
        Reset();
        shard_ = std::exchange(other.shard_, nullptr);
        keys_ = std::move(other.keys_);
      }
      return *this;
    }

    ~Guard() { Reset(); }

    void Reset() noexcept {
      if (shard_ != nullptr) {
        TxShard* shard = std::exchange(shard_, nullptr);
        shard->Release(keys_);
      }
    }

   private:
    TxShard* shard_ = nullptr;
    absl::InlinedVector<KeyRef, 2> keys_;
  };

  // Awaitable acquisition of a key set on this shard. Fast path: all intents
  // granted at record time -> acquire holds and continue without suspending,
  // never touching the global txid counter. Contended path: keep the recorded
  // intents (they block later barging), draw a txid, enqueue, suspend until
  // Poll starts us as the hold-compatible head.
  class Awaiter {
   public:
    Awaiter(TxShard* shard, std::span<const KeyRef> keys)
        : shard_(shard), keys_(keys) {}

    // Single-key form; the ref is stored inline so callers can pass
    // temporaries.
    Awaiter(TxShard* shard, KeyRef key)
        : shard_(shard), inline_key_(key), keys_(&inline_key_, 1) {}

    Awaiter(const Awaiter&) = delete;
    Awaiter& operator=(const Awaiter&) = delete;

    ~Awaiter() {
      if (!owns_intents_) return;
      // Cancellation may destroy the frame while readers still block its
      // queue entry, or after Poll granted holds but before it resumed.
      if (granted_ || waiter_.holds_acquired_) {
        shard_->Release(keys_);
      } else {
        if (waiter_.txid_ != 0) shard_->queue_.Remove(&waiter_);
        shard_->ReleaseIntents(keys_);
        // Removing a conflicting intent can unblock compatible successors
        // even while another holder is suspended on IO.
        shard_->Poll();
      }
    }

    bool await_ready() {
      owns_intents_ = true;
      granted_ = shard_->TryFastPath(keys_);
      return granted_;
    }

    void await_suspend(std::coroutine_handle<> handle) {
      wait_.Begin(LatencyResource::kKeyLock);
      waiter_.txid_ = shard_->AllocateTxid();
      waiter_.keys_ = keys_;
      waiter_.resume_ = handle;
      shard_->Enqueue(&waiter_);
    }

    Guard await_resume() noexcept {
      wait_.End();
      owns_intents_ = false;
      return Guard(shard_, keys_);
    }

   private:
    TxShard* shard_;
    KeyRef inline_key_{};
    std::span<const KeyRef> keys_;
    TxWaiter waiter_;
    LatencyWait wait_;
    bool granted_ = false;
    bool owns_intents_ = false;
  };

  // Owner-local hooks bind storage reader admission to the full intent
  // lifetime.
  struct ReadAdmission {
    void* context_ = nullptr;
    void (*close_)(void*, const KeyRef&) = nullptr;
    void (*open_)(void*, const KeyRef&) = nullptr;
    bool (*ready_)(void*, const KeyRef&) = nullptr;
  };
  void BindReadAdmission(ReadAdmission admission) { admission_ = admission; }
  TxShard() = default;
  TxShard(const TxShard&) = delete;
  TxShard& operator=(const TxShard&) = delete;

  // Bind to the owning worker; queued resumptions go through
  // worker.Enqueue. Unbound (tests only) resumes inline from Poll.
  void Bind(bycorf::Worker& worker) noexcept { worker_ = &worker; }
  void BindTxidCounter(std::atomic<std::uint64_t>* counter) noexcept {
    next_txid_ = counter;
  }

  // The caller must keep the KeyRef storage alive across the co_await; the
  // set must be duplicate-free per (db, fp).
  Awaiter AcquireKeys(std::span<const KeyRef> keys) {
    return Awaiter(this, keys);
  }
  Awaiter AcquireKey(std::uint8_t db_id, LockFp fp, LockMode mode,
                     std::uint16_t slot = storage::kLogicalStorageShards) {
    assert(db_id < storage::kLogicalDatabaseCount);
    return Awaiter(this, KeyRef{fp, mode, db_id, slot});
  }

  bool CanReadOptimistically(std::uint8_t db_id) const noexcept {
    assert(db_id < storage::kLogicalDatabaseCount);
    // Optimistic GETs do not register themselves, so a read-only workload
    // keeps this table empty. Any writer or already locked operation makes it
    // nonempty and conservatively restores the original shared-lock path.
    return locks_[db_id].size() == 0;
  }

  // Arms one hop of a scheduled multi-shard transaction and drives it. An
  // entry whose intents were granted at schedule time can bypass unrelated
  // ordered queue entries; contended entries still wait at the queue head.
  void ArmTransaction(TxWaiter* waiter, bool bypass_ordered_queue);

  // Starts ready conflict-free transaction hops, then the ordered queue head
  // while it is hold-compatible. Called after every release and by the queue
  // machinery; safe to call at any time.
  void Poll();
  // Last-reader messages are hints. Only Poll decides which transactions run.
  void ReadersDrained() {
    if (worker_) reader_progress_.NotifyAll(*worker_);
    Poll();
  }
  auto WaitForReaders() { return reader_progress_.Wait(); }

  // Shard-local WATCH registrations (push model): every real keyspace
  // modification marks the watchers of that fingerprint; EXEC checks its own
  // connection's entries after taking its locks. Marks are sticky until the
  // entry is removed (UNWATCH / DISCARD / EXEC / connection close). The
  // liveness snapshot lives with the connection, not here: this entry is
  // per (db, fingerprint), and two of a connection's watched keys may share
  // a fingerprint — one snapshot slot would make the second key's passive
  // expiration invisible.
  void Watch(std::uint8_t db_id, LockFp fp, std::uint64_t conn_id) {
    auto& entries = watches_[db_id][fp];
    for (const WatchEntry& entry : entries) {
      if (entry.conn_id_ == conn_id) {
        return;  // already registered; the existing marks stay
      }
    }
    entries.push_back(WatchEntry{conn_id, false});
  }

  void MarkWatched(std::uint8_t db_id, LockFp fp) {
    auto& table = watches_[db_id];
    if (table.empty()) {
      return;
    }
    auto it = table.find(fp);
    if (it == table.end()) {
      return;
    }
    for (WatchEntry& entry : it->second) {
      entry.dirty_ = true;
    }
  }

  void MarkAllWatched(std::uint8_t db_id) {
    for (auto& [fp, entries] : watches_[db_id]) {
      for (WatchEntry& entry : entries) {
        entry.dirty_ = true;
      }
    }
  }

  // True when the connection's registration exists and no write has marked
  // it. The caller pairs this with its own liveness comparison (passive
  // expiration invalidates like a write, mirroring Redis).
  bool WatchClean(std::uint8_t db_id, LockFp fp, std::uint64_t conn_id) const {
    auto it = watches_[db_id].find(fp);
    if (it == watches_[db_id].end()) {
      return false;
    }
    for (const WatchEntry& entry : it->second) {
      if (entry.conn_id_ == conn_id) {
        return !entry.dirty_;
      }
    }
    return false;
  }

  void Unwatch(std::uint8_t db_id, LockFp fp, std::uint64_t conn_id) {
    auto& table = watches_[db_id];
    auto it = table.find(fp);
    if (it == table.end()) {
      return;
    }
    auto& entries = it->second;
    for (std::size_t i = 0; i < entries.size(); ++i) {
      if (entries[i].conn_id_ == conn_id) {
        entries[i] = entries.back();
        entries.pop_back();
        break;
      }
    }
    if (entries.empty()) {
      table.erase(it);
    }
  }

  // Key-set lock operations dispatch each ref to its database's table, so a
  // single set (and therefore a single transaction) may span databases.
  bool AcquireIntents(std::span<const KeyRef> keys) {
    bool granted = true;
    for (const KeyRef& key : keys) {
      if (admission_.close_) admission_.close_(admission_.context_, key);
      granted &= locks_[key.db_].AcquireIntent(key.fp_, key.mode_);
    }
    return granted;
  }
  void ReleaseIntents(std::span<const KeyRef> keys) {
    for (const KeyRef& key : keys) {
      locks_[key.db_].ReleaseIntent(key.fp_, key.mode_);
      if (admission_.open_) admission_.open_(admission_.context_, key);
    }
  }
  bool CanHoldAll(std::span<const KeyRef> keys) const {
    for (const KeyRef& key : keys) {
      if ((admission_.ready_ && !admission_.ready_(admission_.context_, key)) ||
          !locks_[key.db_].CanHold(key.fp_, key.mode_)) {
        return false;
      }
    }
    return true;
  }
  void AcquireHolds(std::span<const KeyRef> keys) {
    for (const KeyRef& key : keys) {
      locks_[key.db_].AcquireHold(key.fp_, key.mode_);
    }
  }
  void ReleaseHolds(std::span<const KeyRef> keys) {
    for (const KeyRef& key : keys) {
      locks_[key.db_].ReleaseHold(key.fp_, key.mode_);
    }
  }

  LockTable& locks(std::uint8_t db_id) { return locks_[db_id]; }
  TxQueue& queue() noexcept { return queue_; }
  bycorf::Worker* worker() const noexcept { return worker_; }
  std::uint64_t committed_txid() const noexcept { return committed_txid_; }
  void PublishCommitted(std::uint64_t txid) noexcept {
    committed_txid_ = std::max(committed_txid_, txid);
  }
  std::uint64_t fastpath_runs() const noexcept { return fastpath_runs_; }
  std::uint64_t queued_runs() const noexcept { return queued_runs_; }

 private:
  friend class Awaiter;
  ReadAdmission admission_;
  bycorf::AsyncNotification reader_progress_;

  bool TryFastPath(std::span<const KeyRef> keys) {
    if (keys.size() == 1) {
      const KeyRef& key = keys.front();
      if (admission_.close_) admission_.close_(admission_.context_, key);
      // A reader drain uses the existing intent/queue path without installing
      // a hold early. Schedule-time intent compatibility remains unchanged.
      const bool readers_ready =
          !admission_.ready_ || admission_.ready_(admission_.context_, key);
      const bool granted =
          readers_ready
              ? locks_[key.db_].AcquireIntentAndHoldIfGranted(key.fp_,
                                                              key.mode_)
              : (locks_[key.db_].AcquireIntent(key.fp_, key.mode_), false);
      if (granted) {
        ++fastpath_runs_;
      }
      return granted;
    }
    // Intents are recorded even when not granted: they block later barging
    // while this acquisition waits in the queue.
    if (!AcquireIntents(keys) || !CanHoldAll(keys)) {
      return false;
    }
    // Granted => sole/compatible intent owner => (holds ⊆ intents) no
    // conflicting hold can exist.
    AcquireHolds(keys);
    ++fastpath_runs_;
    return true;
  }

  std::uint64_t AllocateTxid() {
    assert(next_txid_ != nullptr);
    return next_txid_->fetch_add(1, std::memory_order_relaxed);
  }

  void Enqueue(TxWaiter* waiter) { queue_.Insert(waiter); }

  void EnqueueBypassReady(TxWaiter* waiter);
  TxWaiter* PopBypassReady() noexcept;

  void Release(std::span<const KeyRef> keys) {
    if (keys.size() == 1) {
      const KeyRef& key = keys.front();
      locks_[key.db_].ReleaseHoldAndIntent(key.fp_, key.mode_);
      if (admission_.open_) admission_.open_(admission_.context_, key);
      Poll();
      return;
    }
    ReleaseHolds(keys);
    ReleaseIntents(keys);
    Poll();
  }

  struct WatchEntry {
    std::uint64_t conn_id_ = 0;
    bool dirty_ = false;
  };

  std::array<LockTable, storage::kLogicalDatabaseCount> locks_;
  std::array<absl::flat_hash_map<LockFp, absl::InlinedVector<WatchEntry, 1>,
                                 LockFpIdentityHash>,
             storage::kLogicalDatabaseCount>
      watches_;
  TxQueue queue_;
  std::uint64_t committed_txid_ = 0;
  bool polling_ = false;
  bycorf::Worker* worker_ = nullptr;
  std::atomic<std::uint64_t>* next_txid_ = nullptr;
  std::uint64_t fastpath_runs_ = 0;
  std::uint64_t queued_runs_ = 0;
  // Only conflict-free multi-shard hops enter this owner-local ready queue.
  // Plain and single-shard acquisition never touches it.
  std::deque<TxWaiter*> bypass_ready_;
};

// Process-wide transaction runtime: one TxShard per worker plus the global
// txid counter — the only cross-thread atomic, off the uncontended path.
class TxRuntime {
 public:
  static void Create(unsigned worker_count);
  // Release the process binding after all data workers have finalized.
  static void Destroy();
  static TxRuntime* Get() noexcept;

  TxShard& shard(unsigned worker_id) {
    assert(worker_id < shards_.size());
    return *shards_[worker_id];
  }
  unsigned shard_count() const noexcept {
    return static_cast<unsigned>(shards_.size());
  }

  std::atomic<std::uint64_t> next_txid_{1};
  // Multi-shard schedule rounds that failed the reorder rule and retried
  // with a fresh txid.
  std::atomic<std::uint64_t> schedule_retries_{0};

 private:
  std::vector<std::unique_ptr<TxShard>> shards_;
};

// The TxShard owned by the calling worker thread.
TxShard& CurrentTxShard();

}  // namespace lavik::tx
