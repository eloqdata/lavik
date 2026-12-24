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

#include <atomic>
#include <cassert>
#include <coroutine>
#include <cstdint>
#include <optional>
#include <span>
#include <vector>

#include "absl/container/inlined_vector.h"
#include "absl/status/statusor.h"
#include "bycorf/runtime/cross_core.h"
#include "bycorf/runtime/task.h"
#include "lavik/latency_stage.h"
#include "lavik/storage/format.h"
#include "lavik/tx/fingerprint.h"
#include "lavik/tx/tx_queue.h"
#include "lavik/tx/tx_shard.h"

namespace lavik::tx {

// One key of a transaction: the full digest for engine access, the
// fingerprint, database, and mode for locking, and the argument index it
// came from so shard callbacks can find paired values and reply slots.
struct TxKey {
  storage::Digest digest_;
  LockFp fp_ = 0;
  std::uint32_t arg_index_ = 0;
  LockMode mode_ = LockMode::kShared;
  std::uint8_t db_ = 0;
  std::uint16_t slot_ = storage::kLogicalStorageShards;
};

// The per-shard view handed to a shard callback: this shard's keys in
// argument order, duplicates included (locking is deduplicated separately).
struct ShardSlice {
  std::span<const TxKey> keys_;
  // Transaction::NowMs, for the expiry decisions of this callback.
  std::uint64_t now_ms_ = 0;
};

// Shard callbacks are plain function pointers with a caller-owned context so
// the hot path never heap-allocates a closure. They run on the owning shard
// with all of the transaction's holds acquired and may suspend on disk I/O.
using ShardCallback = bycorf::Task<absl::Status> (*)(void* ctx,
                                                     const ShardSlice& slice);

// Runs once on every participating shard after this transaction has acquired
// its holds and before its first shard callback. The hook must not suspend.
using ShardEntryHook = void (*)(void* ctx, unsigned shard_id);

// Optional pre-callback validation hook (cluster authority
// re-check). Runs on the owner shard immediately before every shard callback —
// after every scheduling/arming suspension — so an admission captured before
// a fence cannot mutate afterwards. A non-ok result aborts this shard's
// callback and becomes that shard's status; other shards decide independently.
// The hook must not suspend and must tolerate running once per hop. An unset
// hook costs one branch per callback and changes nothing for read-only or
// hookless transactions.
using ShardValidator = absl::Status (*)(void* ctx, unsigned shard_id);

// A multi-key transaction, embedded in the coordinator coroutine's frame.
//
// Lifecycle: Begin -> AddKey... -> Seal -> [Schedule ->] Execute(release).
// Single-shard transactions skip Schedule entirely: Execute hops to the owner
// and takes a fast-path key-set guard there, never touching the global txid
// counter. A non-releasing hop retains that guard on the owner until the final
// releasing hop. Multi-shard transactions draw a txid, run a schedule
// round on every shard (recording lock intents and taking a txid-ordered
// queue position; the reorder rule may fail the round, which cancels and
// retries with a fresh txid), then execute hops: each hop arms every shard
// and waits on a barrier until every shard ran its slice.
//
// Lifetime rule: the coordinator awaits a barrier after every round it
// starts, and a shard's barrier decrement is its last access to this object,
// so the frame-embedded transaction cannot dangle.
class Transaction {
 public:
  // The caller joins every round before destruction; the trace is a borrowed
  // foreground context and is never retained by a queue after that join.
  // A nonzero now_ms is the time of the caller's command.
  explicit Transaction(OnlineLatencyTrace* diagnostics = nullptr,
                       std::uint64_t now_ms = 0)
      : diagnostics_(diagnostics), now_ms_(now_ms) {}
  Transaction(const Transaction&) = delete;
  Transaction& operator=(const Transaction&) = delete;

  // Owner is the key's home worker (StorageEngine::OwnerForKey).
  void AddKey(unsigned owner, std::uint8_t db, const storage::Digest& digest,
              std::uint32_t arg_index, LockMode mode,
              std::uint16_t slot = storage::kLogicalStorageShards);

  // Groups keys by shard and builds each shard's duplicate-free lock set (see
  // LockSetBuilder). No keys may be added afterwards (spans into the internal
  // vectors are handed out).
  void Seal();

  bool single_shard() const { return shards_.size() == 1; }
  std::size_t shard_count() const { return shards_.size(); }

  std::vector<unsigned> shard_ids() const;

  void SetShardEntryHook(ShardEntryHook hook, void* ctx) noexcept {
    entry_hook_ = hook;
    entry_hook_ctx_ = ctx;
  }

  // Installs (or clears, with nullptr) the per-shard pre-callback validator.
  // Callers that run several Execute hops should clear the validator before
  // non-mutating finish/publish hops so a fence landing after the last
  // mutation cannot turn an already-committed transaction into an error.
  void SetShardValidator(ShardValidator validator, void* ctx) noexcept {
    validator_ = validator;
    validator_ctx_ = ctx;
  }

  // Multi-shard only; no-op for single-shard transactions.
  bycorf::Task<absl::Status> Schedule();

  // Runs `cb` on every shard's slice. `release` drops all locks and queue
  // positions once the hop completes. Single-shard calls retain one owner-
  // local no-txid guard across non-releasing hops.
  bycorf::Task<absl::Status> Execute(ShardCallback cb, void* ctx, bool release);

  // Final no-op hop that releases every shard's locks and queue position.
  bycorf::Task<absl::Status> Release();

  bool releasing() const { return releasing_; }

  // One Unix time in milliseconds for every expiry decision of this
  // transaction, so that all its shards and hops agree on which keys exist.
  // The first shard that holds its keys reads the clock.
  std::uint64_t NowMs() noexcept;

  // Shard-side entry points (shard thread only).
  bycorf::Task<absl::Status> InvokeCallback(std::uint16_t shard_slot);
  void CompleteShardRound();
  void SetShardStatus(std::uint16_t shard_slot, absl::Status status);

 private:
  enum class Phase : std::uint8_t { kSchedule, kCancel, kArm };

  struct ShardData;

  struct ShardMsg : bycorf::RemoteWork {
    ShardData* sd_ = nullptr;
  };

  struct ShardData {
    ShardMsg msg_;
    Transaction* tx_ = nullptr;
    TxWaiter node_;
    absl::Status status_;
    std::uint16_t shard_id_ = 0;
    std::uint32_t key_begin_ = 0;
    std::uint32_t key_count_ = 0;
    std::uint32_t lock_begin_ = 0;
    std::uint32_t lock_count_ = 0;
    Phase phase_ = Phase::kSchedule;
    bool schedule_failed_ = false;
    bool granted_ = false;
    bool entry_hook_invoked_ = false;
    // Owner-only clock: arming to actual hold eligibility, before callback CPU.
    std::uint64_t key_wait_start_ns_ = 0;
  };

  struct RoundAwaiter {
    Transaction* tx_;
    Phase phase_;

    bool await_ready() const noexcept { return tx_->RoundTargets(phase_) == 0; }
    void await_suspend(std::coroutine_handle<> handle);
    void await_resume() const noexcept {}
  };

  friend struct RoundAwaiter;
  friend void StartTransactionHop(TxShard& shard, TxWaiter* node);

  std::uint32_t RoundTargets(Phase phase) const;
  bool InRound(const ShardData& sd, Phase phase) const;
  static void ShardPhaseEntry(bycorf::RemoteWork* base);
  static void RunShardPhase(ShardData* sd);
  static void ScheduleInShard(ShardData* sd);
  static void CancelInShard(ShardData* sd);
  static void ArmInShard(ShardData* sd);
  std::span<const TxKey> Keys(const ShardData& sd) const;
  bycorf::Task<absl::Status> ExecuteSingleShard(bool release);

  OnlineLatencyTrace* diagnostics_ = nullptr;
  bool releasing_ = false;
  bool scheduled_ = false;
  std::uint64_t txid_ = 0;
  ShardCallback cb_ = nullptr;
  void* cb_ctx_ = nullptr;
  ShardEntryHook entry_hook_ = nullptr;
  void* entry_hook_ctx_ = nullptr;
  ShardValidator validator_ = nullptr;
  void* validator_ctx_ = nullptr;
  absl::InlinedVector<TxKey, 4> keys_;
  absl::InlinedVector<std::uint16_t, 4> owners_;
  absl::InlinedVector<KeyRef, 4> lock_refs_;
  absl::InlinedVector<ShardData, 2> shards_;
  std::uint64_t schedule_retries_ = 0;
  std::optional<TxShard::Guard> single_shard_guard_;

  // The only cross-thread words on the hop path.
  std::atomic<std::uint32_t> barrier_{0};
  std::atomic<std::uint64_t> now_ms_{0};
  std::coroutine_handle<> coord_handle_;
  bycorf::WorkerId coord_worker_ = 0;
};

// Called by TxShard::Poll when an armed transaction entry reaches the head
// of the queue with its holds acquired. Defined in transaction.cpp.
void StartTransactionHop(TxShard& shard, TxWaiter* node);

}  // namespace lavik::tx
