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
#include <cstdint>
#include <memory>

namespace lavik::storage {

// Shared by the receipts of one transaction and by the flush that makes its
// commit record durable. Until then a crash can still drop the transaction, so
// no record that replaces one of its records may survive a crash without it.
struct TransactionLease {
  explicit TransactionLease(std::uint64_t txid = 0) : txid_(txid) {}
  // Nested batches borrow the lease of their transaction, never its ID.
  const std::uint64_t txid_;
  std::atomic<bool> durable_{false};
  // The worker that commits a chain of transactions on contended keys, for a
  // transaction with a pending predecessor.
  static constexpr int kNoChain = -1;
  std::atomic<int> chain_{kNoChain};

  // Called for each replaced record of a pending transaction, before a
  // successor of this one can see its records. A chain keeps its queue. Where
  // two of them meet, the higher one wins, so that they stay together from
  // there on.
  void JoinChain(const TransactionLease& predecessor, int new_chain) noexcept {
    const int joined = predecessor.chain_.load(std::memory_order_relaxed);
    const int queue = joined != kNoChain ? joined : new_chain;
    int current = chain_.load(std::memory_order_relaxed);
    while (current < queue && !chain_.compare_exchange_weak(
                                  current, queue, std::memory_order_relaxed)) {
    }
  }
};

// A transaction that must become durable before its successor's commit record.
struct TransactionPredecessor {
  std::uint64_t txid_ = 0;
  std::weak_ptr<TransactionLease> lease_;

  bool Settled() const noexcept {
    const auto lease = lease_.lock();
    return !lease || lease->durable_.load(std::memory_order_acquire);
  }
};

}  // namespace lavik::storage
