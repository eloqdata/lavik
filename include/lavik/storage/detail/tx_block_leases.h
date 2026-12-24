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

#include <algorithm>
#include <cstdint>
#include <memory>
#include <utility>
#include <vector>

#include "absl/container/flat_hash_map.h"
#include "lavik/storage/detail/transaction_lease.h"

namespace lavik::storage {

// Owner-local membership for one allocation of a Tx block. Keep all txids for
// durable decision accounting, including writers whose leases have expired.
// This class never extends a writer's lifetime and performs no synchronization;
// storage callers hold the owning worker's store-state guard.
class TxBlockLeases {
 public:
  // Any membership replacement invalidates both witnesses. In particular, a
  // previously settled block may acquire another receipt during recovery or
  // append; a released weak_ptr itself cannot become live again.
  // record_offset is set for records that can become the current version of a
  // key; offsets grow within one allocation.
  void Record(std::uint64_t txid, std::weak_ptr<TransactionLease> lease,
              std::uint32_t record_offset = 0) {
    entries_.insert_or_assign(txid, std::move(lease));
    settled_ = false;
    writer_.reset();
    if (record_offset != 0 && (runs_.empty() || runs_.back().txid_ != txid))
      runs_.push_back({txid, record_offset});
  }

  // The transaction that wrote the record at record_offset, or no lease once
  // its commit is durable.
  std::pair<std::uint64_t, std::shared_ptr<TransactionLease>> PendingWriter(
      std::uint32_t record_offset) const {
    auto run = std::upper_bound(runs_.begin(), runs_.end(), record_offset,
                                [](std::uint32_t offset, const Run& run) {
                                  return offset < run.begin_;
                                });
    if (run == runs_.begin()) return {};
    const auto txid = (--run)->txid_;
    auto lease = entries_.at(txid).lock();
    if (!lease || lease->durable_.load(std::memory_order_acquire)) return {};
    return {txid, std::move(lease)};
  }

  // Recheck a live witness in O(1). Scan membership only when that witness
  // expires, and remember a complete proof of expiration until Record/reset.
  bool HasLiveWriter() {
    if (settled_) return false;
    if (!writer_.expired()) return true;
    for (const auto& [txid, lease] : entries_) {
      (void)txid;
      if (!lease.expired()) {
        writer_ = lease;
        return true;
      }
    }
    settled_ = true;
    // Settled writers need no lookup; a later append starts new runs.
    runs_ = {};
    return false;
  }

  const auto& entries() const noexcept { return entries_; }

 private:
  // Consecutive key records of one transaction, by first record offset.
  struct Run {
    std::uint64_t txid_;
    std::uint32_t begin_;
  };

  absl::flat_hash_map<std::uint64_t, std::weak_ptr<TransactionLease>> entries_;
  std::weak_ptr<TransactionLease> writer_;
  std::vector<Run> runs_;
  bool settled_ = false;
};

}  // namespace lavik::storage
