/*
 * Copyright (C) 2026 EloqData Inc.
 * SPDX-License-Identifier: Apache-2.0
 */

#pragma once

#include <bit>
#include <cstdint>
#include <utility>

#include "absl/container/flat_hash_map.h"
#include "absl/container/flat_hash_set.h"

namespace lavik::storage {

// Exact, startup-only membership. Scheduling IDs, aborted prepares and grouped
// revisions share the counter, so even adjacent commits can have gaps. Never
// allocate according to the largest ID or infer a commit from its neighbours.
class RecoveryDecisions {
 public:
  // Fold consecutive decisions in the same 64-ID window before touching the
  // tables. Physical order affects compression only. A window may recur on
  // another block or scanner, including as both a singleton and a mask.
  void Record(std::uint64_t txid) {
    const auto word = txid / 64;
    if (word != pending_word_) {
      Flush();
      pending_word_ = word;
    }
    pending_bits_ |= Bit(txid);
  }

  // Consume a finished scanner. Steal the first tables so a single worker
  // never needs a second full copy of its decisions.
  void Merge(RecoveryDecisions source) {
    source.Flush();
    if (words_.empty()) words_.swap(source.words_);
    for (const auto& [word, bits] : source.words_) words_[word] |= bits;
    if (singles_.empty()) singles_.swap(source.singles_);
    singles_.merge(source.singles_);
  }

  bool Contains(std::uint64_t txid) const {
    const auto word = txid / 64;
    const auto bit = Bit(txid);
    if (word == pending_word_ && (pending_bits_ & bit)) return true;
    const auto it = words_.find(word);
    return (it != words_.end() && (it->second & bit)) ||
           singles_.contains(txid);
  }

 private:
  static std::uint64_t Bit(std::uint64_t txid) {
    return std::uint64_t{1} << (txid % 64);
  }

  void Flush() {
    if (!pending_bits_) return;
    // Keep the original eight-byte key for isolated decisions instead of
    // paying for both a window number and a bitmap in sparse workloads.
    if (std::has_single_bit(pending_bits_)) {
      singles_.insert(pending_word_ * 64 + std::countr_zero(pending_bits_));
    } else {
      words_[pending_word_] |= pending_bits_;
    }
    pending_bits_ = 0;
  }

  std::uint64_t pending_word_ = 0;
  std::uint64_t pending_bits_ = 0;
  absl::flat_hash_map<std::uint64_t, std::uint64_t> words_;
  absl::flat_hash_set<std::uint64_t> singles_;
};

}  // namespace lavik::storage
