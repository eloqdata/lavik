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

#include <cstddef>
#include <cstdint>
#include <utility>

#include "absl/container/flat_hash_map.h"
#include "lavik/tx/fingerprint.h"

namespace lavik::tx {

// Appends one shard's lock set to `refs`, with one entry per (database,
// fingerprint) as TxShard::AcquireKeys requires. A repeated key keeps every
// access requirement: a complete-key read combined with a partial write needs
// X. Matching identities that name different slots gate every local slot.
//
// Small sets compare against the entries already appended and never allocate;
// larger ones build an index, because the comparison is quadratic and runs on
// the coordinating worker without yielding.
template <class Refs>
class LockSetBuilder {
 public:
  static constexpr std::size_t kLinearKeys = 32;

  // `expected` is the number of Add calls that follow.
  LockSetBuilder(Refs& refs, std::size_t expected)
      : refs_(refs), begin_(refs.size()), indexed_(expected > kLinearKeys) {
    if (indexed_) index_.reserve(expected);
  }

  void Add(const KeyRef& key) {
    if (indexed_) {
      const auto [found, inserted] =
          index_.try_emplace(Identity{key.fp_, key.db_}, refs_.size());
      if (inserted) {
        refs_.push_back(key);
      } else {
        Merge(refs_[found->second], key);
      }
      return;
    }
    for (std::size_t i = begin_; i < refs_.size(); ++i) {
      if (refs_[i].fp_ == key.fp_ && refs_[i].db_ == key.db_) {
        Merge(refs_[i], key);
        return;
      }
    }
    refs_.push_back(key);
  }

 private:
  using Identity = std::pair<LockFp, std::uint8_t>;

  static void Merge(KeyRef& held, const KeyRef& key) {
    held.mode_ = MergeLockModes(held.mode_, key.mode_);
    if (held.slot_ != key.slot_) held.slot_ = storage::kLogicalStorageShards;
  }

  Refs& refs_;
  const std::size_t begin_;
  const bool indexed_;
  absl::flat_hash_map<Identity, std::size_t> index_;
};

}  // namespace lavik::tx
