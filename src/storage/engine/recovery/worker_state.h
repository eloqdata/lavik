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

#include <functional>

#include "absl/container/flat_hash_set.h"
#include "absl/status/statusor.h"
#include "lavik/storage/detail/record_index.h"
#include "types.h"

namespace lavik::storage {

// The key owner retains this scratch across scanner submissions.
struct RecoveryWorkerState {
  // Only provisional winners from older storage can exceed the index limit.
  // Keep the exact deadline for shielding comparisons. The compact entry
  // carries kMaxExpireAtMs until another version wins or recovery fails.
  RecoveryMap<const RecordIndex::Entry*, std::uint64_t> oversized_expiries_;

  // Keep only fixed-size identities across the cold scan. Different UUIDs
  // can represent equal bytes. Only ambiguous digest buckets need aliases.
  RecoveryMap<const RecordIndex::Entry*, IndirectKeyId> external_keys_;
  RecoveryMap<IndirectKeyId, IndirectKeyId> key_aliases_;
  RecoveryVector<IndirectKeyHandle> key_copies_;
  const IndirectKeyId& CanonicalKeyId(const IndirectKeyId& id) const {
    const auto alias = key_aliases_.find(id);
    return alias == key_aliases_.end() ? id : alias->second;
  }
  // The prerequisite pass compares every UUID in each digest bucket.
  // Only buckets with distinct originals need per-winner identities.
  absl::flat_hash_set<Digest, DigestHash, std::equal_to<Digest>,
                      RecoveryAllocator<Digest>>
      colliding_digests_;
  absl::StatusOr<bool> MatchesKey(const RecordIndex::Entry* entry,
                                  const IndirectKey& key) const {
    if (!colliding_digests_.contains(key.digest_)) return true;
    const auto found = external_keys_.find(entry);
    if (found == external_keys_.end())
      return absl::DataLossError("ambiguous winner has no recovery identity");
    return found->second == CanonicalKeyId(key.id_);
  }
  // Only the root pass changes index entry addresses. The group pass
  // uses the final entry as the exact identity across all scanner batches.
  RecoveryMap<RecordIndex::Entry*, RecoveryGroupRoot> grouped_roots_;
};

}  // namespace lavik::storage
