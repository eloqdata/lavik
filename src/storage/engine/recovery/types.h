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

#include <cassert>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <variant>
#include <vector>

#include "../record_types.h"
#include "absl/container/flat_hash_map.h"
#include "absl/status/status.h"
#include "allocator.h"
#include "lavik/storage/detail/grouped/collection.h"
#include "lavik/storage/detail/grouped/hash.h"

namespace lavik::storage {

using RecoveredGroupedRoot =
    std::variant<GroupedHashRoot, OrderedCollectionRoot>;

template <typename T>
using RecoveryVector = std::vector<T, RecoveryAllocator<T>>;
template <typename K, typename V>
using RecoveryMap =
    absl::flat_hash_map<K, V, typename absl::flat_hash_map<K, V>::hasher,
                        typename absl::flat_hash_map<K, V>::key_equal,
                        RecoveryAllocator<std::pair<const K, V>>>;

// The auxiliary record already owns identity, revision, decision tags and
// counts. Retain only the ordered envelope that cannot be reconstructed from
// that header; historical pages must not each allocate a second full header.
struct RecoveryOrderedMetadata {
  std::uint64_t previous_ = 0;
  std::uint64_t next_ = 0;
  struct ScoreBounds {
    double min_ = 0;
    double max_ = 0;
  };
  // RecordLocation's value type selects the active member. Stream pages have
  // zero scores (checked by the decoder); only Sorted Set needs score bounds.
  union {
    ScoreBounds scores_{};
    OrderedPageMaxKey max_key_;
  };
};
static_assert(sizeof(RecoveryOrderedMetadata) <= 40);

struct RecoveryRecord {
  Digest digest_{};
  std::string key_;
  // The prerequisite pass validates bytes once. Every physical reference
  // still pins its real UUID, even when two UUIDs name the same logical key.
  IndirectKeyHandle indirect_key_;
  std::uint8_t db_id_ = 0;
  // Nonzero for records that require a durable multi-key commit decision.
  std::uint64_t txid_ = 0;
  // Physical append order, used only to choose between defrag copies with
  // the same logical mutation sequence during recovery.
  std::uint64_t lsn_ = 0;
  // Recovery filters this durable generation before installing the location.
  // Every live entry then inherits PartitionStore::replication_epoch_.
  std::uint64_t replication_epoch_ = 1;
  RecordLocation location_{};
  ExtentManifest extents_;
  // Auxiliary records share their user key with the root, but must never
  // enter the top-level winner merge. Keep only checked routing metadata;
  // complete group values remain on disk throughout index reconstruction.
  std::optional<RecoveredGroupedRecord> auxiliary_group_;
  std::optional<RecoveryOrderedMetadata> ordered_group_;
  std::optional<RecoveredGroupedRoot> grouped_root_;
};

// One physical winner per group of a surviving root. Replacing a winner
// releases its manifest and ordered envelope immediately, even when a hot
// group has many physical versions in different scan batches.
struct RecoveryAuxiliaryRecord {
  explicit RecoveryAuxiliaryRecord(RecoveryRecord& recovered)
      : extents_(std::move(recovered.extents_)),
        location_(recovered.location_),
        incarnation_(recovered.auxiliary_group_->incarnation_),
        prefix_(recovered.auxiliary_group_->id_.prefix_),
        lsn_(recovered.auxiliary_group_->lsn_),
        txid_(recovered.auxiliary_group_->txid_),
        batch_txid_(recovered.auxiliary_group_->batch_txid_),
        encoded_bytes_(recovered.auxiliary_group_->encoded_bytes_),
        ordered_group_(recovered.ordered_group_
                           ? std::make_unique<RecoveryOrderedMetadata>(
                                 *recovered.ordered_group_)
                           : nullptr),
        prefix_bits_(recovered.auxiliary_group_->id_.bits_),
        retired_(recovered.auxiliary_group_->retired_) {
    assert(recovered.auxiliary_group_->sequence_ ==
           location_.mutation_sequence_);
    assert(recovered.auxiliary_group_->field_count_ == location_.logical_size_);
    assert(recovered.auxiliary_group_->record_token_ == 0);
  }

  ExtentManifest extents_;
  RecordLocation location_{};
  std::uint64_t incarnation_ = 0;
  std::uint64_t prefix_ = 0;
  std::uint64_t lsn_ = 0;
  std::uint64_t txid_ = 0;
  std::uint64_t batch_txid_ = 0;
  std::uint64_t encoded_bytes_ = 0;
  std::unique_ptr<RecoveryOrderedMetadata> ordered_group_;
  std::uint8_t prefix_bits_ = 0;
  bool retired_ = false;
  bool grouped_reachable_ = false;

  // ApplyRecoveredGroup already verified both decisions before retaining
  // this winner. Directory construction sees adjudicated records, while the
  // physical tags above still travel to the block owner for cleaner accounting.
  RecoveredGroupedRecord AdjudicatedGroup() const noexcept {
    return {.incarnation_ = incarnation_,
            .id_ = {.prefix_ = prefix_, .bits_ = prefix_bits_},
            .sequence_ = location_.mutation_sequence_,
            .lsn_ = lsn_,
            .field_count_ = location_.logical_size_,
            .encoded_bytes_ = encoded_bytes_,
            .retired_ = retired_};
  }
};

struct RecoveryGroupRoot {
  RecoveredGroupedRoot root_;
  std::uint8_t db_id_;
  // Report conflicts during graph reconstruction so the existing exception
  // for incomplete, unshielded expired roots remains authoritative.
  absl::Status error_;
  std::map<GroupedRecordId, RecoveryAuxiliaryRecord, std::less<GroupedRecordId>,
           RecoveryAllocator<
               std::pair<const GroupedRecordId, RecoveryAuxiliaryRecord>>>
      groups_;
};

// Directory tokens index these winners through publication and live accounting.
using RecoveryAuxiliaryRecords = RecoveryVector<RecoveryAuxiliaryRecord>;

enum class RecoveryPass { kPrerequisites, kRoots, kGroupRoots, kGroups };

// Separate keys in a hot Redis slot by their full digest. Even obsolete
// revisions and UUID aliases of one key must fall into the same window.
struct RecoveryGroupWindow {
  static constexpr unsigned kBuckets = 4096;
  static unsigned Bucket(Digest digest) { return digest.value_ % kBuckets; }
  unsigned begin_ = 0;
  unsigned end_ = 0;
  bool Contains(Digest digest) const {
    const unsigned bucket = Bucket(digest);
    return bucket >= begin_ && bucket < end_;
  }
};

// Scanners visit the same per-device stripes before any allocator is live.
// Remember only which grouped passes need a block, never one offset per
// version.
struct RecoveryGroupBlock {
  std::uint64_t block_id_;
  std::uint64_t allocation_epoch_;
  std::uint32_t committed_bytes_;
  bool roots_ = false;
  bool children_ = false;
};

// Non-owning counterpart used while a validated checkpoint buffer remains
// pinned. The caller owns both key bytes and the manifest for the duration of
// ApplyRecoveredRecord; the final index and manifest map take the copies they
// need before the I/O buffer can be reused.
struct RecoveryRecordView {
  Digest digest_{};
  // Checkpoints supply the complete key. Cold scans supply either inline
  // bytes or an immutable registry entry after the prerequisite barrier.
  std::string_view key_;
  const IndirectKey* indirect_key_ = nullptr;
  std::uint8_t db_id_ = 0;
  std::uint64_t lsn_ = 0;
  std::uint64_t replication_epoch_ = 1;
  RecordLocation location_{};
  const ExtentManifest* extents_ = nullptr;
  const RecoveredGroupedRoot* grouped_root_ = nullptr;
  bool checkpoint_snapshot_ = false;
};

struct RecoveryBlock {
  ActiveBlock block_{};
};

struct RecoveryBatch {
  RecoveryVector<RecoveryRecord> records_;
  RecoveryVector<RecoveryBlock> blocks_;
  // Commit records are not indexed. Charge them to their transaction block;
  // whole-generation retirement removes them after promotion is durable.
  struct CommitRecord {
    std::uint64_t block_id_ = 0;
    std::uint64_t txid_ = 0;
    std::uint32_t bytes_ = 0;
  };
  RecoveryVector<CommitRecord> commit_records_;
};

struct RecoveryLiveReference {
  std::uint64_t block_id_ = 0;
  std::uint64_t allocation_epoch_ = 0;
  std::uint64_t txid_ = 0;
  std::uint64_t batch_txid_ = 0;
  // Total bytes charged for live references. Shared extents can contribute
  // the same physical payload more than once, so this may exceed the block's
  // committed payload size after checkpoint aggregation.
  std::uint32_t bytes_ = 0;
  bool extent_ = false;
  // A checkpoint accounting entry is an already-aggregated absolute value.
  // Recovery must install it once, rather than add it like a cold-scan key
  // reference; this also turns duplicate table entries into a hard failure.
  bool replace_live_bytes_ = false;
  // The physical payload size used to validate one extent block. Keep it
  // separate from bytes_, which is reference-counted accounting.
  std::uint32_t extent_payload_bytes_ = 0;
  std::uint32_t extent_index_ = 0;
  std::uint32_t extent_payload_checksum_ = 0;
  // Only tagged roots need their transaction ID resolved from disk. Zero
  // cannot name a record because every block starts with header pages.
  std::uint32_t tagged_record_offset_ = 0;
};

struct RecoveryExpiredTombstone {
  // Resolve physical locations to UUID pins before defrag can move a
  // record. Only expiry repair needs to read the original bytes.
  std::variant<std::string, RecordLocation, IndirectKeyHandle> key_;
  std::uint32_t key_bytes_ = 0;
  std::uint8_t db_id_ = 0;
  bool shielding_ = false;
  // An unshielded, expired root whose graph was already reclaimed has no
  // recoverable side view. It still needs a new durable deletion if space
  // permits, even after the dead winner leaves the recovery index.
  bool detached_ = false;
};

}  // namespace lavik::storage
