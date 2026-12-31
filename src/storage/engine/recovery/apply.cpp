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

#include "../impl.h"

namespace lavik::storage {

// One scanner lends its window to one synchronous owner merge at a time.
// A miss returns only the disk address. Index entries can move or be replaced
// by another scanner while I/O is in flight, so retry the same record from
// key lookup and check the new winner against the window again.
struct StorageEngine::Impl::RecoveryLsnWindow {
  std::uint64_t block_id_ = kInvalidBlockId;
  std::size_t start_ = 0;
  std::span<const std::byte> bytes_;

  bool needs_read() const {
    return block_id_ != kInvalidBlockId && bytes_.empty();
  }

  std::span<const std::byte> Header(const RecordIndexPrefix& winner) {
    const std::size_t offset = winner.record_offset();
    const auto size =
        std::min<std::size_t>(winner.total_disk_bytes(), kMaxRecordHeaderBytes);
    if (block_id_ == winner.block_id() && offset >= start_ &&
        offset + size <= start_ + bytes_.size())
      return bytes_.subspan(offset - start_, size);

    block_id_ = winner.block_id();
    start_ = offset - offset % kDirectIoAlignment;
    bytes_ = {};
    return {};
  }
};

Task<absl::Status> StorageEngine::Impl::ApplyRecoveryBatches(
    WorkerStore& store, std::vector<RecoveryBatch>* batches) {
  RecoveryLsnWindow window;
  for (unsigned target = 0; target < worker_count_; ++target) {
    RecoveryBatch& pending = batches->at(target);
    if (pending.blocks_.empty() && pending.records_.empty() &&
        pending.commit_records_.empty()) {
      continue;
    }
    RecoveryBatch batch;
    std::swap(batch, pending);
    std::size_t next = 0;
    for (;;) {
      auto applied = co_await bycorf::SubmitTo(
          target, [this, target, &batch, &next, &window]() {
            return ApplyRecovery(target, batch, next, window);
          });
      if (!applied.ok()) co_return applied;
      if (!window.needs_read()) break;
      // Two aligned pages cover even a straddling record header.
      auto read = co_await ReadRecoveryHeaders(
          store, window.block_id_, window.start_,
          std::min(kStorageBlockBytes - window.start_,
                   kDirectIoAlignment + kMaxRecordHeaderBytes));
      if (!read.ok()) co_return read.status();
      window.bytes_ = *read;
    }
  }
  co_return absl::OkStatus();
}

Task<absl::Status> StorageEngine::Impl::ResolveRecoveryKeyIdentities(
    WorkerStore& store) {
  // The last KeyRecord can start a resize. Recovery lookups are read-only,
  // so release the old UUID table before checkpoint references and root
  // batches compete for the same budget. If an overflow allocation is
  // denied, both tables stay searchable and periodic flush can retry.
  while (store.indirect_keys_.rehashing()) {
    if (!store.indirect_keys_.Maintain()) break;
  }

  // All KeyRecord and extent blocks now have owners. A relocated copy must
  // contain exactly the same key, even when its checksum was disabled.
  for (const auto& copy : store.recovery_.key_copies_) {
    auto current = co_await FindIndirectKey(copy->id_);
    if (!current.ok()) co_return current.status();
    auto original = co_await LoadIndirectKey(**current);
    if (!original.ok()) co_return original.status();
    auto other = co_await LoadIndirectKey(*copy);
    if (!other.ok()) co_return other.status();
    if (*original != *other)
      co_return absl::DataLossError("inconsistent copies of indirect key");
  }
  RecoveryVector<IndirectKeyHandle>{}.swap(store.recovery_.key_copies_);

  // A digest is only a filter. Distinct UUIDs may name the same bytes after
  // deletion and reinsertion, or genuinely different colliding keys. Compare
  // one pair at a time and point equal names at the first exact match.
  for (const auto& [digest, ids] : store.indirect_key_candidates_) {
    if (ids.size() < 2) continue;
    for (std::size_t i = 1; i < ids.size(); ++i) {
      auto current = co_await FindIndirectKey(ids[i]);
      if (!current.ok()) co_return current.status();
      auto original = co_await LoadIndirectKey(**current);
      if (!original.ok()) co_return original.status();
      for (std::size_t j = 0; j < i; ++j) {
        if (store.recovery_.key_aliases_.contains(ids[j])) continue;
        auto candidate = co_await FindIndirectKey(ids[j]);
        if (!candidate.ok()) co_return candidate.status();
        if ((*candidate)->location_.logical_size_ != original->size()) continue;
        auto other = co_await LoadIndirectKey(**candidate);
        if (!other.ok()) co_return other.status();
        if (*original == *other) {
          store.recovery_.key_aliases_.emplace(ids[i], ids[j]);
          break;
        }
      }
      // A second canonical UUID proves this digest alone cannot identify
      // the key. Equal aliases still pin their original physical UUIDs.
      if (!store.recovery_.key_aliases_.contains(ids[i]))
        store.recovery_.colliding_digests_.insert(digest);
    }
  }
  co_return absl::OkStatus();
}

absl::Status StorageEngine::Impl::ApplyRecovery(unsigned target,
                                                RecoveryBatch& batch,
                                                std::size_t& next,
                                                RecoveryLsnWindow& window) {
  WorkerStore& store = *stores_[target];
  for (const RecoveryBlock& recovered : batch.blocks_) {
    const ActiveBlock& block = recovered.block_;
    BlockState& state =
        CreateBlockState(store, block.block_id_, block.allocation_epoch_);
    state.PublishDurableBytes(block.committed_bytes_);
    state.committed_bytes_ = block.committed_bytes_;
    state.allocated_ = true;
    state.kind_ = block.kind_;
    // Each nonempty KeyRecord block gets one directory entry and one
    // recovery pin. Ordinary read completions must not schedule defrag
    // while the live-byte count is still zero.
    if (block.kind_ == BlockKind::kIndirectKeys && block.record_count_ != 0)
      state.PinLocal();
    if (block.kind_ == BlockKind::kTransaction) {
      store.tx_blocks_.insert_or_assign(
          block.block_id_, WorkerStore::TxBlockRuntime{
                               .allocation_epoch_ = block.allocation_epoch_,
                               .txids_ = {},
                               .commit_ends_ = {},
                           });
      NoteTxBlockSealedLocal(store, block.block_id_);
    }
    // Recovered blocks have no staging buffer. Keep partial blocks sealed;
    // appending to one would otherwise dereference an absent in-memory copy.
  }

  // A retry must not reset block accounting or replay earlier candidates.
  batch.blocks_.clear();
  for (; next < batch.records_.size(); ++next) {
    RecoveryRecord& recovered = batch.records_[next];
    if (recovered.auxiliary_group_.has_value()) {
      auto applied = ApplyRecoveredGroup(store, recovered);
      if (!applied.ok()) return applied;
      continue;
    }
    if (recovered.txid_ != 0 && !recovery_decisions_.Contains(recovered.txid_))
      continue;
    absl::Status applied = ApplyRecoveredRecord(store, recovered, window);
    if (!applied.ok() || window.needs_read()) return applied;
  }
  for (const RecoveryBatch::CommitRecord& commit : batch.commit_records_) {
    BlockState* state = FindBlockState(store, commit.block_id_);
    if (state == nullptr || !state->allocated_) {
      Fail(absl::Status(absl::StatusCode::kInternal,
                        "recovered commit record has no owning block"));
      continue;
    }
    state->live_bytes_ += commit.bytes_;
    if (state->kind_ == BlockKind::kTransaction) {
      const auto tx_block = store.tx_blocks_.find(commit.block_id_);
      if (tx_block == store.tx_blocks_.end()) {
        Fail(absl::InternalError("recovered transaction block is untracked"));
        continue;
      }
      NoteTxRecordLocal(store, commit.block_id_, state->allocation_epoch_,
                        commit.txid_, commit.bytes_, true);
    }
  }
  if (WouldExceedMemoryLimit(0)) {
    return absl::ResourceExhaustedError(
        "recovery batch exceeds maxmemory including candidate metadata");
  }
  return absl::OkStatus();
}

absl::Status StorageEngine::Impl::ApplyRecoveredRecord(
    WorkerStore& store, const RecoveryRecord& recovered,
    RecoveryLsnWindow& window) {
  auto& partition =
      recovered.indirect_key_
          ? PartitionFor(store, recovered.indirect_key_->id_[0] & 0x3fff)
          : PartitionForKey(store, recovered.key_);
  const RecoveryRecordView view{
      .digest_ = recovered.digest_,
      .key_ = recovered.key_,
      .indirect_key_ = recovered.indirect_key_.get(),
      .db_id_ = recovered.db_id_,
      .lsn_ = recovered.lsn_,
      .replication_epoch_ = recovered.replication_epoch_,
      .location_ = recovered.location_,
      .extents_ = &recovered.extents_,
      .grouped_root_ = recovered.grouped_root_.has_value()
                           ? &*recovered.grouped_root_
                           : nullptr,
  };
  return ApplyRecoveredRecord(store, partition, view, &window);
}

absl::Status StorageEngine::Impl::ApplyRecoveredRecord(
    WorkerStore& store, WorkerStore::PartitionStore& partition,
    const RecoveryRecordView& recovered, RecoveryLsnWindow* window) {
  assert(recovered.extents_ != nullptr);
  assert((window == nullptr) == recovered.checkpoint_snapshot_);
  {
    if (recovered.replication_epoch_ != partition.replication_epoch_) {
      return absl::OkStatus();
    }
    if (recovered.db_id_ >= options_.database_count_) {
      return absl::FailedPreconditionError(
          "storage contains current records in a disabled database");
    }
    const auto activation = EnsureDatabaseIndexes(store, recovered.db_id_);
    if (!activation.ok()) return activation;
    partition.mutation_sequence_ = std::max(
        partition.mutation_sequence_, recovered.location_.mutation_sequence_);
    auto& index = partition.indexes_[recovered.db_id_];
    RecordIndex::Entry* found = nullptr;
    const auto* indirect = recovered.indirect_key_;
    const auto key_bytes =
        indirect ? indirect->location_.logical_size_ : recovered.key_.size();
    const auto candidates =
        indirect ? index.FindIndirectCandidates(recovered.digest_, key_bytes)
                 : index.FindCandidates(recovered.digest_, recovered.key_);
    for (RecordIndex::Entry* candidate : candidates) {
      if (candidate->key_complete()) {
        found = candidate;
        break;
      }
      // A frozen checkpoint has only one winner per key, but no UUID in its
      // key object. Let cold recovery resolve any ambiguous snapshot.
      if (!indirect)
        return absl::DataLossError("ambiguous indirect checkpoint key");
      auto match = store.recovery_.MatchesKey(candidate, *indirect);
      if (!match.ok()) return match.status();
      if (*match) {
        found = candidate;
        break;
      }
    }
    // The shielding bit is not persisted; recovery rebuilds it exactly,
    // since every surviving record of the key passes through this merge:
    // whichever version currently wins learns whether an older,
    // still-unexpired value remains on disk. Full-sync replay can write a
    // value and its TTL effect with one sequence, ordered by LSN or revision.
    const auto sequence = recovered.location_.mutation_sequence_;
    bool candidate_newer =
        found == nullptr || sequence > found->value_.mutation_sequence();
    if (found && sequence == found->value_.mutation_sequence()) {
      // A validated checkpoint winner takes precedence over physical LSN
      // when fallback encounters a relocated copy of the same version.
      bool compare_lsn =
          !recovered.checkpoint_snapshot_ && !found->value_.checkpoint_winner();
      if (recovered.grouped_root_ && found->value_.grouped()) {
        const auto current_root = store.recovery_.grouped_roots_.find(found);
        if (current_root == store.recovery_.grouped_roots_.end()) {
          return absl::DataLossError("grouped winner has no revision metadata");
        }
        // One replay envelope can modify a Hash several times. Its local
        // revision orders those mutations even across later GC copies.
        const auto revision = [](const auto& root) { return root.revision_; };
        const auto incoming_revision =
            std::visit(revision, *recovered.grouped_root_);
        const auto current_revision =
            std::visit(revision, current_root->second.root_);
        if (incoming_revision != current_revision) {
          candidate_newer = incoming_revision > current_revision;
          compare_lsn = false;
        }
      }
      if (compare_lsn) {
        // The root scan already validated this header and its allocation
        // epoch. Blocks cannot be recycled until recovery completes. Check
        // the record identity before trusting the reread LSN.
        const auto bytes = window->Header(found->value_);
        if (bytes.empty()) return absl::OkStatus();
        RecordHeader header{};
        std::string_view key;
        if (!DecodeRecordHeader(bytes, &header, &key) ||
            header.auxiliary_group_ || header.db_id_ != recovered.db_id_ ||
            header.db_epoch_ != DbEpoch(recovered.db_id_) ||
            header.replication_epoch_ != recovered.replication_epoch_ ||
            header.mutation_sequence_ != sequence ||
            header.total_disk_bytes_ != found->value_.total_disk_bytes() ||
            header.kind_ != found->value_.kind() ||
            header.value_type_ != found->value_.value_type() ||
            header.grouped_ != found->value_.grouped() ||
            header.key_bytes_ != key_bytes ||
            header.key_indirect_ != (indirect != nullptr) ||
            (indirect ? store.recovery_.CanonicalKeyId(header.key_id_) !=
                            store.recovery_.CanonicalKeyId(indirect->id_)
                      : key != recovered.key_))
          return absl::DataLossError("winner changed during recovery LSN read");
        candidate_newer = recovered.lsn_ > header.lsn_;
      }
    }
    auto& oversized = store.recovery_.oversized_expiries_;
    auto previous_expiry = found ? ExpireAt(*found) : 0;
    if (previous_expiry == kMaxExpireAtMs) [[unlikely]] {
      const auto it = oversized.find(found);
      if (it != oversized.end()) previous_expiry = it->second;
    }
    if (candidate_newer) {
      if (recovered.location_.grouped() !=
          (recovered.grouped_root_ != nullptr)) {
        return absl::DataLossError(
            "recovered grouped winner has no root metadata");
      }
      const bool was_live =
          found != nullptr && found->value_.kind() == RecordKind::kValue;
      const bool is_live = recovered.location_.kind() == RecordKind::kValue;
      const bool was_expiring = was_live && previous_expiry != 0;
      const bool is_expiring =
          is_live && recovered.location_.expire_at_ms_ != 0;
      RecordLocation winner = recovered.location_;
      // A later batch or grouped root can still supersede this record.
      // Preserve its expiring layout and keep the full timestamp separately.
      if (winner.expire_at_ms_ > kMaxExpireAtMs) [[unlikely]]
        winner.expire_at_ms_ = kMaxExpireAtMs;
      if (found != nullptr) {
        winner.set_shielding(
            found->value_.shielding() ||
            (found->value_.kind() == RecordKind::kValue &&
             found->value_.mutation_sequence() <=
                 recovered.location_.mutation_sequence_ &&
             (previous_expiry == 0 ||
              previous_expiry > std::max(recovered.location_.expire_at_ms_,
                                         UnixTimeMillis()))));
      }
      RecordIndex::Entry* winner_entry = found;
      if (winner_entry != nullptr) {
        // Replacement may free this address or update it in place. A failed
        // replacement aborts recovery, so neither path needs the old mapping.
        if (previous_expiry > kMaxExpireAtMs) [[unlikely]]
          oversized.erase(found);
        auto replaced = ReplaceIndexLocation(store, index, winner_entry,
                                             recovered.digest_, winner);
        if (!replaced.ok()) return replaced.status();
        winner_entry = *replaced;
      } else {
        winner_entry =
            indirect
                ? index.InsertNewIndirect(recovered.digest_, key_bytes, winner)
                : index.InsertNew(recovered.digest_, recovered.key_, winner);
        if (winner_entry == nullptr) {
          return absl::ResourceExhaustedError(
              "recovery index entry capacity exhausted");
        }
        // A cold scan may never revisit this partition. Finish growth now
        // so old tables don't accumulate across batches. Migration preserves
        // winner_entry. If overflow admission fails, leave both tables
        // searchable for a later retry.
        while (!recovered.checkpoint_snapshot_ && index.rehashing()) {
          if (!index.Maintain()) break;
        }
        AddFullSyncCoverageEntry(partition, recovered.db_id_, key_bytes);
      }
      if (recovered.location_.expire_at_ms_ > kMaxExpireAtMs) [[unlikely]]
        oversized.emplace(winner_entry, recovered.location_.expire_at_ms_);
      if (recovered.grouped_root_ != nullptr &&
          !recovered.checkpoint_snapshot_) {
        store.recovery_.grouped_roots_.insert_or_assign(
            winner_entry, RecoveryGroupRoot{.root_ = *recovered.grouped_root_,
                                            .db_id_ = recovered.db_id_,
                                            .error_ = {},
                                            .groups_ = {}});
      } else {
        store.recovery_.grouped_roots_.erase(winner_entry);
      }
      if (winner.external()) {
        store.external_manifests_.insert_or_assign(winner_entry,
                                                   *recovered.extents_);
      } else if (found != nullptr || !recovered.checkpoint_snapshot_) {
        store.external_manifests_.erase(winner_entry);
      }
      if (indirect &&
          store.recovery_.colliding_digests_.contains(recovered.digest_)) {
        store.recovery_.external_keys_.insert_or_assign(
            winner_entry, store.recovery_.CanonicalKeyId(indirect->id_));
      }
      if (was_live != is_live) {
        if (is_live) {
          ++partition.live_key_count_[recovered.db_id_];
          ++store.live_key_count_[recovered.db_id_];
        } else {
          --partition.live_key_count_[recovered.db_id_];
          --store.live_key_count_[recovered.db_id_];
        }
      }
      if (was_expiring != is_expiring) {
        if (is_expiring) {
          ++partition.expiring_key_count_[recovered.db_id_];
        } else {
          --partition.expiring_key_count_[recovered.db_id_];
        }
      }
    } else if (recovered.location_.kind() == RecordKind::kValue &&
               recovered.location_.mutation_sequence_ <=
                   found->value_.mutation_sequence() &&
               (recovered.location_.expire_at_ms_ == 0 ||
                recovered.location_.expire_at_ms_ >
                    std::max(previous_expiry, UnixTimeMillis()))) {
      found->value_.set_shielding(true);
    }
  }
  return absl::OkStatus();
}

}  // namespace lavik::storage
