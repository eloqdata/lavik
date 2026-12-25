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

RecoveryExpiredTombstone StorageEngine::Impl::ExpiredWinner(
    const RecordIndex::Entry& entry, std::uint8_t db_id, bool detached) const {
  RecoveryExpiredTombstone expired;
  if (entry.key_complete()) {
    expired.key_ = std::string(entry.key());
  } else {
    expired.key_ = MaterializeIndexLocation(entry);
  }
  expired.key_bytes_ = entry.logical_key_size();
  expired.db_id_ = db_id;
  expired.shielding_ = entry.value_.shielding();
  expired.detached_ = detached;
  return expired;
}

Task<absl::Status> StorageEngine::Impl::PinRecoveryExpiryKeys(
    WorkerStore& store, std::span<RecoveryExpiredTombstone> batch) {
  for (auto& expired : batch) {
    const auto* location = std::get_if<RecordLocation>(&expired.key_);
    if (!location) continue;
    const auto owner = location->block_owner();
    auto pin = [this, owner,
                record = *location]() -> absl::StatusOr<IndirectKeyHandle> {
      auto local = PinRecordKey(*stores_[owner], record);
      if (!local.ok()) return local.status();
      return (*local)->key_;
    };
    absl::StatusOr<IndirectKeyHandle> handle;
    if (owner == store.worker_->id())
      handle = pin();
    else
      handle = co_await bycorf::SubmitTo(owner, std::move(pin));
    if (!handle.ok()) {
      co_return handle.status();
    }
    expired.key_ = std::move(*handle);
  }
  co_return absl::OkStatus();
}

Task<absl::StatusOr<bool>> StorageEngine::Impl::RepairRecoveryExpirations(
    WorkerStore& store, std::span<RecoveryExpiredTombstone> batch,
    std::uint64_t recovery_now_ms) {
  for (auto& expired : batch) {
    std::string key;
    if (auto* handle = std::get_if<IndirectKeyHandle>(&expired.key_)) {
      auto loaded = co_await LoadIndirectKey(**handle);
      if (loaded.ok() && loaded->size() != expired.key_bytes_)
        loaded = absl::DataLossError("expired indirect key length mismatch");
      if (!loaded.ok()) {
        co_return loaded.status();
      }
      key = std::move(*loaded);
    } else {
      key = std::move(std::get<std::string>(expired.key_));
    }
    const Digest digest = ComputeDigest(key);
    absl::Status deleted;
    if (expired.detached_) {
      // DeleteLocked treats an absent index entry as a no-op. This root was
      // discarded only after winning recovery, so append its tombstone even
      // though its already-incomplete graph could not be published.
      co_await store.store_state_mutex_.Lock();
      UnlockGuard unlock(&store.store_state_mutex_, store.worker_);
      deleted = co_await AppendLocked(
          store, PartitionForKey(store, key), expired.db_id_, key, digest, {},
          RecordKind::kTombstone, ValueType::kNone, 0, nullptr, 0, nullptr,
          nullptr, nullptr, true);
      if (deleted.ok()) {
        auto current = co_await FindVerifiedEntry(
            store, PartitionForKey(store, key).indexes_[expired.db_id_], digest,
            key);
        if (!current.ok()) {
          co_return current.status();
        }
        if (*current == nullptr ||
            (*current)->value_.kind() != RecordKind::kTombstone) {
          co_return absl::InternalError("recovery deletion lost its tombstone");
        }
      }
    } else {
      auto result = co_await DeleteLocked(expired.db_id_, key, digest);
      deleted = result.status();
    }
    if (!deleted.ok()) {
      const bool device_full =
          deleted.GetPayload(kDiskSpaceExhaustionTypeUrl).has_value();
      // An indexed winner that hides an older version can stay as it is: reads
      // see its deadline, and active expiration tries again.
      if (expired.shielding_ && !expired.detached_ && device_full)
        co_return false;
      if (deleted.code() != absl::StatusCode::kResourceExhausted ||
          expired.shielding_ || (expired.detached_ && !device_full)) {
        // A detached winner cannot retain a predecessor on append failure.
        // Only confirmed disk exhaustion permits the full-device exception;
        // index or memory admission failures must not silently skip repair.
        co_return deleted;
      }

      // The same full-device escape valve used by active expiration is safe
      // for an unshielded recovered winner: no older version can become
      // visible, and this record remains expired on disk. A shielding winner
      // must still publish a tombstone before it can be forgotten.
      auto& partition = PartitionForKey(store, key);
      std::optional<RetiredRecord> retired;
      ExtentManifest value_extents;
      co_await store.store_state_mutex_.Lock();
      {
        UnlockGuard unlock(&store.store_state_mutex_, store.worker_);
        auto index_write = co_await AwaitIndexWrite(
            partition.indexes_[expired.db_id_], digest);
        auto resolved = co_await FindVerifiedEntry(
            store, partition.indexes_[expired.db_id_], digest, key);
        if (!resolved.ok()) {
          co_return resolved.status();
        }
        RecordIndex::Entry* current = *resolved;
        if (current == nullptr ||
            current->value_.kind() != RecordKind::kValue ||
            !IsExpired(*current, recovery_now_ms)) {
          continue;
        }
        if (current->value_.shielding()) {
          if (device_full) co_return false;
          co_return deleted;
        }
        // Dropping only the root would leave its segments counted as live.
        // Active expiration retires the whole object.
        if (current->value_.grouped()) co_return false;
        const RecordLocation dropped = MaterializeIndexLocation(*current);
        value_extents = ExtentsFor(store, current);
        retired = RetiredRecordOf(dropped, ExtentManifest{});
        --partition.live_key_count_[expired.db_id_];
        --store.live_key_count_[expired.db_id_];
        --partition.expiring_key_count_[expired.db_id_];
        store.external_manifests_.erase(current);
        const std::size_t logical_key_bytes = current->logical_key_size();
        const bool erased = partition.indexes_[expired.db_id_].Erase(current);
        assert(erased);
        if (erased) {
          RemoveFullSyncCoverageEntry(partition, expired.db_id_,
                                      logical_key_bytes);
        }
        if (!dropped.external()) {
          value_extents.reset();
        }
      }
      if (value_extents != nullptr) SpawnExtentReclaim(store, value_extents);
      absl::Status dead = co_await MarkRecordDead(*retired);
      if (!dead.ok()) {
        LatchRuntimeFailure(store);
        co_return dead;
      }
    }
  }
  co_return true;
}

}  // namespace lavik::storage
