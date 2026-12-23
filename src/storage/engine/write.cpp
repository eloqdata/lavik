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

#include <exception>
#include <iterator>

#include "absl/strings/str_cat.h"
#include "grouped/dependency_test_hook.h"
#include "impl.h"
#include "lavik/error_detail.h"
#include "lavik/memory.h"
#include "lavik/metrics.h"
#include "lavik/object_store/database_archive.h"
#include "lavik/replication_command.h"
#include "tx_commit_test_hook.h"

namespace lavik::storage {

absl::StatusOr<RecordIndex::Entry*> StorageEngine::Impl::ReplaceIndexLocation(
    WorkerStore& store, RecordIndex& index, RecordIndex::Entry* entry,
    const Digest& digest, IndexUpdate update, TxUndoLog* tx_undo,
    const RecordIndex::EntryPlan* plan) {
  RecordIndex::Entry* replaced = nullptr;
  update.pin_slot_ = update.pin_slot_ || entry->value_.has_pin_slot();
  RecordIndex::Entry* current =
      index.ReplaceValue(entry, update, digest, &replaced, plan);
  if (current == nullptr) {
    return absl::ResourceExhaustedError(
        "record index entry capacity exhausted");
  }
  if (replaced == nullptr) {
    return current;
  }

  // Only the transaction owning this key can retain a dereferenceable rollback
  // handle: its exclusive key lock prevents any other transaction or
  // foreground writer from observing the transition. Updating the handle's
  // one current-pointer slot avoids scanning every prior write in a large
  // transaction when many keys change expiry subtype or logical-size width.
  if (tx_undo != nullptr) {
    tx_undo->Replace(replaced, current);
  }

  auto move_pointer_key = [replaced, current](auto& values) {
    auto found = values.find(replaced);
    if (found == values.end()) {
      return;
    }
    auto value = std::move(found->second);
    values.erase(found);
    values.insert_or_assign(current, std::move(value));
  };
  move_pointer_key(store.external_manifests_);
  move_pointer_key(store.recovery_.external_keys_);
  move_pointer_key(store.recovery_.grouped_roots_);

  if (auto pin = replaced->value_.pin())
    current->value_.SetPin(PinnedString::Ref::Retain(pin));
  index.DestroyDetached(replaced);
  return current;
}

namespace {

// Matches the poll of a grouped decision that completes on another worker.
constexpr auto kTxPredecessorPoll = std::chrono::microseconds(50);
constexpr auto kTxPredecessorPollMax = std::chrono::microseconds(1000);
// Nobody waits for the space of these versions, except on a full device.
constexpr auto kJoinedRetirementPollMax = std::chrono::microseconds(10'000);

// String page IDs are one-based and changed pages are ordered. Unchanged
// bytes come from the previous version, including the TTL-only case.
absl::Status ValidatePinnedPages(std::span<const OrderedGroupSnapshot> pages,
                                 std::size_t previous, std::size_t size) {
  auto covered = std::min(previous, size);
  for (const auto& page : pages) {
    if (!page.id_ ||
        page.id_ > (size + kStringGroupBytes - 1) / kStringGroupBytes)
      return absl::DataLossError("invalid pinned String page");
    const auto offset = (page.id_ - 1) * kStringGroupBytes;
    const auto bytes = OrderedStringBytes(page);
    if (offset > covered ||
        bytes.size() != std::min(kStringGroupBytes, size - offset))
      return absl::DataLossError("invalid pinned String segment");
    covered = std::max(covered, offset + bytes.size());
  }
  if (covered != size) return absl::DataLossError("incomplete pinned String");
  return absl::OkStatus();
}

template <typename Queue>
bool TryPreparePostMutationQueueSlot(Queue* queue,
                                     std::size_t admitted_items) noexcept {
  // One command can yield several full-sync after-images. The ordinary
  // admission owns one slot; if later effects exhaust it, grow inside the
  // session's fixed staging budget. Failure invalidates only the
  // lower-priority full-sync attempt at the caller.
  const std::size_t additional_slots = std::max<std::size_t>(admitted_items, 1);
  if (queue->size() >
      std::numeric_limits<std::size_t>::max() - additional_slots) {
    return false;
  }
  const std::size_t minimum_capacity = queue->size() + additional_slots;
  if (minimum_capacity <= queue->capacity()) return true;
  try {
    queue->PrepareCapacity(minimum_capacity);
    return true;
  } catch (const std::length_error&) {
    return false;
  }
}

ExtentManifest ExtentsNotReferencedBy(ExtentManifest previous,
                                      ExtentManifest replacement) {
  if (previous == nullptr || previous->empty()) return {};
  if (replacement == nullptr || replacement->empty()) return previous;
  auto retired = std::make_shared<std::vector<ExtentRef>>();
  for (const ExtentRef& old : *previous) {
    const bool reused = std::any_of(
        replacement->begin(), replacement->end(), [&](const ExtentRef& next) {
          return old.block_id_ == next.block_id_ &&
                 old.allocation_epoch_ == next.allocation_epoch_;
        });
    if (!reused) retired->push_back(old);
  }
  if (retired->empty()) return {};
  return std::shared_ptr<const std::vector<ExtentRef>>(std::move(retired));
}

}  // namespace

Task<absl::StatusOr<SetResult>> StorageEngine::Impl::Set(
    std::uint8_t db_id, std::string_view key, std::string_view value,
    SetOptions options, ReplicationCommandAppend* replication,
    SetLatencyTrace* trace, std::optional<std::uint16_t> routed_partition_id,
    const MutationPrecondition* mutation_precondition) {
  assert(db_id < kLogicalDatabaseCount);
  return SetWithLockState(db_id, key, ComputeDigest(key), value, options,
                          nullptr, replication, trace, routed_partition_id,
                          mutation_precondition, true);
}

Task<absl::StatusOr<SetResult>> StorageEngine::Impl::SetLocked(
    std::uint8_t db_id, std::string_view key, const Digest& digest,
    std::string_view value, SetOptions options, TxShardWrites* tx,
    ReplicationCommandAppend* replication, SetLatencyTrace* trace,
    std::optional<std::uint16_t> routed_partition_id,
    const MutationPrecondition* mutation_precondition) {
  return SetWithLockState(db_id, key, digest, value, options, tx, replication,
                          trace, routed_partition_id, mutation_precondition,
                          false);
}

Task<absl::StatusOr<SetResult>> StorageEngine::Impl::SetWithLockState(
    std::uint8_t db_id, std::string_view key, Digest digest,
    std::string_view value, SetOptions options, TxShardWrites* tx,
    ReplicationCommandAppend* replication, SetLatencyTrace* trace,
    std::optional<std::uint16_t> routed_partition_id,
    const MutationPrecondition* mutation_precondition, bool acquire_key_lock) {
  auto private_trace = !trace && tx ? MakeSetTrace(tx->diagnostics_) : nullptr;
  if (!trace) trace = private_trace.get();
  assert(db_id < kLogicalDatabaseCount);
  if (acquire_key_lock && trace != nullptr && !trace->diagnostics_) {
    trace->key_lock_start_ns_ = trace->NowNanos();
  }
  // Routing already computed this slot from the same immutable key. Reuse it
  // for both transaction admission and partition selection; internal callers
  // without a route compute it once here. Do not use value_or(RedisSlot(key)),
  // whose eager argument evaluation would repeat the CRC even on routed SETs.
  assert(!routed_partition_id.has_value() ||
         *routed_partition_id == RedisSlot(key));
  const std::uint16_t slot =
      routed_partition_id.has_value() ? *routed_partition_id : RedisSlot(key);
  // Keep the key guard in the writer's frame, before its store-state guard,
  // so it still outlives every append wait and the final store-state unlock.
  // Transaction callers already own this guard and must not reacquire it.
  TraceSpanScope key_wait(
      acquire_key_lock && trace ? trace->diagnostics_ : nullptr,
      TraceStage::kKeyLock);
  auto key_lock = acquire_key_lock ? co_await tx::CurrentTxShard().AcquireKey(
                                         db_id, tx::FingerprintOf(digest),
                                         tx::LockMode::kExclusive, slot)
                                   : tx::TxShard::Guard{};
  key_wait.End();
  if (acquire_key_lock && trace != nullptr && !trace->diagnostics_) {
    trace->key_lock_acquired_ns_ = trace->NowNanos();
  }
  WorkerStore& store = CurrentStore();
  auto& partition = PartitionFor(store, slot);
  if (trace != nullptr && !trace->diagnostics_)
    trace->store_lock_start_ns_ = trace->NowNanos();
  TraceSpanScope store_wait(trace ? trace->diagnostics_ : nullptr,
                            TraceStage::kStoreLock);
  co_await store.store_state_mutex_.Lock();
  store_wait.End();
  TraceSpanScope lookup_scope(trace ? trace->diagnostics_ : nullptr,
                              TraceStage::kLookup);
  if (trace != nullptr && !trace->diagnostics_)
    trace->store_lock_acquired_ns_ = trace->NowNanos();
  UnlockGuard unlock(&store.store_state_mutex_, store.worker_);

  RecordIndex::Entry* found = nullptr;
  // Only options that observe the old value need a pre-append lookup. The
  // writer resolves the current entry after preparing its append block anyway
  // (preparation may release store state), and owns replacement accounting,
  // WATCH invalidation, and retirement for unconditional writes of any type.
  if ((options.condition_ != SetCondition::kNone || options.keep_ttl_ ||
       options.return_old_value_) &&
      partition.indexes_.Get(db_id)) {
    auto& index = partition.indexes_[db_id];
    found = index.Find(digest, key);
    if (found != nullptr && !RecordIndex::Entry::KeyCompleteFor(key.size()))
        [[unlikely]] {
      auto resolved = co_await FindVerifiedEntry(store, index, digest, key);
      if (!resolved.ok()) {
        co_return resolved.status();
      }
      found = *resolved;
    }
  }
  bool exists = found != nullptr && found->value_.kind() == RecordKind::kValue;
  const auto readable = ValidateGroupedRead(partition, db_id, key, found);
  if (!readable.ok()) co_return readable;
  // Expiry metadata is out-of-line and uncommon in the no-TTL workload. Do
  // not read wall time for the ordinary overwrite path; it is irrelevant when
  // the index entry cannot expire.
  if (exists && IsExpiredAt(*found, options.now_ms_)) {
    exists = false;
  }
  if (trace != nullptr && !trace->diagnostics_)
    trace->lookup_done_ns_ = trace->NowNanos();
  lookup_scope.End();
  SetResult result;
  if (options.return_old_value_ && exists) {
    if (found->value_.value_type() != ValueType::kString) {
      co_return WrongTypeError();
    }
    if (auto pin = found->value_.pin()) {
      result.old_value_.emplace(ReadResultBuffer::FromPin(pin), 0,
                                pin.view().size());
    } else {
      auto read_detail = MakeReadTrace(trace ? trace->diagnostics_ : nullptr);
      auto loaded = co_await LoadValue(store, partition, db_id, key, digest,
                                       MaterializeIndexLocation(*found),
                                       ExtentsFor(store, found), nullptr,
                                       /*coalesce=*/false, read_detail.get());
      if (!loaded.ok()) {
        co_return loaded.status();
      }
      auto owned = loaded->MakeOwned(store.buffers_);
      if (!owned.ok()) co_return owned;
      auto encoded = EncodeDiskValue(std::move(*loaded));
      if (!encoded.ok()) {
        co_return encoded.status();
      }
      result.old_value_.emplace(std::move(*encoded));
    }
  }

  const bool condition_met =
      options.condition_ == SetCondition::kNone ||
      (options.condition_ == SetCondition::kIfAbsent && !exists) ||
      (options.condition_ == SetCondition::kIfPresent && exists);
  if (!condition_met) {
    co_return result;
  }

  const std::uint64_t expire_at_ms =
      options.keep_ttl_ && exists ? ExpireAt(*found) : options.expire_at_ms_;
  if (replication != nullptr && expire_at_ms != 0) {
    replication->args_.emplace_back("PXAT");
    replication->args_.emplace_back(std::to_string(expire_at_ms));
  }
  absl::Status status = co_await AppendLocked(
      store, partition, db_id, key, digest, value, RecordKind::kValue,
      ValueType::kString, expire_at_ms, tx,
      std::numeric_limits<std::uint64_t>::max(), nullptr, nullptr, replication,
      true, nullptr, mutation_precondition,
      /*grouped=*/nullptr, /*inline_payload=*/nullptr, trace);
  if (!status.ok()) co_return status;
  result.applied_ = true;
  co_return result;
}

Task<absl::StatusOr<bool>> StorageEngine::Impl::UpdateExpiration(
    std::uint8_t db_id, std::string_view key, std::uint64_t expire_at_ms,
    ExpirationCondition condition, ReplicationCommandAppend* replication,
    const MutationPrecondition* mutation_precondition, std::uint64_t now_ms,
    OnlineLatencyTrace* diagnostics) {
  assert(db_id < kLogicalDatabaseCount);
  const Digest digest = ComputeDigest(key);
  TraceSpanScope key_wait(diagnostics, TraceStage::kKeyLock);
  auto key_lock = co_await tx::CurrentTxShard().AcquireKey(
      db_id, tx::FingerprintOf(digest), tx::LockMode::kExclusive,
      lavik::storage::RedisSlot(key));
  key_wait.End();
  co_return co_await UpdateExpirationLocked(
      db_id, key, digest, expire_at_ms, condition, nullptr, replication,
      mutation_precondition, now_ms, diagnostics);
}

Task<absl::StatusOr<bool>> StorageEngine::Impl::UpdateExpirationLocked(
    std::uint8_t db_id, std::string_view key, const Digest& digest,
    std::uint64_t expire_at_ms, ExpirationCondition condition,
    TxShardWrites* tx, ReplicationCommandAppend* replication,
    const MutationPrecondition* mutation_precondition, std::uint64_t now_ms,
    OnlineLatencyTrace* diagnostics) {
  assert(db_id < kLogicalDatabaseCount);
  if (!diagnostics && tx) diagnostics = tx->diagnostics_;
  auto write_detail = MakeSetTrace(diagnostics);
  WorkerStore& store = CurrentStore();
  auto& partition = PartitionForKey(store, key);
  TraceSpanScope store_wait(diagnostics, TraceStage::kStoreLock);
  co_await store.store_state_mutex_.Lock();
  store_wait.End();
  TraceSpanScope lookup(diagnostics, TraceStage::kLookup);
  UnlockGuard unlock(&store.store_state_mutex_, store.worker_);

  if (!partition.indexes_.Get(db_id)) [[unlikely]]
    co_return false;
  auto& index = partition.indexes_[db_id];
  auto* found = index.Find(digest, key);
  if (found != nullptr && !RecordIndex::Entry::KeyCompleteFor(key.size()))
      [[unlikely]] {
    auto resolved = co_await FindVerifiedEntry(store, index, digest, key);
    if (!resolved.ok()) {
      co_return resolved.status();
    }
    found = *resolved;
  }
  if (now_ms == 0) now_ms = UnixTimeMillis();
  if (found == nullptr || found->value_.kind() != RecordKind::kValue ||
      IsExpired(*found, now_ms)) {
    co_return false;
  }
  const std::uint64_t current = ExpireAt(*found);
  bool condition_met = true;
  switch (condition) {
    case ExpirationCondition::kNone:
      break;
    case ExpirationCondition::kIfNoExpiration:
      condition_met = current == 0;
      break;
    case ExpirationCondition::kIfHasExpiration:
      condition_met = current != 0;
      break;
    case ExpirationCondition::kIfGreater:
      condition_met = current != 0 && expire_at_ms > current;
      break;
    case ExpirationCondition::kIfLess:
      condition_met = current == 0 || expire_at_ms < current;
      break;
  }
  if (!condition_met) {
    co_return false;
  }

  lookup.End();
  if (expire_at_ms != 0 && expire_at_ms <= now_ms) {
    // The deadline can pass after the command was prepared.
    if (replication) replication->args_ = {"DEL", std::string(key)};
    absl::Status status = co_await AppendLocked(
        store, partition, db_id, key, digest, {}, RecordKind::kTombstone,
        ValueType::kNone, 0, tx, 0, nullptr, nullptr, replication, true,
        nullptr, mutation_precondition, nullptr, nullptr, write_detail.get());
    if (!status.ok()) co_return status;
    co_return true;
  }

  const RecordLocation previous = MaterializeIndexLocation(*found);
  if (previous.grouped()) {
    auto view = partition.grouped_objects_[db_id].Lookup(
        key, GroupedObjectVersion{
                 .root_ = previous,
                 .db_epoch_ = EffectiveRecordDbEpoch(partition, db_id),
                 .replication_epoch_ = partition.replication_epoch_,
                 .index_generation_ = partition.grouped_generations_[db_id]});
    if (!view.ok()) co_return view.status();
    const auto updated = co_await UpdateGroupedExpirationLocked(
        store, partition, db_id, key, digest, *view, expire_at_ms, tx,
        replication, mutation_precondition, diagnostics);
    if (!updated.ok()) co_return updated;
    co_return true;
  }
  auto read_detail = MakeReadTrace(diagnostics);
  absl::StatusOr<LoadedValue> loaded;
  if (auto pin = found->value_.pin()) {
    loaded = LoadedValue{.lease_ = ReadResultBuffer::FromPin(pin),
                         .value_bytes_ = pin.view().size()};
  } else {
    loaded = co_await LoadValue(store, partition, db_id, key, digest, previous,
                                ExtentsFor(store, found), nullptr,
                                /*coalesce=*/false, read_detail.get());
  }
  if (!loaded.ok()) {
    co_return loaded.status();
  }
  auto owned = loaded->MakeOwned(store.buffers_);
  if (!owned.ok()) co_return owned;
  const std::span<const std::byte> value_bytes = loaded->value();
  std::string_view value(reinterpret_cast<const char*>(value_bytes.data()),
                         value_bytes.size());
  absl::Status status = co_await AppendLocked(
      store, partition, db_id, key, digest, value, RecordKind::kValue,
      previous.value_type(), expire_at_ms, tx, previous.logical_size_, nullptr,
      nullptr, replication, true, nullptr, mutation_precondition, nullptr,
      nullptr, write_detail.get());
  if (!status.ok()) {
    co_return status;
  }
  co_return true;
}

Task<absl::StatusOr<bool>> StorageEngine::Impl::Delete(
    std::uint8_t db_id, std::string_view key,
    ReplicationCommandAppend* replication,
    const MutationPrecondition* mutation_precondition,
    OnlineLatencyTrace* diagnostics) {
  assert(db_id < kLogicalDatabaseCount);
  const Digest digest = ComputeDigest(key);
  TraceSpanScope key_wait(diagnostics, TraceStage::kKeyLock);
  auto key_lock = co_await tx::CurrentTxShard().AcquireKey(
      db_id, tx::FingerprintOf(digest), tx::LockMode::kExclusive,
      lavik::storage::RedisSlot(key));
  key_wait.End();
  co_return co_await DeleteLocked(db_id, key, digest, nullptr, replication,
                                  mutation_precondition, 0, diagnostics);
}

Task<absl::StatusOr<bool>> StorageEngine::Impl::DeleteLocked(
    std::uint8_t db_id, std::string_view key, const Digest& digest,
    TxShardWrites* tx, ReplicationCommandAppend* replication,
    const MutationPrecondition* mutation_precondition, std::uint64_t now_ms,
    OnlineLatencyTrace* diagnostics) {
  if (!diagnostics && tx) diagnostics = tx->diagnostics_;
  auto detail = MakeSetTrace(diagnostics);
  assert(db_id < kLogicalDatabaseCount);
  WorkerStore& store = CurrentStore();
  auto& partition = PartitionForKey(store, key);
  TraceSpanScope store_wait(diagnostics, TraceStage::kStoreLock);
  co_await store.store_state_mutex_.Lock();
  store_wait.End();
  UnlockGuard unlock(&store.store_state_mutex_, store.worker_);

  TraceSpanScope lookup(diagnostics, TraceStage::kLookup);
  if (!partition.indexes_.Get(db_id)) [[unlikely]]
    co_return false;
  auto& index = partition.indexes_[db_id];
  auto* found = index.Find(digest, key);
  if (found != nullptr && !RecordIndex::Entry::KeyCompleteFor(key.size()))
      [[unlikely]] {
    auto resolved = co_await FindVerifiedEntry(store, index, digest, key);
    if (!resolved.ok()) {
      co_return resolved.status();
    }
    found = *resolved;
  }
  if (found == nullptr || found->value_.kind() == RecordKind::kTombstone) {
    co_return false;
  }
  lookup.End();
  const bool expired = IsExpiredAt(*found, now_ms);
  // A transaction publishes only the keys that existed for it. Leave an expired
  // one to active expiration, which also deletes it on the replicas.
  if (expired && tx != nullptr && CurrentExpirationAuthority(store) != nullptr)
    co_return false;
  absl::Status status = co_await AppendLocked(
      store, partition, db_id, key, digest, {}, RecordKind::kTombstone,
      ValueType::kNone, 0, tx, 0, nullptr, nullptr, replication, true, nullptr,
      mutation_precondition, nullptr, nullptr, detail.get());
  if (!status.ok()) co_return status;
  co_return !expired;
}

Task<absl::Status> StorageEngine::Impl::WriteRawValueLocked(
    std::uint8_t db_id, std::string_view key, const Digest& digest,
    const RawValue& value, TxShardWrites* tx,
    ReplicationCommandAppend* replication,
    const MutationPrecondition* mutation_precondition) {
  assert(db_id < kLogicalDatabaseCount);
  if (digest != ComputeDigest(key)) {
    co_return absl::InvalidArgumentError("raw value digest mismatch");
  }
  if (value.value_type_ == ValueType::kNone) {
    co_return absl::InvalidArgumentError("raw value has no type");
  }
  WorkerStore& store = CurrentStore();
  auto& partition = PartitionForKey(store, key);
  co_await store.store_state_mutex_.Lock();
  UnlockGuard unlock(&store.store_state_mutex_, store.worker_);
  co_return co_await AppendLocked(
      store, partition, db_id, key, digest, value.encoded_, RecordKind::kValue,
      value.value_type_, value.expire_at_ms_, tx, value.logical_size_, nullptr,
      nullptr, replication, true, nullptr, mutation_precondition);
}

Task<absl::StatusOr<RestoreRawResult>> StorageEngine::Impl::RestoreRawValue(
    std::uint8_t db_id, std::string_view key, const RawValue& value,
    bool replace, ReplicationCommandAppend* replication,
    const MutationPrecondition* mutation_precondition, std::uint64_t now_ms) {
  assert(db_id < kLogicalDatabaseCount);
  const Digest digest = ComputeDigest(key);
  auto key_lock = co_await tx::CurrentTxShard().AcquireKey(
      db_id, tx::FingerprintOf(digest), tx::LockMode::kExclusive,
      lavik::storage::RedisSlot(key));
  co_return co_await RestoreRawValueLocked(db_id, key, digest, value, replace,
                                           nullptr, replication,
                                           mutation_precondition, now_ms);
}

Task<absl::StatusOr<RestoreRawResult>>
StorageEngine::Impl::RestoreRawValueLocked(
    std::uint8_t db_id, std::string_view key, const Digest& digest,
    const RawValue& value, bool replace, TxShardWrites* tx,
    ReplicationCommandAppend* replication,
    const MutationPrecondition* mutation_precondition, std::uint64_t now_ms) {
  if (now_ms == 0) now_ms = UnixTimeMillis();
  const bool exists = co_await ExistsLocked(db_id, key, digest, now_ms);
  if (exists && !replace) co_return RestoreRawResult{.busy_ = true};
  if (value.expire_at_ms_ != 0 && value.expire_at_ms_ <= now_ms) {
    if (!exists) co_return RestoreRawResult{};
    if (replication) replication->args_ = {"DEL", std::string(key)};
    auto deleted = co_await DeleteLocked(db_id, key, digest, tx, replication,
                                         mutation_precondition, now_ms);
    if (!deleted.ok()) co_return deleted.status();
    co_return RestoreRawResult{.changed_ = *deleted, .deleted_ = *deleted};
  }
  absl::Status written = co_await WriteRawValueLocked(
      db_id, key, digest, value, tx, replication, mutation_precondition);
  if (!written.ok()) co_return written;
  co_return RestoreRawResult{.changed_ = true};
}

StagingSlot* StorageEngine::Impl::StagingFor(WorkerStore& store,
                                             const BlockState& state) {
  return state.staging_slot_ == 0 ? nullptr
                                  : &store.staging_slots_[state.staging_slot_];
}

std::uint16_t StorageEngine::Impl::AcquireStagingSlot(WorkerStore& store) {
  if (store.free_staging_slot_ != 0) {
    const std::uint16_t id = store.free_staging_slot_;
    store.free_staging_slot_ = store.staging_slots_[id].next_free_;
    store.staging_slots_[id] = StagingSlot{};
    return id;
  }
  store.staging_slots_.emplace_back();
  return static_cast<std::uint16_t>(store.staging_slots_.size() - 1);
}

FixedBuffer StorageEngine::Impl::StagingBufferFor(
    WorkerStore& store, const BlockState& state) const {
  const StagingSlot* slot = StagingFor(store, state);
  if (slot == nullptr) {
    return FixedBuffer{};
  }
  return store.buffers_.write_buffer(slot->write_buffer_id_);
}

void StorageEngine::Impl::ReleaseStagingBuffer(WorkerStore& store,
                                               BlockState& state,
                                               std::uint64_t block_id) {
  if (StagingSlot* slot = StagingFor(store, state); slot != nullptr) {
    if (slot->write_buffer_id_ != 0)
      store.buffers_.ReleaseWriteBuffer(slot->write_buffer_id_);
    slot->write_buffer_id_ = 0;
    if (!store.engine_->IsActiveBlock(store, block_id)) {
      // Yield keeps the slot, including its dirty bit. Only sealing drops
      // the last possible append, even when the buffer is already gone.
      if (slot->archive_dirty_)
        store.engine_->QueueArchiveClear(store, block_id);
      // Reclaim checks the physical pin count once a block leaves staging.
      // Transfer exactly once on seal, not when an active stream only yields
      // its buffer. This owner-local transition cannot suspend.
      if (slot->snapshot_pins_ != 0) [[unlikely]] {
        [[maybe_unused]] const auto prior = state.pins_.fetch_add(
            slot->snapshot_pins_, std::memory_order_relaxed);
        assert((prior & BlockState::kPinMask) <=
               BlockState::kPinMask - slot->snapshot_pins_);
      }
      *slot = StagingSlot{};
      slot->next_free_ = store.free_staging_slot_;
      store.free_staging_slot_ = state.staging_slot_;
      state.staging_slot_ = 0;
    }
  }
  state.release_pending_ = false;
  state.in_memory_ = false;
  RefreshOldestUnflushed(store);
  store.durability_progress_.NotifyAll(*store.worker_);
}

void StorageEngine::Impl::RefreshOldestUnflushed(WorkerStore& store) noexcept {
  std::int64_t oldest = 0;
  for (const StagingSlot& slot : store.staging_slots_) {
    if (slot.write_buffer_id_ == 0) continue;
    for (const auto since : {slot.dirty_since_ns_, slot.flushing_since_ns_})
      if (since != 0 && (oldest == 0 || since < oldest)) oldest = since;
  }
  store.oldest_unflushed_ns_ = oldest;
}

std::uint64_t StorageEngine::Impl::OldestUnflushedMs(
    const WorkerStore& store) noexcept {
  if (store.oldest_unflushed_ns_ == 0) return 0;
  return static_cast<std::uint64_t>(
      std::max<std::int64_t>(0, SteadyNanos() - store.oldest_unflushed_ns_) /
      1'000'000);
}

absl::Status StorageEngine::Impl::MarkRecordDeadLocal(
    unsigned owner, const RetiredRecord& record) {
  WorkerStore& store = *stores_[owner];
  BlockState* state = FindBlockState(store, record.block_id_);
  if (state == nullptr || !state->allocated_ ||
      state->allocation_epoch_ != record.allocation_epoch_) {
    return absl::Status(absl::StatusCode::kInternal,
                        "stale block owner while invalidating record");
  }
  // live_bytes is the byte sum over exactly the index entries naming this
  // block at this allocation epoch, so the entry being retired here is one of
  // the summands and the subtraction cannot underflow. Saturating instead of
  // reporting would drive live_bytes to zero while records are still
  // reachable, which CleanBlockLocked now reads as "nothing to salvage" and
  // frees without inspecting the block. Fail loudly rather than lose data.
  if (state->live_bytes_ < record.total_disk_bytes_) {
    return absl::Status(
        absl::StatusCode::kInternal,
        absl::StrCat(
            "block live-byte accounting underflow: block=", record.block_id_,
            " live=", state->live_bytes_, " retire=", record.total_disk_bytes_,
            " epoch=", record.allocation_epoch_));
  }
  if (record.dependent_extents_ != nullptr) [[unlikely]] {
    store.deferred_dependent_extent_reclaims_[record.block_id_].push_back(
        record.dependent_extents_);
  }
  if (record.extra_dependent_extents_ != nullptr) [[unlikely]] {
    auto& deferred =
        store.deferred_dependent_extent_reclaims_[record.block_id_];
    deferred.insert(deferred.end(), record.extra_dependent_extents_->begin(),
                    record.extra_dependent_extents_->end());
  }
  if (record.immediate_extents_ != nullptr) [[unlikely]] {
    SpawnExtentReclaim(store, record.immediate_extents_);
  }
  if (record.tx_tagged_) {
    DropTaggedRecordLocal(store, record.block_id_, record.allocation_epoch_,
                          record.total_disk_bytes_);
  }
  if (record.dependency_pinned_) {
    UnpinTxDependencyLocal(store, record.block_id_, record.allocation_epoch_);
  }
  state->live_bytes_ -= record.total_disk_bytes_;
  MaybeQueueDefrag(store, record.block_id_);
  return absl::OkStatus();
}

Task<absl::Status> StorageEngine::Impl::MarkRecordDead(
    const RetiredRecord& record) {
  assert(record.block_owner_ < worker_count_);
  const unsigned owner = record.block_owner_;
  if (owner == bycorf::ThisWorker().id_) {
    co_return MarkRecordDeadLocal(owner, record);
  }
  co_return co_await bycorf::SubmitTo(owner, [this, owner, record] {
    return MarkRecordDeadLocal(owner, record);
  });
}

Task<absl::Status> StorageEngine::Impl::CommitTxWrites(
    std::uint64_t txid, std::vector<TxShardWrites*> shards,
    RelocationDurabilityFence* deferred_decision, bool* retryable_capacity,
    DeferredCommitBatch* deferred_batch, OnlineLatencyTrace* diagnostics) {
  // Only the queue retains receipts across attempts. Direct callers still
  // fail their decisions on every error, including allocation exhaustion.
  if (retryable_capacity != nullptr) *retryable_capacity = false;
  if (deferred_batch) {
    assert(deferred_decision != nullptr);
    deferred_batch->append_prefix_.reset();
    deferred_batch->flush_required_ = false;
  }
  for (auto* shard : shards)
    if (shard) shard->diagnostics_ = nullptr;
  struct FailUncommittedDependencies {
    const std::vector<TxShardWrites*>& shards_;
    bool completed_ = false;
    ~FailUncommittedDependencies() {
      if (completed_) return;
      for (auto* shard : shards_) {
        if (shard != nullptr && shard->grouped_decision_ != nullptr) {
          shard->grouped_decision_->FailPending();
        }
      }
    }
  } dependency_guard{shards};
  // A predecessor appended by the same drain needs no wait when this record can
  // extend its block. Requires a flush when two of them are in distinct blocks.
  const auto follow_in_block = [&](std::uint64_t predecessor) {
    if (!deferred_batch) return false;
    const auto found = deferred_batch->decisions_.find(predecessor);
    if (found == deferred_batch->decisions_.end()) return false;
    auto& prefix = deferred_batch->append_prefix_;
    const auto& fence = found->second;
    if (prefix && (prefix->block_id_ != fence.block_id_ ||
                   prefix->allocation_epoch_ != fence.allocation_epoch_ ||
                   prefix->block_owner_ != fence.block_owner_)) {
      deferred_batch->flush_required_ = true;
      return false;
    }
    if (!prefix || prefix->committed_bytes_ < fence.committed_bytes_)
      prefix = fence;
    return true;
  };
  // The commit record must land strictly after every tagged data record is
  // durable: recovery treats "commit without data" as impossible, and
  // "data without commit" as an aborted transaction.
  auto retirements = std::make_unique<std::vector<RetiredRecord>>();
  TxShardWrites* commit_receipt = nullptr;
  for (TxShardWrites* shard : shards) {
    if (shard == nullptr) {
      continue;
    }
    if (txid == 0 || shard->txid_ != txid) {
      co_return absl::InvalidArgumentError(
          "transaction receipt ID does not match commit");
    }
    if (shard->grouped_decision_ != nullptr &&
        shard->grouped_decision_->state_.load(std::memory_order_acquire) ==
            GroupedCommitDecision::State::kFailed) {
      co_return absl::FailedPreconditionError(
          "grouped transaction was abandoned");
    }
    // No foreground key/store lock is retained here. Local predecessors have
    // earlier queue receipts; command-local batches can wait on the owner's
    // separate drain. Already-appended local predecessors can share a block's
    // recoverable prefix; defer their wait to the actual append boundary.
    auto predecessor = shard->grouped_batch_;
    auto first_predecessor = shard->grouped_predecessor_;
    auto next_predecessor = shard->grouped_dependencies_;
    if (!predecessor) predecessor = std::move(first_predecessor);
    while (predecessor) {
      for (;;) {
        const auto state = predecessor->state_.load(std::memory_order_acquire);
        if (state == GroupedCommitDecision::State::kDurable) break;
        if (state == GroupedCommitDecision::State::kFailed ||
            CurrentStore().write_failed_ || RuntimeFailureLatched())
          co_return absl::FailedPreconditionError(
              "prior grouped transaction did not commit");
        if (follow_in_block(predecessor->txid_)) break;
        if (deferred_batch && deferred_batch->flush_required_) {
          dependency_guard.completed_ = true;
          co_return absl::AbortedError(
              "commit predecessors span physical blocks");
        }
        if (CurrentStore().worker_->stop_requested())
          co_return absl::CancelledError(
              "worker stopped before grouped commit");
        TraceSpanScope durability(diagnostics, TraceStage::kDurabilityWait);
        if (predecessor->completion_owner_ == CurrentStore().worker_->id()) {
#if LAVIK_FAULTS_ENABLED
          co_await GroupedDependencyTestWaiter(
              CurrentStore().durability_progress_, predecessor->txid_);
#else
          co_await LatencyWaitAwaiter(
              CurrentStore().durability_progress_.Wait(),
              LatencyResource::kDurability);
#endif
        } else {
          const auto waited = co_await bycorf::SleepFor(
              *CurrentStore().worker_, std::chrono::microseconds(50));
          if (!waited.ok()) co_return waited;
        }
      }
      predecessor = std::move(first_predecessor);
      if (!predecessor && next_predecessor) {
        predecessor = next_predecessor->decision_;
        next_predecessor = next_predecessor->next_;
      }
    }
    if (commit_receipt == nullptr) commit_receipt = shard;
    for (const TxShardWrites::Fence& fence : shard->fences_) {
      TraceSpanScope durability(diagnostics, TraceStage::kDurabilityWait);
      RelocationDurabilityFence awaited{
          .block_id_ = fence.block_id_,
          .allocation_epoch_ = fence.allocation_epoch_,
          .block_owner_ = fence.block_owner_,
          .committed_bytes_ = fence.committed_bytes_,
      };
      if (deferred_batch) {
        auto& pending = deferred_batch->data_fences_;
        const auto found = std::find_if(
            pending.begin(), pending.end(), [&](const auto& candidate) {
              return candidate.block_id_ == fence.block_id_ &&
                     candidate.allocation_epoch_ == fence.allocation_epoch_ &&
                     candidate.block_owner_ == fence.block_owner_;
            });
        if (found == pending.end()) continue;
        awaited = *found;
        pending.erase(found);
      }
      absl::Status durable = co_await AwaitRelocationDurable(awaited);
      if (!durable.ok()) {
        // No commit: recovery aborts the transaction. The routed
        // retirements never fire, so the superseded copies stay accounted —
        // a leak on an already fail-stopped path, never a loss.
        co_return durable;
      }
    }
    // The replaced record may belong to a transaction that a crash can still
    // drop. Committing first would keep this half of it.
    for (const TransactionPredecessor& predecessor : shard->predecessors_) {
      while (!predecessor.Settled() && !follow_in_block(predecessor.txid_)) {
        if (deferred_batch && deferred_batch->flush_required_) {
          dependency_guard.completed_ = true;
          co_return absl::AbortedError(
              "commit predecessors span physical blocks");
        }
        if (CurrentStore().write_failed_ || DurabilityFailed())
          co_return absl::FailedPreconditionError(
              "prior transaction did not commit");
        if (CurrentStore().worker_->stop_requested())
          co_return absl::CancelledError("worker stopped before commit");
        TraceSpanScope durability(diagnostics, TraceStage::kDurabilityWait);
        const auto waited = co_await bycorf::SleepFor(*CurrentStore().worker_,
                                                      kTxPredecessorPoll);
        if (!waited.ok()) co_return waited;
      }
    }
    for (const TxShardWrites::Retired& retired : shard->retirements_) {
      retirements->push_back(RetiredRecord{
          .block_id_ = retired.block_id_,
          .allocation_epoch_ = retired.allocation_epoch_,
          .total_disk_bytes_ = retired.total_disk_bytes_,
          .block_owner_ = retired.block_owner_,
          .record_offset_ = retired.record_offset_,
          .tx_tagged_ = retired.tx_tagged_,
          .dependency_pinned_ = retired.dependency_pinned_,
          .dependent_extents_ = retired.dependent_extents_,
          .immediate_extents_ = retired.immediate_extents_,
          .extra_dependent_extents_ = nullptr,
          .retained_owner_ = retired.retained_owner_,
      });
    }
  }
  // Every tagged record is durable; the transaction's fate now rests solely
  // on the commit record. Crash-safety tests arm this point to prove the
  // all-or-nothing promise: dying here must abort the whole transaction.
  LAVIK_MAYBE_CRASH_AT("tx-commit-append");
  WorkerStore& store = CurrentStore();
  LAVIK_FAULT_INJECT({
    const auto gated = co_await PauseGroupedDecisionForTest(
        *store.worker_, store.durability_progress_, shards, true);
    if (!gated.ok()) co_return gated;
  });
  co_await store.store_state_mutex_.Lock();
  UnlockGuard unlock(&store.store_state_mutex_, store.worker_);
  LAVIK_FAULT_INJECT({
    // Force a rollover after dependency/data waits, exactly where a stale
    // earlier active-block check would let a successor escape its prefix.
    static thread_local bool rolled_commit_prefix = false;
    if (deferred_batch && deferred_batch->append_prefix_ &&
        TxCommitTestGate(".rollover") && !rolled_commit_prefix) {
      rolled_commit_prefix = true;
      SealAppendStream(store, store.active_tx_block_);
      spdlog::info("tx commit test forced prefix rollover");
    }
  });
  RecordLocation commit_location;
  const RecordWriteRequest record_write{
      .digest_ = ComputeDigest({}),
      .written_location_ = &commit_location,
      .tx_ = commit_receipt,
      .kind_ = RecordKind::kTxCommit,
  };
  absl::Status written;
  LAVIK_FAULT_INJECT(
      written = TxCommitAppendFaultForTest(txid, kDiskSpaceExhaustionTypeUrl););
  if (written.ok())
    written = co_await WriteRecordLocked(store, record_write, nullptr,
                                         std::move(retirements), nullptr,
                                         deferred_batch);
  if (!written.ok()) {
    if (deferred_batch && deferred_batch->flush_required_) {
      // No bytes were appended. Flush the retained prefix and rebuild this
      // receipt's retirement list before retrying, without a capacity backoff.
      dependency_guard.completed_ = true;
      co_return written;
    }
    if (retryable_capacity != nullptr && absl::IsResourceExhausted(written) &&
        GetErrorDetail(written) == ErrorDetail::kDiskSpace &&
        written.GetPayload(kDiskSpaceExhaustionTypeUrl).has_value()) {
      // This allocation failed before the keyless record was appended. Keep
      // inherited grouped decisions pending and rebuild retirements next try.
      *retryable_capacity = true;
      dependency_guard.completed_ = true;
    }
    co_return written;
  }
  // The flush that makes this record durable settles the transaction. Shards
  // can own the lease through different receipts; hold each of them.
  auto& commit_leases =
      store.staged_records_[commit_location.block_id()].commit_leases_;
  for (const TxShardWrites* shard : shards) {
    if (shard == nullptr || !shard->transaction_lease_ ||
        shard->transaction_lease_->txid_ != txid)
      continue;
    const auto& lease = shard->transaction_lease_;
    if (commit_leases.empty() || lease.owner_before(commit_leases.back()) ||
        commit_leases.back().owner_before(lease))
      commit_leases.push_back(lease);
  }
  std::uint64_t dataset_changes = 0;
  LAVIK_FAULT_INJECT({
    TraceTxCommitForTest(txid, "appended");
    if (std::getenv("LAVIK_TX_COMMIT_TEST_GATE") != nullptr)
      spdlog::info("tx commit test location txid={} block={} epoch={}", txid,
                   commit_location.block_id(),
                   commit_location.allocation_epoch());
  });
  for (const TxShardWrites* shard : shards) {
    if (shard != nullptr) dataset_changes += shard->dataset_changes_;
  }
  RecordDatasetChanges(dataset_changes);
  // Nudge the commit's own block so the decision becomes durable promptly
  // instead of waiting out the periodic flush: until it lands, a crash
  // drops the whole (acknowledged but never durability-promised)
  // transaction.
  if (deferred_decision != nullptr) {
    // The queued batch retains every receipt and publishes grouped decisions
    // only after requesting and awaiting the shared flush below. Delaying that
    // request lets several small commit records occupy one direct-I/O page.
    *deferred_decision = RelocationDurabilityFence{
        .block_id_ = commit_location.block_id(),
        .allocation_epoch_ = commit_location.allocation_epoch(),
        .block_owner_ = commit_location.block_owner(),
        .committed_bytes_ =
            static_cast<std::uint32_t>(commit_location.record_offset() +
                                       commit_location.total_disk_bytes()),
    };
    dependency_guard.completed_ = true;
    co_return absl::OkStatus();
  }
  RequestFlush(store, commit_location.block_id());
  const bool grouped =
      std::any_of(shards.begin(), shards.end(), [](auto* shard) {
        return shard != nullptr && shard->grouped_decision_ != nullptr;
      });
  if (grouped) {
    unlock.Unlock();
    TraceSpanScope durability(diagnostics, TraceStage::kDurabilityWait);
    auto durable = co_await AwaitRelocationDurable(RelocationDurabilityFence{
        .block_id_ = commit_location.block_id(),
        .allocation_epoch_ = commit_location.allocation_epoch(),
        .block_owner_ = commit_location.block_owner(),
        .committed_bytes_ =
            static_cast<std::uint32_t>(commit_location.record_offset() +
                                       commit_location.total_disk_bytes()),
    });
    if (!durable.ok()) co_return durable;
    durability.End();
    LAVIK_FAULT_INJECT({
      const auto gated = co_await PauseGroupedDecisionForTest(
          *store.worker_, store.durability_progress_, shards, false);
      if (!gated.ok()) co_return gated;
    });
    for (auto* shard : shards) {
      if (shard != nullptr && shard->grouped_decision_ != nullptr) {
        shard->grouped_decision_->state_.store(
            GroupedCommitDecision::State::kDurable, std::memory_order_release);
      }
    }
    store.durability_progress_.NotifyAll(*store.worker_);
  }
  dependency_guard.completed_ = true;
  co_return absl::OkStatus();
}

namespace {

constexpr std::size_t kTxCommitBatchSize = 256;
// Receipts that a drain appends before it lets the worker serve requests.
constexpr std::size_t kTxCommitYieldInterval = 64;
constexpr auto kTxCommitRetryDelay = std::chrono::milliseconds(100);

void MergeTxCommitFence(std::vector<RelocationDurabilityFence>* merged,
                        const TxShardWrites::Fence& fence) {
  for (RelocationDurabilityFence& existing : *merged) {
    if (existing.block_id_ == fence.block_id_ &&
        existing.allocation_epoch_ == fence.allocation_epoch_ &&
        existing.block_owner_ == fence.block_owner_) {
      existing.committed_bytes_ =
          std::max(existing.committed_bytes_, fence.committed_bytes_);
      return;
    }
  }
  merged->push_back(RelocationDurabilityFence{
      .block_id_ = fence.block_id_,
      .allocation_epoch_ = fence.allocation_epoch_,
      .block_owner_ = fence.block_owner_,
      .committed_bytes_ = fence.committed_bytes_,
  });
}

}  // namespace

bool StorageEngine::Impl::EnqueueTxCommit(std::uint64_t txid,
                                          std::vector<TxShardWrites> writes,
                                          bool command_batch) {
  assert(txid != 0);
  for (auto& shard : writes) shard.diagnostics_ = nullptr;
#ifndef NDEBUG
  for (const TxShardWrites& shard : writes) {
    // Command-local undo must be settled before ownership transfers to the
    // background coordinator. Otherwise an append could race rollback.
    assert(!shard.collect_undo_);
  }
#endif
  WorkerStore& store = CurrentStore();
  WorkerStore::PendingTxCommit pending{
      .txid_ = txid,
      .writes_ = std::move(writes),
      .origin_ = store.worker_->id(),
      .command_batch_ = command_batch,
  };
  // Pending counts track queue-owned receipts so shutdown drains exactly the
  // work whose ownership has transferred to the background coordinator. The
  // count stays here when another worker commits, so a zero sum is final.
  tx_commit_counters_[pending.origin_].active_.fetch_add(
      1, std::memory_order_release);
  const unsigned target = TxCommitQueueFor(pending.writes_);
  if (target != pending.origin_)
    store.worker_->Spawn(ForwardTxCommit(target, std::move(pending)));
  else
    PushTxCommit(store, std::move(pending));
  if (tx_commit_counters_[target].depth_.load(std::memory_order_relaxed) <
      kTxCommitQueueHighWatermark) {
    return true;
  }
  tx_commit_backpressure_waits_.fetch_add(1, std::memory_order_relaxed);
  return false;
}

unsigned StorageEngine::Impl::TxCommitQueueFor(
    std::span<const TxShardWrites> writes) const {
  const unsigned local = bycorf::ThisWorker().id_;
  int chain = TransactionLease::kNoChain;
  for (const TxShardWrites& shard : writes) {
    // Successors of this decision wait for a notification on this worker.
    if (shard.grouped_decision_ != nullptr &&
        shard.grouped_decision_->completion_owner_ == local)
      return local;
    if (shard.transaction_lease_)
      chain = shard.transaction_lease_->chain_.load(std::memory_order_relaxed);
  }
  // A chain over contended keys stays in one queue, also when that is full. If
  // it alternated between queues, each step would need a flush and none of them
  // would ever get empty again.
  return chain == TransactionLease::kNoChain ? local : chain;
}

bool StorageEngine::Impl::HasTxCommitRoom(const WorkerStore& store) noexcept {
  return store.active_tx_block_ &&
         store.active_tx_block_->committed_bytes_ +
                 RecordHeaderBytes(0, /*key_indirect=*/false,
                                   /*has_txid=*/true) <=
             kStorageBlockBytes;
}

Task<absl::StatusOr<bool>> StorageEngine::Impl::CommitTxElsewhere(
    WorkerStore::PendingTxCommit& pending) {
  const unsigned local = bycorf::ThisWorker().id_;
  for (unsigned offset = 1; offset < worker_count_; ++offset) {
    const absl::StatusOr<bool> committed = co_await bycorf::SubmitTaskTo(
        (local + offset) % worker_count_,
        [this, &pending]() -> Task<absl::StatusOr<bool>> {
          if (!HasTxCommitRoom(CurrentStore())) co_return false;
          std::vector<TxShardWrites*> shards;
          for (TxShardWrites& shard : pending.writes_)
            if (!shard.fences_.empty() || !shard.retirements_.empty())
              shards.push_back(&shard);
          bool retryable_capacity = false;
          const absl::Status status = co_await CommitTxWrites(
              pending.txid_, std::move(shards), nullptr, &retryable_capacity);
          if (retryable_capacity) co_return false;
          if (!status.ok()) co_return status;
          co_return true;
        });
    if (!committed.ok() || *committed) co_return committed;
  }
  co_return false;
}

Task<absl::Status> StorageEngine::Impl::ForwardTxCommit(
    unsigned target, WorkerStore::PendingTxCommit pending) {
  co_await bycorf::SubmitTo(target, [this, target, &pending] {
    PushTxCommit(*stores_[target], std::move(pending));
    return true;
  });
  co_return absl::OkStatus();
}

void StorageEngine::Impl::PushTxCommit(WorkerStore& store,
                                       WorkerStore::PendingTxCommit pending) {
  store.tx_commit_queue_.push_back(std::move(pending));
  auto& counters = tx_commit_counters_[store.worker_->id()];
  const auto depth = store.tx_commit_queue_.size();
  counters.depth_.store(depth, std::memory_order_relaxed);
  if (depth > counters.peak_.load(std::memory_order_relaxed))
    counters.peak_.store(depth, std::memory_order_relaxed);
  if (!store.tx_commit_runner_) {
    // Construct the runner before publishing its slot. Physical allocation
    // failure is fatal; queue backpressure is reported explicitly below.
    auto runner = DrainTxCommitQueue(&store);
    store.tx_commit_runner_ = true;
    store.worker_->Spawn(std::move(runner));
  }
}

std::uint64_t StorageEngine::Impl::UnmetTxPredecessor(
    const WorkerStore::PendingTxCommit& pending,
    const absl::flat_hash_set<std::uint64_t>& selected) {
  for (const TxShardWrites& shard : pending.writes_) {
    for (const TransactionPredecessor& predecessor : shard.predecessors_)
      if (!predecessor.Settled() && !selected.contains(predecessor.txid_))
        return predecessor.txid_;
    const auto unmet = [&](const GroupedCommitDecision* decision) {
      return decision != nullptr &&
             decision->state_.load(std::memory_order_acquire) ==
                 GroupedCommitDecision::State::kPending &&
             !selected.contains(decision->txid_);
    };
    if (unmet(shard.grouped_batch_.get())) return shard.grouped_batch_->txid_;
    const auto* decision = shard.grouped_predecessor_.get();
    const auto* next = shard.grouped_dependencies_.get();
    while (decision != nullptr) {
      if (unmet(decision)) return decision->txid_;
      decision = next != nullptr ? next->decision_.get() : nullptr;
      if (next != nullptr) next = next->next_.get();
    }
  }
  return 0;
}

std::vector<StorageEngine::Impl::WorkerStore::PendingTxCommit>
StorageEngine::Impl::TakeReadyTxCommits(WorkerStore& store) const {
  auto& queue = store.tx_commit_queue_;
  // A queue with receipts of other workers replaces theirs and has one flush at
  // a time.
  const bool shared =
      std::any_of(queue.begin(), queue.end(), [&](const auto& pending) {
        return pending.origin_ != store.worker_->id();
      });
  const std::size_t limit = kTxCommitBatchSize * (shared ? worker_count_ : 1);
  std::vector<WorkerStore::PendingTxCommit> batch;
  batch.reserve(std::min(limit, queue.size()));
  absl::flat_hash_set<std::uint64_t> selected;
  // Receipts from other workers can arrive before their predecessors. Selecting
  // one makes those that waited for it candidates again.
  absl::flat_hash_map<std::uint64_t, std::vector<WorkerStore::PendingTxCommit>>
      blocked;
  std::vector<WorkerStore::PendingTxCommit> candidates;
  for (std::size_t left = queue.size(); left != 0 && batch.size() < limit;
       --left) {
    candidates.push_back(std::move(queue.front()));
    queue.pop_front();
    while (!candidates.empty() && batch.size() < limit) {
      auto pending = std::move(candidates.back());
      candidates.pop_back();
      const auto unmet =
          DurabilityFailed() ? 0 : UnmetTxPredecessor(pending, selected);
      if (unmet != 0) {
        blocked[unmet].push_back(std::move(pending));
        continue;
      }
      if (auto waiting = blocked.extract(pending.txid_); !waiting.empty())
        for (auto& successor : waiting.mapped())
          candidates.push_back(std::move(successor));
      selected.insert(pending.txid_);
      batch.push_back(std::move(pending));
    }
  }
  for (auto& pending : candidates) queue.push_back(std::move(pending));
  for (auto& [predecessor, waiting] : blocked)
    for (auto& pending : waiting) queue.push_back(std::move(pending));
  return batch;
}

Task<absl::Status> StorageEngine::Impl::WaitForTxCommitCapacity(
    OnlineLatencyTrace* diagnostics) {
  TraceSpanScope wait(diagnostics, TraceStage::kCommitQueueWait);
  WorkerStore& store = CurrentStore();
  // The receipt may have gone to the queue of another worker, which notifies
  // its own worker only.
  const auto full = [](const TxCommitCounters& counters) {
    return counters.depth_.load(std::memory_order_relaxed) >=
           kTxCommitQueueHighWatermark;
  };
  auto poll = kTxPredecessorPoll;
  while (std::any_of(tx_commit_counters_.begin(), tx_commit_counters_.end(),
                     full)) {
    if (shutdown_started_.load(std::memory_order_acquire) || DurabilityFailed())
      co_return absl::UnavailableError("transaction commit queue is stopping");
    if (full(tx_commit_counters_[store.worker_->id()])) {
      co_await store.tx_commit_capacity_.Wait();
      continue;
    }
    const auto waited = co_await bycorf::SleepFor(*store.worker_, poll);
    if (!waited.ok()) co_return waited;
    poll = std::min(2 * poll, kTxPredecessorPollMax);
  }
  co_return absl::OkStatus();
}

Task<absl::Status> StorageEngine::Impl::DrainTxCommitQueue(WorkerStore* store) {
  auto& counters = tx_commit_counters_[store->worker_->id()];
  absl::Status outcome;
  const auto finish = [&](WorkerStore::PendingTxCommit& pending,
                          const absl::Status& status) {
    if (!status.ok()) {
      tx_commit_failed_.store(true, std::memory_order_release);
      for (auto& shard : pending.writes_)
        if (shard.grouped_decision_) shard.grouped_decision_->FailPending();
      if (!shutdown_started_.load(std::memory_order_acquire))
        LatchRuntimeFailure(*store);
    }
    // Only queue-owned receipts reach this boundary, after their last append
    // or terminal failure. Grouped decisions also finish their durability
    // wait before release. Retaining the other receipt metadata must not let
    // an unrelated later transaction keep these blocks' writer leases alive.
    // The staged commit record keeps the lease until its flush completes.
    for (TxShardWrites& shard : pending.writes_) {
      if (!status.ok() && shard.transaction_lease_)
        store->failed_tx_leases_.push_back(std::move(shard.transaction_lease_));
      shard.transaction_lease_.reset();
    }
    [[maybe_unused]] const auto active =
        tx_commit_counters_[pending.origin_].active_.fetch_sub(
            1, std::memory_order_release);
    assert(active != 0);
    store->durability_progress_.NotifyAll(*store->worker_);
  };
  auto predecessor_poll = kTxPredecessorPoll;
  while (!store->tx_commit_queue_.empty()) {
    LAVIK_FAULT_INJECT(
        while (TxCommitTestGate(".pause") &&
               !shutdown_started_.load(std::memory_order_acquire)) {
          const auto waited = co_await bycorf::SleepFor(
              *store->worker_, std::chrono::milliseconds(1));
          if (!waited.ok()) break;
        });
    LAVIK_FAULT_INJECT({
      // Stands for a disk that needs this long for the flushes of one batch.
      if (TxCommitTestGate(".slow")) {
        const auto waited = co_await bycorf::SleepFor(
            *store->worker_, std::chrono::milliseconds(700));
        (void)waited;
      }
    });
    std::vector<WorkerStore::PendingTxCommit> batch =
        TakeReadyTxCommits(*store);
    const std::size_t count = batch.size();
    counters.depth_.store(store->tx_commit_queue_.size(),
                          std::memory_order_relaxed);
    if (store->tx_commit_queue_.size() < kTxCommitQueueHighWatermark) {
      store->tx_commit_capacity_.NotifyAll(*store->worker_);
    }
    if (count == 0) {
      const auto waited =
          co_await bycorf::SleepFor(*store->worker_, predecessor_poll);
      if (!waited.ok()) {
        outcome = waited;
        break;
      }
      predecessor_poll = std::min(2 * predecessor_poll, kTxPredecessorPollMax);
      continue;
    }
    predecessor_poll = kTxPredecessorPoll;
    tx_commit_batches_.fetch_add(1, std::memory_order_relaxed);
    tx_commit_batch_transactions_.fetch_add(
        std::count_if(
            batch.begin(), batch.end(),
            [](const auto& pending) { return !pending.command_batch_; }),
        std::memory_order_relaxed);

    // Transactions sharing a participant's active transaction block also
    // share a durability frontier. Trigger every unique frontier before
    // awaiting any one of them, so all owner flushes make progress in
    // parallel without one detached waiter coroutine per transaction.
    std::vector<RelocationDurabilityFence> fences;
    std::uint64_t input_fences = 0;
    for (const WorkerStore::PendingTxCommit& pending : batch) {
      for (const TxShardWrites& shard : pending.writes_) {
        input_fences += shard.fences_.size();
        for (const TxShardWrites::Fence& fence : shard.fences_) {
          MergeTxCommitFence(&fences, fence);
        }
      }
    }
    tx_commit_input_fences_.fetch_add(input_fences, std::memory_order_relaxed);
    tx_commit_merged_fences_.fetch_add(fences.size(),
                                       std::memory_order_relaxed);

    absl::Status batch_status =
        DurabilityFailed()
            ? absl::FailedPreconditionError("transaction durability has failed")
            : absl::OkStatus();
    // Preserve the original one-transaction path exactly: opportunistic
    // batching must not add a dispatch round trip to an idle connection's
    // durability latency. With backlog, pre-arm every unique block so their
    // flushes overlap. The decisions below share one flush, so awaiting each
    // block once for the whole batch delays none of them.
    if (batch_status.ok() && batch.size() > 1) {
      for (const RelocationDurabilityFence& fence : fences) {
        if (fence.block_owner_ >= worker_count_) {
          batch_status = absl::InternalError(
              "transaction durability fence has an invalid block owner");
          break;
        }
        auto request = [this, fence]() -> Task<absl::Status> {
          WorkerStore& owner = *stores_[fence.block_owner_];
          co_await owner.store_state_mutex_.Lock();
          UnlockGuard unlock(&owner.store_state_mutex_, owner.worker_);
          BlockState* state = FindBlockState(owner, fence.block_id_);
          if (state != nullptr && state->allocated_ &&
              state->allocation_epoch_ == fence.allocation_epoch_) {
            RequestFlush(owner, fence.block_id_);
          }
          co_return owner.write_failed_ || RuntimeFailureLatched()
              ? absl::InternalError(
                    "storage write failed while starting "
                    "transaction batch flush")
              : absl::OkStatus();
        };
        // Keep the two suspension paths as statements: GCC 13 can alias their
        // coroutine-frame slots when both are operands of one conditional.
        absl::Status requested;
        if (fence.block_owner_ == bycorf::ThisWorker().id_) {
          requested = co_await request();
        } else {
          requested = co_await bycorf::SubmitTaskTo(fence.block_owner_,
                                                    std::move(request));
        }
        if (!requested.ok()) {
          batch_status = std::move(requested);
          break;
        }
      }
    }

    // Commit records in this queue already share a durability owner. Append
    // the batch before requesting its decision flush so direct-I/O alignment
    // does not charge a full page to each small record.
    const bool defer_decisions = batch.size() > 1;
    std::vector<RelocationDurabilityFence> decision_fences;
    std::vector<WorkerStore::PendingTxCommit*> deferred_pending;
    DeferredCommitBatch deferred_batch;
    deferred_batch.data_fences_ = std::move(fences);
    const bool has_predecessors =
        std::any_of(batch.begin(), batch.end(), [](const auto& pending) {
          return std::any_of(pending.writes_.begin(), pending.writes_.end(),
                             [](const auto& shard) {
                               return shard.grouped_predecessor_ != nullptr ||
                                      shard.grouped_batch_ != nullptr ||
                                      !shard.predecessors_.empty();
                             });
        });
    if (defer_decisions) {
      deferred_pending.reserve(batch.size());
      if (has_predecessors) deferred_batch.decisions_.reserve(batch.size());
    }
    auto flush_decisions = [&]() -> Task<absl::Status> {
      absl::Status decisions_durable = absl::OkStatus();
      if (!decision_fences.empty()) {
        LAVIK_MAYBE_CRASH_AT("tx-commit-batch-before-flush");
        co_await store->store_state_mutex_.Lock();
        UnlockGuard unlock(&store->store_state_mutex_, store->worker_);
        for (const RelocationDurabilityFence& decision : decision_fences)
          RequestFlush(*store, decision.block_id_);
        unlock.Unlock();
        for (const RelocationDurabilityFence& decision : decision_fences) {
          LAVIK_FAULT_INJECT(if (TxCommitTestGate(".flush-fail")) {
            decisions_durable =
                absl::InternalError("injected commit decision flush failure");
          });
          if (!decisions_durable.ok()) break;
          decisions_durable = co_await AwaitRelocationDurable(decision);
          if (!decisions_durable.ok()) break;
        }
        for (auto* pending : deferred_pending) {
          LAVIK_FAULT_INJECT(if (decisions_durable.ok()) TraceTxCommitForTest(
                                 pending->txid_, "durable"););
          for (TxShardWrites& shard : pending->writes_) {
            if (!shard.grouped_decision_) continue;
            if (decisions_durable.ok()) {
              shard.grouped_decision_->state_.store(
                  GroupedCommitDecision::State::kDurable,
                  std::memory_order_release);
            } else {
              shard.grouped_decision_->FailPending();
            }
          }
          finish(*pending, decisions_durable);
        }
        if (!decisions_durable.ok())
          spdlog::warn("transaction batch decision flush failed: {}",
                       decisions_durable.message());
      }
      decision_fences.clear();
      deferred_pending.clear();
      deferred_batch.decisions_.clear();
      deferred_batch.append_prefix_.reset();
      deferred_batch.flush_required_ = false;
      store->durability_progress_.NotifyAll(*store->worker_);
      co_return decisions_durable;
    };
    std::size_t processed = 0;
    for (WorkerStore::PendingTxCommit& pending : batch) {
      if (++processed % kTxCommitYieldInterval == 0)
        co_await bycorf::Yield(*store->worker_);
      if (batch_status.ok() && DurabilityFailed())
        batch_status =
            absl::FailedPreconditionError("transaction durability has failed");
      if (batch_status.ok()) {
        std::vector<TxShardWrites*> shards;
        for (TxShardWrites& shard : pending.writes_) {
          if (!shard.fences_.empty() || !shard.retirements_.empty()) {
            shards.push_back(&shard);
          }
        }
        if (!shards.empty()) {
          RelocationDurabilityFence decision;
          absl::Status committed;
          bool first_attempt = true;
          bool committed_elsewhere = false;
          for (;;) {
            bool retryable_capacity = false;
            committed = co_await CommitTxWrites(
                pending.txid_, std::move(shards),
                defer_decisions ? &decision : nullptr, &retryable_capacity,
                defer_decisions ? &deferred_batch : nullptr, nullptr);
            const bool prefix_boundary = deferred_batch.flush_required_;
            if (!retryable_capacity && !prefix_boundary) break;
            if (!prefix_boundary && first_attempt)
              spdlog::warn("transaction {} commit append failed: {}; retrying",
                           pending.txid_, committed.message());
            first_attempt = false;
            // Finish the appended prefix before parking the batch cursor.
            // New enqueues stay behind this task and cannot reset its timer.
            const auto flushed = co_await flush_decisions();
            if (!flushed.ok()) {
              committed = flushed;
              break;
            }
            // Crossing a prefix boundary is ordinary drain progress, including
            // during shutdown. Only capacity retries stop when admission
            // closes.
            if (DurabilityFailed() ||
                (!prefix_boundary &&
                 shutdown_started_.load(std::memory_order_acquire)))
              break;
            if (!prefix_boundary) {
              // A transaction without its commit record keeps the cleaner from
              // freeing the blocks that this worker waits for.
              const auto elsewhere = co_await CommitTxElsewhere(pending);
              if (!elsewhere.ok() || *elsewhere) {
                committed = elsewhere.status();
                committed_elsewhere = true;
                store->durability_progress_.NotifyAll(*store->worker_);
                break;
              }
              const auto waited = co_await bycorf::SleepFor(
                  *store->worker_, kTxCommitRetryDelay);
              if (!waited.ok()) {
                committed = waited;
                break;
              }
            }
            if (DurabilityFailed() ||
                (!prefix_boundary &&
                 shutdown_started_.load(std::memory_order_acquire)))
              break;
            if (!prefix_boundary)
              tx_commit_retries_.fetch_add(1, std::memory_order_relaxed);
            // Rebuild only after a failed attempt; the normal path transfers
            // its pointer vector without an additional allocation or copy.
            for (auto& shard : pending.writes_)
              if (!shard.fences_.empty() || !shard.retirements_.empty())
                shards.push_back(&shard);
          }
          if (!committed.ok()) {
            spdlog::warn("transaction {} commit append failed: {}",
                         pending.txid_, committed.message());
            finish(pending, committed);
            batch_status = committed;
          } else if (defer_decisions && !committed_elsewhere) {
            // Appends of one drain grow a block, so its last one covers it.
            if (decision_fences.empty() ||
                decision_fences.back().block_id_ != decision.block_id_ ||
                decision_fences.back().allocation_epoch_ !=
                    decision.allocation_epoch_)
              decision_fences.push_back(decision);
            else
              decision_fences.back() = decision;
            deferred_pending.push_back(&pending);
            if (has_predecessors)
              deferred_batch.decisions_.insert_or_assign(pending.txid_,
                                                         decision);
          } else {
            finish(pending, absl::OkStatus());
          }
        } else {
          finish(pending, absl::OkStatus());
        }
      } else {
        spdlog::warn("transaction {} batch durability failed: {}",
                     pending.txid_, batch_status.message());
        finish(pending, batch_status);
      }
    }
    if (!decision_fences.empty()) {
      const auto flushed = co_await flush_decisions();
      if (batch_status.ok()) batch_status = flushed;
    }
    if (outcome.ok() && !batch_status.ok()) outcome = batch_status;
    // Local grouped successors wait for the decision, not merely its last
    // data/header flush. Wake after outcome publication, also when a failed
    // CommitTxWrites poisoned the decision while unwinding its guard.
    store->durability_progress_.NotifyAll(*store->worker_);
  }
  store->tx_commit_runner_ = false;
  co_return outcome;
}

Task<absl::Status> StorageEngine::Impl::AbortTxLocal(TxShardWrites& writes) {
  auto aborted = co_await RollbackTxLocal(writes.txid_);
  if (aborted.ok()) aborted = co_await DiscardAbortedAuxiliaries(writes);
  // The undo log is gone, so nobody can finish the rollback. Callers report the
  // error of the command that failed, not this one.
  if (!aborted.ok()) LatchRuntimeFailure(CurrentStore());
  co_return aborted;
}

Task<absl::Status> StorageEngine::Impl::DiscardAbortedAuxiliaries(
    TxShardWrites& writes) {
  const auto receipts = std::exchange(writes.retirements_, {});
  for (const auto& receipt : receipts) {
    if (!receipt.aborted_auxiliary_) continue;
    const auto dead = co_await MarkRecordDead(
        RetiredRecord{.block_id_ = receipt.block_id_,
                      .allocation_epoch_ = receipt.allocation_epoch_,
                      .total_disk_bytes_ = receipt.total_disk_bytes_,
                      .block_owner_ = receipt.block_owner_,
                      .record_offset_ = receipt.record_offset_,
                      .tx_tagged_ = receipt.tx_tagged_,
                      .dependent_extents_ = receipt.dependent_extents_,
                      .immediate_extents_ = receipt.immediate_extents_,
                      .extra_dependent_extents_ = {},
                      .retained_owner_ = receipt.retained_owner_});
    if (!dead.ok()) co_return dead;
  }
  co_return absl::OkStatus();
}

Task<absl::Status> StorageEngine::Impl::RollbackTxLocal(
    std::uint64_t txid, TxShardWrites* compensation, TxUndoLog* retained_prefix,
    bool grouped_root_only) {
  WorkerStore& store = CurrentStore();
  co_await store.store_state_mutex_.Lock();
  UnlockGuard unlock(&store.store_state_mutex_, store.worker_);
  std::vector<RecordIndex::WriteGuard> index_writes;
  for (auto& db : store.database_indexes_)
    for (auto& index : db.primary_)
      index_writes.push_back(index.CloseAllReaders());
  for (auto& guard : index_writes)
    while (!guard.ready()) co_await tx::CurrentTxShard().WaitForReaders();
  auto found = store.tx_undo_.find(txid);
  if (found == store.tx_undo_.end()) {
    co_return absl::OkStatus();
  }
  TxUndoLog undo = std::move(found->second);
  // A pull-based restore isolates only its suffix. Return the retained prefix
  // to this already allocated map slot before any awaited rollback work;
  // inserting a new journal on an OOM abort path would itself require memory.
  if (retained_prefix != nullptr)
    found->second = std::move(*retained_prefix);
  else
    store.tx_undo_.erase(found);
  // Compensation must restore the pre-command state even when the authority
  // precondition that admitted the failed transaction is now stale.
  const MutationPrecondition bypass_mutation_precondition;
  // Reuse inline storage across both undo passes. A loaded indirect key
  // can be much larger, so keep its allocation local to one iteration.
  std::string inline_key;
  absl::flat_hash_map<unsigned, absl::flat_hash_set<std::uint64_t>> revived;
  const auto note_revived = [&](const TxUndoEntry& entry) {
    revived[entry.previous_->block_owner()].insert(entry.previous_->block_id());
    if (entry.previous_grouped_retirements_ == nullptr) return;
    for (const auto& group : *entry.previous_grouped_retirements_)
      revived[group.block_owner_].insert(group.block_id_);
  };
  // Reverse order: a key written twice in one transaction unwinds through
  // its intermediate version back to the original.
  for (auto it = undo.entries_.rbegin(); it != undo.entries_.rend(); ++it) {
    TxUndoEntry& entry = *it;
    RecordIndex::Entry* current = undo.Current(entry.entry_handle_);
    const RecordLocation applied = MaterializeIndexLocation(*current);
    std::string loaded_key;
    std::string_view undo_key;
    if (!current->key_complete()) [[unlikely]] {
      auto key = co_await LoadOutOfIndexKey(store, applied,
                                            current->logical_key_size());
      if (!key.ok()) {
        LatchRuntimeFailure(store);
        co_return key.status();
      }
      loaded_key = std::move(*key);
      undo_key = loaded_key;
    } else if (applied.grouped() || entry.previous_grouped_) {
      // A grouped publication or slot clear can still need the key after
      // ReplaceIndexLocation destroys the entry that owned its raw bytes.
      current->CopyKeyTo(inline_key);
      undo_key = inline_key;
    } else {
      undo_key = current->key(inline_key);
    }
    const Digest undo_digest = ComputeDigest(undo_key);
    auto& partition = PartitionForKey(store, undo_key);
    GroupedObject::Handle applied_grouped;
    if (applied.grouped()) {
      auto view = partition.grouped_objects_[entry.db_id_].Lookup(
          undo_key,
          GroupedObjectVersion{
              .root_ = applied,
              .db_epoch_ = EffectiveRecordDbEpoch(partition, entry.db_id_),
              .replication_epoch_ = partition.replication_epoch_,
              .index_generation_ = partition.grouped_generations_[entry.db_id_],
          },
          /*allow_failed=*/true);
      if (!view.ok()) {
        store.write_failed_ = true;
        co_return view.status();
      }
      applied_grouped = std::move(*view);
    }
    if (compensation != nullptr) {
      // A compensating append can replace the entry and its physical root.
      // We still own every stripe here. Recover the original bytes without
      // requiring a fresh allocation while rolling back an OOM.
      auto restore_pin = [&] {
        auto* restored = undo.Current(entry.entry_handle_);
        if (!restored->value_.has_pin_slot()) return;
        if (auto* heap = entry.previous_pin_.heap(); heap && heap->grouped()) {
          // Compensation can restore the saved bytes as an ordinary record.
          // Keep the allocation layout but drop the old root's decision.
          heap->decision() = restored->value_.grouped()
                                 ? compensation->grouped_decision_
                                 : nullptr;
        }
        restored->value_.SetPin(std::move(entry.previous_pin_));
      };
      if (grouped_root_only && entry.previous_grouped_ != nullptr) {
        // The isolated restore driver cancels old-graph physical retirements
        // separately. Never materialize a potentially multi-GiB predecessor.
        const auto restored = co_await RestoreGroupedViewLocked(
            store, partition, entry.db_id_, undo_key, undo_digest,
            entry.previous_grouped_, compensation, &undo);
        if (!restored.ok()) {
          store.write_failed_ = true;
          co_return restored;
        }
        note_revived(entry);
        restore_pin();
        continue;
      }
      // Do not merely rewind the in-memory index: EXEC will later commit this
      // txid, so recovery would accept the failed half-write again. Append a
      // later record in the same transaction that represents the restored
      // state. Its normal retirement receipts also make every intermediate
      // record safe to reclaim after the outer commit becomes durable.
      std::string_view restored_payload;
      std::optional<LoadedValue> restored;
      if (entry.previous_pin_) {
        restored_payload = entry.previous_pin_.view();
      } else if (entry.previous_.has_value() &&
                 entry.previous_->kind() == RecordKind::kValue) {
        auto loaded = co_await LoadValue(
            store, partition, entry.db_id_, undo_key, undo_digest,
            *entry.previous_, entry.previous_extents_, entry.previous_grouped_);
        if (!loaded.ok()) {
          LatchRuntimeFailure(store);
          co_return loaded.status();
        }
        auto owned = loaded->MakeOwned(store.buffers_);
        if (!owned.ok()) {
          LatchRuntimeFailure(store);
          co_return owned;
        }
        restored.emplace(std::move(*loaded));
        const auto bytes = restored->value();
        restored_payload = std::string_view(
            reinterpret_cast<const char*>(bytes.data()), bytes.size());
      }
      const RecordKind restored_kind = entry.previous_.has_value()
                                           ? entry.previous_->kind()
                                           : RecordKind::kTombstone;
      const ValueType restored_type = restored_kind == RecordKind::kValue
                                          ? entry.previous_->value_type()
                                          : ValueType::kNone;
      const std::uint64_t restored_expiry = restored_kind == RecordKind::kValue
                                                ? entry.previous_->expire_at_ms_
                                                : 0;
      const std::uint64_t restored_size = restored_kind == RecordKind::kValue
                                              ? entry.previous_->logical_size_
                                              : 0;
      absl::Status appended = co_await AppendLocked(
          store, partition, entry.db_id_, undo_key, undo_digest,
          restored_payload, restored_kind, restored_type, restored_expiry,
          compensation, restored_size,
          /*commit_retirements=*/nullptr,
          /*committed_sequence=*/nullptr,
          /*replication=*/nullptr,
          /*capture_fullsync=*/true, &undo, &bypass_mutation_precondition);
      if (!appended.ok()) {
        LatchRuntimeFailure(store);
        co_return appended;
      }
      restore_pin();
      continue;
    }
    if (!entry.previous_.has_value()) {
      // The key did not exist, and this transaction still holds it. Keep its
      // handle alive until every reverse-undo and slot lookup has finished,
      // then restore absence without writing to a possibly full or
      // fail-stopped device.
      continue;
    }
    std::optional<GroupedObjectIndex::Publication> restored_group_slot;
    if (entry.previous_grouped_ != nullptr) {
      auto reserved = partition.grouped_objects_[entry.db_id_].PreparePublish(
          undo_key, applied_grouped);
      if (!reserved.ok()) {
        store.write_failed_ = true;
        co_return reserved.status();
      }
      restored_group_slot.emplace(std::move(*reserved));
    }
    // Mirror the append-time counter math in reverse.
    const ExtentManifest applied_extents = ExtentsFor(store, current);
    const ExtentManifest applied_dependent_extents = ExtentManifest{};
    const bool applied_live = applied.kind() == RecordKind::kValue;
    const bool restored_live = entry.previous_->kind() == RecordKind::kValue;
    if (applied_live != restored_live) {
      if (restored_live) {
        ++partition.live_key_count_[entry.db_id_];
        ++store.live_key_count_[entry.db_id_];
      } else {
        --partition.live_key_count_[entry.db_id_];
        --store.live_key_count_[entry.db_id_];
      }
    }
    const bool applied_expiring = applied_live && applied.expire_at_ms_ != 0;
    const bool restored_expiring =
        restored_live && entry.previous_->expire_at_ms_ != 0;
    if (applied_expiring != restored_expiring) {
      if (restored_expiring) {
        ++partition.expiring_key_count_[entry.db_id_];
      } else {
        --partition.expiring_key_count_[entry.db_id_];
      }
    }
    // Tomb Raider may have marked this entry before the transaction replaced
    // it, and passed the older values of the key since then. Such a mark
    // proves nothing any more.
    RecordLocation restored_location = *entry.previous_;
    restored_location.set_unclaimed(false);
    auto restored =
        ReplaceIndexLocation(store, partition.indexes_[entry.db_id_], current,
                             undo_digest, restored_location, &undo);
    if (!restored.ok()) {
      LatchRuntimeFailure(store);
      co_return restored.status();
    }
    current = *restored;
    if (current->value_.has_pin_slot()) {
      current->value_.SetPin(std::move(entry.previous_pin_));
    }
    // An old physical winner may have been classified as obsolete by an
    // earlier Tx promotion scan. Its pages can belong to different physical
    // owners, so invalidate their runtime scan proofs before completing this
    // inverse publication. Ordinary forward writes do not need this barrier.
    InvalidateTxPromotionAfterRewind();
    if (restored_group_slot.has_value()) {
      auto published = restored_group_slot->Commit(entry.previous_grouped_);
      if (!published.ok()) {
        store.write_failed_ = true;
        co_return published;
      }
    } else if (applied_grouped != nullptr) {
      // A still-earlier undo entry can need this same slot. Keep it until
      // the entire reverse journal has settled, not just this one rewind.
      auto cleared = partition.grouped_objects_[entry.db_id_].ClearKeepingSlot(
          undo_key, applied_grouped);
      if (!cleared.ok()) {
        store.write_failed_ = true;
        co_return cleared;
      }
    }
    if (entry.previous_->external()) {
      store.external_manifests_.insert_or_assign(current,
                                                 entry.previous_extents_);
    } else {
      store.external_manifests_.erase(current);
    }
    if (applied.external() && applied_extents != nullptr) {
      SpawnExtentReclaim(store, ExtentsNotReferencedBy(
                                    applied_extents, entry.previous_extents_));
    }
    absl::Status dead = MarkRecordDeadLocal(
        store.worker_->id(),
        RetiredRecordOf(applied, applied_dependent_extents));
    if (!dead.ok()) {
      LatchRuntimeFailure(store);
      co_return dead;
    }
    note_revived(entry);
    // Child epochs were captured before restoring/publishing either view.
    // Only new physical children leave accounting; old shared groups remain
    // authoritative and must never be retired by an aborted replacement.
    if (entry.applied_grouped_retirements_ != nullptr) {
      for (const auto& group : *entry.applied_grouped_retirements_) {
        if (group.block_owner_ == store.worker_->id()) {
          dead = MarkRecordDeadLocal(store.worker_->id(), group);
        } else {
          unlock.Unlock();
          dead = co_await MarkRecordDead(group);
          co_await store.store_state_mutex_.Lock();
          unlock.Adopt();
        }
        if (!dead.ok()) {
          store.write_failed_ = true;
          co_return dead;
        }
      }
    }
    if (entry.previous_grouped_retirements_ != nullptr) {
      for (const auto& group : *entry.previous_grouped_retirements_) {
        if (!group.dependency_pinned_) continue;
        if (group.block_owner_ == store.worker_->id()) {
          UnpinTxDependencyLocal(store, group.block_id_,
                                 group.allocation_epoch_);
        } else {
          unlock.Unlock();
          (void)co_await bycorf::SubmitTo(group.block_owner_, [this, group] {
            UnpinTxDependencyLocal(*stores_[group.block_owner_],
                                   group.block_id_, group.allocation_epoch_);
            return true;
          });
          co_await store.store_state_mutex_.Lock();
          unlock.Adopt();
        }
      }
    }
    if (entry.previous_dependency_pinned_) {
      const auto previous = *entry.previous_;
      if (previous.block_owner() == store.worker_->id()) {
        UnpinTxDependencyLocal(store, previous.block_id(),
                               previous.allocation_epoch());
      } else {
        // The exact root pin was acquired on its physical owner before
        // publication. Abort must release that same receipt, not inspect the
        // logical key owner's unrelated transaction-block table.
        unlock.Unlock();
        (void)co_await bycorf::SubmitTo(
            previous.block_owner(), [this, previous] {
              UnpinTxDependencyLocal(*stores_[previous.block_owner()],
                                     previous.block_id(),
                                     previous.allocation_epoch());
              return true;
            });
        co_await store.store_state_mutex_.Lock();
        unlock.Adopt();
      }
    }
  }
  auto cleared = co_await ClearGroupedUndoSlots(store, undo);
  if (!cleared.ok()) {
    store.write_failed_ = true;
    co_return cleared;
  }
  for (const auto& candidate : undo.entries_) {
    if (compensation != nullptr || candidate.previous_.has_value()) continue;
    const auto* entry = &candidate;
    auto* current = undo.Current(entry->entry_handle_);
    const auto applied = MaterializeIndexLocation(*current);
    std::string external_key;
    if (!current->key_complete()) {
      auto loaded = co_await LoadOutOfIndexKey(store, applied,
                                               current->logical_key_size());
      if (!loaded.ok()) co_return loaded.status();
      external_key = std::move(*loaded);
    }
    const auto key = current->key_complete() ? current->key(inline_key)
                                             : std::string_view(external_key);
    auto& partition = PartitionForKey(store, key);
    auto root_retirement = RetiredRecordOf(applied, nullptr);
    if (applied.external())
      root_retirement.immediate_extents_ = ExtentsFor(store, current);
    auto grouped =
        partition.grouped_objects_[entry->db_id_].CurrentForMutation(key);
    if (grouped) {
      const auto removed =
          partition.grouped_objects_[entry->db_id_].Erase(key, grouped);
      if (!removed.ok()) co_return removed;
    }
    if (applied.kind() == RecordKind::kValue) {
      --partition.live_key_count_[entry->db_id_];
      --store.live_key_count_[entry->db_id_];
      if (applied.expire_at_ms_ != 0)
        --partition.expiring_key_count_[entry->db_id_];
    }
    const auto key_bytes = current->logical_key_size();
    store.external_manifests_.erase(current);
    if (!partition.indexes_[entry->db_id_].Erase(current))
      co_return absl::InternalError(
          "transaction rollback lost its index entry");
    RemoveFullSyncCoverageEntry(partition, entry->db_id_, key_bytes);
    unlock.Unlock();
    // Local cleanup is synchronous. Awaiting a freshly completed Task for
    // every receipt can grow the native stack in an unoptimized coroutine
    // build; a large interrupted FULL can retain tens of thousands of them.
    absl::Status dead;
    if (root_retirement.block_owner_ == store.worker_->id())
      dead = MarkRecordDeadLocal(store.worker_->id(), root_retirement);
    else
      dead = co_await MarkRecordDead(root_retirement);
    if (dead.ok() && entry->applied_grouped_retirements_) {
      for (const auto& child : *entry->applied_grouped_retirements_) {
        if (child.block_owner_ == store.worker_->id())
          dead = MarkRecordDeadLocal(store.worker_->id(), child);
        else
          dead = co_await MarkRecordDead(child);
        if (!dead.ok()) break;
      }
    }
    if (dead.ok() && entry->previous_grouped_retirements_) {
      // A squashed stream keeps intermediate-root/child pins here even when
      // the original predecessor was absent. They are release-only receipts.
      for (const auto& pin : *entry->previous_grouped_retirements_) {
        if (!pin.dependency_pinned_) continue;
        if (pin.block_owner_ == store.worker_->id()) {
          co_await store.store_state_mutex_.Lock();
          UnlockGuard pin_unlock(&store.store_state_mutex_, store.worker_);
          UnpinTxDependencyLocal(store, pin.block_id_, pin.allocation_epoch_);
        } else {
          auto release = [this, pin]() -> Task<absl::Status> {
            auto& owner = *stores_[pin.block_owner_];
            co_await owner.store_state_mutex_.Lock();
            UnlockGuard pin_unlock(&owner.store_state_mutex_, owner.worker_);
            UnpinTxDependencyLocal(owner, pin.block_id_, pin.allocation_epoch_);
            co_return absl::OkStatus();
          };
          dead = co_await bycorf::SubmitTaskTo(pin.block_owner_, release);
        }
        if (!dead.ok()) break;
      }
    }
    co_await store.store_state_mutex_.Lock();
    unlock.Adopt();
    if (!dead.ok()) co_return dead;
  }
  unlock.Unlock();
  for (const auto& [owner, blocks] : revived) {
    if (owner == store.worker_->id()) {
      NoteRevivedBlocksLocal(store, blocks);
    } else {
      (void)co_await bycorf::SubmitTo(owner, [this, owner, &blocks] {
        NoteRevivedBlocksLocal(*stores_[owner], blocks);
        return true;
      });
    }
  }
  co_return absl::OkStatus();
}

Task<absl::Status> StorageEngine::Impl::DiscardTxUndoLocal(std::uint64_t txid) {
  WorkerStore& store = CurrentStore();
  // The journal is owner-local. A completed participant with no journal has
  // nothing to settle, including EXEC/Lua whose command checkpoints cleared it.
  if (!store.tx_undo_.contains(txid)) co_return absl::OkStatus();
  co_await store.store_state_mutex_.Lock();
  UnlockGuard unlock(&store.store_state_mutex_, store.worker_);
  if (auto found = store.tx_undo_.find(txid); found != store.tx_undo_.end()) {
    // Resolving an external key may suspend. Keep neither an unordered-map
    // iterator nor a reference to its element across that suspension: another
    // transaction can grow the map while this coroutine is waiting for IO.
    TxUndoLog undo = std::move(found->second);
    store.tx_undo_.erase(found);
    auto cleared = co_await ClearGroupedUndoSlots(store, undo);
    if (!cleared.ok()) {
      store.write_failed_ = true;
      co_return cleared;
    }
  }
  co_return absl::OkStatus();
}

Task<absl::Status> StorageEngine::Impl::MarkRetiredRecordsDead(
    WorkerStore* store, std::vector<StagedRetiredRecord> staged_records,
    std::vector<RetiredRecord> publication_records) {
  struct SettlementGuard {
    std::atomic<std::uint32_t>* active_;
    ~SettlementGuard() { active_->fetch_sub(1, std::memory_order_acq_rel); }
  } settlement{&active_settlements_};
  // Keep one settlement coroutine per flush, not one child coroutine per
  // retired record. Local records settle synchronously after the flush lock
  // has been released; the exceptional remote records use SubmitTo directly
  // and retain their original order.
  // Preserve publication-before-ordinary order and keep the rich receipts'
  // ownership intact until the batch finishes. The optional occupies this
  // coroutine's frame, so a remote submission can suspend without borrowing
  // a temporary or allocating a child coroutine for each compact receipt.
  const std::size_t count = publication_records.size() + staged_records.size();
  for (std::size_t position = 0; position < count; ++position) {
    std::optional<RetiredRecord> materialized;
    const RetiredRecord& record =
        position < publication_records.size()
            ? publication_records[position]
            : materialized.emplace(
                  staged_records[position - publication_records.size()]
                      .Materialize());
    assert(record.block_owner_ < worker_count_);
    const unsigned owner = record.block_owner_;
    absl::Status dead;
    if (owner == bycorf::ThisWorker().id_) {
      dead = MarkRecordDeadLocal(owner, record);
    } else {
      dead = co_await bycorf::SubmitTo(owner, [this, owner, record] {
        return MarkRecordDeadLocal(owner, record);
      });
    }
    if (!dead.ok()) {
      // The inline path fails the client write on an accounting error; here
      // there is no client left to tell, so fail-stop the writer the same way
      // a flush IO error does.
      spdlog::error("retiring superseded record failed: {}", dead.message());
      LatchRuntimeFailure(*store);
      co_return dead;
    }
  }
  store->retired_record_spare_.Offer(staged_records);
  co_return absl::OkStatus();
}

Task<absl::Status> StorageEngine::Impl::SettleJoinedRetirements(
    WorkerStore* store) {
  struct SettlementGuard {
    std::atomic<std::uint32_t>* active_;
    bool* running_;
    ~SettlementGuard() {
      *running_ = false;
      active_->fetch_sub(1, std::memory_order_acq_rel);
    }
  } settlement{&active_settlements_, &store->joined_retirement_runner_};
  auto poll = kTxPredecessorPoll;
  while (!store->joined_retirements_.empty()) {
    std::vector<RetiredRecord> records;
    std::erase_if(store->joined_retirements_, [&](JoinedRetirements& joined) {
      if (!joined.transaction_.Settled()) return false;
      records.insert(records.end(),
                     std::make_move_iterator(joined.records_.begin()),
                     std::make_move_iterator(joined.records_.end()));
      return true;
    });
    if (!records.empty()) {
      active_settlements_.fetch_add(1, std::memory_order_acq_rel);
      const auto dead =
          co_await MarkRetiredRecordsDead(store, {}, std::move(records));
      if (!dead.ok()) co_return dead;
      poll = kTxPredecessorPoll;
      continue;
    }
    // Without a commit the pages stay charged, like the versions that the
    // transaction itself replaced. Recovery may need them.
    if (store->write_failed_ || DurabilityFailed()) co_return absl::OkStatus();
    const auto waited = co_await bycorf::SleepFor(*store->worker_, poll);
    if (!waited.ok()) co_return waited;
    poll = std::min(2 * poll, kJoinedRetirementPollMax);
  }
  co_return absl::OkStatus();
}

Task<bool> StorageEngine::Impl::LockAllocationGate(WorkerStore& store,
                                                   AsyncMutex& gate,
                                                   AllocationPurpose purpose) {
  const auto& refused =
      store.refused_allocations_[static_cast<std::size_t>(purpose)];
  const auto refused_before = refused;
  co_await gate.Lock();
  co_return purpose == AllocationPurpose::kDelete || refused == refused_before;
}

// Allocates a block for this writer inline. `unlock_writer` releases the
// store-state mutex across the allocation so appends behind this one keep
// flowing; the caller must revalidate whatever it read before the call. The
// caller retains its stream allocation gate while capacity waits release store
// state. Queued appends recheck the stream after acquiring that gate, and try
// again without waiting if this elected allocator was refused.
Task<absl::StatusOr<ReservedBlock>> StorageEngine::Impl::AcquireWriteBlock(
    WorkerStore& store, AllocationPurpose purpose, bool unlock_writer,
    bool wait) {
  const bool for_defrag = purpose == AllocationPurpose::kDefrag ||
                          purpose == AllocationPurpose::kPromotion;
  if (unlock_writer) {
    store.store_state_mutex_.Unlock(*store.worker_);
  }
  LAVIK_FAULT_INJECT(
      // Deterministically hold the elected foreground allocator after it
      // releases store_state_mutex_. Tests use this to prove that a peer for
      // the same stream waits on the allocation gate instead of allocating a
      // spare block. Only the first foreground allocation pauses.
      static std::atomic<bool> tx_active_pause_claimed = false;
      const char* tx_active_pause_text =
          std::getenv("LAVIK_TX_ACTIVE_BLOCK_PAUSE_MS");
      bool expected_tx_active_pause = false;
      if (!for_defrag && unlock_writer && tx_active_pause_text != nullptr &&
          tx_active_pause_claimed.compare_exchange_strong(
              expected_tx_active_pause, true, std::memory_order_acq_rel)) {
        char* end = nullptr;
        const unsigned long pause_ms =
            std::strtoul(tx_active_pause_text, &end, 10);
        if (end != tx_active_pause_text && *end == '\0' && pause_ms != 0) {
          // Test-only observability: e2e fixtures poll the server log for this
          // marker to confirm the pause is actually in effect instead of
          // guessing with sleeps.
          spdlog::warn(
              "LAVIK_TX_ACTIVE_BLOCK_PAUSE_MS pausing foreground allocation "
              "for {} ms",
              pause_ms);
          absl::Status paused = co_await bycorf::SleepFor(
              *store.worker_, std::chrono::milliseconds(pause_ms));
          if (!paused.ok()) {
            co_await store.store_state_mutex_.Lock();
            co_return paused;
          }
        }
      });
  absl::StatusOr<ReservedBlock> allocated{
      absl::Status(absl::StatusCode::kUnavailable, "storage is shutting down")};
  // A writer racing shutdown must not park behind an allocation the shutdown
  // flush is waiting out; a dropped commit chain is simply discarded at
  // recovery (never half-kept). Defrag keeps allocating from its reserve.
  if (for_defrag ||
      !shutdown_flush_requested_.load(std::memory_order_acquire)) {
    // Capture before allocation can suspend: a cleaner finishing between FULL
    // and waiter registration still earns one final allocation attempt. These
    // loads occur only when acquiring a physical block, not on every append.
    const bool may_wait_for_cleaner = !for_defrag && unlock_writer && wait;
    const auto compact = unlock_writer ? CompactFullerBlocks::kAfterCleaner
                                       : CompactFullerBlocks::kNever;
    auto completed_before =
        may_wait_for_cleaner
            ? tx_cleaner_completed_rounds_.load(std::memory_order_acquire)
            : 0;
    auto space_before =
        may_wait_for_cleaner
            ? space_reclaim_generation_.load(std::memory_order_acquire)
            : 0;
    allocated = co_await AllocateBlock(store, purpose, compact, wait);
    if (may_wait_for_cleaner) {
      const auto give_up = std::chrono::steady_clock::now() + kMaxCleanerWait;
      const auto device_full = [&] {
        return !allocated.ok() && allocated.status()
                                      .GetPayload(kDiskSpaceExhaustionTypeUrl)
                                      .has_value();
      };
      // A long pause hides what changed since the last round, such as the end
      // of the lease that kept a block.
      const auto next_round_helps = [&] {
        return tx_cleaner_progressed_.load(std::memory_order_acquire) ||
               tx_cleaner_unreadable_.load(std::memory_order_acquire) ||
               (tx_cleaner_long_pause_.load(std::memory_order_acquire) &&
                tx_cleaner_dirty_.load(std::memory_order_acquire));
      };
      while (device_full()) {
        const bool retry = co_await AwaitRunningTxCleanerForCapacity(
            store, completed_before, space_before,
            next_round_helps()
                ? std::min(give_up,
                           std::chrono::steady_clock::now() + kCleanerRoundGap)
                : std::chrono::steady_clock::time_point{});
        if (!retry) break;
        const auto completed =
            tx_cleaner_completed_rounds_.load(std::memory_order_acquire);
        space_before =
            space_reclaim_generation_.load(std::memory_order_acquire);
        allocated = co_await AllocateBlock(store, purpose, compact);
        // Several owners can wake for one block. A loser can wait for further
        // progress in this same round, and for the next round if this one
        // retired blocks. Never follow the persistent driver's no-progress
        // rounds, and bound the wait, so that a full device still answers.
        if (std::chrono::steady_clock::now() >= give_up) break;
        if (completed != completed_before) {
          if (!tx_cleaner_progressed_.load(std::memory_order_acquire)) break;
          completed_before = completed;
        }
      }
      // The cleaner did not help in time.
      if (device_full() && defrag_live_limit_.load(std::memory_order_acquire) <
                               kDefragLiveLimits.back())
        allocated = co_await AllocateBlock(store, purpose,
                                           CompactFullerBlocks::kAlways);
      // Each worker may keep a transaction block open that is almost empty,
      // while the block of this worker is full or missing. Without deletions
      // here, clients that delete keys of several workers cannot go on, and
      // no other block may ever become free. One at a time is enough.
      if (purpose == AllocationPurpose::kDelete && device_full() &&
          !tx_block_handover_.exchange(true, std::memory_order_acq_rel)) {
        struct Handover {
          std::atomic<bool>& active_;
          ~Handover() { active_.store(false, std::memory_order_release); }
        } handover{tx_block_handover_};
        // A round that is already running does not see the block yet.
        constexpr int kRounds = 3;
        const bool sealed = co_await SealSparseTxBlock();
        for (int round = 0; sealed && round < kRounds && device_full();
             ++round) {
          completed_before =
              tx_cleaner_completed_rounds_.load(std::memory_order_acquire);
          space_before =
              space_reclaim_generation_.load(std::memory_order_acquire);
          if (!co_await AwaitRunningTxCleanerForCapacity(
                  store, completed_before, space_before,
                  std::chrono::steady_clock::now() + kCleanerRoundGap))
            break;
          allocated = co_await AllocateBlock(store, purpose, compact);
        }
      }
      if (device_full()) [[unlikely]] {
        ++store.refused_allocations_[static_cast<std::size_t>(purpose)];
        refused_writes_.fetch_add(1, std::memory_order_relaxed);
      }
    }
  }
  if (unlock_writer) {
    co_await store.store_state_mutex_.Lock();
  }
  if (store.write_failed_ || RuntimeFailureLatched()) {
    // The writer fail-stopped while the allocation waited; report that
    // instead of appending into a stream that will never flush.
    if (allocated.ok()) {
      if (unlock_writer) {
        store.store_state_mutex_.Unlock(*store.worker_);
      }
      (void)co_await ReturnReservedBlock(*allocated);
      if (unlock_writer) {
        co_await store.store_state_mutex_.Lock();
      }
    }
    co_return absl::Status(absl::StatusCode::kFailedPrecondition,
                           "storage writer is stopped after an IO failure");
  }
  if (!allocated.ok() && !for_defrag &&
      (shutdown_flush_requested_.load(std::memory_order_acquire) ||
       store.worker_->stop_requested()))
    co_return absl::UnavailableError("storage is shutting down");
  if (!allocated.ok() && !for_defrag && store.standby_block_ &&
      allocated.status().GetPayload(kDiskSpaceExhaustionTypeUrl).has_value()) {
    // The ordinary successor is still unwritten foreground capacity. Keeping
    // it private to that stream can strand a full transaction tail after
    // expiration, even though this worker already owns a usable block.
    // Transfer it under store state; no new allocation or reserve is needed.
    allocated = *store.standby_block_;
    store.standby_block_.reset();
    LAVIK_FAULT_INJECT(
        if (LAVIK_FAULT_MATCHES("LAVIK_TRACE_STANDBY_BLOCKS", "1"))
            spdlog::info("foreground fallback consumed standby block {}",
                         allocated->block_id_););
  }
  co_return allocated;
}

// Hands a reserved-but-unwritten block back to its device's ready pool. The
// allocation bit is already durably set, which is exactly the state pool
// entries are in; the next consumer stamps a fresh allocation epoch.
Task<absl::Status> StorageEngine::Impl::ReturnReservedBlock(
    ReservedBlock block) {
  const std::size_t device_index = DeviceIndexForBlock(block.block_id_);
  co_return co_await bycorf::SubmitTaskTo(
      device_allocators_[device_index]->owner_,
      [this, device_index, block]() -> Task<absl::Status> {
        DeviceAllocator& allocator = *device_allocators_[device_index];
        co_await allocator.mutex_.Lock();
        UnlockGuard unlock(&allocator.mutex_,
                           stores_[allocator.owner_]->worker_);
        allocator.ready_blocks_.push_back(block.block_id_);
        co_return absl::OkStatus();
      });
}

void StorageEngine::Impl::EnsureStandbyBlock(WorkerStore& store) {
  if (!store.active_block_.has_value() || store.standby_block_.has_value() ||
      store.standby_prefetch_pending_ ||
      store.standby_prefetch_for_block_ == store.active_block_->block_id_ ||
      store.write_failed_ || RuntimeFailureLatched() ||
      shutdown_flush_requested_.load(std::memory_order_acquire)) {
    return;
  }
  const std::uint64_t source_block_id = store.active_block_->block_id_;
  const std::uint64_t source_epoch = store.active_block_->allocation_epoch_;
  store.standby_prefetch_for_block_ = source_block_id;
  store.standby_prefetch_pending_ = true;
  store.worker_->Spawn(
      PrefetchStandbyBlock(&store, source_block_id, source_epoch));
}

Task<absl::Status> StorageEngine::Impl::PrefetchStandbyBlock(
    WorkerStore* store, std::uint64_t source_block_id,
    std::uint64_t source_epoch) {
  // The same stateful gate used by rollover is the completion handshake: a
  // writer that reaches the end of the active block waits behind this task,
  // then observes either the published standby or a normal inline retry.
  // There is no edge-triggered notification that can fire before it waits.
  co_await store->active_block_allocation_mutex_.Lock();
  UnlockGuard allocation_unlock(&store->active_block_allocation_mutex_,
                                store->worker_);

  co_await store->store_state_mutex_.Lock();
  const bool should_allocate =
      store->standby_prefetch_pending_ &&
      store->standby_prefetch_for_block_ == source_block_id &&
      !store->standby_block_.has_value() && store->active_block_.has_value() &&
      store->active_block_->block_id_ == source_block_id &&
      store->active_block_->allocation_epoch_ == source_epoch &&
      !store->write_failed_ && !RuntimeFailureLatched() &&
      !shutdown_flush_requested_.load(std::memory_order_acquire);
  store->store_state_mutex_.Unlock(*store->worker_);

  absl::StatusOr<ReservedBlock> allocated{
      absl::CancelledError("standby prefetch is no longer needed")};
  if (should_allocate) {
    absl::Status pause_status = absl::OkStatus();
    LAVIK_FAULT_INJECT(
        static std::atomic<bool> standby_pause_claimed = false;
        const char* standby_pause_text =
            std::getenv("LAVIK_STANDBY_PREFETCH_PAUSE_MS");
        bool expected_standby_pause = false;
        if (standby_pause_text != nullptr &&
            standby_pause_claimed.compare_exchange_strong(
                expected_standby_pause, true, std::memory_order_acq_rel)) {
          char* end = nullptr;
          const unsigned long pause_ms =
              std::strtoul(standby_pause_text, &end, 10);
          if (end != standby_pause_text && *end == '\0' && pause_ms != 0) {
            spdlog::warn(
                "LAVIK_STANDBY_PREFETCH_PAUSE_MS pausing standby prefetch "
                "for {} ms",
                pause_ms);
            pause_status = co_await bycorf::SleepFor(
                *store->worker_, std::chrono::milliseconds(pause_ms));
          }
        });
    if (pause_status.ok()) {
      allocated =
          co_await AllocateBlock(*store, AllocationPurpose::kForeground);
    } else {
      allocated = pause_status;
    }
  }

  co_await store->store_state_mutex_.Lock();
  const bool publish =
      allocated.ok() && store->standby_prefetch_pending_ &&
      store->standby_prefetch_for_block_ == source_block_id &&
      !store->standby_block_.has_value() && store->active_block_.has_value() &&
      store->active_block_->block_id_ == source_block_id &&
      store->active_block_->allocation_epoch_ == source_epoch &&
      !store->write_failed_ && !RuntimeFailureLatched() &&
      !shutdown_flush_requested_.load(std::memory_order_acquire);
  if (publish) {
    store->standby_block_ = *allocated;
    store->standby_prefetch_pending_ = false;
    LAVIK_FAULT_INJECT(
        if (LAVIK_FAULT_MATCHES("LAVIK_TRACE_STANDBY_BLOCKS", "1"))
            spdlog::info("standby prefetch published block {}",
                         allocated->block_id_););
    store->store_state_mutex_.Unlock(*store->worker_);
    co_return absl::OkStatus();
  }
  store->store_state_mutex_.Unlock(*store->worker_);

  // Keep pending true until a stale reservation is back in the device pool.
  // Shutdown polls this bit before destroying WorkerStore and allocator state.
  if (allocated.ok()) {
    (void)co_await ReturnReservedBlock(*allocated);
  }
  co_await store->store_state_mutex_.Lock();
  store->standby_prefetch_pending_ = false;
  store->store_state_mutex_.Unlock(*store->worker_);
  co_return absl::OkStatus();
}

Task<absl::StatusOr<std::shared_ptr<const std::vector<ExtentRef>>>>
StorageEngine::Impl::WriteExtentValueLocked(
    WorkerStore& store, std::string_view first, std::string_view second,
    RecordPayloadCursor* cursor, [[maybe_unused]] std::string_view fault_key,
    AllocationPurpose purpose, bool force_crc) {
  // System-state/catalog extents remain checksummed regardless of the data
  // write policy; ordinary extents carry their own policy through relocation.
  const bool no_crc = !force_crc && !options_.record_crc_;
  if (cursor != nullptr && (!first.empty() || !second.empty())) {
    co_return absl::InvalidArgumentError(
        "extent writer requires either spans or a payload cursor");
  }
  const std::uint64_t logical_bytes =
      cursor != nullptr
          ? cursor->encoded_bytes()
          : static_cast<std::uint64_t>(first.size()) + second.size();
  if (logical_bytes == 0 || logical_bytes > kMaxRecordPayloadBytes) {
    co_return absl::Status(absl::StatusCode::kOutOfRange,
                           "record payload exceeds the 1 GiB limit");
  }
  auto refs = std::make_shared<std::vector<ExtentRef>>();
  refs->reserve((logical_bytes + kExtentPayloadBytes - 1) /
                kExtentPayloadBytes);
  auto reclaim_allocated = [&]() {
    if (!refs->empty()) {
      SpawnExtentReclaim(store,
                         std::shared_ptr<const std::vector<ExtentRef>>(refs));
    }
  };
  std::uint64_t payload_offset = 0;
  std::uint32_t extent_index = 0;
  while (payload_offset < logical_bytes) {
    absl::StatusOr<ReservedBlock> reserved =
        absl::UnknownError("allocation not dispatched");
    if (purpose == AllocationPurpose::kShutdownMetadata) {
      // Only the final system-state certificate uses this bounded allocation
      // after foreground admission closes. It cannot reopen a record stream,
      // wait for defrag, or start allocator prefetch behind the shutdown drain.
      store.store_state_mutex_.Unlock(*store.worker_);
      reserved = co_await AllocateBlock(store, purpose);
      co_await store.store_state_mutex_.Lock();
    } else {
      reserved = co_await AcquireWriteBlock(store, purpose,
                                            /*unlock_writer=*/true);
    }
    if (!reserved.ok()) {
      reclaim_allocated();
      co_return reserved.status();
    }
    const std::size_t payload_bytes =
        static_cast<std::size_t>(std::min<std::uint64_t>(
            kExtentPayloadBytes, logical_bytes - payload_offset));
    BlockState& state = CreateBlockState(store, reserved->block_id_,
                                         reserved->allocation_epoch_);
    state.committed_bytes_ =
        static_cast<std::uint32_t>(kBlockHeaderBytes + payload_bytes);
    // An extent block is written whole right here and never enters the flush
    // queue, so it needs no staging slot.
    state.live_bytes_ = static_cast<std::uint32_t>(payload_bytes);
    state.allocated_ = true;
    state.kind_ = BlockKind::kPayloadExtent;
    refs->push_back(ExtentRef{
        .block_id_ = reserved->block_id_,
        .allocation_epoch_ = reserved->allocation_epoch_,
        .payload_bytes_ = static_cast<std::uint32_t>(payload_bytes),
        .payload_checksum_ = 0,
    });
    std::uint16_t write_buffer_id = 0;
    if (!store.buffers_.TryAcquireWriteBuffer(&write_buffer_id)) {
      // Flush and return active buffers without discarding their append tails.
      YieldOneWriteBuffer(store, store.buffers_.write_waiter_count() + 1);
      store.store_state_mutex_.Unlock(*store.worker_);
      auto acquired = co_await store.buffers_.AcquireWriteBuffer();
      co_await store.store_state_mutex_.Lock();
      if (!acquired.ok()) {
        reclaim_allocated();
        co_return acquired.status();
      }
      write_buffer_id = *acquired;
    }
    auto release_buffer = [&]() {
      store.buffers_.ReleaseWriteBuffer(write_buffer_id);
    };
    FixedBuffer staging = store.buffers_.write_buffer(write_buffer_id);
    if (staging.data_ == nullptr || staging.size_ < kStorageBlockBytes) {
      release_buffer();
      reclaim_allocated();
      co_return absl::Status(absl::StatusCode::kInternal,
                             "extent staging buffer is smaller than a block");
    }
    auto allocated_lsn = AllocateLsn(store);
    if (!allocated_lsn.ok()) {
      release_buffer();
      reclaim_allocated();
      co_return allocated_lsn.status();
    }
    // This extent is not reachable from any root yet. Its live-byte charge
    // and explicit pin keep allocation identity stable while this coroutine
    // exclusively owns the buffer/cursor. Only private bytes and device IO
    // are touched outside store state; body-before-header durability is intact.
    state.PinLocal();
    auto write_extent = [&]() -> Task<absl::Status> {
      LAVIK_FAULT_INJECT(if (extent_index == 0) {
        const auto paused = co_await PauseGroupedWriteForTest(
            *store.worker_, fault_key, "extent");
        if (!paused.ok()) co_return paused;
      });
      std::fill_n(staging.data_, kStorageBlockBytes, std::byte{0});
      std::size_t copied = 0;
      if (cursor != nullptr) {
        auto copied_status = cursor->Read(std::span<std::byte>(
            staging.data_ + kBlockHeaderBytes, payload_bytes));
        if (!copied_status.ok()) {
          co_return copied_status;
        }
        copied = payload_bytes;
      }
      while (copied < payload_bytes) {
        const std::uint64_t logical_offset = payload_offset + copied;
        const std::string_view source =
            logical_offset < first.size() ? first : second;
        const std::size_t source_offset =
            logical_offset < first.size()
                ? static_cast<std::size_t>(logical_offset)
                : static_cast<std::size_t>(logical_offset - first.size());
        const std::size_t chunk =
            std::min(payload_bytes - copied, source.size() - source_offset);
        std::memcpy(staging.data_ + kBlockHeaderBytes + copied,
                    source.data() + source_offset, chunk);
        copied += chunk;
      }
      const auto payload = std::span<const std::byte>(
          staging.data_ + kBlockHeaderBytes, payload_bytes);
      const std::uint32_t payload_checksum = no_crc ? 0 : Crc32c(payload);
      refs->back() = ExtentRef{
          .block_id_ = reserved->block_id_,
          .allocation_epoch_ = reserved->allocation_epoch_,
          .payload_bytes_ = static_cast<std::uint32_t>(payload_bytes),
          .payload_checksum_ = payload_checksum,
      };
      BlockHeader header{
          .magic_ = kBlockMagic,
          .allocation_epoch_ = reserved->allocation_epoch_,
          .header_bytes_ = kBlockHeaderBytes,
          .block_bytes_ = kStorageBlockBytes,
          .writer_id_ = store.worker_->id(),
          .committed_bytes_ =
              static_cast<std::uint32_t>(kBlockHeaderBytes + payload_bytes),
          .record_count_ = 0,
          .max_lsn_ = *allocated_lsn,
          .header_sequence_ = 1,
          .checksum_ = 0,
          .layout_worker_count_ = worker_count_,
          .kind_ = BlockKind::kPayloadExtent,
          .extent_no_crc_ = static_cast<std::uint8_t>(no_crc),
          .reserved_ = {},
          .extent_index_ = extent_index,
          .extent_payload_bytes_ = static_cast<std::uint32_t>(payload_bytes),
          .extent_payload_checksum_ = payload_checksum,
      };
      EncodeBlockHeader(header, std::span<std::byte, kBlockHeaderSlotBytes>(
                                    staging.data_, kBlockHeaderSlotBytes));
      std::memset(staging.data_ + kBlockHeaderSlotBytes, 0,
                  kBlockHeaderBytes - kBlockHeaderSlotBytes);
      const auto [file_id, block_offset] = FileOffset(reserved->block_id_);
      // Start at the second header slot, which staging left zero. An extent
      // block only ever writes slot 0, so this durably clears whatever header
      // the block carried in a previous life before the new one commits.
      const std::size_t write_begin = kBlockHeaderSlotBytes;
      const std::size_t write_bytes =
          kBlockHeaderBytes + AlignDirect(payload_bytes);
      if (options_.archive_) {
        auto status = co_await SetArchiveDirty(reserved->block_id_, true);
        if (!status.ok()) co_return status;
      }
      bool write_ok = true;
      absl::Status write_status = absl::OkStatus();
      for (std::size_t offset = write_begin; offset < write_bytes;) {
        const std::size_t chunk =
            std::min(options_.max_flush_write_bytes_, write_bytes - offset);
        auto written = co_await WriteStorageBuffer(
            *store.worker_, store.files_[file_id],
            std::span<const std::byte>(staging.data_ + offset, chunk),
            store.buffers_.buffer_registered(write_buffer_id), staging,
            block_offset + offset);
        if (!written.ok() || *written != chunk) {
          write_ok = false;
          write_status = written.ok()
                             ? absl::Status(absl::StatusCode::kInternal,
                                            "short extent block write")
                             : written.status();
          break;
        }
        offset += chunk;
      }
      if (write_ok) {
        write_status =
            co_await SyncStorageFile(*store.worker_, store.files_[file_id]);
      }
      if (write_status.ok()) {
        auto written = co_await WriteStorageBuffer(
            *store.worker_, store.files_[file_id],
            std::span<const std::byte>(staging.data_, kBlockHeaderSlotBytes),
            store.buffers_.buffer_registered(write_buffer_id), staging,
            block_offset);
        if (!written.ok() || *written != kBlockHeaderSlotBytes) {
          write_status = written.ok()
                             ? absl::Status(absl::StatusCode::kInternal,
                                            "short extent header write")
                             : written.status();
        }
      }
      if (write_status.ok()) {
        write_status =
            co_await SyncStorageFile(*store.worker_, store.files_[file_id]);
      }
      if (write_status.ok() && options_.dependency_block_flush_) {
        // The extent is still private and pinned. A referencing record or
        // system root can become visible only after this acknowledgement.
        write_status = co_await options_.dependency_block_flush_(
            {reserved->block_id_, kBlockHeaderBytes,
             std::span<const std::byte, kBlockHeaderSlotBytes>(
                 staging.data_, kBlockHeaderSlotBytes),
             payload});
      }
      if (write_status.ok() && options_.archive_)
        QueueArchiveClear(store, reserved->block_id_);
      co_return write_status;
    };
    store.store_state_mutex_.Unlock(*store.worker_);
    absl::Status extent_status;
    std::exception_ptr exception;
    try {
      extent_status = co_await write_extent();
    } catch (...) {
      exception = std::current_exception();
    }
    // Restore the caller's lock invariant on every exit, including failure to
    // allocate the IO coroutine frame. No destructor attempts an async lock.
    co_await store.store_state_mutex_.Lock();
    assert(state.allocation_epoch_ == reserved->allocation_epoch_ &&
           state.pin_count() != 0);
    UnpinBlock(store, state, reserved->block_id_);
    release_buffer();
    if (exception) {
      reclaim_allocated();
      std::rethrow_exception(exception);
    }
    if (!extent_status.ok()) {
      LatchRuntimeFailure(store);
      reclaim_allocated();
      co_return extent_status;
    }
    if (store.write_failed_) {
      reclaim_allocated();
      co_return absl::FailedPreconditionError(
          "storage writer stopped during extent IO");
    }
    // The first extent has a durable header and allocation bit, but the
    // remaining payload and keyed manifest have not been published. Recovery
    // must reclaim this orphan without losing the previous complete value.
    if (payload_offset == 0 && payload_bytes < logical_bytes) {
      LAVIK_MAYBE_CRASH_AT("extent-first-part-durable");
    }
    payload_offset += payload_bytes;
    ++extent_index;
  }
  if (cursor != nullptr) {
    auto finished = cursor->Finish();
    if (!finished.ok()) {
      reclaim_allocated();
      co_return finished;
    }
  }
  co_return std::shared_ptr<const std::vector<ExtentRef>>(std::move(refs));
}

Task<absl::Status> StorageEngine::Impl::AppendLocked(
    WorkerStore& store, WorkerStore::PartitionStore& partition,
    std::uint8_t db_id, std::string_view key, const Digest& digest,
    std::string_view value, RecordKind kind, ValueType value_type,
    std::uint64_t expire_at_ms, TxShardWrites* tx, std::uint64_t logical_size,
    std::unique_ptr<std::vector<RetiredRecord>> commit_retirements,
    std::uint64_t* committed_sequence, ReplicationCommandAppend* replication,
    bool capture_fullsync, TxUndoLog* replacement_undo,
    const MutationPrecondition* mutation_precondition,
    GroupMutationWrite* grouped, const InlineRecordPayload* inline_payload,
    SetLatencyTrace* trace, bool expiration) {
  if (RuntimeFailureLatched()) {
    co_return absl::FailedPreconditionError(
        "storage writer is stopped after an IO failure");
  }
  const auto activation = EnsureDatabaseIndexes(store, db_id);
  if (!activation.ok()) co_return activation;
  const auto value_bytes =
      inline_payload ? inline_payload->encoded_bytes() : value.size();
  // Compact editors borrow read leases through allocation waits. Oversized
  // results must use the existing promotion/extent path before reaching here.
  if (inline_payload &&
      (!value.empty() || grouped || replacement_undo ||
       kind != RecordKind::kValue || value_bytes >= kCollectionPromotionBytes))
    co_return absl::InvalidArgumentError("invalid compact encoder write");
  if (logical_size == std::numeric_limits<std::uint64_t>::max()) {
    logical_size = value_bytes;
  }
  if (!ValidRecordKeySize(key.size())) {
    co_return absl::OutOfRangeError("record key exceeds storage limit");
  }
  // Ordinary full String writes enter the same grouped publication boundary
  // as incremental segment writes. Compensation retains its saved layout and
  // undo receipt; grouped compensation has its own graph restore path.
  if (!grouped && !replacement_undo && kind == RecordKind::kValue &&
      value_type == ValueType::kString && ShouldGroupString(value.size())) {
    assert(!commit_retirements && !committed_sequence);
    if (logical_size != value.size())
      co_return absl::InvalidArgumentError(
          "String length does not match metadata");
    co_return co_await WriteGroupedStringLocked(
        store, partition, db_id, key, digest, value, expire_at_ms, tx,
        replication, mutation_precondition, nullptr, {},
        trace ? trace->diagnostics_ : nullptr);
  }
  std::optional<ExplicitWriteRoot> replica_write_root;
  std::optional<std::uint64_t> replica_mutation_sequence;
  if (replica_loading_.load(std::memory_order_acquire)) [[unlikely]] {
    auto* sync = partition.replica_sync_.get();
    if (sync == nullptr || !sync->command_sequence_.has_value()) {
      co_return absl::FailedPreconditionError(
          "replica command arrived outside its apply context");
    }
    replica_mutation_sequence = *sync->command_sequence_;
    replica_write_root.emplace(ExplicitWriteRoot{
        .index_ = &partition.indexes_[db_id],
        .live_key_count_ = &partition.live_key_count_[db_id],
        .store_live_key_count_ = &store.live_key_count_[db_id],
        .expiring_key_count_ = &partition.expiring_key_count_[db_id],
        .replication_epoch_ = sync->replication_epoch_,
        .db_epoch_ = sync->local_db_epochs_[db_id],
        .reject_older_sequence_ = true,
        .allow_equal_sequence_ = true,
    });
  }
  if (grouped != nullptr &&
      (grouped->sequence_ == 0 || grouped->root_ == nullptr ||
       (replica_mutation_sequence.has_value() &&
        *replica_mutation_sequence != grouped->sequence_))) {
    co_return absl::InvalidArgumentError("invalid grouped mutation sequence");
  }
  std::uint64_t mutation_sequence = grouped != nullptr ? grouped->sequence_
                                    : replica_mutation_sequence.has_value()
                                        ? *replica_mutation_sequence
                                        : ++partition.mutation_sequence_;
  std::shared_ptr<ReplicationCommandAppend> fullsync_command;
  if (replication != nullptr) {
    // FULL replay cannot inherit persistence from the source predecessor.
    // Its canonical mutation or a companion must establish the final TTL. A
    // delete does so for a key that has none afterwards.
    const bool deletes_first =
        replication->absent_predecessor_ && kind == RecordKind::kValue &&
        PrependReplicationDelete(&replication->args_, db_id, key);
    if (deletes_first
            ? expire_at_ms != 0
            : !replication->persistent_predecessor_ || expire_at_ms != 0 ||
                  !partition.fullsync_subscribers_.empty()) {
      AppendReplicationExpirationEffect(
          &replication->args_, db_id, db_id, key, kind == RecordKind::kValue,
          kind == RecordKind::kValue ? expire_at_ms : 0);
    }
    // Admitted effects may grow beyond the backlog budget. Validate the
    // encoding's argument and arithmetic bounds before changing data.
    const auto argc = replication->args_.size();
    const auto header_bytes = ReplicationCommandFixedHeaderBytes(argc);
    if (argc == 0 ||
        argc > static_cast<std::size_t>(
                   std::numeric_limits<std::int32_t>::max()) ||
        argc > (std::numeric_limits<std::size_t>::max() - header_bytes) /
                   sizeof(std::uint32_t)) {
      co_return absl::ResourceExhaustedError(
          "replication command argument count exceeds encoding limit");
    }
    std::size_t bytes = header_bytes + argc * sizeof(std::uint32_t);
    for (const auto& argument : replication->args_) {
      if (argument.size() > kMaxNativeReplicationArgumentBytes ||
          bytes > std::numeric_limits<std::size_t>::max() - argument.size()) {
        co_return absl::ResourceExhaustedError(
            "replication command exceeds encoding bounds");
      }
      bytes += argument.size();
    }
    replication->db_id_ = db_id;
    replication->partition_id_ = partition.id_;
    replication->partition_sequence_ = mutation_sequence;
    AccountReplicationCommand(replication);
    if (CapturesFullSync(store, partition)) [[unlikely]] {
      // Build the subscriber-owned copy before writing. Active sessions hold
      // fixed staging budgets; a physical allocation failure is fatal rather
      // than converted into a recoverable command error.
      auto owned_copy =
          std::make_shared<ReplicationCommandAppend>(*replication);
      // This copy owns distinct string buffers, so it needs its own charge.
      owned_copy->retained_owner_.reset();
      AccountReplicationCommand(owned_copy.get());
      fullsync_command = std::move(owned_copy);
    }
  }
  LAVIK_FAULT_INJECT({
    if (replication && grouped && grouped->root_ && grouped->root_->batch_ &&
        LAVIK_FAULT_MATCHES("LAVIK_GROUP_REPLICATION_PAUSE_KEY", key)) {
      const char* file = std::getenv("LAVIK_GROUP_REPLICATION_PAUSE_FILE");
      // One prepared attempt pauses after canonical TTL capture. Other groups
      // must still publish so its final batch admission can require key X.
      if (file && ::unlink((std::string(file) + ".arm").c_str()) == 0) {
        spdlog::info("grouped replication prepared before publication key={}",
                     key);
        store.store_state_mutex_.Unlock(*store.worker_);
        const auto paused = co_await fault_injection::PauseWhileFileExists(
            "LAVIK_GROUP_REPLICATION_PAUSE_FILE");
        co_await store.store_state_mutex_.Lock();
        if (!paused.ok()) co_return paused;
      }
    }
  });
  absl::Status status = absl::OkStatus();
  const bool key_indirect = key.size() > kInlineKeyMaxBytes;
  const std::uint64_t logical_payload_bytes =
      static_cast<std::uint64_t>(value_bytes);
  const std::size_t inline_bytes =
      AlignRecord(RecordHeaderBytes(key.size(), key_indirect, tx != nullptr,
                                    expire_at_ms != 0) +
                  static_cast<std::size_t>(logical_payload_bytes));
  bool persistent_predecessor = false;
  if (inline_bytes > kStorageBlockBytes - kBlockHeaderBytes) [[unlikely]] {
    // The payload of a rollback needs the reserve as much as its record.
    auto extents = co_await WriteExtentValueLocked(
        store, std::string_view{}, value, nullptr, {},
        replacement_undo != nullptr ? AllocationPurpose::kRollback
                                    : AllocationPurpose::kForeground);
    if (!extents.ok()) {
      co_return extents.status();
    }
    if (value_type == ValueType::kHash) {
      LAVIK_MAYBE_CRASH_AT("hash-extents-durable-before-root");
    }
    const std::string manifest = EncodeManifest(**extents);
    const RecordWriteRequest record_write{
        .key_ = key,
        .value_ = manifest,
        .digest_ = digest,
        .expire_at_ms_ = expire_at_ms,
        .mutation_sequence_ = mutation_sequence,
        .logical_size_ = logical_size,
        .tx_ = tx,
        .explicit_root_ =
            replica_write_root.has_value() ? &*replica_write_root : nullptr,
        .replacement_undo_ = replacement_undo,
        .known_partition_ = &partition,
        .group_ = grouped != nullptr ? grouped->root_ : nullptr,
        .mutation_precondition_ = mutation_precondition,
        .db_id_ = db_id,
        .kind_ = kind,
        .value_type_ = value_type,
        .external_ = true,
        .key_indirect_ = key_indirect,
        .mark_watched_ = true,
    };
    status = co_await WriteRecordLocked(
        store, record_write, *extents, std::move(commit_retirements), trace,
        nullptr, tx ? &persistent_predecessor : nullptr, value);
    if (!status.ok()) {
      store.worker_->Spawn(ReclaimExtents(&store, *extents));
    }
  } else {
    const RecordWriteRequest record_write{
        .key_ = key,
        .value_ = value,
        .inline_payload_ = inline_payload,
        .digest_ = digest,
        .expire_at_ms_ = expire_at_ms,
        .mutation_sequence_ = mutation_sequence,
        .logical_size_ = logical_size,
        .tx_ = tx,
        .explicit_root_ =
            replica_write_root.has_value() ? &*replica_write_root : nullptr,
        .replacement_undo_ = replacement_undo,
        .known_partition_ = &partition,
        .group_ = grouped != nullptr ? grouped->root_ : nullptr,
        .mutation_precondition_ = mutation_precondition,
        .db_id_ = db_id,
        .kind_ = kind,
        .value_type_ = value_type,
        .key_indirect_ = key_indirect,
        .mark_watched_ = true,
        .expiration_ = expiration,
    };
    status = co_await WriteRecordLocked(
        store, record_write, nullptr, std::move(commit_retirements), trace,
        nullptr, tx ? &persistent_predecessor : nullptr);
  }
  if (status.ok() && grouped && grouped->root_->batch_) {
    mutation_sequence = grouped->root_->batch_->sequence_;
    logical_size = grouped->root_->batch_->logical_size_;
    if (replication) replication->partition_sequence_ = mutation_sequence;
    if (fullsync_command)
      fullsync_command->partition_sequence_ = mutation_sequence;
  }
  if (status.ok() && committed_sequence != nullptr) {
    *committed_sequence = mutation_sequence;
  }
  if (status.ok() && replica_mutation_sequence.has_value()) {
    partition.mutation_sequence_ =
        std::max(partition.mutation_sequence_, mutation_sequence);
  }
  if (status.ok() && tx != nullptr) {
    ++tx->dataset_changes_;
    const auto previous_capacity = tx->expiration_effects_.capacity();
    tx->expiration_effects_.push_back(TxShardWrites::ExpirationEffect{
        .key_ = std::string(key),
        .expire_at_ms_ = kind == RecordKind::kValue ? expire_at_ms : 0,
        .db_id_ = db_id,
        .exists_ = kind == RecordKind::kValue,
        .persistent_predecessor_ = persistent_predecessor,
        .fullsync_capture_ = CapturesFullSync(store, partition),
    });
    // Account capacity growth and this key incrementally: a large MSET must
    // not rescan every earlier expiration entry after each individual write.
    const auto capacity = tx->expiration_effects_.capacity();
    std::size_t bytes = tx->expiration_charge_.bytes();
    if (capacity != previous_capacity) {
      bytes += AllocatorUsableSizeForRequest(
                   capacity * sizeof(TxShardWrites::ExpirationEffect)) -
               (previous_capacity == 0
                    ? 0
                    : AllocatorUsableSizeForRequest(
                          previous_capacity *
                          sizeof(TxShardWrites::ExpirationEffect)));
    }
    const auto& key_copy = tx->expiration_effects_.back().key_;
    if (key_copy.capacity() > std::string{}.capacity())
      bytes += AllocatorUsableSizeForRequest(key_copy.capacity() + 1);
    if (tx->expiration_charge_.bytes() == 0)
      tx->expiration_charge_.Account(CurrentMemoryAccountingShard(), bytes);
    else
      tx->expiration_charge_.Resize(bytes);
  }
  if (status.ok() && tx == nullptr) {
    RecordDatasetChanges();
  }
  if (status.ok() && replication != nullptr) {
    (void)TryEnqueueReplicationCommand(std::move(*replication));
  }
  if (status.ok() && capture_fullsync &&
      (tx != nullptr || CapturesFullSync(store, partition))) [[unlikely]] {
    auto make_effect = [&] {
      return SnapshotRecord{
          .kind_ = kind == RecordKind::kValue ? SnapshotRecord::Kind::kValue
                                              : SnapshotRecord::Kind::kDelete,
          .db_id_ = db_id,
          .db_epoch_ = DbEpoch(db_id),
          .mutation_sequence_ = mutation_sequence,
          .expire_at_ms_ = expire_at_ms,
          .value_type_ = value_type,
          .logical_size_ = logical_size,
          .key_ = std::string(key),
          .value_ = {},
      };
    };
    if (tx != nullptr) {
      std::vector<std::uint64_t> session_ids;
      session_ids.reserve(partition.fullsync_subscribers_.size());
      for (const auto& [session_id, capture] :
           partition.fullsync_subscribers_) {
        // Transaction events are not projected before FULLSYNC_CUT. Their
        // participant-local after-images remain captured through the final
        // transaction fence, including for partitions already tailing.
        (void)capture;
        const auto session = store.fullsync_sessions_.find(session_id);
        if (session != store.fullsync_sessions_.end() &&
            session->second.Capturing()) {
          session_ids.push_back(session_id);
        }
      }
      if (!session_ids.empty()) {
        tx->fullsync_effects_.push_back(TxShardWrites::FullSyncEffect{
            .partition_id_ = partition.id_,
            .record_ = make_effect(),
            .session_ids_ = std::move(session_ids),
        });
      }
    } else {
      SnapshotRecord effect = make_effect();
      FullSyncOnCommit(store, partition, effect, digest,
                       std::move(fullsync_command));
    }
  }
  co_return status;
}

void StorageEngine::Impl::InvalidateFullSyncSession(WorkerStore& store,
                                                    std::uint64_t session_id) {
  auto session = store.fullsync_sessions_.find(session_id);
  if (session != store.fullsync_sessions_.end()) {
    session->second.db_epoch_invalidated_ = true;
  }
  store.fullsync_publisher_capacity_ready_.NotifyAll(*store.worker_);
}

bool StorageEngine::Impl::TryConsumeFullSyncCoverageCredit(
    WorkerStore& store, std::uint64_t session_id,
    WorkerStore::FullSyncCapture& capture, std::size_t key_bytes,
    bool allocates_arena_entry) {
  constexpr std::size_t kArenaFixedBytes =
      ScanHashMapEntryArena::kSmallSpanAdmissionBytes;
  std::size_t bytes = kFullSyncReplacementMetadataBytes;
  if (key_bytes > (std::numeric_limits<std::size_t>::max() - bytes) / 2) {
    RecordMemoryRejection();
    InvalidateFullSyncSession(store, session_id);
    return false;
  }
  bytes += key_bytes * 2;
  // The first identity also pays for the arena span, direct bucket, and
  // container control allocations. The caller performs its first arena
  // insertion synchronously after this conversion, so foreground admission
  // cannot consume the gap between logical and allocator accounting.
  const bool consume_arena_credit =
      allocates_arena_entry && !capture.arena_credit_consumed_;
  if (consume_arena_credit) {
    if (bytes > std::numeric_limits<std::size_t>::max() - kArenaFixedBytes) {
      RecordMemoryRejection();
      InvalidateFullSyncSession(store, session_id);
      return false;
    }
    bytes += kArenaFixedBytes;
  } else if (!capture.arena_credit_consumed_) {
    // Override-only identities may use per-key credit, but they cannot spend
    // the physical-span slice that a later scanner/ACK needs to allocate the
    // arena. The separate control allowance remains available for a bounded
    // number of post-fence identities in an otherwise empty DB.
    auto session = store.fullsync_sessions_.find(session_id);
    if (session == store.fullsync_sessions_.end() ||
        session->second.db_epoch_invalidated_ ||
        session->second.available_memory_bytes_ < kArenaFixedBytes ||
        bytes > session->second.available_memory_bytes_ - kArenaFixedBytes) {
      RecordMemoryRejection();
      InvalidateFullSyncSession(store, session_id);
      return false;
    }
  }
  if (!TryConsumeFullSyncCredit(store, session_id, capture, bytes)) {
    return false;
  }
  if (consume_arena_credit) {
    capture.key_phases_.SetEntryArena(std::make_shared<ScanHashMapEntryArena>(
        ScanHashMapEntryArena::kMaximumPageId,
        /*externally_admitted=*/true,
        /*externally_accounted=*/true));
    capture.arena_credit_consumed_ = true;
  }
  return true;
}

bool StorageEngine::Impl::TryConsumeFullSyncCredit(
    WorkerStore& store, std::uint64_t session_id,
    WorkerStore::FullSyncCapture& capture, std::size_t bytes) {
  auto session = store.fullsync_sessions_.find(session_id);
  if (session == store.fullsync_sessions_.end() ||
      session->second.db_epoch_invalidated_ ||
      bytes > session->second.available_memory_bytes_ ||
      bytes > std::numeric_limits<std::size_t>::max() -
                  capture.memory_credit_bytes_) {
    RecordMemoryRejection();
    InvalidateFullSyncSession(store, session_id);
    return false;
  }
  ConsumeFullSyncMemory(bytes);
  session->second.available_memory_bytes_ -= bytes;
  capture.memory_credit_bytes_ += bytes;
  return true;
}

bool StorageEngine::Impl::TryConsumeFullSyncArenaCredit(
    WorkerStore& store, std::uint64_t session_id,
    WorkerStore::FullSyncCapture& capture) {
  if (capture.arena_credit_consumed_) return true;
  constexpr std::size_t kArenaFixedBytes =
      ScanHashMapEntryArena::kSmallSpanAdmissionBytes;
  if (!TryConsumeFullSyncCredit(store, session_id, capture, kArenaFixedBytes)) {
    return false;
  }
  capture.key_phases_.SetEntryArena(std::make_shared<ScanHashMapEntryArena>(
      ScanHashMapEntryArena::kMaximumPageId,
      /*externally_admitted=*/true,
      /*externally_accounted=*/true));
  capture.arena_credit_consumed_ = true;
  return true;
}

void StorageEngine::Impl::RestoreFullSyncCoverageCredit(
    WorkerStore& store, std::uint64_t session_id,
    WorkerStore::FullSyncCapture& capture) {
  if (capture.memory_credit_bytes_ == 0) return;
  auto session = store.fullsync_sessions_.find(session_id);
  assert(session != store.fullsync_sessions_.end());
  assert(session->second.available_memory_bytes_ <=
         session->second.reserved_memory_bytes_);
  assert(capture.memory_credit_bytes_ <=
         session->second.reserved_memory_bytes_ -
             session->second.available_memory_bytes_);
  RestoreFullSyncMemory(capture.memory_credit_bytes_);
  session->second.available_memory_bytes_ += capture.memory_credit_bytes_;
  capture.memory_credit_bytes_ = 0;
  capture.arena_credit_consumed_ = false;
}

void StorageEngine::Impl::ClearFullSyncCapture(
    WorkerStore& store, std::uint64_t session_id,
    WorkerStore::FullSyncCapture& capture) {
  for (auto& [_, pinned] : capture.pinned_values_) {
    if (pinned.collection_ != nullptr) {
      active_settlements_.fetch_add(1, std::memory_order_acq_rel);
      store.worker_->Spawn(
          ReleaseFullSyncCollection(std::move(pinned.collection_)));
    } else {
      store.worker_->Spawn(ReleaseFullSyncExtents(std::move(pinned.extents_)));
    }
  }
  capture.pinned_values_.clear();
  capture.pinned_values_.rehash(0);
  capture.pinned_values_charge_.Reset();
  capture.overrides_.clear();
  for (auto& latest : capture.latest_by_key_) {
    latest.clear();
    latest.rehash(0);
  }
  capture.replacement_credit_bytes_ = 0;
  capture.key_phases_.Clear();
  // Clear() releases entries and buckets, but the map still owns its arena
  // directory. Destroy that arena before restoring the logical credit; doing
  // so preserves the invariant that every consumed byte is either live in an
  // allocator-owned capture structure or available in the session reserve.
  capture.key_phases_ = WorkerStore::FullSyncCapture::KeyPhaseMap{};
  decltype(capture.pending_snapshot_keys_){}.swap(
      capture.pending_snapshot_keys_);
  capture.pending_snapshot_cursor_ = 0;

  // Container destruction publishes allocator frees synchronously. Restore
  // the logical reservation afterwards, so the next partition can consume the
  // same credit without ever hiding live coverage bytes from admission.
  RestoreFullSyncCoverageCredit(store, session_id, capture);
}

bool StorageEngine::Impl::CapturesFullSync(
    const WorkerStore& store,
    const WorkerStore::PartitionStore& partition) noexcept {
  for (const auto& [session_id, capture] : partition.fullsync_subscribers_) {
    (void)capture;
    const auto session = store.fullsync_sessions_.find(session_id);
    if (session != store.fullsync_sessions_.end() &&
        session->second.Capturing()) {
      return true;
    }
  }
  return false;
}

void StorageEngine::Impl::FullSyncOnCommit(
    WorkerStore& store, WorkerStore::PartitionStore& partition,
    const SnapshotRecord& record, const Digest& digest,
    std::shared_ptr<const ReplicationCommandAppend> command) {
  for (auto& [session_id, capture] : partition.fullsync_subscribers_) {
    FullSyncCaptureOnCommit(store, session_id, capture, record, digest,
                            command);
  }
}

void StorageEngine::Impl::FullSyncCaptureOnCommit(
    WorkerStore& store, std::uint64_t session_id,
    WorkerStore::FullSyncCapture& capture, const SnapshotRecord& record,
    const Digest& digest,
    std::shared_ptr<const ReplicationCommandAppend> command) {
  const auto active_session = store.fullsync_sessions_.find(session_id);
  if (active_session == store.fullsync_sessions_.end() ||
      !active_session->second.Capturing()) {
    return;
  }
  const auto db_phase = capture.db_phases_[record.db_id_];
  if (db_phase == WorkerStore::FullSyncCapture::DbPhase::kUnstarted) {
    return;
  }
  auto* phase = capture.key_phases_.Find(digest, record.key_);
  const bool has_ordered_base =
      db_phase == WorkerStore::FullSyncCapture::DbPhase::kTailing ||
      phase != nullptr;
  if (has_ordered_base) {
    // The first copy of this key was read, but it may still wait behind this
    // FIFO. The target would run a command without it, keep the result under
    // the newer sequence, and then skip the first copy as older. An after-image
    // does not need the first copy.
    const bool first_copy_pending =
        phase != nullptr &&
        phase->value_ ==
            WorkerStore::FullSyncCapture::KeyPhase::kBaselineInflight;
    if (command != nullptr && !first_copy_pending) {
      (void)TryEnqueueFullSyncCommand(store, session_id, std::move(command));
    } else {
      // Once this key has a baseline, every later effect shares its FIFO,
      // including expiration while other keys in this DB are still scanning.
      // Returning a covered key to override capture could send its newer type
      // before an older queued command. A tailing DB also no longer owns scan
      // credit, so its after-images must use the existing publisher admission.
      (void)TryEnqueueFullSyncRecord(store, session_id, record);
    }
    return;
  }
  // An uncovered key is represented by its latest after-image. A later
  // scanner observation skips it; an older ACK cannot erase a newer sequence.
  auto& latest_by_key = capture.latest_by_key_[record.db_id_];
  auto found = latest_by_key.find(record.key_);
  const bool replacing = found != latest_by_key.end();
  if (!replacing && !TryConsumeFullSyncCoverageCredit(
                        store, session_id, capture, record.key_.size(),
                        /*allocates_arena_entry=*/false)) {
    // The durable foreground mutation remains valid. Full sync is the
    // lower-priority consumer, so invalidate only that session before any
    // unbudgeted override container allocation can occur.
    return;
  }
  if (found != latest_by_key.end()) {
    auto previous = capture.overrides_.find(found->second);
    assert(previous != capture.overrides_.end());
    capture.overrides_.erase(previous);
    latest_by_key.erase(found);
  }
  if (!replacing) {
    auto session = store.fullsync_sessions_.find(session_id);
    std::size_t credit = kFullSyncReplacementMetadataBytes;
    if (record.key_.size() >
        (std::numeric_limits<std::size_t>::max() - credit) / 2) {
      InvalidateFullSyncSession(store, session_id);
      return;
    }
    credit += record.key_.size() * 2;
    if (session == store.fullsync_sessions_.end() ||
        credit > std::numeric_limits<std::size_t>::max() -
                     session->second.publish_queue_bytes_ ||
        credit > std::numeric_limits<std::size_t>::max() -
                     capture.replacement_credit_bytes_) {
      InvalidateFullSyncSession(store, session_id);
      return;
    }
    session->second.publish_queue_bytes_ += credit;
    capture.replacement_credit_bytes_ += credit;
  }
  auto [override, inserted] =
      capture.overrides_.emplace(record.mutation_sequence_, record);
  if (!inserted) {
    InvalidateFullSyncSession(store, session_id);
    return;
  }
  auto [latest, latest_inserted] = latest_by_key.emplace(
      std::string(record.key_), record.mutation_sequence_);
  (void)latest;
  if (!latest_inserted) {
    capture.overrides_.erase(override);
    InvalidateFullSyncSession(store, session_id);
  }
}

bool StorageEngine::Impl::TryEnqueueFullSyncCommand(
    WorkerStore& store, std::uint64_t session_id,
    std::shared_ptr<const ReplicationCommandAppend> command) {
  static_assert(sizeof(WorkerStore::FullSyncSessionState::PendingCommand) <=
                kReplicationPublisherItemMetadataBytes);
  auto session = store.fullsync_sessions_.find(session_id);
  if (session == store.fullsync_sessions_.end() ||
      !session->second.Capturing() || command == nullptr ||
      command->args_.empty()) {
    return false;
  }
  const auto staging_bytes = ReplicationCommandStagingBytes(command->args_);
  if (!staging_bytes.has_value()) {
    session->second.db_epoch_invalidated_ = true;
    store.fullsync_publisher_capacity_ready_.NotifyAll(*store.worker_);
    return false;
  }
  const std::size_t logical_bytes = *staging_bytes;
  auto& state = session->second;
  if (state.next_publish_id_ == 0) {
    state.db_epoch_invalidated_ = true;
    store.fullsync_publisher_capacity_ready_.NotifyAll(*store.worker_);
    return false;
  }
  if (logical_bytes >
      std::numeric_limits<std::size_t>::max() - state.publish_queue_bytes_) {
    state.db_epoch_invalidated_ = true;
    store.fullsync_publisher_capacity_ready_.NotifyAll(*store.worker_);
    return false;
  }
  const std::uint64_t id = state.next_publish_id_++;
  state.publish_queue_bytes_ += logical_bytes;
  if (!TryPreparePostMutationQueueSlot(&state.publish_queue_,
                                       state.publisher_admitted_items_)) {
    state.publish_queue_bytes_ -= logical_bytes;
    state.db_epoch_invalidated_ = true;
    RecordMemoryRejection();
    store.fullsync_publisher_capacity_ready_.NotifyAll(*store.worker_);
    return false;
  }
  state.publish_queue_.push_back_prepared(
      WorkerStore::FullSyncSessionState::PendingCommand{
          .id_ = id,
          .staging_bytes_ = logical_bytes,
          .command_ = std::move(command),
          .record_ = std::nullopt,
      });
  return true;
}

bool StorageEngine::Impl::TryEnqueueFullSyncRecord(
    WorkerStore& store, std::uint64_t session_id,
    const SnapshotRecord& record) {
  auto session = store.fullsync_sessions_.find(session_id);
  if (session == store.fullsync_sessions_.end() ||
      !session->second.Capturing()) {
    return false;
  }
  auto& state = session->second;
  auto& queued_records = state.queued_records_[record.db_id_];
  if (auto queued = queued_records.find(record.key_);
      queued != queued_records.end()) {
    // Commands for this key between the two effects stay correct: the target
    // skips a command whose sequence the record already covers.
    queued->second.mutation_sequence_ = record.mutation_sequence_;
    return true;
  }
  // The charge below covers the item, its lookup entry at the lowest load
  // factor after growth, and both copies of the key.
  static_assert(sizeof(WorkerStore::FullSyncSessionState::PendingCommand) +
                    2 * (sizeof(WorkerStore::FullSyncSessionState::
                                    QueuedRecordMap::value_type) +
                         1) <=
                kFullSyncReplacementMetadataBytes);
  std::size_t logical_bytes = kFullSyncReplacementMetadataBytes;
  if (record.key_.size() >
          (std::numeric_limits<std::size_t>::max() - logical_bytes) / 2 ||
      state.next_publish_id_ == 0) {
    state.db_epoch_invalidated_ = true;
    store.fullsync_publisher_capacity_ready_.NotifyAll(*store.worker_);
    return false;
  }
  logical_bytes += record.key_.size() * 2;
  if (logical_bytes >
      std::numeric_limits<std::size_t>::max() - state.publish_queue_bytes_) {
    state.db_epoch_invalidated_ = true;
    store.fullsync_publisher_capacity_ready_.NotifyAll(*store.worker_);
    return false;
  }
  const std::uint64_t id = state.next_publish_id_++;
  state.publish_queue_bytes_ += logical_bytes;
  if (!TryPreparePostMutationQueueSlot(&state.publish_queue_,
                                       state.publisher_admitted_items_)) {
    state.publish_queue_bytes_ -= logical_bytes;
    state.db_epoch_invalidated_ = true;
    RecordMemoryRejection();
    store.fullsync_publisher_capacity_ready_.NotifyAll(*store.worker_);
    return false;
  }
  WorkerStore::FullSyncSessionState::PendingCommand pending{
      .id_ = id,
      .staging_bytes_ = logical_bytes,
      .command_ = nullptr,
      .record_ = record,
  };
  state.publish_queue_.push_back_prepared(std::move(pending));
  queued_records.emplace(
      record.key_,
      WorkerStore::FullSyncSessionState::QueuedRecord{
          .id_ = id, .mutation_sequence_ = record.mutation_sequence_});
  return true;
}

void StorageEngine::Impl::EraseQueuedFullSyncRecord(
    WorkerStore::FullSyncSessionState& session, std::uint8_t db_id,
    WorkerStore::FullSyncSessionState::QueuedRecordMap::iterator queued) {
  auto& queued_records = session.queued_records_[db_id];
  queued_records.erase(queued);
  // The items that paid for a grown table are gone. A write load that never
  // stops keeps some entries, so do not wait until the table is empty. The
  // charge of an item covers two slots of the table, and up to four can be in
  // use here. A higher limit would resize the table for single keys that come
  // and go.
  if (queued_records.size() <= queued_records.capacity() / 4)
    queued_records.rehash(0);
}

void StorageEngine::Impl::PublishCommittedFullSyncEffects(
    TxShardWrites* shard) {
  if (shard == nullptr) return;
  WorkerStore& store = CurrentStore();
  for (const TxShardWrites::FullSyncEffect& effect : shard->fullsync_effects_) {
    auto& partition = PartitionFor(store, effect.partition_id_);
    for (std::uint64_t session_id : effect.session_ids_) {
      auto capture = partition.fullsync_subscribers_.find(session_id);
      if (capture == partition.fullsync_subscribers_.end()) continue;
      FullSyncCaptureOnCommit(store, session_id, capture->second,
                              effect.record_,
                              ComputeDigest(effect.record_.key_), nullptr);
    }
  }
  shard->fullsync_effects_.clear();
}

bool StorageEngine::Impl::ValidGroupedWrite(const RecordWriteRequest& request,
                                            std::uint64_t logical_size,
                                            std::uint64_t txid) noexcept {
  if (request.group_ == nullptr) return true;
  if (request.kind_ != RecordKind::kValue ||
      request.value_type_ < ValueType::kString ||
      request.value_type_ > ValueType::kStream ||
      request.mutation_sequence_ == 0) {
    return false;
  }

  const GroupRecordWrite& group = *request.group_;
  if (group.auxiliary_) {
    // Ordered page ids are opaque identities, not hash prefixes. Sorted Set
    // uses both namespaces: ordered score pages and hashed member pages.
    const bool ordered_page = request.value_type_ == ValueType::kString ||
                              request.value_type_ == ValueType::kList ||
                              request.value_type_ == ValueType::kStream ||
                              (request.value_type_ == ValueType::kSortedSet &&
                               IsOrderedPageId(group.id_));
    const bool valid_id =
        ordered_page ? IsOrderedPageId(group.id_) : group.id_.IsHashPrefix();
    return group.incarnation_ != 0 && valid_id && request.expire_at_ms_ == 0 &&
           request.explicit_root_ == nullptr &&
           (!group.retired_ || logical_size == 0) &&
           (group.batch_txid_ == 0 || txid != 0) &&
           (request.tx_ != nullptr || request.for_defrag_);
  }

  return (logical_size != 0 || request.value_type_ == ValueType::kStream) &&
         group.incarnation_ == 0 && group.id_ == GroupedRecordId{} &&
         !group.retired_ && group.batch_txid_ == 0 &&
         group.prepared_root_ != nullptr && group.publication_ != nullptr;
}

Task<absl::Status> StorageEngine::Impl::WriteRecordLocked(
    WorkerStore& store, const RecordWriteRequest& request,
    std::shared_ptr<const std::vector<ExtentRef>> extents,
    std::unique_ptr<std::vector<RetiredRecord>> commit_retirements,
    SetLatencyTrace* trace, DeferredCommitBatch* deferred_batch,
    bool* persistent_predecessor, std::string_view external_payload) {
  auto private_trace =
      !trace && request.tx_ ? MakeSetTrace(request.tx_->diagnostics_) : nullptr;
  if (!trace) trace = private_trace.get();
  // Direct FIFO handoff does not wake the remaining writers to yield a new
  // active buffer. A writer ahead of them must make its staging slot returnable
  // on every exit, including stale-relocation/validation failures after an
  // empty stream was installed. Executing returns hold store state, but forced
  // teardown can destroy a frame suspended without that lock. Never schedule
  // flush work then. A graceful shutdown request alone must still allow this
  // handoff: shutdown joins maintenance writers before its own seal/drain.
  struct FlushForWaitingWriters {
    Impl& engine_;
    WorkerStore& store_;
    ~FlushForWaitingWriters() {
      if (store_.worker_->stop_requested()) [[unlikely]]
        return;
      if (store_.buffers_.has_write_waiters())
        engine_.YieldOneWriteBuffer(store_,
                                    store_.buffers_.write_waiter_count());
    }
  } flush_for_waiters{*this, store};
  const std::size_t payload_bytes =
      request.inline_payload_ != nullptr
          ? request.inline_payload_->encoded_bytes()
          : request.value_.size();
  std::uint64_t logical_size = request.logical_size_;
  std::uint64_t mutation_sequence = request.mutation_sequence_;
  std::uint64_t txid = 0;
  if (store.write_failed_ || RuntimeFailureLatched() ||
      epoch_metadata_failed_.load(std::memory_order_acquire)) {
    co_return absl::Status(absl::StatusCode::kFailedPrecondition,
                           "storage writer is stopped after an IO failure");
  }
  if (logical_size == std::numeric_limits<std::uint64_t>::max()) {
    logical_size = payload_bytes;
  }
  if (request.tx_ != nullptr) {
    assert(request.tx_->txid_ != 0);
    txid = request.tx_->txid_;
    if (LAVIK_MAYBE_FAIL_TX_WRITE(request.key_)) {
      co_return absl::Status(absl::StatusCode::kInternal,
                             "injected transaction write fault");
    }
  }
  if (request.group_ != nullptr &&
      !ValidGroupedWrite(request, logical_size, txid)) {
    co_return absl::InvalidArgumentError("invalid grouped record write");
  }
  // A deletion on a full worker needs room for its bookkeeping before it can
  // give any memory back.
  const auto admission = request.kind_ == RecordKind::kTombstone
                             ? MemoryAdmission::kReclaim
                             : MemoryAdmission::kGrowth;
  const bool auxiliary =
      request.group_ != nullptr && request.group_->auxiliary_;
  const bool grouped_root =
      request.group_ != nullptr && !request.group_->auxiliary_;
  auto* batch = grouped_root ? request.group_->batch_ : nullptr;
  assert((!batch || (!request.for_defrag_ && !request.external_ &&
                     request.tx_ && !request.tx_->collect_undo_ &&
                     !batch->records_.empty() && batch->prepare_)) &&
         "invalid prepared group batch");
  if (request.inline_payload_ != nullptr &&
      (request.external_ || !request.value_.empty() ||
       (!auxiliary &&
        (request.group_ != nullptr || request.kind_ != RecordKind::kValue ||
         payload_bytes >= kCollectionPromotionBytes))))
    co_return absl::InvalidArgumentError(
        "invalid inline payload encoder write");
  struct FailIncompleteGroupedRoot {
    WorkerStore& store_;
    TxShardWrites* tx_;
    bool armed_ = false;
    bool completed_ = false;
    ~FailIncompleteGroupedRoot() {
      if (!armed_ || completed_) return;
      // A staged root carries the outer transaction's publication decision.
      // No later command may commit that decision after this command failed,
      // including when its coordinator lives on another healthy worker.
      store_.write_failed_ = true;
      if (tx_ != nullptr && tx_->grouped_decision_ != nullptr) {
        tx_->grouped_decision_->FailPending();
      }
    }
  } grouped_root_guard{store, request.tx_};
  if (request.kind_ == RecordKind::kTxCommit
          ? txid == 0
          : txid != 0 && request.for_defrag_) {
    co_return absl::InvalidArgumentError(
        "tagged records require a live transaction receipt");
  }
  if ((request.kind_ == RecordKind::kValue &&
       request.value_type_ == ValueType::kNone) ||
      (request.kind_ == RecordKind::kTombstone &&
       (request.value_type_ != ValueType::kNone || request.expire_at_ms_ != 0 ||
        logical_size != 0 ||
        (!request.external_ && !request.value_.empty()))) ||
      (request.external_ && (extents == nullptr || extents->empty() ||
                             request.kind_ == RecordKind::kTombstone)) ||
      (request.key_indirect_ && request.key_.empty())) {
    co_return absl::Status(absl::StatusCode::kInvalidArgument,
                           "invalid value type or expiration metadata");
  }
  const bool invalid_logical_size =
      (request.value_type_ == ValueType::kString &&
       logical_size > kMaxBitmapBytes) ||
      logical_size > std::numeric_limits<std::uint32_t>::max();
  if (!ValidRecordKeySize(request.key_.size()) || invalid_logical_size ||
      payload_bytes > kMaxRecordPayloadBytes) {
    co_return absl::Status(absl::StatusCode::kOutOfRange,
                           "record key and value exceed storage limits");
  }
  if (request.external_) {
    std::uint64_t extent_bytes = 0;
    for (const ExtentRef& ref : *extents) {
      if (ref.payload_bytes_ == 0 ||
          ref.payload_bytes_ > kMaxRecordPayloadBytes - extent_bytes) {
        co_return absl::Status(absl::StatusCode::kInvalidArgument,
                               "invalid external payload manifest");
      }
      extent_bytes += ref.payload_bytes_;
    }
    const bool exact_extent_bytes =
        request.kind_ != RecordKind::kValue ||
        (request.value_type_ == ValueType::kString && !request.group_);
    if (exact_extent_bytes && extent_bytes != logical_size) {
      co_return absl::Status(absl::StatusCode::kInvalidArgument,
                             "external payload length mismatch");
    }
  } else if (request.kind_ == RecordKind::kValue &&
             request.value_type_ == ValueType::kString && !request.group_ &&
             payload_bytes != logical_size) {
    co_return absl::Status(absl::StatusCode::kInvalidArgument,
                           "inline string length mismatch");
  }
  std::size_t record_header_bytes = 0;
  std::size_t total_disk_bytes = 0;
  std::size_t append_bytes = 0;
  // Runs again when this record joins a transaction, whose ID it then carries.
  const auto size_record = [&]() -> absl::Status {
    record_header_bytes =
        RecordHeaderBytes(request.key_.size(), request.key_indirect_, txid != 0,
                          request.expire_at_ms_ != 0, auxiliary);
    total_disk_bytes = AlignRecord(record_header_bytes + payload_bytes);
    if (total_disk_bytes > kStorageBlockBytes - kBlockHeaderBytes ||
        total_disk_bytes > options_.buffers_.write_buffer_bytes_)
      return absl::OutOfRangeError(
          "record payload does not fit an inline block");
    append_bytes = total_disk_bytes + (batch ? batch->disk_bytes_ : 0);
    if (append_bytes < total_disk_bytes ||
        append_bytes > kStorageBlockBytes - kBlockHeaderBytes ||
        append_bytes > options_.buffers_.write_buffer_bytes_)
      return absl::OutOfRangeError(
          "prepared group batch exceeds append capacity");
    return absl::OkStatus();
  };
  if (const auto sized = size_record(); !sized.ok()) co_return sized;

  // Logical partitions route keys, but physical append streams are per
  // worker. This keeps foreground writes local and bounds active 8 MiB
  // buffers by worker count rather than logical partition count.
  const bycorf::WorkerId writer_id = store.worker_->id();
  // Commit records are keyless and belong to no partition: they append
  // wherever their coordinator runs, and recovery reads them independently
  // of any partition's epochs.
  WorkerStore::PartitionStore* partition_ptr =
      (request.kind_ == RecordKind::kTxCommit || request.indirect_key_record_)
          ? nullptr
          : (request.known_partition_ != nullptr
                 ? request.known_partition_
                 : &PartitionForKey(store, request.key_));
  assert(request.known_partition_ == nullptr || request.key_indirect_ ||
         request.known_partition_->id_ == RedisSlot(request.key_));
  if (partition_ptr != nullptr) {
    const auto activation = EnsureDatabaseIndexes(store, request.db_id_);
    if (!activation.ok()) co_return activation;
  }
  RecordIndex* index_ptr =
      auxiliary ? nullptr
      : request.explicit_root_ != nullptr
          ? request.explicit_root_->index_
          : (partition_ptr == nullptr
                 ? nullptr
                 : &partition_ptr->indexes_[request.db_id_]);
  bool transaction_append = txid != 0;
  // Held by an ordinary write that joined the transaction it overwrites.
  std::shared_ptr<TransactionLease> joined_lease;
  if (transaction_append &&
      (request.tx_ == nullptr || !request.tx_->transaction_lease_)) {
    co_return absl::InvalidArgumentError(
        "transaction record has no writer lease");
  }
  BlockKind append_block_kind = request.indirect_key_record_
                                    ? BlockKind::kIndirectKeys
                                : transaction_append ? BlockKind::kTransaction
                                                     : BlockKind::kRecords;
  LAVIK_FAULT_INJECT(
      if (!request.for_defrag_ && !request.key_.empty() &&
          LAVIK_FAULT_MATCHES("LAVIK_RECORD_WRITE_PAUSE_KEY", request.key_)) {
        // A deterministic publication-order race: let GC publish the previous
        // value while this foreground append has not acquired its final stream.
        spdlog::info("record write publication pause armed");
        store.store_state_mutex_.Unlock(*store.worker_);
        absl::Status paused;
        const char* pause_file = std::getenv("LAVIK_RECORD_WRITE_PAUSE_FILE");
        if (pause_file != nullptr && *pause_file != '\0') {
          paused = co_await fault_injection::PauseWhileFileExists(
              "LAVIK_RECORD_WRITE_PAUSE_FILE");
        } else {
          paused = co_await bycorf::SleepFor(*store.worker_,
                                             std::chrono::milliseconds(1000));
        }
        co_await store.store_state_mutex_.Lock();
        if (!paused.ok()) co_return paused;
      });
  // Re-resolve the active stream after allocation waits; another writer may
  // have installed a successor while store_state_mutex_ was released.
  auto active_stream = [&]() -> std::optional<ActiveBlock>& {
    if (request.indirect_key_record_) return store.active_indirect_key_block_;
    return transaction_append ? store.active_tx_block_ : store.active_block_;
  };
  // Keep room for the commit records of the transactions in this block. On a
  // full device the stream cannot move on to another one, and until these
  // records are durable the cleaner cannot free the blocks of the transactions,
  // so neither writes nor a clean shutdown could finish. The room also covers a
  // grouped String that commits a nested batch before its outer transaction.
  // Larger records and prepared group batches still use the full block rather
  // than becoming unappendable.
  // A rollback may use the room too: it follows a write into this block, so it
  // hardly ever needs another one. Deletions may use a part of it: if one
  // worker refused them, a device full of values could not be emptied. An
  // ordinary write can still join a transaction below, so this is computed for
  // each attempt.
  const bool rolls_back = request.replacement_undo_ != nullptr;
  const bool commits = request.kind_ == RecordKind::kTxCommit;
  const bool deletes =
      request.kind_ == RecordKind::kTombstone && !request.expiration_;
  const auto append_limit = [&]() -> std::uint64_t {
    if (!transaction_append || rolls_back) return kStorageBlockBytes;
    std::uint64_t room = kTxCommitRoomBytes;
    if (commits && !request.for_defrag_)
      room = 0;
    else if (commits || deletes)
      room = kTxCommitQueueRoomBytes;
    return std::max<std::uint64_t>(kStorageBlockBytes - room,
                                   kBlockHeaderBytes + append_bytes);
  };
  AsyncMutex* allocation_mutex = request.indirect_key_record_
                                     ? &store.indirect_key_allocation_mutex_
                                     : &store.active_block_allocation_mutex_;
  if (transaction_append)
    allocation_mutex = &store.active_tx_block_allocation_mutex_;
  // Return paths normally run on the allocator owner. Never make unrelated
  // appends wait on that cross-core hop: the per-stream allocation gate keeps
  // other allocators out while store_state_mutex_ is released, and every
  // caller revalidates the active stream after this helper resumes.
  auto return_reserved = [&](ReservedBlock block) -> Task<absl::Status> {
    if (request.unlock_writer_while_waiting_) {
      store.store_state_mutex_.Unlock(*store.worker_);
    }
    absl::Status returned = co_await ReturnReservedBlock(block);
    if (request.unlock_writer_while_waiting_) {
      co_await store.store_state_mutex_.Lock();
    }
    co_return returned;
  };
  LocalIndirectKeyHandle indirect_key;
  if (request.key_indirect_) {
    auto resolved = co_await EnsureIndirectKey(
        store, request.key_, request.digest_, request.tx_, request.for_defrag_,
        request.unlock_writer_while_waiting_);
    if (!resolved.ok()) co_return resolved.status();
    indirect_key = std::move(*resolved);
  }
  // The UUID was bound to the original key's slot when created. Checking its
  // slot avoids rehashing a multi-megabyte key for every auxiliary segment.
  assert(request.known_partition_ == nullptr || !indirect_key ||
         request.known_partition_->id_ ==
             (indirect_key->key_->id_[0] & 0x3fff));
  std::unique_ptr<GroupedRetirementPins> grouped_dependency_pins;
  const auto fits = [&] {
    return active_stream() &&
           active_stream()->committed_bytes_ + append_bytes <= append_limit();
  };
  const auto purpose = request.promotion_    ? AllocationPurpose::kPromotion
                       : request.for_defrag_ ? AllocationPurpose::kDefrag
                       : rolls_back          ? AllocationPurpose::kRollback
                       : commits             ? AllocationPurpose::kCommit
                       : deletes             ? AllocationPurpose::kDelete
                                             : AllocationPurpose::kForeground;
  // Deletions may use every open transaction block.
  const auto tier = [&] {
    return request.for_defrag_ || rolls_back || commits ||
                   (deletes && transaction_append)
               ? ReserveTier::kDefrag
           : deletes ? ReserveTier::kDelete
                     : ReserveTier::kForeground;
  };
  const auto append_ready = [&] {
    return fits() && active_stream()->write_buffer_id_ != 0 &&
           active_stream()->tier_ <= tier();
  };
acquire_active_stream:
  if (deferred_batch && deferred_batch->append_prefix_) {
    assert(request.kind_ == RecordKind::kTxCommit);
    const auto& prefix = *deferred_batch->append_prefix_;
    // A block header exposes only a durable contiguous prefix. Extending the
    // predecessor's block is therefore safe without a decision flush between
    // records. Check at the final append site: earlier data waits can rotate
    // the active stream. Do not allocate/yield and accidentally append the
    // dependent decision to a different block before the predecessor lands.
    if (!append_ready() || active_stream()->block_id_ != prefix.block_id_ ||
        active_stream()->allocation_epoch_ != prefix.allocation_epoch_ ||
        writer_id != prefix.block_owner_ ||
        active_stream()->committed_bytes_ < prefix.committed_bytes_) {
      deferred_batch->flush_required_ = true;
      co_return absl::AbortedError(
          "commit requires durable predecessor prefix");
    }
  }
  // Maintenance and commit records go ahead: other work waits for them, and
  // they do not add client writes that a crash could lose.
  if (options_.unflushed_write_max_ms_ != 0 && !request.for_defrag_ &&
      request.unlock_writer_while_waiting_ &&
      request.kind_ != RecordKind::kTxCommit) {
    while (OldestUnflushedMs(store) >= options_.unflushed_write_max_ms_) {
      if (store.write_failed_ || RuntimeFailureLatched())
        co_return absl::FailedPreconditionError(
            "storage writer is stopped after an IO failure");
      FlushActiveBlock(store);
      store.store_state_mutex_.Unlock(*store.worker_);
      co_await LatencyWaitAwaiter(store.durability_progress_.Wait(),
                                  LatencyResource::kDurability);
      co_await store.store_state_mutex_.Lock();
    }
  }
  if (trace != nullptr) trace->block_wait_start_ns_ = trace->NowNanos();
  while (!append_ready()) {
    // The gate elects one normal writer per stream. Maintenance can bypass it
    // to unblock physical allocation; recheck identity after every wait.
    std::optional<UnlockGuard> allocation_unlock;
    bool may_wait_for_space = true;
    if (request.unlock_writer_while_waiting_) {
      store.store_state_mutex_.Unlock(*store.worker_);
      may_wait_for_space =
          co_await LockAllocationGate(store, *allocation_mutex, purpose);
      allocation_unlock.emplace(allocation_mutex, store.worker_);
      co_await store.store_state_mutex_.Lock();
      if (append_ready()) continue;
    }
    if (store.write_failed_ || RuntimeFailureLatched())
      co_return absl::FailedPreconditionError(
          "storage writer is stopped after an IO failure");
    if (fits() && active_stream()->tier_ > tier()) {
      // This block came out of the reserve. Before the writer fills it, the
      // reserve has to be whole again, if necessary with a block that the
      // writer may use. Sealing the stream instead would waste the rest of its
      // block.
      const auto block_id = active_stream()->block_id_;
      const auto allocation_epoch = active_stream()->allocation_epoch_;
      if (!co_await ReserveIsWhole(block_id, purpose)) {
        absl::StatusOr<ReservedBlock> replacement{
            absl::UnavailableError("no standby block is available")};
        if (!transaction_append && !request.indirect_key_record_ &&
            store.standby_block_.has_value()) {
          replacement = *store.standby_block_;
          store.standby_block_.reset();
        } else {
          replacement = co_await AcquireWriteBlock(
              store, purpose, request.unlock_writer_while_waiting_,
              may_wait_for_space);
        }
        if (replacement.ok()) {
          absl::Status returned = co_await return_reserved(*replacement);
          if (!returned.ok()) co_return returned;
        } else if (!co_await ReserveIsWhole(block_id, purpose)) {
          co_return replacement.status();
        }
      }
      if (active_stream().has_value() &&
          active_stream()->block_id_ == block_id &&
          active_stream()->allocation_epoch_ == allocation_epoch)
        active_stream()->tier_ = std::min(active_stream()->tier_, tier());
      continue;
    }
    if (fits()) {
      const auto block_id = active_stream()->block_id_;
      const auto allocation_epoch = active_stream()->allocation_epoch_;
      auto* state = FindBlockState(store, block_id);
      auto* slot = state == nullptr ? nullptr : StagingFor(store, *state);
      if (slot == nullptr)
        co_return absl::InternalError("active append metadata is missing");
      if (slot->write_buffer_id_ != 0) {
        // Yielding closes appends before flushing. The old slot may still be
        // in I/O or pinned by a reader; never bind a replacement over it.
        store.store_state_mutex_.Unlock(*store.worker_);
        if (trace) trace->durability_start_ns_ = trace->NowNanos();
        co_await LatencyWaitAwaiter(store.durability_progress_.Wait(),
                                    LatencyResource::kDurability);
        if (trace) {
          trace->durability_done_ns_ = trace->NowNanos();
          if (trace->diagnostics_)
            RecordTraceInterval(
                trace->diagnostics_, TraceStage::kDurabilityWait,
                trace->durability_start_ns_, trace->durability_done_ns_);
        }
        co_await store.store_state_mutex_.Lock();
        continue;
      }
      std::uint16_t write_buffer_id = 0;
      if (!store.buffers_.TryAcquireWriteBuffer(&write_buffer_id)) {
        YieldOneWriteBuffer(store, store.buffers_.write_waiter_count() + 1);
        store.store_state_mutex_.Unlock(*store.worker_);
        auto acquired = co_await store.buffers_.AcquireWriteBuffer();
        co_await store.store_state_mutex_.Lock();
        if (!acquired.ok()) co_return acquired.status();
        write_buffer_id = *acquired;
      }
      if (store.write_failed_ || RuntimeFailureLatched()) {
        store.buffers_.ReleaseWriteBuffer(write_buffer_id);
        co_return absl::FailedPreconditionError(
            "storage writer is stopped after an IO failure");
      }
      // Another writer can seal or bind this stream while the lock is released.
      if (!fits() || active_stream()->block_id_ != block_id ||
          active_stream()->allocation_epoch_ != allocation_epoch ||
          active_stream()->write_buffer_id_ != 0) {
        store.buffers_.ReleaseWriteBuffer(write_buffer_id);
        continue;
      }
      state = FindBlockState(store, block_id);
      slot = StagingFor(store, *state);
      if (slot->write_buffer_id_ != 0) {
        store.buffers_.ReleaseWriteBuffer(write_buffer_id);
        continue;
      }
      auto buffer = store.buffers_.write_buffer(write_buffer_id);
      assert(buffer.data_ && buffer.size_ >= kStorageBlockBytes);
      assert(slot->durable_bytes_ == active_stream()->committed_bytes_);
      // Header sequence and cumulative counters survive the old buffer. Only
      // the new tail is resident; never copy or read back the durable prefix.
      std::fill_n(buffer.data_, kBlockHeaderBytes, std::byte{0});
      slot->buffer_begin_ = slot->durable_bytes_;
      slot->yield_requested_ = false;
      slot->write_buffer_id_ = write_buffer_id;
      active_stream()->write_buffer_id_ = write_buffer_id;
      state->in_memory_ = true;
      continue;
    }
    if (request.no_allocate_) {
      co_return absl::ResourceExhaustedError(
          "active block has no room without allocation");
    }
    if (append_block_kind == BlockKind::kRecords &&
        !RecordFlushWindowHasRoom(store)) [[unlikely]] {
      // The current block was free to fill while its i-P predecessor flushed.
      // Once full, retain its allocation gate while waiting for that sealed
      // predecessor; the flusher needs only the store-state lock.
      store.store_state_mutex_.Unlock(*store.worker_);
      co_await LatencyWaitAwaiter(store.durability_progress_.Wait(),
                                  LatencyResource::kDurability);
      co_await store.store_state_mutex_.Lock();
      continue;
    }
    if (active_stream().has_value()) {
      RequestFlush(store, active_stream()->block_id_);
      // Keep a transaction tail appendable until a successor allocation
      // succeeds. A failed segmented write still needs an outer commit to
      // retire abandoned auxiliaries. Ordinary streams may seal immediately
      // so allocation pressure can reclaim their old block as before.
      if (!transaction_append) SealAppendStream(store, active_stream());
    }
    absl::StatusOr<ReservedBlock> allocated{
        absl::UnavailableError("no standby block is available")};
    if (!transaction_append && !request.indirect_key_record_ &&
        store.standby_block_.has_value()) {
      allocated = *store.standby_block_;
      store.standby_block_.reset();
    } else {
      allocated = co_await AcquireWriteBlock(
          store, purpose, request.unlock_writer_while_waiting_,
          may_wait_for_space);
    }
    if (!allocated.ok()) {
      co_return allocated.status();
    }
    // Recheck after allocation released the store lock: a maintenance path
    // may have installed a successor, or another writer consumed the tail.
    if (fits() || (append_block_kind == BlockKind::kRecords &&
                   !RecordFlushWindowHasRoom(store))) {
      absl::Status returned = co_await return_reserved(*allocated);
      if (!returned.ok()) co_return returned;
      continue;
    }
    if (active_stream().has_value()) {
      SealAppendStream(store, active_stream());
      if (transaction_append) {
        // A full Tx block can be considered for promotion as soon as its
        // writers settle; do not wait for the periodic cleaner cooldown.
        tx_cleaner_dirty_.store(true, std::memory_order_release);
        tx_cleaner_next_run_ms_.store(0, std::memory_order_release);
      }
    }
    {
      const std::uint64_t block_id = allocated->block_id_;
      active_stream() = ActiveBlock{
          .block_id_ = block_id,
          .allocation_epoch_ = allocated->allocation_epoch_,
          .committed_bytes_ = kBlockHeaderBytes,
          .record_count_ = 0,
          .max_lsn_ = 0,
          .write_buffer_id_ = 0,
          .kind_ = append_block_kind,
          .tier_ = allocated->tier_,
      };
      if (!transaction_append && !request.indirect_key_record_) {
        store.standby_prefetch_for_block_.reset();
      }
      BlockState& state =
          CreateBlockState(store, block_id, active_stream()->allocation_epoch_);
      state.committed_bytes_ = kBlockHeaderBytes;
      state.live_bytes_ = 0;
      state.pins_ = 0;
      state.allocated_ = true;
      state.defragging_ = false;
      state.in_memory_ = false;
      state.flush_queued_ = false;
      state.flush_in_progress_ = false;
      state.kind_ = append_block_kind;
      if (transaction_append) {
        store.tx_blocks_.insert_or_assign(
            block_id, WorkerStore::TxBlockRuntime{
                          .allocation_epoch_ = allocated->allocation_epoch_,
                          .txids_ = {},
                          .commit_ends_ = {},
                      });
      }
      state.staging_slot_ = AcquireStagingSlot(store);
      StagingSlot& staging_state = store.staging_slots_[state.staging_slot_];
      staging_state.write_buffer_id_ = 0;
      staging_state.committed_bytes_ = kBlockHeaderBytes;
      store.staged_records_.erase(block_id);

      // The header region stays zero in staging until a flush encodes it
      // into the slot it is about to write. Encoding it here, or on every
      // append, would race the flush that is reading the same page.
      if (!transaction_append && !request.indirect_key_record_) {
        store.record_flush_window_.push_back(*allocated);
        // Replenish immediately after installation. All later records use the
        // active block without testing an occupancy threshold; rollover either
        // consumes this successor or waits behind its stateful allocation
        // gate.
        EnsureStandbyBlock(store);
      }
    }
  }
  if (trace != nullptr) {
    trace->block_ready_ns_ = trace->NowNanos();
    if (trace->diagnostics_)
      RecordTraceInterval(trace->diagnostics_, TraceStage::kAppendCapacity,
                          trace->block_wait_start_ns_, trace->block_ready_ns_);
  }

  // Block allocation may have released the store-state lock. A client write
  // can replace this key, or FLUSHDB/replica reset can replace its index,
  // during that gap. Capture and validate the current physical record only
  // after the append stream is locked again and an active block is available.
  RecordIndex::WriteGuard index_write;
  if (index_ptr != nullptr) {
    // A lookup/update needs no spare bucket slot. The insertion admission
    // below still checks shared capacity after all potentially yielding old-
    // value captures and before publishing any bytes.
    index_write = index_ptr->CloseForLookupOrUpdate(request.digest_);
    if (!index_write.ready()) [[unlikely]] {
      // Retain the outer closure while the slow path drains readers and
      // rechecks capacity. Ordinary writes need no extra coroutine frame.
      index_write = co_await AwaitIndexWrite(*index_ptr, request.digest_);
    }
  }
  RecordIndex::Entry* previous_entry = nullptr;
  if (index_ptr != nullptr) {
    previous_entry = index_ptr->Find(request.digest_, request.key_);
    // Find checked the stored logical length even for a digest match. Use
    // the request length to avoid fetching the page tag again for this test.
    if (previous_entry != nullptr &&
        !RecordIndex::Entry::KeyCompleteFor(request.key_.size())) [[unlikely]] {
      index_write.Reset();
      index_write = co_await AwaitAllIndexReaders(*index_ptr);
      auto resolved = co_await FindVerifiedEntry(store, *index_ptr,
                                                 request.digest_, request.key_);
      if (!resolved.ok()) {
        co_return resolved.status();
      }
      previous_entry = *resolved;
    }
  }
  if (!auxiliary && request.relocation_ != nullptr &&
      partition_ptr != nullptr &&
      (EffectiveRecordDbEpoch(*partition_ptr, request.db_id_) !=
           request.relocation_->db_epoch_ ||
       partition_ptr->replication_epoch_ !=
           request.relocation_->replication_epoch_ ||
       store.index_generations_[request.db_id_] !=
           request.relocation_->index_generation_ ||
       previous_entry == nullptr ||
       !request.relocation_->Matches(
           MaterializeIndexLocation(*previous_entry)))) {
    co_return absl::Status(absl::StatusCode::kAborted,
                           "relocation source changed while waiting");
  }
  if (request.explicit_root_ != nullptr &&
      request.explicit_root_->reject_older_sequence_ &&
      previous_entry != nullptr &&
      (previous_entry->value_.mutation_sequence() > mutation_sequence ||
       (!request.explicit_root_->allow_equal_sequence_ &&
        previous_entry->value_.mutation_sequence() == mutation_sequence))) {
    co_return absl::OkStatus();
  }
  if (!auxiliary && !request.for_defrag_ && partition_ptr != nullptr &&
      partition_ptr->rdb_snapshot_.has_value()) [[unlikely]] {
    // The capture stores only physical metadata and pins. It may release the
    // store mutex while pinning a block owned by another worker, so resolve
    // the current entry again before the ordinary overwrite bookkeeping.
    (void)co_await CaptureRdbSnapshotBeforeWriteLocked(
        store, *partition_ptr, request.db_id_, request.key_, request.digest_);
    previous_entry = index_ptr != nullptr
                         ? index_ptr->Find(request.digest_, request.key_)
                         : nullptr;
    if (previous_entry != nullptr &&
        !RecordIndex::Entry::KeyCompleteFor(request.key_.size())) [[unlikely]] {
      auto resolved = co_await FindVerifiedEntry(store, *index_ptr,
                                                 request.digest_, request.key_);
      if (!resolved.ok()) co_return resolved.status();
      previous_entry = *resolved;
    }
    if (request.explicit_root_ != nullptr &&
        request.explicit_root_->reject_older_sequence_ &&
        previous_entry != nullptr &&
        (previous_entry->value_.mutation_sequence() > mutation_sequence ||
         (!request.explicit_root_->allow_equal_sequence_ &&
          previous_entry->value_.mutation_sequence() == mutation_sequence))) {
      co_return absl::OkStatus();
    }
  }
  if (!request.for_defrag_ && previous_entry != nullptr &&
      previous_entry->value_.grouped()) {
    auto old_view = partition_ptr->grouped_objects_[request.db_id_].Lookup(
        request.key_,
        GroupedObjectVersion{
            .root_ = MaterializeIndexLocation(*previous_entry),
            .db_epoch_ = EffectiveRecordDbEpoch(*partition_ptr, request.db_id_),
            .replication_epoch_ = partition_ptr->replication_epoch_,
            .index_generation_ =
                partition_ptr->grouped_generations_[request.db_id_],
        },
        /*allow_failed=*/request.replacement_undo_ != nullptr);
    if (!old_view.ok()) co_return old_view.status();
    auto pinned = co_await PrepinGroupedRetirementsLocked(
        store, *old_view,
        grouped_root &&
                request.group_->root_incarnation_ == (*old_view)->incarnation()
            ? std::optional(request.group_->changed_groups_)
            : std::nullopt,
        request.tx_ != nullptr, admission, &grouped_dependency_pins);
    if (!pinned.ok()) {
      if (absl::IsAborted(pinned)) goto acquire_active_stream;
      co_return pinned;
    }
    LAVIK_FAULT_INJECT(if (LAVIK_FAULT_MATCHES("LAVIK_GROUP_ROOT_PIN_PAUSE_KEY",
                                               request.key_) &&
                           request.tx_ != nullptr) {
      static std::atomic<bool> root_pin_pause_claimed{false};
      if (!root_pin_pause_claimed.exchange(true, std::memory_order_relaxed)) {
        const RecordLocation root = (*old_view)->version().root_;
        const bool retained =
            grouped_dependency_pins != nullptr &&
            grouped_dependency_pins->Contains(RetiredRecordOf(root));
        // Unlike a changed-page pin in the same transaction block, this must
        // also hold for a metadata-only root update with zero touched pages.
        if (!root.tx_tagged() || !retained)
          co_return absl::InternalError("test root dependency was not pinned");
        spdlog::info(
            "group root dependency pause owner={} key-owner={} pinned=1",
            root.block_owner(), store.worker_->id());
        store.store_state_mutex_.Unlock(*store.worker_);
        auto paused = co_await bycorf::SleepFor(
            *store.worker_, std::chrono::milliseconds(1000));
        co_await store.store_state_mutex_.Lock();
        if (!paused.ok()) co_return paused;
      }
    });
    auto resolved = co_await FindVerifiedEntry(store, *index_ptr,
                                               request.digest_, request.key_);
    if (!resolved.ok()) co_return resolved.status();
    previous_entry = *resolved;
  }
  // FindVerifiedEntry and the RDB old-value capture may release the store
  // mutex. Another writer can fill and seal this worker's append stream while
  // this coroutine is suspended. Re-enter allocation before dereferencing the
  // optional or appending to a replacement block that no longer has room.
  if (!append_ready()) {
    goto acquire_active_stream;
  }
  // Earlier captures may have yielded and changed shared overflow capacity.
  // If admission must widen, close it now and retry from stable identities
  // after draining; no bytes or entry mutations have been published yet.
  RecordIndex::WriteGuard structural_index_write;
  if (index_ptr != nullptr && previous_entry == nullptr &&
      index_ptr->NeedsStructuralWrite(request.digest_)) {
    structural_index_write = index_ptr->CloseAllReaders();
    if (!structural_index_write.ready()) {
      while (!structural_index_write.ready())
        co_await tx::CurrentTxShard().WaitForReaders();
      goto acquire_active_stream;
    }
  }
  if (batch && previous_entry && previous_entry->value_.grouped()) {
    // Pinning may have yielded to physical relocation. Retry its owner hops
    // before assigning a revision, so the prepared-batch cut cannot jump back
    // into an IO wait after it has fixed publication order.
    const auto current =
        partition_ptr->grouped_objects_[request.db_id_].CurrentForMutation(
            request.key_);
    if (!current) co_return absl::AbortedError("prepared graph disappeared");
    const auto pinned = [&](const RecordLocation& location) {
      return !location.tx_tagged() ||
             (grouped_dependency_pins &&
              grouped_dependency_pins->Contains(RetiredRecordOf(location)));
    };
    if (!pinned(current->version().root_)) goto acquire_active_stream;
    for (const auto id : request.group_->changed_groups_) {
      const auto* entry = current->FindGroup(id);
      if (entry && !pinned(MaterializeIndexLocation(*entry)))
        goto acquire_active_stream;
    }
  }
  if (batch) {
    const auto prepared = batch->prepare_();
    if (!prepared.ok()) co_return prepared;
    logical_size = batch->logical_size_;
    mutation_sequence = batch->sequence_;
  }
  // Invoke the synchronous publication step immediately. GCC puts a named
  // closure's captured pointers in the coroutine frame even when it inlines
  // the call. Immediate invocation and inlining keep both those captures and
  // the publication temporaries out of the suspended writer. The index and
  // failure guards must still span remote retirement below.
  enum class Publication { kRetry, kPublished };
  RecordLocation location;
  std::optional<RecordLocation> previous;
  auto publication =
      [&] [[gnu::always_inline]] () -> absl::StatusOr<Publication> {
    const bool has_index_extra = request.expire_at_ms_ != 0;
    const bool tombstone = request.kind_ == RecordKind::kTombstone;
    const auto sizes = RecordIndexPrefix::SizesFor(
        static_cast<std::uint32_t>(total_disk_bytes),
        static_cast<std::uint32_t>(logical_size),
        request.value_type_ == ValueType::kString && !request.external_ &&
            !grouped_root,
        tombstone, record_header_bytes);
    const RecordIndexEntryPolicy policy(*store.record_index_entry_arena_);
    const auto index_tail_bytes = policy.TailBytesFor(
        mutation_sequence, sizes.bytes(),
        previous_entry && previous_entry->value_.has_pin_slot());
    const bool needs_index_allocation =
        index_ptr != nullptr &&
        (previous_entry == nullptr ||
         previous_entry->has_extra() != has_index_extra ||
         !previous_entry->value_.FitsSizes(sizes, tombstone) ||
         RecordIndexPrefix::SequenceExtraFor(mutation_sequence) >
             previous_entry->value_.sequence_extra());
    // Keep the borrowed plan inside this non-suspending publication attempt.
    // In-place overwrites do not inspect the key for packing.
    const auto index_plan =
        needs_index_allocation
            ? index_ptr->PrepareEntry(request.key_, has_index_extra,
                                      index_tail_bytes)
            : std::nullopt;
    if (needs_index_allocation && !index_plan) {
      // The handle's 21-bit page ID is a hard per-worker capacity boundary.
      // Check it after every suspension and before mutating the staging buffer,
      // so exhaustion is reported without leaving a durable record whose index
      // entry cannot be published. A change of size representation needs
      // the same reservation as expiry or sequence growth. Page IDs never wrap.
      return absl::ResourceExhaustedError(
          "record index entry page capacity exhausted");
    }
    if (!auxiliary && request.tx_ != nullptr && request.tx_->collect_undo_) {
      const auto undo = store.tx_undo_.find(txid);
      if (undo != store.tx_undo_.end() &&
          !undo->second.CanTrack(previous_entry)) {
        // The journal must reject its deterministic handle limit before the
        // durable staging buffer changes; allocator failure while growing the
        // admitted journal is a process-fatal physical OOM instead.
        return absl::ResourceExhaustedError(
            "transaction undo handle capacity exhausted");
      }
    }
    std::optional<MemoryReservation> index_memory_reservation;
    if (index_plan) {
      const std::size_t allocation_bytes = index_ptr->RequiredAllocationBytes(
          request.digest_, *index_plan, previous_entry == nullptr);
      if (allocation_bytes != 0) {
        index_memory_reservation = TryReserveMemory(
            allocation_bytes,
            previous_entry == nullptr ? MemoryAdmission::kGrowth : admission);
        if (!index_memory_reservation.has_value()) {
          RecordMemoryRejection();
          return MemoryLimitError(
              "OOM record index allocation exceeds this worker's maxmemory "
              "share");
        }
      }
    }
    previous =
        previous_entry == nullptr
            ? std::nullopt
            : std::optional<RecordLocation>(MaterializeIndexLocation(
                  previous_entry->value_, previous_entry->optional_extra(),
                  policy.Decode(previous_entry->value_, request.key_.size())));
    if (previous && previous->tx_tagged() && !request.for_defrag_) {
      auto [writer, lease] = PendingTxWriterLocal(store, *previous);
      if (request.tx_ != nullptr) {
        auto& predecessors = request.tx_->predecessors_;
        if (lease && lease != request.tx_->transaction_lease_ &&
            (predecessors.empty() || predecessors.back().txid_ != writer)) {
          predecessors.push_back({.txid_ = writer, .lease_ = lease});
          // This worker runs every command on the key, so commit on another
          // one.
          if (request.tx_->transaction_lease_)
            request.tx_->transaction_lease_->JoinChain(
                *lease, (store.worker_->id() + 1) % worker_count_);
        }
      } else if (lease && lease != joined_lease &&
                 request.replacement_undo_ == nullptr) {
        // A crash can still drop that transaction. An ordinary record would
        // survive and keep its effect on this key without the other keys, so
        // write this one as part of the transaction: recovery keeps both or
        // none.
        joined_lease = std::move(lease);
        txid = writer;
        transaction_append = true;
        append_block_kind = BlockKind::kTransaction;
        allocation_mutex = &store.active_tx_block_allocation_mutex_;
        if (const auto sized = size_record(); !sized.ok()) return sized;
        return Publication::kRetry;
      }
    }
    const ExtentManifest previous_extents = ExtentsFor(store, previous_entry);
    const ExtentManifest retired_value_extents = ExtentsNotReferencedBy(
        previous_extents, request.external_ ? extents : nullptr);
    const ExtentManifest previous_dependent_extents = ExtentManifest{};
    ActiveBlock updated = *active_stream();
    const std::uint32_t record_offset =
        updated.committed_bytes_ + (batch ? batch->disk_bytes_ : 0);
    updated.committed_bytes_ += static_cast<std::uint32_t>(append_bytes);
    updated.record_count_ += 1 + (batch ? batch->records_.size() : 0);

    BlockState* state_ptr = FindBlockState(store, updated.block_id_);
    if (state_ptr == nullptr) {
      return absl::Status(absl::StatusCode::kInternal,
                          "active block has no owner state");
    }
    BlockState& state = *state_ptr;
    StagingSlot* staging_state = StagingFor(store, state);
    if (staging_state == nullptr) {
      return absl::Status(absl::StatusCode::kInternal,
                          "active block has no staging slot");
    }
    FixedBuffer staging = store.buffers_.write_buffer(updated.write_buffer_id_);
    if (staging.data_ == nullptr ||
        record_offset + total_disk_bytes > staging.size_) {
      return absl::Status(absl::StatusCode::kInternal,
                          "invalid active staging block");
    }
    if (batch) {
      std::uint32_t offset = record_offset - batch->disk_bytes_;
      for (auto& page : batch->records_) {
        page.location_ = RecordLocation(
            updated.block_id_, batch->revision_, updated.allocation_epoch_, 0,
            static_cast<std::uint32_t>(page.logical_size_),
            RecordLocation::PackedMetadata::Encode(
                offset, static_cast<std::uint32_t>(page.disk_bytes_), writer_id,
                false, request.key_indirect_, false, false, true,
                RecordKind::kValue, request.value_type_, false, false));
        offset += page.disk_bytes_;
      }
      assert(offset == record_offset);
    }
    if (grouped_root && request.group_->prepare_root_) {
      const RecordLocation provisional(
          updated.block_id_, mutation_sequence, updated.allocation_epoch_,
          request.expire_at_ms_, static_cast<std::uint32_t>(logical_size),
          RecordLocation::PackedMetadata::Encode(
              record_offset, static_cast<std::uint32_t>(total_disk_bytes),
              writer_id, request.external_, request.key_indirect_, false, false,
              txid != 0, request.kind_, request.value_type_,
              request.expire_at_ms_ != 0, true));
      const auto prepared = request.group_->prepare_root_(GroupedObjectVersion{
          .root_ = provisional,
          .db_epoch_ =
              request.explicit_root_ != nullptr
                  ? request.explicit_root_->db_epoch_
                  : EffectiveRecordDbEpoch(*partition_ptr, request.db_id_),
          .replication_epoch_ = request.explicit_root_ != nullptr
                                    ? request.explicit_root_->replication_epoch_
                                    : partition_ptr->replication_epoch_,
          .index_generation_ =
              partition_ptr->grouped_generations_[request.db_id_],
      });
      if (!prepared.ok()) return prepared;
    }
    GroupedObject::Handle previous_grouped;
    std::shared_ptr<std::vector<RetiredRecord>> grouped_retirements;
    std::shared_ptr<std::vector<RetiredRecord>> grouped_abort_retirements;
    GroupedObject::Handle replacement_grouped =
        grouped_root ? GroupedObject::Handle(*request.group_->prepared_root_)
                     : nullptr;
    auto touched_groups = grouped_root
                              ? std::optional(request.group_->changed_groups_)
                              : std::nullopt;
    if (!request.for_defrag_ && previous && previous->grouped()) {
      auto old_view = partition_ptr->grouped_objects_[request.db_id_].Lookup(
          request.key_,
          GroupedObjectVersion{
              .root_ = *previous,
              .db_epoch_ =
                  EffectiveRecordDbEpoch(*partition_ptr, request.db_id_),
              .replication_epoch_ = partition_ptr->replication_epoch_,
              .index_generation_ =
                  partition_ptr->grouped_generations_[request.db_id_],
          },
          /*allow_failed=*/request.replacement_undo_ != nullptr);
      if (!old_view.ok()) return old_view.status();
      previous_grouped = std::move(*old_view);
      if (request.tx_ != nullptr && previous->tx_tagged() &&
          (grouped_dependency_pins == nullptr ||
           !grouped_dependency_pins->Contains(RetiredRecordOf(*previous)))) {
        // The physical root can move independently of every unchanged child,
        // including during a TTL-only write. Re-enter the pre-stage owner-hop
        // protocol instead of borrowing the new block's transaction identity.
        // Prepared batches checked this pin before prepare_ and cannot suspend
        // afterwards, so losing it violates their publication contract.
        assert(!batch && "prepared root lost its dependency pin");
        return Publication::kRetry;
      }
      if (request.tx_ != nullptr) {
        // Replacing a grouped graph also needs a shared failure decision: the
        // top-level root may be compact, but its old graph is still atomic.
        auto decision = PrepareGroupedDecision(
            *request.tx_, /*local_completion=*/false, admission);
        if (!decision.ok()) return decision.status();
      }
      if (replacement_grouped != nullptr &&
          previous_grouped->incarnation() != replacement_grouped->incarnation())
        touched_groups.reset();
      auto retired = CollectGroupedRetirements(
          previous_grouped, replacement_grouped, touched_groups, admission);
      if (!retired.ok()) return retired.status();
      for (const auto& child : *retired) {
        if (child.tx_tagged_ && (grouped_dependency_pins == nullptr ||
                                 !grouped_dependency_pins->Contains(child))) {
          // A physical-only relocation won during pinning/index resolution.
          // Nothing is staged yet; re-pin the new identity before re-entering
          // this non-suspending root publication section.
          // Prepared batches have already passed their final pin check.
          assert(!batch && "prepared page lost its dependency pin");
          return Publication::kRetry;
        }
      }
      if (!retired->empty())
        grouped_retirements =
            std::make_shared<std::vector<RetiredRecord>>(std::move(*retired));
    }
    if (!request.for_defrag_ && request.tx_ != nullptr &&
        request.tx_->collect_undo_ && replacement_grouped != nullptr) {
      auto discarded = CollectGroupedRetirements(
          replacement_grouped, previous_grouped, touched_groups, admission);
      if (!discarded.ok()) return discarded.status();
      if (!discarded->empty())
        grouped_abort_retirements =
            std::make_shared<std::vector<RetiredRecord>>(std::move(*discarded));
    }
    if (grouped_retirements != nullptr) {
      // Capacity is admitted before the first staged byte. All later routing
      // consists only of moves/copies into these preallocated receipt vectors.
      if (request.tx_ != nullptr) {
        // The list spans every command of the transaction. Grow it in steps,
        // because reserve() may allocate no more than it is asked for, and then
        // each command would copy the receipts of all commands before it.
        auto& receipts = request.tx_->retirements_;
        const auto needed = receipts.size() + grouped_retirements->size() + 1;
        if (needed > receipts.capacity())
          receipts.reserve(std::max(needed, 2 * receipts.capacity()));
      } else {
        if (commit_retirements == nullptr)
          commit_retirements = std::make_unique<std::vector<RetiredRecord>>();
        commit_retirements->reserve(commit_retirements->size() +
                                    grouped_retirements->size());
      }
    }
    // FinalizeRoot requires exclusive ownership of its unpublished builder.
    // These temporary const aliases were used only for fallible preparation.
    replacement_grouped.reset();
    // The closed stripe excludes new readers. Prepare replacement residency
    // before touching staging, then publish alongside the root without
    // yielding. A physical relocation keeps the same logical bytes and
    // decision.
    const auto old_pin =
        previous_entry ? previous_entry->value_.pin() : PinSlot{};
    PinnedString::Ref undo_pin;
    PinnedString::Ref next_pin;
    bool reuse_pin = false;
    const bool update_pin = old_pin && !request.for_defrag_;
    if (update_pin) {
      if (request.tx_ && request.tx_->collect_undo_)
        undo_pin = PinnedString::Ref::Retain(old_pin);
      if (!request.replacement_undo_ &&
          request.value_type_ == ValueType::kString &&
          !IsExpiredNow(*previous_entry)) {
        if (request.external_ && external_payload.size() != logical_size)
          return absl::InternalError("missing external String after-image");
        if (grouped_root) {
          auto status =
              ValidatePinnedPages(request.group_->string_pages_,
                                  old_pin.view().size(), logical_size);
          if (!status.ok()) return status;
        }
        // Never mutate an outstanding reply or rollback version. Return large
        // excess capacity on shrink instead of retaining a former large String.
        auto* heap = old_pin.heap();
        reuse_pin = heap && heap->grouped() == grouped_root &&
                    !PinnedString::CanInline(logical_size, grouped_root) &&
                    heap->unique() && logical_size <= heap->capacity() &&
                    heap->capacity() <= 2 * logical_size + 64;
        if (!reuse_pin) {
          next_pin = PinnedString::Allocate(logical_size, grouped_root);
          if (!next_pin) {
            RecordMemoryRejection();
            return MemoryLimitError("OOM updating pinned string");
          }
          if (grouped_root) {
            auto before = old_pin.view().substr(0, logical_size);
            std::memcpy(next_pin.data(), before.data(), before.size());
          }
        }
      }
    }
    // Assign the physical tie-breaker only after the final suspension/retry.
    // In particular, GC may publish the old value while a foreground replay
    // write waits for allocation. Reserving this LSN before that wait would let
    // the old GC copy outrank the later publication at the same command seq.
    // From here through index/side publication the owner never yields.
    auto allocated_lsn = AllocateLsn(store);
    if (!allocated_lsn.ok()) return allocated_lsn.status();
    const std::uint64_t lsn = *allocated_lsn;
    updated.max_lsn_ = std::max(updated.max_lsn_, lsn);
    LAVIK_FAULT_INJECT(
        if (!auxiliary &&
            LAVIK_FAULT_MATCHES("LAVIK_RECORD_WRITE_PAUSE_KEY", request.key_)) {
          spdlog::info("record publication test type={} lsn={}",
                       static_cast<unsigned>(request.value_type_), lsn);
        });
    // This is the last no-await cut before the staging buffer and key index can
    // change. An explicit empty precondition is meaningful: rollback uses it to
    // bypass the stale admission inherited from its TxShardWrites receipt.
    const MutationPrecondition* effective_precondition =
        request.mutation_precondition_;
    if (effective_precondition == nullptr && request.tx_ != nullptr) {
      effective_precondition = &request.tx_->mutation_precondition_;
    }
    if (index_ptr != nullptr && effective_precondition != nullptr &&
        static_cast<bool>(*effective_precondition)) {
      absl::Status admissible = effective_precondition->Validate();
      if (!admissible.ok()) return admissible;
    }
    if (request.inline_payload_ != nullptr) {
      // Allocation and retry paths above have not consumed the borrowed
      // encoder. No await remains: its source and this staging allocation stay
      // stable through encoding, CRC and publication. On length failure the
      // active append boundary is unchanged; subsequent writes overwrite this
      // private tail, and neither an index identity nor an indirect-key
      // reference exists.
      auto encoded = request.inline_payload_->WriteTo(std::span<std::byte>(
          staging.data_ + record_offset + record_header_bytes, payload_bytes));
      LAVIK_FAULT_INJECT(
          if (LAVIK_FAULT_MATCHES(auxiliary
                                      ? "LAVIK_FAIL_INLINE_GROUP_ENCODE_KEY"
                                      : "LAVIK_FAIL_INLINE_COMPACT_ENCODE_KEY",
                                  request.key_)) {
            static std::atomic<bool> injected{false};
            if (!injected.exchange(true, std::memory_order_relaxed))
              encoded = absl::DataLossError(
                  auxiliary ? "injected inline group encoding fault"
                            : "injected inline compact encoding fault");
          });
      if (!encoded.ok()) return encoded;
    }
    // WATCH invalidation belongs to the same linearization cut as publication:
    // rejected authority checks must not invalidate it, while an observer must
    // never see the new index value before the watch fingerprint changes.
    if (index_ptr != nullptr && request.mark_watched_) {
      tx::CurrentTxShard().MarkWatched(request.db_id_,
                                       tx::FingerprintOf(request.digest_));
    }
    // The encoder overwrites the complete header; either the inline encoder
    // above or the copy below overwrites the complete payload. Preserve padding
    // without clearing those bytes twice on every append.
    TraceSpanScope value_process(trace ? trace->diagnostics_ : nullptr,
                                 TraceStage::kValueProcess);
    const std::size_t encoded_record_bytes =
        record_header_bytes + payload_bytes;
    if (!batch)
      grouped_root_guard.armed_ = grouped_root || previous_grouped != nullptr;
    std::fill_n(staging.data_ + record_offset + encoded_record_bytes,
                total_disk_bytes - encoded_record_bytes, std::byte{0});
    RecordHeader record{
        .header_bytes_ = static_cast<std::uint16_t>(record_header_bytes),
        .kind_ = request.kind_,
        .db_id_ = request.db_id_,
        .value_type_ = request.value_type_,
        .external_ = request.external_,
        .key_indirect_ = request.key_indirect_,
        .grouped_ = grouped_root,
        .auxiliary_group_ = auxiliary,
        .group_retired_ = auxiliary && request.group_->retired_,
        .group_incarnation_ = auxiliary ? request.group_->incarnation_ : 0,
        .group_prefix_ = auxiliary ? request.group_->id_.prefix_ : 0,
        .group_prefix_bits_ =
            auxiliary ? request.group_->id_.bits_ : std::uint8_t{0},
        .group_batch_txid_ = auxiliary ? request.group_->batch_txid_ : 0,
        .key_id_ = indirect_key ? indirect_key->key_->id_ : IndirectKeyId{},
        .key_bytes_ = static_cast<std::uint32_t>(request.key_.size()),
        .logical_size_ = static_cast<std::uint32_t>(logical_size),
        .payload_bytes_ = static_cast<std::uint32_t>(payload_bytes),
        .total_disk_bytes_ = static_cast<std::uint32_t>(total_disk_bytes),
        .txid_ = txid,
        .replication_epoch_ = request.explicit_root_ != nullptr
                                  ? request.explicit_root_->replication_epoch_
                                  : (partition_ptr == nullptr
                                         ? 1
                                         : partition_ptr->replication_epoch_),
        // A relocation stamps the epoch its source was validated under, not a
        // fresh read: worker 0 publishes a FLUSHDB epoch concurrently, and a
        // fresh read here could adopt it mid-append — turning a record
        // recovery must drop into one it must keep.
        .db_epoch_ = request.indirect_key_record_ ? 1
                     : request.explicit_root_ != nullptr
                         ? request.explicit_root_->db_epoch_
                         : (request.relocation_ != nullptr
                                ? request.relocation_->db_epoch_
                                : (partition_ptr != nullptr
                                       ? EffectiveRecordDbEpoch(*partition_ptr,
                                                                request.db_id_)
                                       : DbEpoch(request.db_id_))),
        .mutation_sequence_ = mutation_sequence,
        .expire_at_ms_ = request.expire_at_ms_,
        .lsn_ = lsn,
        .allocation_epoch_ = updated.allocation_epoch_,
        .payload_checksum_ = 0,
        .header_checksum_ = 0,
        .no_crc_ = !options_.record_crc_,
    };
    std::span<std::byte> record_output(staging.data_ + record_offset,
                                       record_header_bytes);
    std::byte* payload_output =
        staging.data_ + record_offset + record_header_bytes;
    if (!request.value_.empty()) {
      std::memcpy(payload_output, request.value_.data(), request.value_.size());
    }
    assert(request.relocation_ == nullptr ||
           !request.relocation_->verified_payload_checksum_.has_value() ||
           (request.kind_ == RecordKind::kValue &&
            request.value_type_ == ValueType::kString && !request.external_ &&
            !request.key_indirect_ && !auxiliary && !grouped_root));
    if (!record.no_crc_) {
      record.payload_checksum_ =
          request.relocation_ != nullptr &&
                  request.relocation_->verified_payload_checksum_.has_value()
              ? *request.relocation_->verified_payload_checksum_
              : Crc32c(std::span<const std::byte>(
                    staging.data_ + record_offset + record_header_bytes,
                    payload_bytes));
    }
    if (batch) {
      // All pages stay in the private append tail until the root and every
      // auxiliary have encoded successfully. No buffer acquisition, extent IO,
      // key lookup or coroutine handoff is permitted in this section.
      const auto header_bytes = RecordHeaderBytes(
          request.key_.size(), request.key_indirect_, true, false, true);
      for (std::size_t i = 0; i < batch->records_.size(); ++i) {
        const auto& page = batch->records_[i];
        if (LAVIK_FAULT_MATCHES_NTH("LAVIK_FAIL_GROUP_AUX_KEY", request.key_,
                                    "LAVIK_FAIL_GROUP_AUX_NTH", i + 1))
          return MemoryLimitError(
              "OOM injected grouped auxiliary admission failure");
        const auto offset = page.location_.record_offset();
        auto output =
            std::span<std::byte>(staging.data_ + offset + header_bytes,
                                 page.payload_.encoded_bytes());
        auto encoded = page.payload_.WriteTo(output);
        LAVIK_FAULT_INJECT(
            if (LAVIK_FAULT_MATCHES("LAVIK_FAIL_INLINE_GROUP_ENCODE_KEY",
                                    request.key_)) {
              static std::atomic<bool> injected{false};
              if (!injected.exchange(true, std::memory_order_relaxed))
                encoded =
                    absl::DataLossError("injected inline group encoding fault");
            });
        if (!encoded.ok()) return encoded;
        auto page_lsn = AllocateLsn(store);
        if (!page_lsn.ok()) return page_lsn.status();
        updated.max_lsn_ = std::max(updated.max_lsn_, *page_lsn);
        RecordHeader auxiliary_header = record;
        auxiliary_header.header_bytes_ = header_bytes;
        auxiliary_header.grouped_ = false;
        auxiliary_header.auxiliary_group_ = true;
        auxiliary_header.group_incarnation_ = request.group_->root_incarnation_;
        auxiliary_header.group_prefix_ = page.id_.prefix_;
        auxiliary_header.group_prefix_bits_ = page.id_.bits_;
        auxiliary_header.logical_size_ = page.logical_size_;
        auxiliary_header.payload_bytes_ = output.size();
        auxiliary_header.total_disk_bytes_ = page.disk_bytes_;
        auxiliary_header.mutation_sequence_ = batch->revision_;
        auxiliary_header.expire_at_ms_ = 0;
        auxiliary_header.lsn_ = *page_lsn;
        auxiliary_header.payload_checksum_ =
            record.no_crc_ ? 0 : Crc32c(output);
        // The admitted batch fixes every header field and output bound.
        // Encoding must still run in Release; rejection indicates a
        // batch-builder bug.
        [[maybe_unused]] const bool header_encoded =
            EncodeRecordHeader(auxiliary_header, request.key_,
                               {staging.data_ + offset, header_bytes});
        assert(header_encoded && "prepared group header encoding failed");
        std::fill_n(staging.data_ + offset + header_bytes + output.size(),
                    page.disk_bytes_ - header_bytes - output.size(),
                    std::byte{0});
      }
    }
    if (!EncodeRecordHeader(record, request.key_, record_output)) {
      return absl::Status(absl::StatusCode::kInternal,
                          "record checksum encoding failed");
    }
    value_process.End();

    // Register physical key dependencies only after every payload and header
    // has encoded. A failed prepared batch leaves this tail reusable; even its
    // root reference would otherwise outlive the failed append and make a later
    // record at the same offset resolve to the wrong key. No recoverable
    // failure or suspension remains before publishing the append boundary
    // below.
    if (indirect_key) {
      auto& references = store.indirect_key_references_[{
          updated.block_id_, updated.allocation_epoch_}];
      references.emplace(record_offset, indirect_key);
      if (batch) {
        for (const auto& page : batch->records_)
          references.emplace(page.location_.record_offset(), indirect_key);
      }
    }
    if (request.indirect_key_record_) {
      IndirectKeyId id;
      std::memcpy(id.data(), request.key_.data(), sizeof(id));
      store
          .indirect_key_records_[{updated.block_id_, updated.allocation_epoch_}]
          .emplace_back(id, record_offset);
    }

    grouped_root_guard.armed_ = grouped_root || previous_grouped != nullptr;

    // No suspension separates append validation from publication. The buffer
    // remains attached until its full dirty tail and outstanding readers drain.
    if (updated.committed_bytes_ == kStorageBlockBytes) {
      state.in_memory_ = true;
      RequestBufferReturn(store, state, updated.block_id_);
      // This append still owns its buffer. Publish the final byte count below
      // before charging the sealed Tx backlog; flush handles buffer retirement.
      active_stream().reset();
    } else {
      active_stream() = updated;
    }

    location = RecordLocation(
        updated.block_id_, mutation_sequence, updated.allocation_epoch_,
        request.expire_at_ms_, static_cast<std::uint32_t>(logical_size),
        // A relocation rewrites the same logical version, so it carries the
        // bit unchanged. A real overwrite shields what its predecessor was
        // shielding, plus the buried value itself — but only if that value
        // could outlive this record's own erasure deadline: a predecessor
        // whose expiry falls before it would already be self-suppressed by
        // its timestamp whenever this entry may be dropped. Records with no
        // deadline of their own (tombstones, TTL-less values) must judge
        // against now instead, since their successors' deadlines are unknown.
        RecordLocation::PackedMetadata::Encode(
            record_offset, static_cast<std::uint32_t>(total_disk_bytes),
            writer_id, request.external_, request.key_indirect_,
            previous.has_value() &&
                (request.relocation_ != nullptr
                     ? previous->shielding()
                     : (previous->shielding() ||
                        (previous->kind() == RecordKind::kValue &&
                         (previous->expire_at_ms_ == 0 ||
                          previous->expire_at_ms_ >
                              std::max(request.expire_at_ms_,
                                       UnixTimeMillis()))))),
            false, txid != 0 && request.kind_ != RecordKind::kTxCommit,
            // Commit records never enter the key index. Their temporary
            // RecordLocation is used only to request the destination block's
            // flush, so encode the packed, index-only type state as its empty
            // default rather than spending one of the remaining reserve
            // bits.
            request.kind_ == RecordKind::kTxCommit ? RecordKind::kValue
                                                   : request.kind_,
            request.value_type_, request.expire_at_ms_ != 0, grouped_root));
    if (transaction_append) {
      NoteTxRecordLocal(
          store, updated.block_id_, updated.allocation_epoch_, txid,
          location.total_disk_bytes(), request.kind_ == RecordKind::kTxCommit,
          joined_lease ? joined_lease : request.tx_->transaction_lease_,
          request.kind_ == RecordKind::kTxCommit
              ? static_cast<std::uint32_t>(location.record_offset() +
                                           location.total_disk_bytes())
              : 0,
          request.group_ != nullptr ? request.group_->batch_txid_ : 0,
          index_ptr != nullptr ? record_offset : 0);
    }
    if (batch) {
      for (const auto& page : batch->records_)
        NoteTxRecordLocal(store, updated.block_id_, updated.allocation_epoch_,
                          txid, page.disk_bytes_, false,
                          request.tx_->transaction_lease_);
    }
    const bool was_live =
        previous.has_value() && previous->kind() == RecordKind::kValue;
    const bool is_live = request.kind_ == RecordKind::kValue;
    const bool was_expiring = was_live && previous->expire_at_ms_ != 0;
    if (persistent_predecessor)
      *persistent_predecessor = was_live && !was_expiring;
    const bool is_expiring = is_live && request.expire_at_ms_ != 0;
    if (grouped_root) {
      GroupedObjectVersion version{
          .root_ = location,
          .db_epoch_ = record.db_epoch_,
          .replication_epoch_ = record.replication_epoch_,
          .index_generation_ =
              partition_ptr->grouped_generations_[request.db_id_],
          .decision_ =
              request.tx_ != nullptr ? request.tx_->grouped_decision_ : nullptr,
      };
      absl::Status finalized;
      if (request.for_defrag_) {
        auto current = partition_ptr->grouped_objects_[request.db_id_].Lookup(
            request.key_,
            GroupedObjectVersion{
                .root_ = *previous,
                .db_epoch_ = record.db_epoch_,
                .replication_epoch_ = record.replication_epoch_,
                .index_generation_ =
                    partition_ptr->grouped_generations_[request.db_id_],
            });
        if (current.ok()) version.decision_ = (*current)->version().decision_;
        finalized = current.ok() ? GroupedObject::FinalizeRootRelocation(
                                       *request.group_->prepared_root_,
                                       *current, version)
                                 : current.status();
        if (finalized.ok()) {
          finalized = request.group_->publication_->RefreshExpected(*current);
        }
      } else {
        finalized = GroupedObject::FinalizeRoot(*request.group_->prepared_root_,
                                                version);
      }
      if (!finalized.ok()) {
        // This can only be an internal contract violation after the validated
        // builder was admitted. Never acknowledge a root without its view.
        store.write_failed_ = true;
        return finalized;
      }
    }
    RecordIndex::Entry* inserted_entry = nullptr;
    if (index_ptr != nullptr) {
      if (previous_entry != nullptr) {
        TxUndoLog* current_tx_undo = request.replacement_undo_;
        if (current_tx_undo == nullptr && request.tx_ != nullptr &&
            request.tx_->collect_undo_) {
          if (auto found = store.tx_undo_.find(txid);
              found != store.tx_undo_.end()) {
            current_tx_undo = &found->second;
          }
        }
        auto replaced = ReplaceIndexLocation(
            store, *index_ptr, previous_entry, request.digest_,
            policy.BindKeySize(location, request.key_.size()), current_tx_undo,
            index_plan ? &*index_plan : nullptr);
        if (!replaced.ok()) {
          LatchRuntimeFailure(store);
          return replaced.status();
        }
        inserted_entry = *replaced;
        if (update_pin) {
          // No bytes in the old version change until the complete write has
          // passed staging, encoding and index replacement.
          if (reuse_pin || next_pin) {
            auto* heap = reuse_pin ? old_pin.heap() : next_pin.heap();
            if (reuse_pin) heap->Resize(logical_size);
            char* target = reuse_pin ? heap->data() : next_pin.data();
            if (grouped_root) {
              for (const auto& page : request.group_->string_pages_) {
                const auto bytes = OrderedStringBytes(page);
                std::memcpy(target + (page.id_ - 1) * kStringGroupBytes,
                            bytes.data(), bytes.size());
              }
              heap->decision() =
                  request.tx_ ? request.tx_->grouped_decision_ : nullptr;
            } else if (logical_size) {
              const void* source =
                  request.external_
                      ? static_cast<const void*>(external_payload.data())
                      : payload_output;
              std::memcpy(target, source, logical_size);
            }
          }
          if (!reuse_pin) inserted_entry->value_.SetPin(std::move(next_pin));
        }
      } else {
        inserted_entry =
            index_ptr->InsertPlanned(request.digest_, *index_plan, location);
        if (inserted_entry == nullptr) {
          LatchRuntimeFailure(store);
          return absl::ResourceExhaustedError(
              "record index entry capacity exhausted");
        }
        assert(partition_ptr != nullptr);
        AddFullSyncCoverageEntry(*partition_ptr, request.db_id_,
                                 request.key_.size());
      }
      if (request.external_) {
        store.external_manifests_.insert_or_assign(inserted_entry, extents);
      } else {
        store.external_manifests_.erase(inserted_entry);
      }
    }
    if (grouped_root) {
      auto published =
          request.group_->publication_->Commit(*request.group_->prepared_root_);
      if (!published.ok()) {
        store.write_failed_ = true;
        return published;
      }
    } else if (previous_grouped != nullptr) {
      const bool retain_undo_slot =
          (request.tx_ != nullptr && request.tx_->collect_undo_) ||
          request.replacement_undo_ != nullptr;
      auto removed =
          retain_undo_slot
              ? partition_ptr->grouped_objects_[request.db_id_]
                    .ClearKeepingSlot(request.key_, previous_grouped)
              : partition_ptr->grouped_objects_[request.db_id_].Erase(
                    request.key_, previous_grouped);
      if (!removed.ok()) {
        store.write_failed_ = true;
        return removed;
      }
    }
    const bool route_to_commit = request.tx_ != nullptr && previous.has_value();
    const bool dependency_pinned =
        route_to_commit &&
        (previous_grouped != nullptr
             ? (grouped_dependency_pins != nullptr &&
                grouped_dependency_pins->Take(RetiredRecordOf(*previous)))
             : PinTxDependencyLocal(store, *previous));
    const bool defer_defrag_retirement =
        request.for_defrag_ && commit_retirements != nullptr;
    if (grouped_retirements != nullptr) {
      for (auto& child : *grouped_retirements) {
        child.dependency_pinned_ = grouped_dependency_pins != nullptr &&
                                   grouped_dependency_pins->Take(child);
        if (request.tx_ != nullptr) {
          request.tx_->retirements_.push_back(TxShardWrites::Retired{
              .block_id_ = child.block_id_,
              .allocation_epoch_ = child.allocation_epoch_,
              .total_disk_bytes_ = child.total_disk_bytes_,
              .block_owner_ = child.block_owner_,
              .record_offset_ = child.record_offset_,
              .tx_tagged_ = child.tx_tagged_,
              .dependency_pinned_ = child.dependency_pinned_,
              .dependent_extents_ = child.dependent_extents_,
              .immediate_extents_ = child.immediate_extents_,
              .retained_owner_ = child.retained_owner_,
          });
        } else {
          commit_retirements->push_back(child);
        }
      }
    }
    if ((!request.for_defrag_ || defer_defrag_retirement) && !route_to_commit &&
        previous.has_value()) {
      auto& staged = store.staged_records_[updated.block_id_];
      if (staged.retired_records_.capacity() == 0)
        store.retired_record_spare_.Take(staged.retired_records_);
      staged.retired_records_.push_back(
          StagedRetiredRecordOf(*previous, previous_dependent_extents));
      if (previous->external() && retired_value_extents != nullptr) {
        staged.retired_extents_.push_back(retired_value_extents);
      }
    }
    if (commit_retirements != nullptr && !commit_retirements->empty()) {
      auto& staged = store.staged_records_[updated.block_id_];
      if (joined_lease) {
        // The replaced root belongs to the joined transaction and shares its
        // fate with this record. Its pages do not: the version before the
        // transaction uses the unchanged ones too, and recovery returns to that
        // version if the transaction does not commit.
        if (staged.joined_retirements_.empty() ||
            staged.joined_retirements_.back().transaction_.txid_ != txid)
          staged.joined_retirements_.push_back(
              {.transaction_ = {.txid_ = txid, .lease_ = joined_lease},
               .records_ = {}});
        auto& records = staged.joined_retirements_.back().records_;
        records.insert(records.end(),
                       std::make_move_iterator(commit_retirements->begin()),
                       std::make_move_iterator(commit_retirements->end()));
      } else if (staged.publication_retirements_.empty()) {
        staged.publication_retirements_ = std::move(*commit_retirements);
      } else {
        staged.publication_retirements_.insert(
            staged.publication_retirements_.end(),
            std::make_move_iterator(commit_retirements->begin()),
            std::make_move_iterator(commit_retirements->end()));
      }
    }
    if (request.tx_ != nullptr && request.tx_->collect_undo_ &&
        inserted_entry != nullptr) {
      TxUndoLog& undo = store.tx_undo_[txid];
      const std::optional<std::uint32_t> entry_handle =
          undo.Track(inserted_entry);
      if (!entry_handle.has_value()) {
        return absl::ResourceExhaustedError(
            "transaction undo handle capacity exhausted");
      }
      undo.entries_.push_back(TxUndoEntry{
          .entry_handle_ = *entry_handle,
          .previous_ = previous,
          .previous_pin_ = std::move(undo_pin),
          .previous_extents_ = previous_extents,
          .previous_grouped_ = previous_grouped,
          .previous_dependency_pinned_ = dependency_pinned,
          .previous_grouped_retirements_ = grouped_retirements,
          .applied_grouped_retirements_ = grouped_abort_retirements,
          .db_id_ = request.db_id_,
      });
    }
    if (route_to_commit) {
      // The superseded version may only leave its block's accounting once the
      // commit record is durable — recovery drops uncommitted replacements and
      // must still find the old copy — so its retirement travels with the
      // transaction instead of this record's flush.
      request.tx_->retirements_.push_back(TxShardWrites::Retired{
          .block_id_ = previous->block_id(),
          .allocation_epoch_ = previous->allocation_epoch(),
          .total_disk_bytes_ = previous->total_disk_bytes(),
          .block_owner_ = previous->block_owner(),
          .record_offset_ = previous->record_offset(),
          .tx_tagged_ = previous->tx_tagged(),
          .dependency_pinned_ = dependency_pinned,
          .dependent_extents_ = previous_dependent_extents,
          .immediate_extents_ = retired_value_extents,
      });
    }
    if (request.tx_ != nullptr) {
      const std::uint32_t staged_end =
          static_cast<std::uint32_t>(record_offset + total_disk_bytes);
      bool merged = false;
      for (TxShardWrites::Fence& fence : request.tx_->fences_) {
        if (fence.block_id_ == updated.block_id_ &&
            fence.allocation_epoch_ == updated.allocation_epoch_) {
          fence.committed_bytes_ = std::max(fence.committed_bytes_, staged_end);
          merged = true;
          break;
        }
      }
      if (!merged) {
        request.tx_->fences_.push_back(TxShardWrites::Fence{
            .block_id_ = updated.block_id_,
            .allocation_epoch_ = updated.allocation_epoch_,
            .committed_bytes_ = staged_end,
            .block_owner_ = writer_id,
        });
      }
    }
    if (!auxiliary && !request.indirect_key_record_ && was_live != is_live) {
      if (is_live) {
        if (request.explicit_root_ != nullptr) {
          ++*request.explicit_root_->live_key_count_;
          if (request.explicit_root_->store_live_key_count_ != nullptr) {
            ++*request.explicit_root_->store_live_key_count_;
          }
        } else {
          ++partition_ptr->live_key_count_[request.db_id_];
          ++store.live_key_count_[request.db_id_];
        }
      } else {
        if (request.explicit_root_ != nullptr) {
          --*request.explicit_root_->live_key_count_;
          if (request.explicit_root_->store_live_key_count_ != nullptr) {
            --*request.explicit_root_->store_live_key_count_;
          }
        } else {
          --partition_ptr->live_key_count_[request.db_id_];
          --store.live_key_count_[request.db_id_];
        }
      }
    }
    if (was_live && previous->value_type() == ValueType::kStream &&
        !(is_live && request.value_type_ == ValueType::kStream) && !auxiliary &&
        !request.indirect_key_record_ && stream_removed_callback_ != nullptr) {
      stream_removed_callback_(request.db_id_, request.key_);
    }
    if (!auxiliary && !request.indirect_key_record_ &&
        was_expiring != is_expiring) {
      if (is_expiring) {
        if (request.explicit_root_ != nullptr) {
          ++*request.explicit_root_->expiring_key_count_;
        } else {
          ++partition_ptr->expiring_key_count_[request.db_id_];
        }
      } else {
        if (request.explicit_root_ != nullptr) {
          --*request.explicit_root_->expiring_key_count_;
        } else {
          --partition_ptr->expiring_key_count_[request.db_id_];
        }
      }
    }
    state.committed_bytes_ = updated.committed_bytes_;
    state.in_memory_ = true;
    staging_state->committed_bytes_ = updated.committed_bytes_;
    staging_state->record_count_ = updated.record_count_;
    staging_state->max_lsn_ = updated.max_lsn_;
    if (staging_state->dirty_since_ns_ == 0) {
      staging_state->dirty_since_ns_ = SteadyNanos();
      if (store.oldest_unflushed_ns_ == 0)
        store.oldest_unflushed_ns_ = staging_state->dirty_since_ns_;
    }
    state.live_bytes_ += append_bytes;
    // Queued partial flushes remain queued across later appends. Queue
    // ownership belongs to RequestFlush/the flusher; it does not mean the
    // stream is sealed.
    if (transaction_append && updated.committed_bytes_ == kStorageBlockBytes)
      NoteTxBlockSealedLocal(store, updated.block_id_);
    if (state.committed_bytes_ - staging_state->durable_bytes_ >=
        options_.flush_size_bytes_) {
      RequestFlush(store, updated.block_id_);
    }
    return Publication::kPublished;
  }();
  if (!publication.ok()) co_return publication.status();
  if (*publication == Publication::kRetry) goto acquire_active_stream;

  // A superseded record stays in its block's live_bytes until this record's
  // flush completes (the staged batch above carries it there): the old copy
  // is the key's only durable version until then, and retiring it now lets
  // its block reach zero and be durably freed ahead of the replacement — a
  // crash in that window destroys data that had already been made durable.
  // Defrag relocations keep the inline retirement: their source blocks are
  // protected by RelocationDurabilityFence, and the defrag pass needs the
  // decrement to observe the block emptying within the same pass.
  if (request.for_defrag_ && commit_retirements == nullptr &&
      previous.has_value()) {
    // The local retirement cannot suspend. Match flush settlement's direct
    // owner-local path instead of allocating a child coroutine for every
    // relocated record; foreign block owners still use the existing handoff.
    const RetiredRecord retired = RetiredRecordOf(*previous);
    absl::Status dead;
    if (retired.block_owner_ == store.worker_->id()) {
      dead = MarkRecordDeadLocal(retired.block_owner_, retired);
    } else {
      dead = co_await MarkRecordDead(retired);
    }
    if (!dead.ok()) {
      LatchRuntimeFailure(store);
      co_return dead;
    }
  }
  if (!request.for_defrag_ && previous.has_value() && previous->external()) {
    RequestFlush(store, location.block_id());
    if (active_stream().has_value() &&
        active_stream()->block_id_ == location.block_id()) {
      SealAppendStream(store, active_stream());
    }
  }
  if (request.written_location_ != nullptr) {
    *request.written_location_ = location;
  }
  grouped_root_guard.completed_ = true;
  co_return absl::OkStatus();
}

void StorageEngine::Impl::SealAppendStream(WorkerStore& store,
                                           std::optional<ActiveBlock>& active) {
  if (!active) return;
  const auto block_id = active->block_id_;
  if (active->kind_ == BlockKind::kTransaction)
    NoteTxBlockSealedLocal(store, block_id);
  active.reset();
  auto* state = FindBlockState(store, block_id);
  if (state == nullptr) return;
  const auto* slot = StagingFor(store, *state);
  if (slot != nullptr && slot->write_buffer_id_ == 0) {
    // A bufferless active block is already durable. Sealing must release its
    // remaining metadata and re-evaluate reclamation without another I/O.
    ReleaseStagingBuffer(store, *state, block_id);
    MaybeQueueDefrag(store, block_id);
  } else {
    RequestBufferReturn(store, *state, block_id);
  }
}

void StorageEngine::Impl::RequestBufferReturn(WorkerStore& store,
                                              BlockState& state,
                                              std::uint64_t block_id) {
  auto* slot = StagingFor(store, state);
  if (!slot || !slot->write_buffer_id_ || state.release_pending_) return;
  if (!slot->yield_requested_) {
    slot->yield_requested_ = true;
    ++store.returning_write_buffers_;
  }
  RequestFlush(store, block_id);
}

void StorageEngine::Impl::YieldOneWriteBuffer(WorkerStore& store,
                                              std::size_t demand) {
  if (store.returning_write_buffers_ >= demand) return;
  ActiveBlock* donor = nullptr;
  BlockState* donor_state = nullptr;
  // An unpinned buffer needs only its dirty tail flushed before handoff.
  // Keep the other streams appendable, including during a slow remote PUT.
  std::pair<bool, std::uint32_t> best;
  auto consider = [&](std::optional<ActiveBlock>& active) {
    if (!active || !active->write_buffer_id_) return;
    auto* state = FindBlockState(store, active->block_id_);
    const auto* slot = StagingFor(store, *state);
    const auto cost = std::pair{state->pin_count() != 0,
                                slot->committed_bytes_ - slot->durable_bytes_};
    if (!donor || cost < best) {
      best = cost;
      donor = &*active;
      donor_state = state;
    }
  };
  consider(store.active_block_);
  consider(store.active_tx_block_);
  consider(store.active_indirect_key_block_);
  if (donor) {
    donor->write_buffer_id_ = 0;
    RequestBufferReturn(store, *donor_state, donor->block_id_);
  }
}

void StorageEngine::Impl::SealActiveBlocks(WorkerStore& store) {
  // Freeze boundaries detach even an empty stream installed by a writer that
  // subsequently failed revalidation. No stale writer may resume it later.
  SealAppendStream(store, store.active_block_);
  SealAppendStream(store, store.active_indirect_key_block_);
  SealAppendStream(store, store.active_tx_block_);
}

void StorageEngine::Impl::FlushActiveBlock(WorkerStore& store) {
  auto flush = [&](const std::optional<ActiveBlock>& active) {
    if (active.has_value() && active->committed_bytes_ > kBlockHeaderBytes) {
      RequestFlush(store, active->block_id_);
    }
  };
  flush(store.active_block_);
  flush(store.active_indirect_key_block_);
  flush(store.active_tx_block_);
}

void StorageEngine::Impl::SealDeadActiveBlock(WorkerStore& store) {
  if (!store.active_block_.has_value()) {
    return;
  }
  BlockState* state = FindBlockState(store, store.active_block_->block_id_);
  if (state == nullptr || state->live_bytes_ != 0) {
    return;
  }
  SealAppendStream(store, store.active_block_);
}

}  // namespace lavik::storage
