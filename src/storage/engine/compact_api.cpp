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

#include "impl.h"
#include "lavik/error_detail.h"
#include "lavik/storage/detail/grouped/scratch.h"
#include "lavik/storage/detail/grouped/sorted_rewrite.h"
#include "lavik/storage/detail/ordered_compact_codec.h"

namespace lavik::storage {
namespace {

absl::StatusOr<OrderedCollectionMutationPlan> PrepareOrderedGroups(
    std::string_view encoded, std::uint64_t count,
    OrderedCollectionKind collection_kind = OrderedCollectionKind::kSortedSet) {
  auto entries = DecodeOrderedCompactValue(collection_kind, encoded, count);
  if (!entries.ok()) return entries.status();
  const auto record_count = entries->size();
  OrderedGroupSnapshot initial{.kind_ = collection_kind,
                               .incarnation_ = 1,
                               .id_ = 1,
                               .entries_ = std::move(*entries)};
  auto split =
      SplitOrderedGroup(std::move(initial), 2, kCollectionGroupTargetBytes,
                        OrderedGroupSplitFillRatio(collection_kind));
  if (!split.ok()) return split.status();
  return OrderedCollectionMutationPlan{
      .root_ = {.kind_ = collection_kind,
                .incarnation_ = 1,
                .item_count_ = record_count,
                .first_group_ = split->groups_.front().id_,
                .last_group_ = split->groups_.back().id_,
                .next_group_id_ = split->next_group_id_,
                .group_count_ =
                    static_cast<std::uint32_t>(split->groups_.size()),
                .stream_length_ =
                    collection_kind == OrderedCollectionKind::kStream
                        ? std::optional(count)
                        : std::nullopt},
      .changed_ = true,
      .writes_ = std::move(split->groups_)};
}

}  // namespace

absl::Status ApplyCompactRead(const CompactReadResult& value,
                              const CompactValueCallback& callback) {
  if (!value.ok()) return value.status();
  auto result = callback(*value);
  if (!result.ok()) return result.status();
  if (result->changed_)
    return absl::InternalError("read-only compact operation mutated");
  return absl::OkStatus();
}

Task<absl::Status> StorageEngine::Impl::ExecuteCompact(
    std::uint8_t db_id, std::string_view key, ValueType value_type,
    bool read_only, const CompactValueCallback& callback, std::uint64_t now_ms,
    ReplicationCommandAppend* replication,
    const MutationPrecondition* mutation_precondition,
    CompactAccessOptions access) {
  assert(db_id < kLogicalDatabaseCount);
  const Digest digest = ComputeDigest(key);
  TraceSpanScope key_wait(access.diagnostics_, TraceStage::kKeyLock);
  auto key_lock = co_await tx::CurrentTxShard().AcquireKey(
      db_id, tx::FingerprintOf(digest),
      read_only ? tx::LockMode::kShared : tx::LockMode::kExclusive,
      lavik::storage::RedisSlot(key));
  key_wait.End();
  co_return co_await ExecuteCompactLocked(
      db_id, key, digest, value_type, read_only, callback, nullptr, now_ms,
      replication, false, mutation_precondition, std::move(access));
}

Task<absl::Status> StorageEngine::Impl::ExecuteCompactLocked(
    std::uint8_t db_id, std::string_view key, const Digest& digest,
    ValueType value_type, bool read_only, const CompactValueCallback& apply,
    TxShardWrites* tx, std::uint64_t now_ms,
    ReplicationCommandAppend* replication, bool prepare_unlocked,
    const MutationPrecondition* mutation_precondition,
    CompactAccessOptions access) {
  assert(db_id < kLogicalDatabaseCount);
  if (value_type != ValueType::kString && value_type != ValueType::kSortedSet &&
      value_type != ValueType::kStream) {
    co_return absl::InvalidArgumentError("unsupported compact value type");
  }

  const unsigned contracts =
      access.metadata_only_ + access.stream_trim_ + access.stream_header_ +
      access.stream_inspect_.has_value() +
      access.stream_append_node_max_entries_.has_value() +
      access.stream_range_.has_value() + access.stream_ack_.has_value() +
      access.stream_group_.has_value() + access.stream_delete_.has_value();
  if (contracts > 1 ||
      (contracts != 0 && !access.metadata_only_ &&
       value_type != ValueType::kStream) ||
      ((access.metadata_only_ || access.stream_range_ ||
        access.stream_inspect_) &&
       !read_only) ||
      ((access.stream_append_node_max_entries_ || access.stream_ack_ ||
        access.stream_delete_ || access.stream_trim_ ||
        access.stream_header_) &&
       read_only))
    co_return absl::InvalidArgumentError(
        "incompatible compact callback access contracts");

  CompactValueCallback observed;
  if (access.diagnostics_)
    observed = [root = access.diagnostics_,
                &apply](std::optional<CompactValueView> value) {
      TraceSpanScope processing(root, TraceStage::kValueProcess);
      return apply(value);
    };
  const auto& callback = access.diagnostics_ ? observed : apply;
  auto read_trace = MakeReadTrace(access.diagnostics_);
  auto write_trace = MakeSetTrace(access.diagnostics_);
  WorkerStore& store = CurrentStore();
  auto& partition = PartitionForKey(store, key);
  TraceSpanScope store_wait(access.diagnostics_, TraceStage::kStoreLock);
  co_await store.store_state_mutex_.Lock();
  store_wait.End();
  UnlockGuard unlock(&store.store_state_mutex_, store.worker_);
  TraceSpanScope lookup_scope(access.diagnostics_, TraceStage::kLookup);

  auto* index = partition.indexes_.Get(db_id);
  auto* found = index ? index->Find(digest, key) : nullptr;
  if (found != nullptr && !found->key_complete()) [[unlikely]] {
    auto resolved = co_await FindVerifiedEntry(store, *index, digest, key);
    if (!resolved.ok()) co_return resolved.status();
    found = *resolved;
  }

  lookup_scope.End();
  const bool stored_value =
      found != nullptr && found->value_.kind() == RecordKind::kValue;
  if (now_ms == 0) now_ms = UnixTimeMillis();
  const bool exists =
      stored_value && !access.replace_existing_ && !IsExpired(*found, now_ms);
  if ((value_type == ValueType::kSortedSet ||
       value_type == ValueType::kStream || value_type == ValueType::kString) &&
      !exists && found && found->value_.grouped()) {
    // A tentative failed root must not hide behind its uncommitted TTL in
    // whole-value callbacks either.
    const auto readable = co_await ReadKeyMetadataLocked(db_id, key, digest);
    if (!readable.ok()) co_return readable.status();
  }
  if (exists && found->value_.value_type() != value_type) {
    co_return WrongTypeError();
  }
  const std::uint64_t observed_index_generation =
      store.index_generations_[db_id];
  const std::uint64_t observed_db_epoch = DbEpoch(db_id);
  const std::uint64_t observed_replication_epoch = partition.replication_epoch_;
  auto read_epoch_changed = [&]() {
    return read_only &&
           (store.index_generations_[db_id] != observed_index_generation ||
            DbEpoch(db_id) != observed_db_epoch ||
            partition.replication_epoch_ != observed_replication_epoch);
  };
  const RecordLocation location =
      exists ? MaterializeIndexLocation(*found) : RecordLocation{};
  if (replication) {
    replication->persistent_predecessor_ =
        exists && location.expire_at_ms_ == 0;
    replication->absent_predecessor_ = !exists;
  }
  const ExtentManifest extents =
      exists ? ExtentsFor(store, found) : ExtentManifest{};
  // Only typed single-key ZADD/ZREM/ZINCRBY opt in. Arbitrary callbacks may
  // carry additional ownership or side-effect assumptions; tx == nullptr
  // alone is not permission to unlock a legacy or multi-key operation.
  const bool unlocked_compact_write =
      value_type == ValueType::kSortedSet && prepare_unlocked && !read_only &&
      exists &&
      CanPrepareCompactWriteUnlocked(store, partition, found, location, tx);
  const bool unlocked_create =
      value_type == ValueType::kSortedSet && prepare_unlocked && !read_only &&
      !access.replace_existing_ && !exists &&
      CanPrepareCollectionCreateUnlocked(partition, tx);
  std::optional<CompactWriteSnapshot> write_snapshot;
  if (unlocked_compact_write || unlocked_create)
    write_snapshot = CaptureCompactWriteSnapshot(store, partition, db_id);
  GroupedObject::Handle grouped;
  if (exists && location.grouped()) {
    auto object = partition.grouped_objects_[db_id].Lookup(
        key, GroupedObjectVersion{
                 .root_ = location,
                 .db_epoch_ = EffectiveRecordDbEpoch(partition, db_id),
                 .replication_epoch_ = observed_replication_epoch,
                 .index_generation_ = partition.grouped_generations_[db_id]});
    if (!object.ok()) co_return object.status();
    grouped = std::move(*object);
  }
  if (access.metadata_only_) {
    if (!read_only)
      co_return absl::InvalidArgumentError("metadata callback is writable");
    std::optional<CompactValueView> metadata;
    if (exists)
      metadata = CompactValueView{.encoded_ = {},
                                  .logical_size_ = location.logical_size_,
                                  .expire_at_ms_ = location.expire_at_ms_};
    auto update = callback(metadata);
    if (!update.ok()) co_return update.status();
    if (update->changed_)
      co_return absl::InvalidArgumentError("metadata callback mutated");
    co_return absl::OkStatus();
  }
  if (grouped && !read_only &&
      (access.stream_group_ || access.stream_header_ || access.stream_trim_ ||
       access.stream_delete_ || access.stream_ack_ ||
       access.stream_append_node_max_entries_)) {
    auto execute = [&](PreparedStreamMutation* prepared) -> Task<absl::Status> {
      if (access.stream_group_)
        co_return co_await ExecuteGroupedStreamGroupLocked(
            store, partition, db_id, key, digest, grouped, callback,
            *access.stream_group_, false, tx, replication,
            mutation_precondition, prepared, access.diagnostics_);
      if (access.stream_header_)
        co_return co_await ExecuteGroupedStreamHeaderLocked(
            store, partition, db_id, key, digest, grouped, callback, tx,
            replication, mutation_precondition, prepared, access.diagnostics_);
      if (access.stream_trim_)
        co_return co_await ExecuteGroupedStreamTrimLocked(
            store, partition, db_id, key, digest, grouped, callback, tx,
            replication, mutation_precondition, prepared, access.diagnostics_);
      if (access.stream_delete_)
        co_return co_await ExecuteGroupedStreamDeleteLocked(
            store, partition, db_id, key, digest, grouped, callback,
            *access.stream_delete_, tx, replication, mutation_precondition,
            prepared, access.diagnostics_);
      if (access.stream_ack_)
        co_return co_await ExecuteGroupedStreamAckLocked(
            store, partition, db_id, key, digest, grouped, callback,
            *access.stream_ack_, tx, replication, mutation_precondition,
            prepared, access.diagnostics_);
      co_return co_await ExecuteGroupedStreamAppendLocked(
          store, partition, db_id, key, digest, grouped, callback,
          *access.stream_append_node_max_entries_, tx, replication,
          mutation_precondition, prepared, access.diagnostics_);
    };
    if (!CanPrepareGroupedWriteUnlocked(partition))
      co_return co_await execute(nullptr);
    const auto snapshot = CaptureCompactWriteSnapshot(store, partition, db_id);
    PreparedStreamMutation prepared;
    // Key intent and database admission also cover EXEC/Lua callbacks. Only
    // the worker's append/index state is released for checked page reads and
    // private planning; no callback is retried after producing a reply effect.
    found = nullptr;
    unlock.Unlock();
    LAVIK_FAULT_INJECT({
      const auto paused =
          co_await PauseGroupedWriteForTest(*store.worker_, key, "prepare");
      if (!paused.ok()) co_return paused;
    });
    const auto status = co_await execute(&prepared);
    if (!status.ok()) co_return status;
    co_await store.store_state_mutex_.Lock();
    unlock.Adopt();
    const auto valid = ValidateGroupedWriteSnapshot(
        store, partition, db_id, key, grouped, snapshot,
        mutation_precondition != nullptr
            ? mutation_precondition
            : (tx != nullptr ? &tx->mutation_precondition_ : nullptr));
    if (!valid.ok()) co_return valid;
    if (!prepared.plan_.changed_) co_return absl::OkStatus();
    co_return co_await CommitGroupedOrderedMutationLocked(
        store, partition, db_id, key, digest, grouped,
        std::move(prepared.plan_), prepared.expire_at_ms_, tx, replication,
        mutation_precondition, nullptr, nullptr, access.diagnostics_);
  }
  if (grouped && access.stream_group_) {
    if (value_type != ValueType::kStream)
      co_return absl::InvalidArgumentError("invalid Stream group access");
    co_return co_await ExecuteGroupedStreamGroupLocked(
        store, partition, db_id, key, digest, grouped, callback,
        *access.stream_group_, read_only, tx, replication,
        mutation_precondition, nullptr, access.diagnostics_);
  }
  if (grouped && access.stream_inspect_) {
    if (!read_only || value_type != ValueType::kStream)
      co_return absl::InvalidArgumentError("invalid Stream inspection access");
    co_return co_await ExecuteGroupedStreamInspect(
        store, partition, db_id, key, digest, grouped, callback,
        *access.stream_inspect_, access.diagnostics_);
  }
  if (grouped && access.stream_range_) {
    if (!read_only || value_type != ValueType::kStream)
      co_return absl::InvalidArgumentError("invalid Stream range access");
    found = nullptr;
    unlock.Unlock();
    co_return co_await ExecuteGroupedStreamRange(
        store, partition, db_id, key, digest, grouped, callback,
        *access.stream_range_, access.diagnostics_);
  }
  std::optional<MemoryReservation> callback_admission;
  // Keep the preexisting bounded inline workspace available when the
  // database is already over maxmemory: shrinking commands must still be
  // able to release data. Both wire size and entry overhead are bounded;
  // this is not an exemption for grouped or external full-image callbacks.
  // Growth still passes command/write admission, and multiplicative replies
  // (such as repeated ZRANDMEMBER output) have their own frontend admission.
  // The workspace byte bound also caps Stream consumer/PEL metadata,
  // which is absent from the message cardinality.
  // No String operation acquires this collection-only budget.
  const bool bounded_inline =
      (value_type == ValueType::kSortedSet ||
       value_type == ValueType::kStream) &&
      exists && !grouped && !location.external() && !location.key_indirect() &&
      location.total_disk_bytes() < kCompactWorkspaceInputBytes &&
      location.logical_size_ <= kCompactWorkspaceInputEntries;
  if ((value_type == ValueType::kSortedSet ||
       value_type == ValueType::kStream) &&
      exists && !bounded_inline) {
    GroupedScratchBudget budget;
    if (grouped) {
      if (!grouped->is_ordered() ||
          grouped->ordered_directory().root().kind_ !=
              (value_type == ValueType::kStream
                   ? OrderedCollectionKind::kStream
                   : OrderedCollectionKind::kSortedSet))
        co_return absl::DataLossError("invalid ordered callback view");
      for (const auto& page : grouped->ordered_directory().groups()) {
        const GroupedRecordId id{page.id_, 0};
        const auto* entry = grouped->FindGroup(id);
        if (!entry)
          co_return absl::DataLossError("missing Sorted Set callback page");
        auto admitted = budget.AddGroup(*entry, grouped->ExtentsFor(id));
        if (!admitted.ok()) co_return admitted;
      }
    } else {
      auto admitted = budget.AddGroup(found->value_, extents);
      if (!admitted.ok()) co_return admitted;
    }
    // The loader's scratch ends when it returns the encoded read buffer.
    // Legacy callbacks then decode, mutate and encode again; grouped writes
    // additionally hold before/after entries and a sparse rewrite plan.
    // Keep conservative headroom through publication, not just through load.
    // Replies with multiplicity (ZRANDMEMBER) admit their separate output.
    auto admitted = budget.Reserve(6);
    if (!admitted.ok()) co_return admitted.status();
    callback_admission.emplace(std::move(*admitted));
  }
  std::optional<LoadedValue> loaded;
  std::optional<CompactValueView> view;
  if (auto pin = exists ? found->value_.pin() : PinSlot{}; pin) {
    loaded.emplace(LoadedValue{.lease_ = ReadResultBuffer::FromPin(pin),
                               .value_bytes_ = pin.view().size()});
    // The callback can run after the index guard and this slot copy expire.
    const auto bytes = loaded->value();
    view = CompactValueView{
        .encoded_ = {reinterpret_cast<const char*>(bytes.data()), bytes.size()},
        .logical_size_ = location.logical_size_,
        .expire_at_ms_ = location.expire_at_ms_};
  }
  if (read_only || unlocked_compact_write || unlocked_create) {
    // Keep only copied physical identity and owned read buffers across IO.
    // The caller's key hold excludes logical writes, but not GC relocation.
    found = nullptr;
    unlock.Unlock();
  }
  LAVIK_FAULT_INJECT(if (unlocked_create) {
    if (LAVIK_FAULT_MATCHES("LAVIK_FAIL_COLLECTION_CREATE_PREPARE_KEY", key)) {
      RecordMemoryRejection();
      co_return MemoryLimitError("OOM preparing collection creation");
    }
  });
  LAVIK_FAULT_INJECT(if (unlocked_compact_write) {
    auto paused = co_await PauseCompactWriteForTest(*store.worker_, key);
    if (!paused.ok()) co_return paused;
  });
  if (exists && !loaded) {
    auto value =
        co_await LoadValue(store, partition, db_id, key, digest, location,
                           extents, nullptr, read_only, read_trace.get());
    if (!value.ok()) {
      if (!read_epoch_changed()) co_return value.status();
    } else {
      loaded.emplace(std::move(*value));
      if (!read_only) {
        auto owned = loaded->MakeOwned(store.buffers_);
        if (!owned.ok()) co_return owned;
      }
      const auto bytes = loaded->value();
      view = CompactValueView{
          .encoded_ = std::string_view(
              reinterpret_cast<const char*>(bytes.data()), bytes.size()),
          .logical_size_ = location.logical_size_,
          .expire_at_ms_ = location.expire_at_ms_,
      };
    }
  }

  auto update = callback(view);
  if (!update.ok()) co_return update.status();
  if (update->inline_payload_ &&
      (grouped || !exists || !loaded || !update->changed_ || update->erase_ ||
       update->reuse_encoded_ || !update->encoded_.empty() ||
       value_type != ValueType::kSortedSet ||
       update->inline_payload_->encoded_bytes() >= kCollectionPromotionBytes))
    co_return absl::InternalError("invalid compact callback encoder");
  if (!grouped && !update->inline_payload_ && !update->reuse_encoded_) {
    // Owned callback output (or a no-op) no longer needs the read slot while
    // waiting for publication state. Grouped/reuse paths still borrow it.
    loaded.reset();
    view.reset();
  }
  // A missing key may be created directly as a large graph. Keep both
  // indexes private/admitted until absence and population are revalidated;
  // the commit adapter stamps their placeholder incarnations together.
  std::optional<MemoryReservation> create_admission;
  std::optional<OrderedCollectionMutationPlan> created_groups;
  SortedSetMemberMutation created_members;
  if (unlocked_create && update->changed_ && !update->erase_ &&
      update->encoded_.size() >= kCollectionPromotionBytes) {
    GroupedScratchBudget budget;
    auto added = budget.AddBytes(update->encoded_.size());
    if (!added.ok()) co_return added;
    if (update->logical_size_ > std::numeric_limits<std::size_t>::max() / 256)
      co_return absl::ResourceExhaustedError(
          "Sorted Set creation count overflow");
    added = budget.AddBytes(update->logical_size_ * 256);
    if (!added.ok()) co_return added;
    auto admitted = budget.Reserve(1);
    if (!admitted.ok()) co_return admitted.status();
    create_admission.emplace(std::move(*admitted));
    auto plan = PrepareOrderedGroups(update->encoded_, update->logical_size_);
    if (!plan.ok()) co_return plan.status();
    created_groups.emplace(std::move(*plan));
    LAVIK_FAULT_INJECT({
      const auto paused = co_await PauseGroupedWriteForTest(*store.worker_, key,
                                                            "create-members");
      if (!paused.ok()) co_return paused;
    });
    auto members = co_await PrepareSortedSetMembers(
        store, partition, db_id, key, digest, nullptr, *created_groups, true);
    if (!members.ok()) co_return members.status();
    created_members = std::move(*members);
  }
  if (unlocked_compact_write || unlocked_create) {
    LAVIK_FAULT_INJECT(if (unlocked_create) {
      const auto paused =
          co_await PauseGroupedWriteForTest(*store.worker_, key, "create");
      if (!paused.ok()) co_return paused;
    });
    co_await store.store_state_mutex_.Lock();
    unlock.Adopt();
    absl::Status valid;
    if (unlocked_create) {
      auto* current_index = partition.indexes_.Get(db_id);
      auto* current =
          current_index ? current_index->Find(digest, key) : nullptr;
      if (current != nullptr && !current->key_complete()) {
        auto verified =
            co_await FindVerifiedEntry(store, *current_index, digest, key);
        if (!verified.ok()) co_return verified.status();
        current = *verified;
      }
      valid = ValidateCollectionCreateSnapshot(store, partition, db_id, current,
                                               now_ms, *write_snapshot,
                                               mutation_precondition);
    } else {
      valid = ValidateCompactWriteSnapshot(store, partition, db_id, key, digest,
                                           location, *write_snapshot);
    }
    if (!valid.ok()) co_return valid;
    // Validate even a no-op before returning success. Never retry this
    // callback: it already populated the typed command's private result.
    // Command DB admission remains held through AppendLocked's later waits;
    // direct engine population replacement requires the same caller gate.
  }
  if (read_only) {
    if (update->changed_) {
      co_return absl::InternalError("read-only compact operation mutated");
    }
    co_return absl::OkStatus();
  }
  if (!update->changed_) co_return absl::OkStatus();
  if (update->erase_ && !exists) co_return absl::OkStatus();
  if (update->reuse_encoded_ &&
      (!exists || update->erase_ || !update->encoded_.empty())) {
    co_return absl::InternalError("invalid compact payload reuse");
  }
  if (!update->erase_ && update->logical_size_ == 0 &&
      value_type == ValueType::kSortedSet) {
    co_return absl::InvalidArgumentError(
        "nonempty compact payload has zero cardinality");
  }

  const RecordKind kind =
      update->erase_ ? RecordKind::kTombstone : RecordKind::kValue;
  const ValueType published_type =
      update->erase_ ? ValueType::kNone : value_type;
  const std::uint64_t expire_at_ms =
      update->erase_
          ? 0
          : update->expire_at_ms_.value_or(exists ? location.expire_at_ms_ : 0);
  const std::string_view encoded = update->reuse_encoded_
                                       ? view->encoded_
                                       : std::string_view(update->encoded_);
  const std::uint64_t logical_size =
      update->reuse_encoded_ ? location.logical_size_ : update->logical_size_;
  const bool promote_ordered = encoded.size() >= kCollectionPromotionBytes;
  if (!update->erase_ && value_type == ValueType::kString && grouped &&
      !encoded.empty()) {
    co_return co_await WriteGroupedStringLocked(
        store, partition, db_id, key, digest, encoded, expire_at_ms, tx,
        replication, mutation_precondition, grouped, view->encoded_,
        access.diagnostics_);
  }
  const auto collection_kind = value_type == ValueType::kStream
                                   ? OrderedCollectionKind::kStream
                                   : OrderedCollectionKind::kSortedSet;
  if (!update->erase_ &&
      (value_type == ValueType::kSortedSet ||
       value_type == ValueType::kStream) &&
      (grouped != nullptr || promote_ordered)) {
    if (created_groups)
      co_return co_await CommitGroupedOrderedMutationLocked(
          store, partition, db_id, key, digest, nullptr,
          std::move(*created_groups), expire_at_ms, tx, replication,
          mutation_precondition, &created_members, nullptr,
          access.diagnostics_);
    std::optional<MemoryReservation> stream_promotion_admission;
    OrderedCollectionMutationPlan plan;
    if (grouped == nullptr) {
      if (value_type == ValueType::kStream) {
        GroupedScratchBudget budget;
        auto added = budget.AddBytes(encoded.size());
        if (!added.ok()) co_return added;
        auto admitted = budget.Reserve(6);
        if (!admitted.ok()) co_return admitted.status();
        stream_promotion_admission.emplace(std::move(*admitted));
      }
      auto created =
          PrepareOrderedGroups(encoded, logical_size, collection_kind);
      if (!created.ok()) co_return created.status();
      plan = std::move(*created);
    } else {
      auto after =
          DecodeOrderedCompactValue(collection_kind, encoded, logical_size);
      if (!after.ok()) co_return after.status();
      if (!grouped->is_ordered() ||
          grouped->ordered_directory().root().kind_ != collection_kind ||
          !view.has_value()) {
        co_return absl::DataLossError("invalid grouped ordered callback view");
      }
      auto before = DecodeOrderedCompactValue(collection_kind, view->encoded_,
                                              location.logical_size_);
      if (!before.ok()) co_return before.status();
      const auto& directory = grouped->ordered_directory();
      // Legacy collection callbacks still compute a complete logical
      // result. Route it against old page boundaries so a score moving across
      // the entire set does not rewrite the unaffected intervening pages.
      auto mutation =
          PlanSortedSetRewrite(directory, *before, std::move(*after));
      if (!mutation.ok()) co_return mutation.status();
      plan = std::move(*mutation);
      if (value_type == ValueType::kStream)
        plan.root_.stream_length_ = logical_size;
      if (!plan.changed_) {
        // Preserve explicit identical-value/metadata mutation semantics from
        // the callback. A single page suffices; EXPIRE/PERSIST themselves use
        // the separate root-only metadata path.
        const auto groups = directory.groups();
        const auto& first = groups.front();
        OrderedGroupSnapshot page{.kind_ = directory.root().kind_,
                                  .incarnation_ = directory.root().incarnation_,
                                  .id_ = first.id_,
                                  .previous_ = first.previous_,
                                  .next_ = first.next_,
                                  .entries_ = {}};
        for (std::size_t i = 0; i < first.item_count_; ++i) {
          page.entries_.push_back(std::move((*before)[i]));
        }
        plan.changed_ = true;
        plan.writes_.push_back(std::move(page));
      }
    }
    co_return co_await CommitGroupedOrderedMutationLocked(
        store, partition, db_id, key, digest, grouped, std::move(plan),
        expire_at_ms, tx, replication, mutation_precondition, nullptr, nullptr,
        access.diagnostics_);
  }
  absl::Status status = co_await AppendLocked(
      store, partition, db_id, key, digest,
      update->erase_ ? std::string_view{} : encoded, kind, published_type,
      expire_at_ms, tx, update->erase_ ? 0 : logical_size, nullptr, nullptr,
      replication, true, nullptr, mutation_precondition, nullptr,
      update->inline_payload_, write_trace.get());
  co_return status;
}

}  // namespace lavik::storage
