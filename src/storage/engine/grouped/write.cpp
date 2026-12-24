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

#include <type_traits>

#include "../impl.h"
#include "dependency_test_hook.h"
#include "lavik/error_detail.h"

namespace lavik::storage {

absl::StatusOr<std::shared_ptr<GroupedCommitDecision>>
StorageEngine::Impl::PrepareGroupedDecision(TxShardWrites& tx,
                                            bool local_completion,
                                            MemoryAdmission admission) {
  if (tx.txid_ == 0 || tx.transaction_lease_ == nullptr) {
    return absl::InvalidArgumentError(
        "grouped mutation has no transaction lease");
  }
  if (tx.grouped_decision_ != nullptr) return tx.grouped_decision_;
  auto reservation = TryReserveMemory(
      AllocatorUsableSizeForRequest(sizeof(GroupedCommitDecision) + 1024),
      admission);
  if (!reservation.has_value()) {
    RecordMemoryRejection();
    return MemoryLimitError("OOM grouped commit dependency exceeds maxmemory");
  }
  tx.grouped_decision_ = std::allocate_shared<GroupedCommitDecision>(
      RetainedAllocator<GroupedCommitDecision>(RetainedAllocationDomain{
          .owner_shard_ = CurrentMemoryAccountingShard(),
          .externally_admitted_ = true,
      }),
      tx.txid_,
      local_completion ? CurrentStore().worker_->id()
                       : GroupedCommitDecision::kRemoteCompletion);
  return tx.grouped_decision_;
}

Task<absl::Status> StorageEngine::Impl::PrepareGroupedDependencyLocked(
    WorkerStore& store, const GroupedObject::Handle& object,
    TxShardWrites* successor) {
  auto decision = object == nullptr ? nullptr : object->version().decision_;
  if (!decision || (successor && decision->txid_ == successor->txid_))
    co_return absl::OkStatus();
  const auto state = decision->state_.load(std::memory_order_acquire);
  if (state == GroupedCommitDecision::State::kDurable)
    co_return absl::OkStatus();
  if (state == GroupedCommitDecision::State::kFailed || store.write_failed_)
    co_return absl::FailedPreconditionError(
        "prior grouped transaction did not commit");
  if (decision->completion_owner_ != store.worker_->id()) {
    // A borrowed EXEC/Lua decision may be enqueued on another coordinator,
    // possibly after this shard releases its key. Preserve that wait until
    // cross-owner queue ordering has an explicit dependency protocol.
    co_return co_await AwaitGroupedDependencyLocked(
        store, object, successor ? successor->txid_ : 0);
  }
  co_return RetainGroupedDependency(store, object, successor);
}

absl::Status StorageEngine::Impl::RetainGroupedDependency(
    WorkerStore& store, const GroupedObject::Handle& object,
    TxShardWrites* successor) {
  auto decision = object ? object->version().decision_ : nullptr;
  if (!decision || (successor && decision->txid_ == successor->txid_))
    return absl::OkStatus();
  const auto state = decision->state_.load(std::memory_order_acquire);
  if (state == GroupedCommitDecision::State::kDurable) return absl::OkStatus();
  if (state == GroupedCommitDecision::State::kFailed || store.write_failed_)
    return absl::FailedPreconditionError(
        "prior grouped transaction did not commit");
  if (decision->completion_owner_ != store.worker_->id())
    return absl::AbortedError(
        "grouped publication needs a remote decision wait");
  // A standalone predecessor enqueues without suspending before releasing its
  // key lock. It is therefore ahead of us in the same owner's commit queue.
  // Data/root staging is independent; only our later commit depends on it.
  if (!successor) return absl::OkStatus();
  if (!successor->grouped_predecessor_) {
    successor->grouped_predecessor_ = std::move(decision);
    return absl::OkStatus();
  }
  if (successor->grouped_predecessor_ == decision) return absl::OkStatus();
  // Do not scan all earlier commands to deduplicate extra edges: a large
  // multi-key transaction would do quadratic work. Repeated edges are safe;
  // each terminal decision check is constant time during commit.
  auto admitted = TryReserveMemory(
      AllocatorUsableSizeForRequest(sizeof(GroupedCommitDependency) + 1024));
  if (!admitted) {
    RecordMemoryRejection();
    return MemoryLimitError("OOM retaining commit predecessors");
  }
  auto link = std::allocate_shared<GroupedCommitDependency>(
      RetainedAllocator<GroupedCommitDependency>(RetainedAllocationDomain{
          .owner_shard_ = CurrentMemoryAccountingShard(),
          .externally_admitted_ = true,
      }));
  link->decision_ = std::move(decision);
  link->next_ = successor->grouped_dependencies_;
  successor->grouped_dependencies_ = std::move(link);
  return absl::OkStatus();
}

Task<absl::Status> StorageEngine::Impl::AwaitGroupedDependencyLocked(
    WorkerStore& store, const GroupedObject::Handle& object,
    std::uint64_t successor_txid) {
  auto decision = object == nullptr ? nullptr : object->version().decision_;
  if (decision == nullptr || decision->txid_ == successor_txid) {
    co_return absl::OkStatus();
  }
  for (;;) {
    const auto state = decision->state_.load(std::memory_order_acquire);
    if (state == GroupedCommitDecision::State::kDurable)
      co_return absl::OkStatus();
    if (state == GroupedCommitDecision::State::kFailed || store.write_failed_) {
      co_return absl::FailedPreconditionError(
          "prior grouped transaction did not commit");
    }
    if (store.worker_->stop_requested())
      co_return absl::CancelledError("worker stopped before grouped commit");
    store.store_state_mutex_.Unlock(*store.worker_);
    if (decision->completion_owner_ == store.worker_->id()) {
      // No suspension separates the state check from waiter registration:
      // Unlock only enqueues another coroutine. The local commit queue wakes
      // after publishing either outcome, including a failed commit. Flushes
      // can also wake us before the decision, so always recheck its state.
#if LAVIK_FAULTS_ENABLED
      co_await GroupedDependencyTestWaiter(store.durability_progress_,
                                           decision->txid_);
#else
      co_await LatencyWaitAwaiter(store.durability_progress_.Wait(),
                                  LatencyResource::kDurability);
#endif
      co_await store.store_state_mutex_.Lock();
      continue;
    }
    const auto waited = co_await bycorf::SleepFor(
        *store.worker_, std::chrono::microseconds(50));
    co_await store.store_state_mutex_.Lock();
    if (!waited.ok()) co_return waited;
  }
}

Task<absl::Status> StorageEngine::Impl::QueueCommandBatchLocked(
    WorkerStore& store, [[maybe_unused]] std::string_view key,
    TxShardWrites& outer, TxShardWrites batch,
    OnlineLatencyTrace* diagnostics) {
  batch.fences_ = outer.fences_;
  batch.grouped_predecessor_ = outer.grouped_predecessor_;
  batch.grouped_dependencies_ = outer.grouped_dependencies_;
  batch.grouped_batch_ = outer.grouped_batch_;
  if (LAVIK_FAULT_MATCHES("LAVIK_FAIL_GROUP_BATCH_KEY", key)) {
    // Make the failed root observable to cold recovery, rather than merely
    // testing a process-local staged buffer that disappears on shutdown.
    store.store_state_mutex_.Unlock(*store.worker_);
    absl::Status durable;
    for (const auto& fence : batch.fences_) {
      durable = co_await AwaitRelocationDurable(RelocationDurabilityFence{
          .block_id_ = fence.block_id_,
          .allocation_epoch_ = fence.allocation_epoch_,
          .block_owner_ = fence.block_owner_,
          .committed_bytes_ = fence.committed_bytes_});
      if (!durable.ok()) break;
    }
    co_await store.store_state_mutex_.Lock();
    if (!durable.ok()) co_return durable;
    co_return absl::InternalError("injected grouped batch commit I/O failure");
  }
  const auto decision = batch.grouped_decision_;
  outer.grouped_batch_ = decision;
  const auto txid = batch.txid_;
  std::vector<TxShardWrites> receipts;
  receipts.push_back(std::move(batch));
  if (!EnqueueTxCommit(txid, std::move(receipts), /*command_batch=*/true)) {
    store.store_state_mutex_.Unlock(*store.worker_);
    // The queue owns the batch whatever this wait returns. Shutdown lets a
    // queued batch finish, while a durability failure stops the transaction.
    const absl::Status capacity = co_await WaitForTxCommitCapacity(diagnostics);
    co_await store.store_state_mutex_.Lock();
    if (!capacity.ok() && DurabilityFailed()) co_return capacity;
  }
  LAVIK_MAYBE_CRASH_AT("group-batch-queued-before-outer-decision");
  LAVIK_FAULT_INJECT({
    constexpr const char* kDurable =
        "group-batch-durable-before-outer-decision";
    const char* point = std::getenv("LAVIK_CRASH_POINT");
    if (point != nullptr && std::string_view(point) == kDurable) {
      store.store_state_mutex_.Unlock(*store.worker_);
      while (decision->state_.load(std::memory_order_acquire) ==
             GroupedCommitDecision::State::kPending) {
        const auto waited = co_await bycorf::SleepFor(
            *store.worker_, std::chrono::milliseconds(1));
        if (!waited.ok()) break;
      }
      co_await store.store_state_mutex_.Lock();
      LAVIK_MAYBE_CRASH_AT(kDurable);
    }
  });
  co_return absl::OkStatus();
}

template <typename Snapshot, typename Encoder>
Task<absl::StatusOr<GroupedRecordLocation>>
StorageEngine::Impl::WriteGroupRecordLocked(
    WorkerStore& store, WorkerStore::PartitionStore& partition,
    std::uint8_t db_id, std::string_view key, const Digest& digest,
    const Snapshot& snapshot, Encoder encoder, std::uint64_t sequence,
    TxShardWrites& tx, ValueType value_type, std::uint64_t batch_txid) {
  constexpr bool prefix_group = std::is_same_v<Snapshot, HashGroupSnapshot>;
  if constexpr (prefix_group) {
    if (value_type != ValueType::kHash && value_type != ValueType::kSet &&
        value_type != ValueType::kSortedSet) {
      co_return absl::InvalidArgumentError(
          "invalid prefix-group collection type");
    }
  }
  const GroupedRecordId id = [&] {
    if constexpr (prefix_group)
      return snapshot.id_;
    else
      return GroupedRecordId{snapshot.id_, 0};
  }();
  const auto logical_size = [&] {
    if constexpr (prefix_group)
      return snapshot.field_count();
    else
      return OrderedGroupSize(snapshot);
  }();
  const std::string_view prepared_payload = [&]() -> std::string_view {
    if constexpr (prefix_group) {
      if (snapshot.prepared_) return snapshot.prepared_->record_payload();
    }
    return {};
  }();
  // Both wrappers return this task directly: sharing the writer must not add
  // a coroutine allocation to each page. The caller retains the snapshot and
  // its encoder's borrowed entries through inline writes and all extent I/O.
  // The fixed inline threshold leaves room for the auxiliary identity in
  // the bounded record header; long parent keys contribute only their UUID.
  const bool key_indirect = key.size() > kInlineKeyMaxBytes;
  if (!ValidRecordKeySize(key.size()) ||
      encoder.encoded_bytes() > kMaxRecordPayloadBytes) {
    co_return absl::OutOfRangeError(
        prefix_group ? "group snapshot exceeds the record payload limit"
                     : "ordered page exceeds record payload limit");
  }
  const std::size_t inline_bytes = AlignRecord(
      RecordHeaderBytes(key.size(), key_indirect, true, false, true) +
      encoder.encoded_bytes());
  const bool external = inline_bytes > kStorageBlockBytes - kBlockHeaderBytes ||
                        inline_bytes > options_.buffers_.write_buffer_bytes_;
  ExtentManifest extents;
  std::string payload;
  std::string_view record_payload;
  std::optional<InlineRecordPayload> inline_payload;
  if (external) {
    RecordPayloadCursor cursor(encoder, std::string_view{});
    auto written = co_await WriteExtentValueLocked(store, {}, {}, &cursor, key);
    if (!written.ok()) co_return written.status();
    extents = std::move(*written);
    payload = EncodeManifest(*extents);
    record_payload = payload;
    LAVIK_MAYBE_CRASH_AT("group-extents-durable-before-record");
  } else if (!prepared_payload.empty()) {
    // Preflight certified the complete envelope as well as the entries. The
    // caller pins this immutable snapshot across WriteRecordLocked, so its
    // command-owned bytes can be copied directly into the storage buffer.
    record_payload = prepared_payload;
  } else {
    // Preflight already validated this snapshot. Keep the encoder unconsumed
    // across allocation waits and write its fragments straight into the final
    // staging range, before the append publishes any byte or record identity.
    inline_payload.emplace(encoder);
  }
  const GroupRecordWrite identity{
      .auxiliary_ = true,
      .incarnation_ = snapshot.incarnation_,
      .id_ = id,
      .retired_ = snapshot.retired_,
      .batch_txid_ = batch_txid,
      .prepared_root_ = nullptr,
      .publication_ = nullptr,
      .prepare_root_ = {},
      .changed_groups_ = {},
      .root_incarnation_ = 0,
  };
  RecordLocation location;
  const RecordWriteRequest record_write{
      .key_ = key,
      .value_ = record_payload,
      .inline_payload_ = inline_payload ? &*inline_payload : nullptr,
      .digest_ = digest,
      .mutation_sequence_ = sequence,
      .logical_size_ = logical_size,
      .written_location_ = &location,
      .tx_ = &tx,
      .known_partition_ = &partition,
      .group_ = &identity,
      .db_id_ = db_id,
      .value_type_ = value_type,
      .external_ = external,
      .key_indirect_ = key_indirect,
  };
  auto written = co_await WriteRecordLocked(store, record_write, extents);
  if (!written.ok()) {
    if (extents != nullptr) SpawnExtentReclaim(store, extents);
    co_return written;
  }
  LAVIK_MAYBE_CRASH_AT("group-record-staged-before-root");
  co_return GroupedRecordLocation{
      .id_ = id,
      .location_ = location,
      .extents_ = std::move(extents),
      .retired_ = snapshot.retired_,
  };
}

Task<absl::StatusOr<GroupedRecordLocation>>
StorageEngine::Impl::WriteHashGroupRecordLocked(
    WorkerStore& store, WorkerStore::PartitionStore& partition,
    std::uint8_t db_id, std::string_view key, const Digest& digest,
    const HashGroupSnapshot& snapshot, HashGroupEncoder encoder,
    std::uint64_t sequence, TxShardWrites& tx, ValueType value_type,
    std::uint64_t batch_txid) {
  return WriteGroupRecordLocked(store, partition, db_id, key, digest, snapshot,
                                std::move(encoder), sequence, tx, value_type,
                                batch_txid);
}

Task<absl::StatusOr<GroupedRecordLocation>>
StorageEngine::Impl::WriteOrderedGroupRecordLocked(
    WorkerStore& store, WorkerStore::PartitionStore& partition,
    std::uint8_t db_id, std::string_view key, const Digest& digest,
    const OrderedGroupSnapshot& snapshot, OrderedGroupEncoder encoder,
    std::uint64_t revision, TxShardWrites& tx, std::uint64_t batch_txid) {
  return WriteGroupRecordLocked(store, partition, db_id, key, digest, snapshot,
                                std::move(encoder), revision, tx,
                                OrderedValueType(snapshot.kind_), batch_txid);
}

}  // namespace lavik::storage
