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

#include "slot_import.h"

#include <unordered_set>

#include "absl/cleanup/cleanup.h"
#include "impl.h"
#include "lavik/storage/detail/ordered_compact_codec.h"
#include "slot_transfer.h"
#include "slot_wire.h"

namespace lavik::storage {
namespace {
using Phase = SlotImportPhase;

bool Supersedes(const SlotImportId& id, const SlotImportManifest& prior) {
  const auto& old = prior.claim_.id_;
  return prior.phase_ == Phase::kRetired &&
         id.cluster_root_ == old.cluster_root_ &&
         id.genesis_commit_index_ == old.genesis_commit_index_ &&
         id.resize_seq_ > old.resize_seq_ &&
         id.claim_index_ > prior.abort_index_;
}

absl::Status Conflict() {
  return absl::FailedPreconditionError("conflicting or stale slot import");
}

}  // namespace

bool ValidSlotImportClaim(const SlotImportClaim& claim) {
  const auto& id = claim.id_;
  const auto& slots = claim.slots_;
  static_assert(kLogicalStorageShards == 16384);
  return id.cluster_root_ != decltype(id.cluster_root_){} &&
         id.operation_id_ != decltype(id.operation_id_){} &&
         id.cluster_root_ != id.operation_id_ &&
         id.target_assignment_ != decltype(id.target_assignment_){} &&
         id.plan_digest_ != decltype(id.plan_digest_){} &&
         id.genesis_commit_index_ &&
         id.claim_index_ > id.genesis_commit_index_ && id.resize_seq_ &&
         id.batch_id_ == 1 && id.attempt_ == 1 && id.storage_set_id_ &&
         !id.source_group_.empty() && !id.target_group_.empty() &&
         id.source_group_ != id.target_group_ &&
         id.source_group_.size() <= 64 && id.target_group_.size() <= 64 &&
         !slots.empty() && slots.size() < kLogicalStorageShards &&
         slots.back() < kLogicalStorageShards &&
         std::adjacent_find(slots.begin(), slots.end(),
                            std::greater_equal<>()) == slots.end();
}

bool ValidSlotImportManifest(const SlotImportManifest& m) {
  if (!ValidSlotImportClaim(m.claim_) || !m.db_epoch_) return false;
  if (m.phase_ == Phase::kImporting) {
    if (m.abort_index_) return false;
  } else if ((m.phase_ != Phase::kRetiring && m.phase_ != Phase::kRetired) ||
             m.abort_index_ <= m.claim_.id_.claim_index_) {
    return false;
  }
  if (m.reserved_epochs_.empty()) return m.phase_ == Phase::kRetired;
  return m.claim_.slots_.size() == m.reserved_epochs_.size() &&
         std::all_of(
             m.reserved_epochs_.begin(), m.reserved_epochs_.end(),
             [](auto epoch) { return epoch > 1 && epoch < UINT64_MAX; });
}

std::uint64_t StorageEngine::StorageSetId() const noexcept {
  return impl_->storage_set_id_;
}

std::optional<SlotImportManifest> StorageEngine::GetImportState() const {
  assert(bycorf::ThisWorker().id_ == 0);
  if (auto& m = impl_->system_state_.slot_import_) return *m;
  return std::nullopt;
}

Task<absl::Status> StorageEngine::Impl::CommitImport(
    const SlotImportManifest& m) {
  auto next = system_state_;
  next.slot_import_ = std::make_shared<const SlotImportManifest>(m);
  // Use the bounded metadata allocation path, including at a full target.
  return CommitSystemState(std::move(next), {}, false, true);
}

// A claim uses the existing DB0 index in place. Owner visits are sequential:
// no worker holds its local lock while waiting on another worker's lock.
Task<absl::Status> StorageEngine::Impl::VisitImportOwners(SlotImportManifest& m,
                                                          ImportStep step) {
  std::vector<std::vector<std::size_t>> owners(worker_count_);
  for (std::size_t i = 0; i < m.claim_.slots_.size(); ++i)
    owners[m.claim_.slots_[i] % worker_count_].push_back(i);
  for (unsigned worker = 0; worker < worker_count_; ++worker) {
    auto local = [this, &m, step, &positions = owners[worker]] {
      return VisitImportLocal(m, step, positions);
    };
    absl::Status status;
    if (worker == 0)
      status = co_await local();
    else
      status = co_await bycorf::SubmitTaskTo(worker, local);
    if (!status.ok()) co_return status;
  }
  co_return absl::OkStatus();
}

Task<absl::Status> StorageEngine::Impl::VisitImportLocal(
    SlotImportManifest& m, ImportStep step,
    std::span<const std::size_t> positions) {
  auto& store = CurrentStore();
  co_await store.replica_apply_mutex_.Lock();
  UnlockGuard replica(&store.replica_apply_mutex_, store.worker_);
  if (step == ImportStep::kDrain && !positions.empty()) {
    // A disconnected stream may still own a key and an undecided
    // collection transaction. Roll it back before detaching its root.
    // AbortReplicaValueStage takes the store lock itself.
    for (auto i : positions) {
      auto& p = PartitionFor(store, m.claim_.slots_[i]);
      if (!p.replica_value_stage_) continue;
      if (!p.replica_value_stage_->importing_ || !p.import_id_ ||
          *p.import_id_ != m.claim_.id_)
        co_return Conflict();
      auto aborted = co_await AbortReplicaValueStage(store, p);
      if (!aborted.ok()) co_return aborted;
    }
    auto flushed = co_await FlushAcceptedPrefixLocal(store);
    if (!flushed.ok()) co_return flushed;
  }
  co_await store.store_state_mutex_.Lock();
  UnlockGuard writer(&store.store_state_mutex_, store.worker_);
  if (step == ImportStep::kReserve &&
      (store.rdb_snapshot_ || !store.fullsync_sessions_.empty() ||
       replica_loading_.load() || replica_recovery_fenced_.load()))
    co_return Conflict();
  std::shared_ptr<const SlotImportId> id;
  if (step == ImportStep::kInstall)
    id = std::make_shared<const SlotImportId>(m.claim_.id_);
  for (auto i : positions) {
    auto slot = m.claim_.slots_[i];
    auto& p = PartitionFor(store, slot);
    auto& epoch = m.reserved_epochs_[i];
    switch (step) {
      case ImportStep::kReserve: {
        // A live count of zero is insufficient. Tombstones and grouped
        // dependencies also have to be explained before reusing this slot.
        auto* index = p.indexes_.Physical(0);
        auto* groups = p.grouped_objects_.Physical(0);
        if (p.indexes_.hidden_ || p.replica_sync_ || p.replica_value_stage_ ||
            p.rdb_snapshot_ || !p.fullsync_subscribers_.empty() ||
            p.live_key_count_[0] || p.expiring_key_count_[0] ||
            (index && !index->empty()) || (groups && !groups->empty()) ||
            p.replica_candidate_epoch_ != p.replication_epoch_)
          co_return Conflict();
        if (p.replication_epoch_ >= UINT64_MAX - 1)
          co_return absl::OutOfRangeError(
              "slot epoch cannot cover claim and retirement");
        epoch = p.replication_epoch_ + 1;
        p.indexes_.hidden_ = p.grouped_objects_.hidden_ = true;
        remote_replication_epochs_[slot].store(0, std::memory_order_release);
        break;
      }
      case ImportStep::kUnhide:
        // Failed preflight marks only the slots it acquired. Retirement
        // reaches this step only after the terminal root is durable.
        if (epoch) {
          p.indexes_.hidden_ = p.grouped_objects_.hidden_ = false;
          remote_replication_epochs_[slot].store(p.replication_epoch_,
                                                 std::memory_order_release);
        }
        break;
      case ImportStep::kInstall:
        p.replication_epoch_ = p.replica_candidate_epoch_ = epoch;
        p.mutation_sequence_ = 0;
        p.import_id_ = id;
        break;
      case ImportStep::kDrain:
        // replica_apply_mutex_ joins in-flight writes. Late arrivals must
        // recheck this identity after acquiring the same owner-local gate.
        p.import_id_.reset();
        break;
      case ImportStep::kDetach: {
        // Retrying a failed terminal commit must not detach a second time.
        if (!p.indexes_.hidden_) co_return Conflict();
        if (p.replication_epoch_ == epoch + 1) break;
        if (p.replication_epoch_ != epoch) co_return Conflict();
        if (auto* index = p.indexes_.Physical(0)) {
          auto readers = co_await AwaitAllIndexReaders(*index);
          QueueDetachedIndex(store, *index, 0, &p.grouped_objects_[0]);
        }
        ++p.grouped_generations_[0];
        p.fullsync_coverage_bytes_[0] = 0;
        p.live_key_count_[0] = p.expiring_key_count_[0] = 0;
        p.mutation_sequence_ = 0;
        p.replication_epoch_ = p.replica_candidate_epoch_ = epoch + 1;
        break;
      }
    }
  }
  if (step == ImportStep::kDetach) EnsureDetachedReclaim(store);
  co_return absl::OkStatus();
}

Task<absl::Status> StorageEngine::Impl::WriteImportEpochs(
    const SlotImportManifest& m) {
  std::vector<std::pair<std::size_t, std::uint64_t>> values;
  values.reserve(m.claim_.slots_.size());
  for (std::size_t i = 0; i < m.claim_.slots_.size(); ++i)
    values.emplace_back(kLogicalDatabaseCount + m.claim_.slots_[i],
                        m.reserved_epochs_[i] + (m.phase_ == Phase::kRetiring));
  // PersistEpochValues compares each device's own durable mirror. A maximum
  // already observed on another device cannot suppress a needed repair.
  auto status = co_await PersistEpochValues(values);
  if (!status.ok()) LatchRuntimeFailure();
  co_return status;
}

Task<absl::Status> StorageEngine::ClaimImportPartitions(
    const SlotImportClaim& claim, const SlotImportView& view) {
  auto& e = *impl_;
  if (bycorf::ThisWorker().id_ != 0 || e.options_.database_count_ != 1 ||
      !ValidSlotImportClaim(claim) ||
      claim.id_.storage_set_id_ != StorageSetId() ||
      view.local_assignment_ != claim.id_.target_assignment_)
    co_return absl::InvalidArgumentError("invalid slot claim or target");
  for (auto slot : claim.slots_)
    if (!view.source_owned_.test(slot) || view.target_manifest_.test(slot))
      co_return Conflict();
  co_await e.system_state_mutex_.Lock();
  UnlockGuard guard(&e.system_state_mutex_, bycorf::ThisWorker().self_);
  // Only an established Group can be an import target. A first-ever
  // system root torn across devices has no common predecessor to recover.
  if (!e.system_state_.generation_ || e.RuntimeFailureLatched() ||
      e.slot_paused_.load() || e.db_changes_ || e.import_retiring_.load() ||
      e.slot_capture_active_.load() || e.system_state_.full_sync_session_id_)
    co_return Conflict();
  if (const auto& prev = e.system_state_.slot_import_; prev) {
    if (prev->claim_ == claim && prev->phase_ == Phase::kImporting)
      co_return absl::OkStatus();
    if (!Supersedes(claim.id_, *prev)) co_return Conflict();
  }
  SlotImportManifest m;
  m.claim_ = claim;
  m.db_epoch_ = e.DbEpoch(0);
  m.reserved_epochs_.resize(claim.slots_.size());
  if (view.staging_bytes_ == 0)
    co_return absl::InvalidArgumentError("missing staging budget");
  e.import_active_.store(true);
  // Check foreground capacity with the import allocation guard in place.
  // Leave room for the Claim root and the two Abort roots even if the old
  // manifest has not yet been reclaimed. Never credit deferred garbage.
  std::uint64_t available = 0;
  for (std::size_t i = 0; i < e.devices_.size(); ++i) {
    auto count = [&e, i] {
      const auto& a = *e.device_allocators_[i];
      const auto capacity = e.devices_[i].capacity_blocks_;
      auto free =
          a.ready_blocks_.size() + a.cold_free_.size() +
          (capacity > a.next_pristine_ ? capacity - a.next_pristine_ : 0);
      auto reserve = e.DefragReserveForDevice(i) + 3;
      return free > reserve ? free - reserve : 0;
    };
    auto owner = e.device_allocators_[i]->owner_;
    if (owner == 0)
      available += count();
    else
      available += co_await bycorf::SubmitTo(owner, count);
  }
  if (available < 1 + (view.staging_bytes_ - 1) / kStorageBlockBytes) {
    e.import_active_.store(false);
    co_return absl::ResourceExhaustedError(
        "insufficient slot staging capacity");
  }
  auto status = co_await e.VisitImportOwners(m, Impl::ImportStep::kReserve);
  // A failed native reset might have left the component-wise maximum
  // ahead of one device. Never create an intent that a crash immediately
  // after this commit could not reconcile. Read each mirror on its owner.
  for (std::size_t d = 0; status.ok() && d < e.devices_.size(); ++d) {
    const auto& dev = *e.device_allocators_[d];
    auto verify = [&dev, &m] {
      if (dev.durable_epoch_values_[0] != m.db_epoch_) return Conflict();
      for (std::size_t i = 0; i < m.claim_.slots_.size(); ++i) {
        const auto index = kLogicalDatabaseCount + m.claim_.slots_[i];
        if (dev.durable_epoch_values_[index] != m.reserved_epochs_[i] - 1)
          return Conflict();
      }
      return absl::OkStatus();
    };
    if (dev.owner_ == 0)
      status = verify();
    else
      status = co_await bycorf::SubmitTo(dev.owner_, verify);
  }
  if (status.ok()) status = co_await e.CommitImport(m);
  if (!status.ok()) {
    if (!e.RuntimeFailureLatched()) {
      auto undo = co_await e.VisitImportOwners(m, Impl::ImportStep::kUnhide);
      if (!undo.ok()) co_return undo;
      e.import_active_.store(false);
    }
    co_return status;
  }
  LAVIK_MAYBE_CRASH_AT("slot-import-claim-durable");
  status = co_await e.WriteImportEpochs(m);
  if (!status.ok()) co_return status;
  LAVIK_MAYBE_CRASH_AT("slot-import-epochs-durable");
  co_return co_await e.VisitImportOwners(m, Impl::ImportStep::kInstall);
}

Task<absl::Status> StorageEngine::Impl::FinishImportRetirement() {
  auto finished = *system_state_.slot_import_;
  finished.phase_ = Phase::kRetired;
  auto status = co_await CommitImport(finished);
  if (!status.ok()) co_return status;
  LAVIK_MAYBE_CRASH_AT("slot-import-retired-durable");
  // During cold recovery the retired epoch was already selected before
  // the scan. No owner has installed a hidden runtime index in that case.
  if (import_retiring_.load()) {
    status = co_await VisitImportOwners(finished, ImportStep::kUnhide);
    if (!status.ok()) co_return status;
    import_retiring_.store(false);
  }
  import_active_.store(false);
  co_return absl::OkStatus();
}

Task<absl::Status> StorageEngine::AbortImportPartitions(
    const SlotImportClaim& claim, std::uint64_t abort_index) {
  auto& e = *impl_;
  if (bycorf::ThisWorker().id_ != 0 || e.options_.database_count_ != 1 ||
      !ValidSlotImportClaim(claim) ||
      claim.id_.storage_set_id_ != StorageSetId() ||
      abort_index <= claim.id_.claim_index_)
    co_return absl::InvalidArgumentError("invalid slot abort decision");
  co_await e.system_state_mutex_.Lock();
  UnlockGuard guard(&e.system_state_mutex_, bycorf::ThisWorker().self_);
  if (!e.system_state_.generation_ || e.RuntimeFailureLatched())
    co_return Conflict();
  if (e.system_state_.slot_seal_ || e.slot_receiver_attached_.load())
    co_return Conflict();
  const auto prev = e.system_state_.slot_import_;
  if (!prev || Supersedes(claim.id_, *prev)) {
    // A delayed Claim must lose even after this process is restarted.
    SlotImportManifest terminal;
    terminal.claim_ = claim;
    terminal.phase_ = Phase::kRetired;
    terminal.db_epoch_ = e.DbEpoch(0);
    terminal.abort_index_ = abort_index;
    co_return co_await e.CommitImport(terminal);
  }
  if (prev->claim_ != claim ||
      (prev->abort_index_ && prev->abort_index_ != abort_index))
    co_return Conflict();
  if (prev->phase_ == Phase::kRetired) co_return absl::OkStatus();
  auto m = *prev;
  if (m.phase_ == Phase::kImporting) {
    m.phase_ = Phase::kRetiring;
    m.abort_index_ = abort_index;
    // Revoke admission before the first suspend. Even a definitive
    // persistence failure must not authorize more writes after Abort.
    e.import_retiring_.store(true);
    auto status = co_await e.CommitImport(m);
    if (!status.ok()) co_return status;
  }
  LAVIK_MAYBE_CRASH_AT("slot-import-retire-intent");
  auto status = co_await e.VisitImportOwners(m, Impl::ImportStep::kDrain);
  if (!status.ok()) co_return status;
  status = co_await e.WriteImportEpochs(m);
  if (!status.ok()) co_return status;
  LAVIK_MAYBE_CRASH_AT("slot-import-retire-epochs");
  status = co_await e.VisitImportOwners(m, Impl::ImportStep::kDetach);
  if (!status.ok()) co_return status;
  LAVIK_MAYBE_CRASH_AT("slot-import-detached");
  co_return co_await e.FinishImportRetirement();
}

absl::Status StorageEngine::Impl::PrepareImportRecovery() {
  const auto& m = system_state_.slot_import_;
  if (const auto& seal = system_state_.slot_seal_) {
    if (seal->storage_set_id_ != storage_set_id_ ||
        seal->db_epoch_ != epoch_values_[0] ||
        seal->target_ != (m && m->phase_ == Phase::kImporting) ||
        (seal->target_ && (seal->claim_index_ != m->claim_.id_.claim_index_ ||
                           seal->slots_ != m->claim_.slots_)) ||
        (seal->phase_ != SlotSealPhase::kReceiving &&
         (seal->catalog_ != system_state_.catalog_token_ ||
          seal->epochs_ != SlotEpochDigest(epoch_values_))))
      return absl::DataLossError(
          "slot seal conflicts with recovered population");
    if (seal->phase_ != SlotSealPhase::kReceiving) {
      slot_gate_.Close(seal->slots_);
      slot_paused_.store(true);
    }
    slot_receiver_attached_.store(seal->target_);
  }
  if (!m) return absl::OkStatus();
  if (m->claim_.id_.storage_set_id_ != storage_set_id_)
    return absl::DataLossError("slot import belongs to another storage set");
  if (m->phase_ == Phase::kRetired) {
    // A later FULL may legitimately advance a partition again, but no
    // recovered device may expose a retired candidate as current.
    for (std::size_t i = 0; i < m->reserved_epochs_.size(); ++i) {
      auto index = kLogicalDatabaseCount + m->claim_.slots_[i];
      for (const auto& dev : device_allocators_)
        if (dev->durable_epoch_values_[index] <= m->reserved_epochs_[i])
          return absl::DataLossError("retired slot import epoch regressed");
    }
    return absl::OkStatus();
  }
  if (options_.database_count_ != 1 || epoch_values_[0] != m->db_epoch_)
    return absl::DataLossError("slot import database changed");
  for (const auto& dev : device_allocators_)
    if (dev->durable_epoch_values_[0] != m->db_epoch_)
      return absl::DataLossError("unexplained slot import database epoch");
  for (std::size_t i = 0; i < m->claim_.slots_.size(); ++i) {
    auto index = kLogicalDatabaseCount + m->claim_.slots_[i];
    const auto target =
        m->reserved_epochs_[i] + (m->phase_ == Phase::kRetiring);
    for (const auto& dev : device_allocators_) {
      auto epoch = dev->durable_epoch_values_[index];
      if (epoch != target && epoch != target - 1)
        return absl::DataLossError("unexplained slot import epoch");
    }
    epoch_values_[index] = target;
  }
  import_active_.store(true);
  return absl::OkStatus();
}

Task<absl::Status> StorageEngine::Impl::RecoverImportPartitions() {
  if (!import_active_.load()) co_return absl::OkStatus();
  const auto& m = *system_state_.slot_import_;
  auto status = co_await WriteImportEpochs(m);
  if (!status.ok()) co_return status;
  // Every worker has opened its files and waits on checkpoint_consumed.
  // Index construction still sees the physical partition. It is hidden
  // from serving before remote reads and background expiry start.
  if (m.phase_ == Phase::kImporting) {
    auto id = std::make_shared<const SlotImportId>(m.claim_.id_);
    for (auto slot : m.claim_.slots_)
      stores_[slot % worker_count_]
          ->partitions_[slot / worker_count_]
          .import_id_ = id;
  }
  co_return absl::OkStatus();
}

absl::Status StorageEngine::ValidateImportTarget(const SlotImportId& id,
                                                 std::uint16_t slot,
                                                 std::uint64_t epoch) const {
  const auto& e = *impl_;
  if (slot >= kLogicalStorageShards ||
      slot % e.worker_count_ != bycorf::ThisWorker().id_ ||
      e.RuntimeFailureLatched() || e.import_retiring_.load() ||
      e.slot_paused_.load())
    return Conflict();
  const auto& p = e.PartitionFor(e.CurrentStore(), slot);
  if (!p.import_id_ || *p.import_id_ != id || !p.indexes_.hidden_ ||
      p.replication_epoch_ != epoch)
    return Conflict();
  return absl::OkStatus();
}

Task<absl::Status> StorageEngine::ApplyImportRecord(
    const SlotImportId& id, std::uint16_t slot, std::uint64_t epoch,
    const SnapshotRecord& record) {
  return ApplyImportBatch(id, slot, epoch, std::span(&record, 1), false);
}

// Rebuild each graph with the destination allocator and local transaction
// receipts. Only the logical item order, Stream metadata, TTL and version
// cross the wire. No source page id is installed in a destination index.
Task<absl::Status> StorageEngine::Impl::WriteImportValueLocked(
    WorkerStore& store, WorkerStore::PartitionStore& p, TxShardWrites& writes,
    const SnapshotRecord& r) {
  const auto type = r.value_type_;
  const auto digest = ComputeDigest(r.key_);
  const auto compact = [&](std::string_view payload) {
    return AppendLocked(store, p, 0, r.key_, digest, payload,
                        r.kind_ == SnapshotRecord::Kind::kDelete
                            ? RecordKind::kTombstone
                            : RecordKind::kValue,
                        type, r.expire_at_ms_, &writes, r.logical_size_,
                        nullptr, nullptr, nullptr, false);
  };
  if (type == ValueType::kNone || type == ValueType::kString)
    co_return co_await compact(r.value_);

  if (type == ValueType::kHash || type == ValueType::kSet) {
    auto values = DecodeHashValue(r.value_);
    if (!values.ok()) co_return values.status();
    if (values->entries_.size() != r.logical_size_)
      co_return absl::DataLossError("slot import field count mismatch");
    std::unordered_set<std::string_view> seen;
    for (const auto& e : values->entries_) {
      if ((type == ValueType::kSet && !e.value_.empty()) ||
          !seen.emplace(e.field_).second)
        co_return absl::DataLossError("invalid slot import field");
    }
    if (r.value_.size() < kCollectionPromotionBytes)
      co_return co_await compact(r.value_);
    co_return co_await CommitGroupedHashMutationLocked(
        store, p, 0, r.key_, digest, nullptr, std::move(*values), {},
        r.logical_size_, type, r.expire_at_ms_, &writes, nullptr);
  }
  const auto kind = type == ValueType::kStream ? OrderedCollectionKind::kStream
                    : type == ValueType::kList
                        ? OrderedCollectionKind::kList
                        : OrderedCollectionKind::kSortedSet;
  auto entries = DecodeOrderedCompactValue(kind, r.value_, r.logical_size_);
  if (!entries.ok()) co_return entries.status();
  if (entries->empty())
    co_return absl::DataLossError("slot import missing ordered entries");
  if (type == ValueType::kSortedSet) {
    std::unordered_set<std::string_view> members;
    for (const auto& entry : *entries)
      if (!members.emplace(entry.value_).second)
        co_return absl::DataLossError("slot import contains repeated member");
  }
  if (r.value_.size() < kCollectionPromotionBytes) {
    if (type == ValueType::kStream) co_return co_await compact(r.value_);
    auto indexed = EncodeOrderedCompactValue(kind, *entries, 2);
    if (!indexed.ok()) co_return indexed.status();
    if (indexed->size() < kCollectionPromotionBytes)
      co_return co_await compact(*indexed);
  }
  const auto count = entries->size();
  OrderedGroupSnapshot initial{.kind_ = kind,
                               .incarnation_ = 1,
                               .id_ = 1,
                               .entries_ = std::move(*entries)};
  auto split =
      SplitOrderedGroup(std::move(initial), 2, kCollectionGroupTargetBytes,
                        OrderedGroupSplitFillRatio(kind));
  if (!split.ok()) co_return split.status();
  OrderedCollectionMutationPlan plan;
  plan.root_ = {
      .kind_ = kind,
      .incarnation_ = 1,
      .item_count_ = count,
      .first_group_ = split->groups_.front().id_,
      .last_group_ = split->groups_.back().id_,
      .next_group_id_ = split->next_group_id_,
      .group_count_ = static_cast<std::uint32_t>(split->groups_.size()),
      .stream_length_ = type == ValueType::kStream
                            ? std::optional(r.logical_size_)
                            : std::nullopt};
  plan.changed_ = true;
  plan.writes_ = std::move(split->groups_);
  co_return co_await CommitGroupedOrderedMutationLocked(
      store, p, 0, r.key_, digest, nullptr, std::move(plan), r.expire_at_ms_,
      &writes);
}

Task<absl::Status> StorageEngine::ApplyImportBatch(
    const SlotImportId& id, std::uint16_t slot, std::uint64_t epoch,
    std::span<const SnapshotRecord> records, bool from_receiver) {
  using Kind = SnapshotRecord::Kind;
  if (records.empty())
    co_return absl::InvalidArgumentError("empty import event");
  if (auto valid = ValidateImportTarget(id, slot, epoch); !valid.ok())
    co_return valid;
  for (const auto& r : records) {
    const auto type = r.value_type_;
    const bool valid =
        r.kind_ == Kind::kValue
            ? type >= ValueType::kString && type <= ValueType::kStream &&
                  r.logical_size_ <= UINT32_MAX &&
                  (type == ValueType::kString
                       ? r.logical_size_ == r.value_.size()
                       : r.logical_size_ || type == ValueType::kStream)
            : r.kind_ == Kind::kDelete && r.value_.empty() &&
                  !r.logical_size_ && !r.expire_at_ms_ &&
                  type == ValueType::kNone;
    if (!valid || r.db_id_ || !r.mutation_sequence_ ||
        RedisSlot(r.key_) != slot || !ValidRecordKeySize(r.key_.size()) ||
        r.source_id_ || r.source_value_bytes_ || r.chunk_index_ ||
        r.chunk_count_)
      co_return absl::InvalidArgumentError("malformed slot import event");
  }

  auto& e = *impl_;
  auto& store = e.CurrentStore();
  co_await store.replica_apply_mutex_.Lock();
  UnlockGuard replica(&store.replica_apply_mutex_, store.worker_);
  co_await store.store_state_mutex_.Lock();
  UnlockGuard writer(&store.store_state_mutex_, store.worker_);
  if (auto valid = ValidateImportTarget(id, slot, epoch); !valid.ok())
    co_return valid;
  if (e.slot_receiver_attached_.load() != from_receiver) co_return Conflict();
  auto status = e.EnsureDatabaseIndexes(store, 0);
  if (!status.ok()) co_return status;
  auto& p = e.PartitionFor(store, slot);
  // A single inline append is already atomic. Keep it independent of a
  // background flush in progress. Seal waits for the entire accepted prefix.
  const auto& record = records.front();
  if (records.size() == 1 && (record.kind_ == Kind::kDelete ||
                              (record.value_type_ == ValueType::kString &&
                               !ShouldGroupString(record.value_.size())))) {
    const bool value = record.kind_ == Kind::kValue;
    // Only the partition counter changes. The replica gate keeps the scoped
    // root alive across index and allocator waits until the append completes.
    const Impl::ExplicitWriteRoot root{
        .index_ = &p.indexes_[0],
        .live_key_count_ = &p.live_key_count_[0],
        .expiring_key_count_ = &p.expiring_key_count_[0],
        .replication_epoch_ = epoch,
        .db_epoch_ = e.DbEpoch(0),
        .importing_ = true,
        .reject_older_sequence_ = true,
    };
    const Impl::RecordWriteRequest request{
        .key_ = record.key_,
        .value_ = record.value_,
        .digest_ = ComputeDigest(record.key_),
        .expire_at_ms_ = record.expire_at_ms_,
        .mutation_sequence_ = record.mutation_sequence_,
        .logical_size_ = record.logical_size_,
        .explicit_root_ = &root,
        .db_id_ = 0,
        .kind_ = value ? RecordKind::kValue : RecordKind::kTombstone,
        .value_type_ = value ? ValueType::kString : ValueType::kNone,
        .key_indirect_ = record.key_.size() > kInlineKeyMaxBytes,
    };
    status = co_await e.WriteRecordLocked(store, request);
    if (status.ok())
      p.mutation_sequence_ =
          std::max(p.mutation_sequence_, record.mutation_sequence_);
    co_return status;
  }
  // A failed event can leave no published prefix. In particular, do not
  // commit a local decision for each key in the source transaction.
  TxShardWrites tx;
  const auto txid = AllocateWriteTxid();
  InitializeTxWrites(txid, std::span(&tx, 1));
  tx.collect_undo_ = true;
  p.import_txid_ = txid;
  absl::Cleanup clear = [&] { p.import_txid_ = p.import_sequence_ = 0; };
  bool changed = false;
  for (const auto& r : records) {
    const auto digest = ComputeDigest(r.key_);
    auto prior =
        co_await e.FindVerifiedEntry(store, p.indexes_[0], digest, r.key_);
    if (!prior.ok()) {
      status = prior.status();
      break;
    }
    if (*prior && (*prior)->value_.mutation_sequence_ >= r.mutation_sequence_)
      continue;
    p.import_sequence_ = r.mutation_sequence_;
    status = co_await e.WriteImportValueLocked(store, p, tx, r);
    if (!status.ok()) break;
    changed = true;
  }
  writer.Unlock();
  co_return co_await e.FinishImportTransaction(store, tx, status, changed);
}

Task<absl::Status> StorageEngine::Impl::ApplyImportHash(
    WorkerStore& store, WorkerStore::PartitionStore& p,
    const SnapshotRecord& edit) {
  slot_wire::Reader input{edit.value_};
  std::uint64_t remove;
  std::string field, value;
  if (edit.kind_ != SnapshotRecord::Kind::kValue || !edit.logical_size_ ||
      edit.logical_size_ > UINT32_MAX ||
      !ValidRecordKeySize(edit.key_.size()) ||
      (edit.value_type_ != ValueType::kHash &&
       edit.value_type_ != ValueType::kSet) ||
      !input.U(remove) || remove > 1 || !input.Blob(field) ||
      (!remove && edit.value_type_ == ValueType::kHash && !input.Blob(value)) ||
      !input.bytes.empty())
    co_return absl::DataLossError("malformed slot field edit");

  const auto digest = ComputeDigest(edit.key_);
  {
    // The receiver owns the replica gate through validation and commit.
    // No business path can mutate this physical index while it is hidden.
    co_await store.store_state_mutex_.Lock();
    UnlockGuard writer(&store.store_state_mutex_, store.worker_);
    auto* index = p.indexes_.Physical(0);
    if (!index || !p.indexes_.hidden_ || !p.import_id_ || p.import_txid_)
      co_return absl::DataLossError("missing slot field edit predecessor");
    const auto prior =
        co_await FindVerifiedEntry(store, *index, digest, edit.key_);
    if (!prior.ok()) co_return prior.status();
    if (!*prior || (*prior)->value_.kind() != RecordKind::kValue ||
        (*prior)->value_.value_type() != edit.value_type_ ||
        MaterializeIndexLocation(**prior).expire_at_ms_ != edit.expire_at_ms_ ||
        (*prior)->value_.mutation_sequence_ >= edit.mutation_sequence_)
      co_return absl::DataLossError("invalid slot field edit predecessor");
  }

  // Apply the source decision, even if the target wall clock has crossed
  // its absolute TTL. Expiration is evaluated again on activation.
  HashOperation op;
  op.kind_ = remove ? HashOperationKind::kDelete : HashOperationKind::kSet;
  op.now_ms_ = 1;
  op.fields_.push_back(field);
  // The shared Hash/Set writer expects one value per inserted field.
  // SADD omits its implicit empty value from the wire.
  if (!remove) op.values_.push_back(value);
  TxShardWrites tx;
  const auto txid = StorageEngine::AllocateWriteTxid();
  InitializeTxWrites(txid, std::span(&tx, 1), MutationPrecondition{});
  tx.collect_undo_ = true;
  p.import_txid_ = txid;
  p.import_sequence_ = edit.mutation_sequence_;
  absl::Cleanup clear = [&] { p.import_txid_ = p.import_sequence_ = 0; };
  auto applied = co_await ExecuteHashLikeLocked(0, edit.key_, digest, op,
                                                edit.value_type_, &tx);
  auto status = applied.status();
  if (applied.ok() &&
      (!applied->changed_ || applied->length_ != edit.logical_size_))
    status = absl::DataLossError("slot field edit result mismatch");
  co_return co_await FinishImportTransaction(store, tx, status, true);
}

Task<absl::Status> StorageEngine::Impl::FinishImportTransaction(
    WorkerStore& store, TxShardWrites& tx, absl::Status status, bool changed) {
  const auto txid = tx.txid_;
  if (!status.ok()) {
    if (tx.grouped_decision_) tx.grouped_decision_->FailPending();
    auto rolled = co_await RollbackTxLocal(txid, nullptr, true);
    if (!rolled.ok()) {
      LatchRuntimeFailure(store);
      co_return rolled;
    }
    for (const auto& receipt : tx.retirements_) {
      if (!receipt.aborted_auxiliary_) continue;
      auto dead = co_await MarkRecordDead(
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
    co_return status;
  }
  if (!changed) co_return absl::OkStatus();
  std::vector<TxShardWrites*> shards{&tx};
  status = co_await CommitTxWrites(txid, std::move(shards));
  if (status.ok()) status = co_await DiscardTxUndoLocal(txid);
  if (!status.ok()) LatchRuntimeFailure(store);
  co_return status;
}

}  // namespace lavik::storage
