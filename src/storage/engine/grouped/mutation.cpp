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

#include <charconv>

#include "../impl.h"
#include "../slot_capture.h"
#include "absl/container/inlined_vector.h"
#include "dependency_guard.h"
#include "lavik/error_detail.h"
#include "lavik/storage/detail/grouped/scratch.h"

namespace lavik::storage {
namespace {

bool SameLogicalView(const GroupedObject::Handle& before,
                     const GroupedObject::Handle& current) {
  if (!before || !current) return before == current;
  const auto& a = before->version();
  const auto& b = current->version();
  return a.db_epoch_ == b.db_epoch_ &&
         a.replication_epoch_ == b.replication_epoch_ &&
         a.index_generation_ == b.index_generation_ &&
         a.root_.mutation_sequence_ == b.root_.mutation_sequence_ &&
         a.root_.logical_size_ == b.root_.logical_size_ &&
         a.root_.expire_at_ms_ == b.root_.expire_at_ms_ &&
         a.root_.value_type() == b.root_.value_type() &&
         before->SameLogicalRoot(*current);
}

}  // namespace

std::uint64_t StorageEngine::Impl::AllocateGroupedRevision() noexcept {
  return tx::TxRuntime::Get()->next_txid_.fetch_add(1,
                                                    std::memory_order_relaxed);
}

absl::StatusOr<HashGroupMutationPlan>
StorageEngine::Impl::PrepareGroupedHashMutation(
    const GroupedObject::Handle& previous, HashValue after_image,
    std::span<const GroupedRecordId> changed_groups,
    std::uint64_t field_count) {
  HashGroupMutationPlan plan;
  plan.changed_ = true;
  if (!previous) {
    if (after_image.entries_.size() != field_count) {
      return absl::DataLossError("promotion after-image cardinality mismatch");
    }
    // Private pages need an incarnation for validation. Commit stamps their
    // durable identity only after the complete logical plan is ready.
    plan.root_.incarnation_ = 1;
    plan.root_.seed_ = CurrentDigestSeed();
    auto groups = GroupHashValue(std::move(after_image),
                                 plan.root_.incarnation_, plan.root_.seed_);
    if (!groups.ok()) return groups.status();
    if (groups->size() > std::numeric_limits<std::uint32_t>::max()) {
      return absl::OutOfRangeError(
          "grouped Hash directory exceeds storage limit");
    }
    plan.root_.field_count_ = field_count;
    plan.root_.group_count_ = groups->size();
    plan.writes_ = std::move(*groups);
    return plan;
  }
  if (changed_groups.empty()) {
    return absl::InvalidArgumentError("grouped mutation has no changed groups");
  }
  plan.root_ = previous->directory().root();
  plan.root_.revision_ = 0;
  plan.root_.field_count_ = field_count;
  plan.expected_sequence_ = previous->directory().sequence();
  std::map<GroupedRecordId, HashGroupSnapshot> changed;
  std::uint64_t expected_count = previous->directory().root().field_count_;
  for (const auto id : changed_groups) {
    if (!previous->FindGroup(id) ||
        !changed
             .emplace(id,
                      HashGroupSnapshot{.incarnation_ = plan.root_.incarnation_,
                                        .id_ = id,
                                        .retired_ = false,
                                        .value_ = {}})
             .second) {
      return absl::FailedPreconditionError("stale grouped mutation route");
    }
    expected_count -= previous->FindGroup(id)->logical_size();
  }
  for (auto& entry : after_image.entries_) {
    const auto* route = previous->directory().Find(entry.field_);
    if (!route) return absl::DataLossError("grouped after-image has no route");
    const auto selected = changed.find(route->id_);
    if (selected != changed.end()) {
      selected->second.value_.entries_.push_back(std::move(entry));
      ++expected_count;
    }
  }
  if (expected_count != field_count) {
    return absl::DataLossError("grouped after-image cardinality mismatch");
  }
  for (auto& [id, snapshot] : changed) {
    auto replacements = SplitHashGroup(std::move(snapshot), plan.root_.seed_);
    if (!replacements.ok()) return replacements.status();
    if (replacements->size() > 1) {
      if (replacements->size() - 1 >
          std::numeric_limits<std::uint32_t>::max() - plan.root_.group_count_) {
        return absl::OutOfRangeError(
            "grouped Hash directory exceeds storage limit");
      }
      plan.root_.group_count_ += replacements->size() - 1;
      plan.writes_.push_back({.incarnation_ = plan.root_.incarnation_,
                              .id_ = id,
                              .retired_ = true,
                              .value_ = {}});
    }
    for (auto& replacement : *replacements) {
      plan.writes_.push_back(std::move(replacement));
    }
  }
  return plan;
}

Task<absl::Status> StorageEngine::Impl::CommitGroupedHashMutationLocked(
    WorkerStore& store, WorkerStore::PartitionStore& partition,
    std::uint8_t db_id, std::string_view key, const Digest& digest,
    GroupedObject::Handle previous, HashValue after_image,
    std::vector<GroupedRecordId> changed_groups, std::uint64_t field_count,
    ValueType value_type, std::uint64_t expire_at_ms, TxShardWrites* tx,
    ReplicationCommandAppend* replication,
    const MutationPrecondition* mutation_precondition,
    HashGroupMutationPlan* prepared, bool* retry_exclusive,
    OnlineLatencyTrace* diagnostics, const HashOperation* projection) {
  if (retry_exclusive) *retry_exclusive = false;
  const bool prepared_publication = retry_exclusive != nullptr;
  const auto needs_x = [&]() {
    assert(retry_exclusive);
    *retry_exclusive = true;
    return absl::AbortedError("Hash plan requires key X");
  };
  assert((!prepared_publication || (previous && prepared && !tx)) &&
         "group-locked publication requires a prepared standalone update");
  if (!diagnostics && tx) diagnostics = tx->diagnostics_;
  if (field_count == 0 ||
      field_count > std::numeric_limits<std::uint32_t>::max() ||
      (value_type != ValueType::kHash && value_type != ValueType::kSet)) {
    co_return absl::OutOfRangeError(
        "invalid grouped collection cardinality/type");
  }
  if (previous && previous->version().root_.value_type() != value_type) {
    co_return absl::InvalidArgumentError("grouped mutation changes value type");
  }
  auto plan = prepared != nullptr
                  ? absl::StatusOr<HashGroupMutationPlan>(std::move(*prepared))
                  : PrepareGroupedHashMutation(previous, std::move(after_image),
                                               changed_groups, field_count);
  if (!plan.ok()) co_return plan.status();
  if (prepared != nullptr) {
    // This compares two command-owned inputs, not the live root that may
    // change during IO. The caller must pass the predecessor it planned from.
    assert(plan->root_.field_count_ == field_count &&
           "prepared Hash mutation count disagrees with the command");
    assert((previous ? (plan->expected_sequence_ ==
                            previous->directory().sequence() &&
                        plan->root_.incarnation_ == previous->incarnation())
                     : plan->expected_sequence_ == 0) &&
           "prepared Hash mutation has the wrong predecessor");
  }
  const auto planned_root = plan->root_;
  if (prepared_publication &&
      !MergeHashPublication(previous->directory(), previous->directory(),
                            planned_root, plan->writes_)
           .ok())
    co_return needs_x();
  const auto db_epoch = EffectiveRecordDbEpoch(partition, db_id);
  const auto replication_epoch = partition.replication_epoch_;
  const auto index_generation = store.index_generations_[db_id];
  const auto grouped_generation = partition.grouped_generations_[db_id];
  const auto activation = EnsureDatabaseIndexes(store, db_id);
  if (!activation.ok()) co_return activation;
  auto& side = partition.grouped_objects_[db_id];
  auto source_side = side.CurrentForMutation(key);
  const auto source_matches = [&](const GroupedObject::Handle& current) {
    if (SameLogicalView(previous, current)) return true;
    if (!prepared_publication || !current || current->is_ordered())
      return false;
    const auto& before = previous->version();
    const auto& now = current->version();
    return before.db_epoch_ == now.db_epoch_ &&
           before.replication_epoch_ == now.replication_epoch_ &&
           before.index_generation_ == now.index_generation_ &&
           before.root_.value_type() == now.root_.value_type() &&
           before.root_.expire_at_ms_ == now.root_.expire_at_ms_ &&
           MergeHashPublication(previous->directory(), current->directory(),
                                planned_root, plan->writes_)
               .ok();
  };
  if (previous && !source_matches(source_side)) {
    if (prepared_publication) co_return needs_x();
    co_return absl::AbortedError("grouped mutation source changed");
  }
  const bool outer_transaction = tx != nullptr;
  TxShardWrites standalone;
  if (!tx) {
    const auto predecessor =
        co_await PrepareGroupedDependencyLocked(store, source_side, nullptr);
    if (!predecessor.ok()) co_return predecessor;
    // Resource allocation enforces capacity while the cleaner runs separately.
    const auto space = BeforeGroupedTransaction(store);
    if (!space.ok()) co_return space;
    InitializeTxWrites(tx::TxRuntime::Get()->next_txid_.fetch_add(
                           1, std::memory_order_relaxed),
                       std::span(&standalone, 1),
                       mutation_precondition != nullptr
                           ? *mutation_precondition
                           : MutationPrecondition{});
    tx = &standalone;
  }
  tx->diagnostics_ = diagnostics;
  GroupedDependencyGuard dependency_guard(*tx, outer_transaction);
  const auto dependency =
      co_await PrepareGroupedDependencyLocked(store, source_side, tx);
  if (!dependency.ok()) co_return dependency;
  if (EffectiveRecordDbEpoch(partition, db_id) != db_epoch ||
      partition.replication_epoch_ != replication_epoch ||
      store.index_generations_[db_id] != index_generation) {
    co_return absl::AbortedError("grouped population changed before mutation");
  }
  if (!SameLogicalView(source_side, side.CurrentForMutation(key)) &&
      !source_matches(side.CurrentForMutation(key))) {
    if (prepared_publication) co_return needs_x();
    co_return absl::AbortedError("grouped source changed before mutation");
  }
  // Admission and cross-coordinator dependency waits release the store lock.
  // GC may publish another physical view of this same logical root meanwhile;
  // the publication reservation compares handle identity, not just C/R.
  // Refresh only after the population/logical checks, while the lock is held.
  source_side = side.CurrentForMutation(key);
  // Append admission needs a nonzero placeholder. A prepared batch replaces
  // it with publication order after the final resource wait.
  std::uint64_t sequence =
      prepared_publication ? source_side->command_sequence() : 0;
  if (tx && tx->txid_ && tx->txid_ == partition.import_txid_) {
    sequence = partition.import_sequence_;
  } else if (replica_loading_.load(std::memory_order_acquire)) {
    const auto* sync = partition.replica_sync_.get();
    if (!sync || !sync->command_sequence_) {
      co_return absl::FailedPreconditionError(
          "grouped replay has no command sequence");
    }
    sequence = *sync->command_sequence_;
  } else if (!prepared_publication) {
    sequence = ++partition.mutation_sequence_;
  }
  if (!prepared_publication &&
      (sequence == 0 ||
       (previous && sequence < previous->command_sequence()))) {
    co_return absl::FailedPreconditionError(
        "grouped mutation has a stale source command sequence");
  }
  TxShardWrites batch;
  batch.diagnostics_ = diagnostics;
  const bool own_batch =
      outer_transaction && tx->grouped_ingest_batch_ == nullptr;
  if (own_batch) {
    batch.txid_ = tx::TxRuntime::Get()->next_txid_.fetch_add(
        1, std::memory_order_relaxed);
    batch.transaction_lease_ = tx->transaction_lease_;
    // The child commit may live on another worker from the outer decision.
    // A distinct decision forces its own durable fence without marking the
    // still-uncommitted outer transaction durable prematurely.
    const auto child_decision = PrepareGroupedDecision(batch);
    if (!child_decision.ok()) co_return child_decision.status();
  }
  // A multi-page restore has one command decision, but each intermediate
  // graph still receives a unique revision. Committing individual pages would
  // resurrect a failed restore's auxiliaries if its enclosing EXEC commits.
  const auto command_batch = tx->grouped_ingest_batch_ != nullptr
                                 ? tx->grouped_ingest_batch_->txid_
                                 : batch.txid_;
  auto revision =
      prepared_publication ? previous->revision() : AllocateGroupedRevision();
  if (!prepared_publication &&
      (revision == 0 ||
       (previous && revision <= previous->directory().sequence()))) {
    co_return absl::OutOfRangeError(
        "group revision allocation did not advance");
  }
  if (!previous) {
    // Both prepared and full-image creation plans carry private placeholders.
    // Every new page shares the independently allocated root incarnation.
    plan->root_.incarnation_ = revision;
    for (auto& page : plan->writes_) page.incarnation_ = revision;
  }
  plan->root_.revision_ = revision;
  auto root_payload = EncodeGroupedHashRoot(plan->root_);
  if (!root_payload.ok()) co_return root_payload.status();
  // Validate every indivisible field/envelope before the first disk write.
  // Retain the checked encoders so writing does not rebuild each page's
  // duplicate-field set. Their pointers borrow plan->writes_, which stays
  // unmoved and immutable through all writes, including extent IO waits.
  GroupedScratchBudget encoder_budget;
  for (std::size_t i = 0; i < plan->writes_.size(); ++i) {
    auto added = encoder_budget.AddBytes(
        sizeof(HashGroupEncoder) +
        (prepared_publication ? sizeof(PreparedGroupRecord) : 0));
    if (!added.ok()) co_return added;
  }
  auto encoder_admission = encoder_budget.Reserve(1);
  if (!encoder_admission.ok()) co_return encoder_admission.status();
  // Point writes normally produce one page. Keep its preflight and publication
  // metadata inside this coroutine frame; multi-page commands retain the same
  // admitted spill capacity and lifetime through all asynchronous writes.
  absl::InlinedVector<HashGroupEncoder, 1> encoders;
  absl::InlinedVector<std::uint64_t, 1> encoded_sizes;
  {
    // Reject preparation before any current-command pages are staged.
    if (LAVIK_FAULT_MATCHES("LAVIK_FAIL_GROUP_ENCODER_PREPARE_KEY", key)) {
      RecordMemoryRejection();
      co_return MemoryLimitError("OOM preparing group encoders");
    }
    encoders.reserve(plan->writes_.size());
    encoded_sizes.reserve(plan->writes_.size());
    for (const auto& snapshot : plan->writes_) {
      auto encoder = HashGroupEncoder::Create(snapshot);
      if (!encoder.ok()) co_return encoder.status();
      if (encoder->encoded_bytes() > kMaxRecordPayloadBytes) {
        co_return absl::OutOfRangeError(
            "group snapshot and parent key exceed payload limit");
      }
      encoded_sizes.push_back(encoder->encoded_bytes());
      encoders.push_back(std::move(*encoder));
    }
  }
  PreparedGroupBatch prepared_batch;
  if (prepared_publication) {
    const auto header_bytes = RecordHeaderBytes(
        key.size(), key.size() > kInlineKeyMaxBytes, true, false, true);
    std::size_t bytes = AlignRecord(
        RecordHeaderBytes(key.size(), key.size() > kInlineKeyMaxBytes, true,
                          expire_at_ms != 0) +
        root_payload->size());
    const auto limit =
        std::min<std::size_t>(kStorageBlockBytes - kBlockHeaderBytes,
                              options_.buffers_.write_buffer_bytes_);
    for (const auto size : encoded_sizes) {
      const auto added = AlignRecord(header_bytes + size);
      if (bytes > limit || added > limit - bytes) co_return needs_x();
      bytes += added;
    }
    prepared_batch.records_.reserve(encoders.size());
    for (std::size_t i = 0; i < encoders.size(); ++i) {
      const auto size = AlignRecord(header_bytes + encoded_sizes[i]);
      prepared_batch.records_.push_back(
          PreparedGroupRecord{.id_ = plan->writes_[i].id_,
                              .logical_size_ = plan->writes_[i].field_count(),
                              .payload_ = InlineRecordPayload(encoders[i]),
                              .disk_bytes_ = size,
                              .location_ = {}});
      prepared_batch.disk_bytes_ += size;
    }
  }
  // Group payloads include a per-group envelope (and a compact Hash header
  // for each nonempty group). Their sum is therefore an upper bound on the
  // one-header compact image. Decide before staging any auxiliary record.
  std::optional<std::string> compact_payload;
  {
    if (previous != nullptr && tx->grouped_ingest_batch_ == nullptr) {
      std::uint64_t total = previous->directory().total_group_bytes();
      for (std::size_t i = 0; i < plan->writes_.size(); ++i) {
        const auto& page = plan->writes_[i];
        const auto* old = previous->directory().groups().Get(page.id_.prefix_);
        if (old != nullptr && old->id_ == page.id_) {
          if (old->encoded_bytes_ > total)
            co_return absl::DataLossError("invalid grouped byte total");
          total -= old->encoded_bytes_;
        }
        if (!page.retired_) {
          if (encoded_sizes[i] > UINT64_MAX - total)
            co_return absl::OutOfRangeError("grouped byte total overflows");
          total += encoded_sizes[i];
        }
      }
      if (total < kCollectionDemotionBytes) {
        if (prepared_publication) co_return needs_x();
        GroupedScratchBudget budget;
        for (const auto& [prefix, metadata] : previous->directory().groups()) {
          (void)prefix;
          const bool replaced = std::any_of(
              plan->writes_.begin(), plan->writes_.end(),
              [&](const auto& page) { return page.id_ == metadata.id_; });
          if (replaced) continue;
          const auto* entry = previous->FindGroup(metadata.id_);
          if (entry == nullptr)
            co_return absl::DataLossError("missing Hash group for demotion");
          const auto added =
              budget.AddGroup(*entry, previous->ExtentsFor(metadata.id_));
          if (!added.ok()) co_return added;
        }
        auto added = budget.AddBytes(2 * kCollectionDemotionBytes +
                                     field_count * sizeof(HashEntry));
        if (!added.ok()) co_return added;
        auto scratch = budget.Reserve(2);
        if (!scratch.ok()) co_return scratch.status();
        HashValue compact;
        compact.entries_.reserve(field_count);
        for (const auto& [prefix, metadata] : previous->directory().groups()) {
          (void)prefix;
          const bool replaced = std::any_of(
              plan->writes_.begin(), plan->writes_.end(),
              [&](const auto& page) { return page.id_ == metadata.id_; });
          if (replaced) continue;
          auto loaded = co_await LoadHashGroupSnapshot(store, partition, db_id,
                                                       key, digest, previous,
                                                       metadata.id_, false);
          if (!loaded.ok()) co_return loaded.status();
          for (auto& entry : loaded->snapshot_.value_.entries_)
            compact.entries_.push_back(std::move(entry));
        }
        for (const auto& page : plan->writes_) {
          if (page.retired_) continue;
          if (page.prepared_) {
            if (page.field_count() == 0) continue;
            auto decoded = DecodeHashValue(page.prepared_->bytes());
            if (!decoded.ok()) co_return decoded.status();
            for (auto& entry : decoded->entries_)
              compact.entries_.push_back(std::move(entry));
          } else {
            compact.entries_.insert(compact.entries_.end(),
                                    page.value_.entries_.begin(),
                                    page.value_.entries_.end());
          }
        }
        if (compact.entries_.size() != field_count)
          co_return absl::DataLossError("Hash demotion cardinality mismatch");
        auto encoded = EncodeHashValue(compact);
        if (!encoded.ok()) co_return encoded.status();
        if (encoded->size() >= kCollectionDemotionBytes)
          co_return absl::InternalError("Hash demotion byte bound failed");
        compact_payload = std::move(*encoded);
      }
    }
  }
  if (compact_payload) {
    // Standalone demotion appends an ordinary untagged complete value and
    // hands no transaction receipt to the queue. Keep its prior dependency
    // boundary until that path has its own commit/failure handoff.
    if (!outer_transaction) {
      const auto durable =
          co_await AwaitGroupedDependencyLocked(store, source_side, tx->txid_);
      if (!durable.ok()) co_return durable;
    }
    if (!SameLogicalView(source_side, side.CurrentForMutation(key)) ||
        EffectiveRecordDbEpoch(partition, db_id) != db_epoch ||
        partition.replication_epoch_ != replication_epoch ||
        store.index_generations_[db_id] != index_generation)
      co_return absl::AbortedError("grouped source changed before demotion");
    const auto demoted = co_await AppendLocked(
        store, partition, db_id, key, digest, *compact_payload,
        RecordKind::kValue, value_type, expire_at_ms,
        outer_transaction ? tx : nullptr, field_count, nullptr, nullptr,
        replication, true, nullptr, mutation_precondition);
    if (demoted.ok() || store.write_failed_) dependency_guard.Keep();
    co_return demoted;
  }
  auto decision = PrepareGroupedDecision(*tx, !outer_transaction);
  if (!decision.ok()) co_return decision.status();
  if (own_batch) {
    // Auxiliary records retain the outer transaction tag AND this command's
    // independent batch tag. An errored EXEC command never commits its batch,
    // even if the surrounding EXEC later commits all its successful commands.
    auto batch_decision = PrepareGroupedDecision(batch);
    if (!batch_decision.ok()) co_return batch_decision.status();
  }
  auto reserved = side.PreparePublish(key, source_side);
  if (!reserved.ok()) co_return reserved.status();
  std::optional<GroupedObjectIndex::Publication> publication(
      std::move(*reserved));
  absl::InlinedVector<GroupedRecordLocation, 1> written;
  written.reserve(plan->writes_.size());
  // A failed batch in an outer transaction retains its staged bytes until the
  // outer commit retires them. Its existing fence must not point at a block we
  // recycled early; the absent batch decision makes those bytes invisible.
  auto abandon = [&]() -> Task<absl::Status> {
    // Prepared locations are private predictions until the root is staged.
    if (prepared_publication) co_return absl::OkStatus();
    for (const auto& record : written) {
      const auto& location = record.location_;
      if (outer_transaction) {
        tx->retirements_.push_back(TxShardWrites::Retired{
            .block_id_ = location.block_id(),
            .allocation_epoch_ = location.allocation_epoch(),
            .total_disk_bytes_ = location.total_disk_bytes(),
            .block_owner_ = location.block_owner(),
            .record_offset_ = location.record_offset(),
            .tx_tagged_ = location.tx_tagged(),
            .aborted_auxiliary_ = true,
            .dependent_extents_ = nullptr,
            .immediate_extents_ = record.extents_});
      } else {
        auto retired = RetiredRecordOf(location, nullptr);
        retired.immediate_extents_ = record.extents_;
        const auto dead = co_await MarkRecordDead(retired);
        if (!dead.ok()) {
          store.write_failed_ = true;
          co_return dead;
        }
      }
    }
    co_return absl::OkStatus();
  };
  if (prepared_publication) {
    for (const auto& page : prepared_batch.records_) {
      GroupedRecordLocation record{
          .id_ = page.id_, .location_ = {}, .extents_ = nullptr};
      record.location_.logical_size_ = page.logical_size_;
      written.push_back(std::move(record));
    }
  }
  for (std::size_t i = 0; !prepared_publication && i < plan->writes_.size();
       ++i) {
    const auto& snapshot = plan->writes_[i];
    // Fail before the selected auxiliary begins. Already staged earlier
    // auxiliaries exercise command-local batch abort inside an outer EXEC.
    // The key is explicit so unrelated client/maintenance writes are untouched.
    LAVIK_FAULT_INJECT(
        if (LAVIK_FAULT_MATCHES_NTH("LAVIK_FAIL_GROUP_AUX_KEY", key,
                                    "LAVIK_FAIL_GROUP_AUX_NTH",
                                    written.size() + 1)) {
          const auto abandoned = co_await abandon();
          if (!abandoned.ok()) co_return abandoned;
          co_return MemoryLimitError(
              "OOM injected grouped auxiliary admission failure");
        });
    auto group = co_await WriteHashGroupRecordLocked(
        store, partition, db_id, key, digest, snapshot,
        std::move(encoders[written.size()]), revision, *tx, value_type,
        command_batch);
    if (!group.ok()) {
      const auto original = group.status();
      const auto abandoned = co_await abandon();
      co_return abandoned.ok() ? original : abandoned;
    }
    written.push_back(std::move(*group));
  }
  absl::InlinedVector<RecoveredGroupedRecord, 1> candidates;
  absl::InlinedVector<GroupedRecordId, 1> written_ids;
  candidates.reserve(written.size());
  written_ids.reserve(written.size());
  for (std::size_t i = 0; i < written.size(); ++i) {
    const auto& group = written[i];
    written_ids.push_back(group.id_);
    candidates.push_back({.incarnation_ = plan->root_.incarnation_,
                          .id_ = group.id_,
                          .sequence_ = revision,
                          .txid_ = tx->txid_,
                          .batch_txid_ = command_batch,
                          .field_count_ = group.location_.logical_size_,
                          .encoded_bytes_ = encoded_sizes[i],
                          .retired_ = group.retired_});
  }
  if (prepared_publication) {
    prepared_batch.prepare_ = [&]() -> absl::Status {
      const auto current = side.CurrentForMutation(key);
      if (!current || current->is_ordered() ||
          EffectiveRecordDbEpoch(partition, db_id) != db_epoch ||
          partition.replication_epoch_ != replication_epoch ||
          store.index_generations_[db_id] != index_generation ||
          partition.grouped_generations_[db_id] != grouped_generation ||
          current->version().root_.expire_at_ms_ != expire_at_ms)
        return absl::AbortedError("Hash population changed before publication");
      auto merged =
          MergeHashPublication(previous->directory(), current->directory(),
                               planned_root, plan->writes_);
      if (!merged.ok()) {
        if (absl::IsFailedPrecondition(merged.status())) return needs_x();
        return merged.status();
      }
      // Other groups can shrink while append resources are awaited. Recheck
      // the demotion threshold before any bytes become visible or durable.
      absl::int128 total = current->directory().total_group_bytes();
      for (std::size_t i = 0; i < plan->writes_.size(); ++i) {
        total -= current->directory()
                     .groups()
                     .Get(plan->writes_[i].id_.prefix_)
                     ->encoded_bytes_;
        total += encoded_sizes[i];
      }
      if (total < kCollectionDemotionBytes) return needs_x();
      const auto retained = RetainGroupedDependency(store, current, tx);
      if (!retained.ok()) return retained;
      revision = AllocateGroupedRevision();
      if (revision == 0 || revision <= current->revision())
        return absl::OutOfRangeError("Hash revision did not advance");
      sequence = ++partition.mutation_sequence_;
      if (sequence == 0 || sequence < current->command_sequence())
        return absl::OutOfRangeError("Hash command sequence did not advance");
      merged->revision_ = revision;
      auto encoded = EncodeGroupedHashRoot(*merged);
      if (!encoded.ok()) return encoded.status();
      // AppendLocked retains a view of this fixed-width allocation across
      // resource waits. Update its bytes without invalidating that view.
      assert(encoded->size() == root_payload->size() &&
             "Hash root encoded size changed");
      std::memcpy(root_payload->data(), encoded->data(), encoded->size());
      plan->root_ = *merged;
      prepared_batch.revision_ = revision;
      prepared_batch.sequence_ = sequence;
      prepared_batch.logical_size_ = merged->field_count_;
      for (auto& page : candidates) page.sequence_ = revision;
      source_side = current;
      return absl::OkStatus();
    };
  }
  GroupedObject::PreparedHandle builder;
  GroupRecordWrite root_write{
      .prepared_root_ = &builder,
      .publication_ = &*publication,
      .prepare_root_ =
          [&](const GroupedObjectVersion& physical) -> absl::Status {
        if (physical.db_epoch_ != db_epoch ||
            physical.replication_epoch_ != replication_epoch ||
            physical.index_generation_ != grouped_generation ||
            store.index_generations_[db_id] != index_generation) {
          return absl::AbortedError(
              "grouped population changed before publication");
        }
        const auto current = side.CurrentForMutation(key);
        if (!SameLogicalView(source_side, current)) {
          return absl::AbortedError(
              "grouped source changed before publication");
        }
        if (prepared_publication) {
          for (std::size_t i = 0; i < written.size(); ++i)
            written[i].location_ = prepared_batch.records_[i].location_;
        }
        GroupedObjectVersion version = physical;
        version.decision_ = *decision;
        absl::StatusOr<HashGroupDirectory> directory =
            previous
                ? current->directory().Apply(plan->root_, sequence, candidates)
                : HashGroupDirectory::Recover(
                      plan->root_, sequence, candidates,
                      absl::flat_hash_set<std::uint64_t>{tx->txid_,
                                                         command_batch});
        if (!directory.ok()) return directory.status();
        auto prepared =
            previous ? GroupedObject::PrepareUpdate(
                           current, version, std::move(*directory), written)
                     : GroupedObject::PrepareCreate(
                           version, std::move(*directory), written,
                           store.record_index_entry_arena_);
        if (!prepared.ok()) return prepared.status();
        builder = std::move(*prepared);
        if (source_side) {
          // Root GC may have changed its physical address as well as moving
          // individual groups. Existing side entries need no new capacity.
          publication.reset();
          auto refreshed = side.PreparePublish(key, current);
          if (!refreshed.ok()) return refreshed.status();
          publication.emplace(std::move(*refreshed));
        }
        return absl::OkStatus();
      },
      .changed_groups_ = written_ids,
      .root_incarnation_ = plan->root_.incarnation_,
      .batch_ = prepared_publication ? &prepared_batch : nullptr};
  GroupMutationWrite mutation{.sequence_ = sequence, .root_ = &root_write};
  LAVIK_FAULT_INJECT(if (prepared_publication &&
                         LAVIK_FAULT_MATCHES("LAVIK_GROUP_PREPARE_PAUSE_KEY",
                                             key)) {
    spdlog::info("grouped publication prepared before revision key={}", key);
    store.store_state_mutex_.Unlock(*store.worker_);
    auto paused = co_await fault_injection::PauseWhileFileExists(
        "LAVIK_GROUP_PREPARE_PAUSE_FILE");
    co_await store.store_state_mutex_.Lock();
    if (!paused.ok()) co_return paused;
  });
  LAVIK_MAYBE_CRASH_AT("group-batch-before-root");
  const auto appended = co_await AppendLocked(
      store, partition, db_id, key, digest, *root_payload, RecordKind::kValue,
      value_type, expire_at_ms, tx, field_count, nullptr, nullptr, replication,
      true, nullptr, mutation_precondition, &mutation);
  if (!appended.ok()) {
    if (store.write_failed_) {
      // A root may already be staged/published on a fail-stopped path. Its
      // graph must remain intact until shutdown; it is no longer an orphan
      // batch that ordinary command-local cleanup may retire.
      dependency_guard.Keep();
      (*decision)->FailPending();
      co_return appended;
    }
    const auto abandoned = co_await abandon();
    co_return abandoned.ok() ? appended : abandoned;
  }
  dependency_guard.Keep();
  LAVIK_MAYBE_CRASH_AT("group-root-staged-before-batch-decision");
  if (tx->grouped_ingest_batch_ != nullptr) co_return absl::OkStatus();
  // WriteRecord's staged-root guard ends when it returns. Publication is
  // still incomplete until the batch/queue owns its decision: a fence-vector
  // or coroutine allocation here must poison that root, not expose an
  // indefinitely Pending graph after returning OOM.
  struct HandoffGuard {
    WorkerStore* store_;
    GroupedCommitDecision* decision_;
    bool completed_ = false;
    ~HandoffGuard() {
      if (completed_) return;
      decision_->FailPending();
      store_->write_failed_ = true;
    }
  } handoff{&store, decision->get()};

  {
    if (LAVIK_FAULT_MATCHES("LAVIK_FAIL_GROUP_HANDOFF_KEY", key)) {
      RecordMemoryRejection();
      co_return MemoryLimitError("OOM completing grouped publication handoff");
    }
    if (outer_transaction) {
      // Waiting for this decision before returning the command makes the outer
      // coordinator's later commit causally depend on the complete auxiliary
      // batch. The normal outer decision remains the root's publication gate.
      batch.fences_ = tx->fences_;
      batch.grouped_predecessor_ = tx->grouped_predecessor_;
      batch.grouped_dependencies_ = tx->grouped_dependencies_;
      const bool inject_batch_failure =
          LAVIK_FAULT_MATCHES("LAVIK_FAIL_GROUP_BATCH_KEY", key);
      store.store_state_mutex_.Unlock(*store.worker_);
      absl::Status committed;
      if (inject_batch_failure) {
        // Make the failed root observable to cold recovery, rather than merely
        // testing a process-local staged buffer that disappears on shutdown.
        for (const auto& fence : batch.fences_) {
          committed = co_await AwaitRelocationDurable(RelocationDurabilityFence{
              .block_id_ = fence.block_id_,
              .allocation_epoch_ = fence.allocation_epoch_,
              .block_owner_ = fence.block_owner_,
              .committed_bytes_ = fence.committed_bytes_});
          if (!committed.ok()) break;
        }
        if (committed.ok()) {
          committed =
              absl::InternalError("injected grouped batch commit I/O failure");
        }
      } else {
        committed = co_await CommitTxWrites(batch.txid_, {&batch}, nullptr,
                                            nullptr, nullptr, diagnostics);
      }
      co_await store.store_state_mutex_.Lock();
      if (!committed.ok()) {
        (*decision)->FailPending();
        store.write_failed_ = true;
        co_return committed;
      }
      LAVIK_MAYBE_CRASH_AT("group-batch-durable-before-outer-decision");
    } else {
      if (store.slot_capture_) [[unlikely]] {
        if (previous && projection)
          store.slot_capture_->ProjectHash(standalone.txid_, *projection);
        co_await ResolveCapturedGroups(standalone, true);
      }
      PublishCommittedFullSyncEffects(&standalone);
      std::vector<TxShardWrites> receipts;
      receipts.push_back(std::move(standalone));
      const auto transaction_id = receipts.front().txid_;
      if (!EnqueueTxCommit(transaction_id, std::move(receipts))) {
        store.store_state_mutex_.Unlock(*store.worker_);
        const auto capacity = co_await WaitForTxCommitCapacity(diagnostics);
        co_await store.store_state_mutex_.Lock();
        if (!capacity.ok()) co_return capacity;
      }
    }
  }

  handoff.completed_ = true;
  co_return absl::OkStatus();
}

}  // namespace lavik::storage
