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

#include <mimalloc.h>

#include "../impl.h"
#include "budget.h"

namespace lavik::storage {

absl::Status StorageEngine::Impl::ApplyRecoveredGroup(
    WorkerStore& store, RecoveryRecord& recovered) {
  const auto& candidate = *recovered.auxiliary_group_;
  // The outer EXEC can commit after an inner grouped command aborts.
  if ((candidate.txid_ && !recovery_decisions_.Contains(candidate.txid_)) ||
      (candidate.batch_txid_ &&
       !recovery_decisions_.Contains(candidate.batch_txid_)))
    return absl::OkStatus();

  const auto& indirect = recovered.indirect_key_;
  auto& partition = indirect ? PartitionFor(store, indirect->id_[0] & 0x3fff)
                             : PartitionForKey(store, recovered.key_);
  auto* index = partition.indexes_.Get(recovered.db_id_);
  if (!index) return absl::OkStatus();
  RecordIndex::Entry* entry = nullptr;
  if (!indirect) {
    entry = index->Find(recovered.digest_, recovered.key_);
  } else {
    // Relocated/recreated long keys may use different UUIDs. Only verified
    // aliases may match, even if two keys have the same digest and length.
    for (auto* found : index->FindIndirectCandidates(
             recovered.digest_, indirect->location_.logical_size_)) {
      auto match = store.recovery_.MatchesKey(found, *indirect);
      if (!match.ok()) return match.status();
      if (*match) {
        entry = found;
        break;
      }
    }
  }
  if (!entry || !entry->value_.grouped()) return absl::OkStatus();
  auto found = store.recovery_.grouped_roots_.find(entry);
  if (found == store.recovery_.grouped_roots_.end())
    return absl::DataLossError("missing grouped recovery root");
  auto& state = found->second;
  if (!state.error_.ok()) return absl::OkStatus();

  // Filter against the final incarnation and its independent revision
  // before choosing a winner. A newer prepare can be beyond the root.
  const auto* ordered = std::get_if<OrderedCollectionRoot>(&state.root_);
  const auto* hash = std::get_if<GroupedHashRoot>(&state.root_);
  if (ordered) {
    const auto revision = ordered->revision_ == 0
                              ? entry->value_.mutation_sequence()
                              : ordered->revision_;
    if (candidate.incarnation_ != ordered->incarnation_ ||
        candidate.sequence_ > revision)
      return absl::OkStatus();
    if (recovered.location_.value_type() != entry->value_.value_type()) {
      state.error_ =
          absl::DataLossError("ordered candidate has a different type");
      return absl::OkStatus();
    }
    if (!IsOrderedPageId(candidate.id_)) {
      if (!candidate.id_.IsHashPrefix()) {
        state.error_ = absl::DataLossError("invalid member group identity");
        return absl::OkStatus();
      }
      // A Sorted Set's member directory can lag its ordered pages.
      if (!ordered->member_index_) return absl::OkStatus();
      hash = &*ordered->member_index_;
    }
  }
  if (hash) {
    if (candidate.incarnation_ != hash->incarnation_ ||
        candidate.sequence_ > hash->revision_)
      return absl::OkStatus();
    if (!candidate.id_.IsHashPrefix() || candidate.sequence_ == 0 ||
        (candidate.retired_ && candidate.field_count_ != 0)) {
      state.error_ =
          absl::DataLossError("invalid recovered Hash group metadata");
      return absl::OkStatus();
    }
  }

  // The full prefix (including bit length) distinguishes retired split
  // parents from their children. LSN orders only copies of one revision.
  auto [it, inserted] = state.groups_.try_emplace(candidate.id_, recovered);
  if (inserted) return absl::OkStatus();
  const auto previous = it->second.AdjudicatedGroup();
  if (candidate.sequence_ == previous.sequence_ &&
      (candidate.field_count_ != previous.field_count_ ||
       candidate.encoded_bytes_ != previous.encoded_bytes_ ||
       candidate.retired_ != previous.retired_)) {
    state.error_ = absl::DataLossError("conflicting grouped recovery copies");
    return absl::OkStatus();
  }
  if (candidate.sequence_ > previous.sequence_ ||
      (candidate.sequence_ == previous.sequence_ &&
       candidate.lsn_ > previous.lsn_))
    it->second = RecoveryAuxiliaryRecord(recovered);
  return absl::OkStatus();
}

Task<absl::Status> StorageEngine::Impl::RecoverGroupedObjects(
    WorkerStore& store, std::optional<std::uint64_t> expiration_now_ms,
    std::vector<RecoveryExpiredTombstone>& expired_tombstones) {
  auto& roots = store.recovery_.grouped_roots_;
  // All physical blocks are published before graph reconstruction. Send
  // references as each complete graph becomes visible, while its winners
  // still own both transaction IDs. A small batch amortizes worker hops
  // without competing with the directories being built on this owner.
  const auto target = std::min<std::size_t>(
      64 * 1024, RecoveryWorkerBatchTargetBytes(worker_count_));
  std::vector<std::vector<RecoveryLiveReference>> live(worker_count_);
  std::size_t buffered = 0;
  std::size_t released_since_collect = 0;
  // Publish consumes the key before advancing to the next root. Reuse
  // decode capacity across awaits without retaining a large indirect key.
  std::string inline_key;
  for (auto it = roots.begin(); it != roots.end();) {
    // Detach this root's scratch before any failure path can erase the
    // index entry.
    auto* entry = it->first;
    // All roots for this digest have arrived. Never construct a graph
    // using the compact placeholder for an unsupported final deadline.
    if (!store.recovery_.oversized_expiries_.empty() &&
        store.recovery_.oversized_expiries_.contains(entry)) [[unlikely]]
      co_return absl::FailedPreconditionError(
          "record expiration exceeds 48-bit millisecond limit");
    auto state = std::move(it->second);
    roots.erase(it++);
    const auto* root = &state.root_;
    const auto root_db = state.db_id_;
    // Winner selection is over. Move the payloads out of the identity tree
    // before constructing a second directory for the same key. Tokens use
    // stable ordinals, and the transaction tags survive through accounting.
    RecoveryAuxiliaryRecords records;
    records.reserve(state.groups_.size());
    for (auto& [id, physical] : state.groups_)
      records.push_back(std::move(physical));
    state.groups_.clear();
    auto validate_selected = [&]() -> Task<absl::Status> {
      // An incomplete graph must not publish a side view or charge even
      // the children that passed validation before the missing child.
      for (const auto& physical : records) {
        if (!physical.grouped_reachable_) continue;
        auto checked = co_await ValidateRecoveredGroup(store, physical);
        if (!checked.ok()) co_return checked;
      }
      co_return absl::OkStatus();
    };
    auto account_selected = [&]() -> Task<absl::Status> {
      for (const auto& physical : records) {
        if (!physical.grouped_reachable_) continue;
        const auto& location = physical.location_;
        if (location.block_owner() >= worker_count_)
          co_return absl::DataLossError(
              "recovered group has no physical owner");
        live[location.block_owner()].push_back({
            .block_id_ = location.block_id(),
            .allocation_epoch_ = location.allocation_epoch(),
            .txid_ = physical.txid_,
            .batch_txid_ = physical.batch_txid_,
            .bytes_ = location.total_disk_bytes(),
        });
        buffered += sizeof(RecoveryLiveReference);
        const auto& extents = physical.extents_;
        if (extents) {
          for (std::size_t i = 0; i < extents->size(); ++i) {
            const auto& extent = extents->at(i);
            const auto owner = BlockOwner(extent.block_id_);
            if (owner >= worker_count_)
              co_return absl::DataLossError("group has an unscanned extent");
            live[owner].push_back({
                .block_id_ = extent.block_id_,
                .allocation_epoch_ = extent.allocation_epoch_,
                .bytes_ = extent.payload_bytes_,
                .extent_ = true,
                .extent_payload_bytes_ = extent.payload_bytes_,
                .extent_index_ = static_cast<std::uint32_t>(i),
                .extent_payload_checksum_ = extent.payload_checksum_,
            });
            buffered += sizeof(RecoveryLiveReference);
            if (buffered >= target) {
              auto applied =
                  co_await ApplyRecoveryLiveReferenceBatches(store, &live);
              if (!applied.ok()) co_return applied;
              buffered = 0;
            }
          }
        }
        if (buffered >= target) {
          auto applied =
              co_await ApplyRecoveryLiveReferenceBatches(store, &live);
          if (!applied.ok()) co_return applied;
          buffered = 0;
        }
      }
      released_since_collect += records.size();
      if (released_since_collect >= 250'000) {
        RecoveryAuxiliaryRecords().swap(records);
        mi_collect(true);
        released_since_collect = 0;
      }
      co_return absl::OkStatus();
    };
    const RecordLocation location = MaterializeIndexLocation(*entry);
    std::string external_key;
    std::string_view key = entry->key(inline_key);
    if (!entry->key_complete()) {
      auto loaded = co_await LoadOutOfIndexKey(store, location,
                                               entry->logical_key_size());
      if (!loaded.ok()) co_return loaded.status();
      external_key = std::move(*loaded);
      key = external_key;
    }
    auto& partition = PartitionForKey(store, key);
    const GroupedObjectVersion version{
        .root_ = location,
        .db_epoch_ = DbEpoch(root_db),
        .replication_epoch_ = partition.replication_epoch_,
        .index_generation_ = partition.grouped_generations_[root_db],
    };
    auto discard_expired_graph = [&](const absl::Status& failure) {
      if (!absl::IsDataLoss(failure) || !expiration_now_ms ||
          location.expire_at_ms_ == 0 ||
          location.expire_at_ms_ > *expiration_now_ms || location.shielding())
        return false;
      // Full-device expiration can retire children before the containing root
      // block is reclaimed. The dead winner must still suppress older roots,
      // but reconstructing its now-incomplete graph would prevent startup.
      // Never apply this escape valve to live or shielding winners, or to an
      // admission/I/O failure. Queue a fresh deletion before serving requests.
      expired_tombstones.push_back(ExpiredWinner(*entry, root_db, true));
      --partition.live_key_count_[root_db];
      --store.live_key_count_[root_db];
      --partition.expiring_key_count_[root_db];
      store.external_manifests_.erase(entry);
      store.recovery_.external_keys_.erase(entry);
      const auto key_bytes = entry->logical_key_size();
      const bool erased = partition.indexes_[root_db].Erase(entry);
      assert(erased);
      if (erased) RemoveFullSyncCoverageEntry(partition, root_db, key_bytes);
      return true;
    };
    if (!state.error_.ok()) {
      if (!discard_expired_graph(state.error_)) co_return state.error_;
      continue;
    }
    if (const auto* ordered = std::get_if<OrderedCollectionRoot>(root)) {
      auto object =
          co_await RecoverOrderedObject(store, *ordered, version, records);
      if (!object.ok()) {
        if (!discard_expired_graph(object.status())) co_return object.status();
        continue;
      }
      auto checked = co_await validate_selected();
      if (!checked.ok()) {
        if (!discard_expired_graph(checked)) co_return checked;
        continue;
      }
      auto published = partition.grouped_objects_[root_db].Publish(
          key, nullptr, std::move(*object));
      if (!published.ok()) co_return published;
      auto accounted = co_await account_selected();
      if (!accounted.ok()) co_return accounted;
      continue;
    }
    RecoveryVector<RecoveredGroupedRecord> candidates;
    candidates.reserve(records.size());
    for (const auto& physical : records) {
      auto candidate = physical.AdjudicatedGroup();
      candidate.record_token_ = candidates.size();
      candidates.push_back(candidate);
    }
    auto directory = HashGroupDirectory::Recover(
        std::get<GroupedHashRoot>(*root), location.mutation_sequence_,
        candidates, {});
    // The directory owns the selected metadata. Its tokens index records,
    // so release the candidate capacity before building physical locations.
    RecoveryVector<RecoveredGroupedRecord>().swap(candidates);
    if (!directory.ok()) {
      if (!discard_expired_graph(directory.status()))
        co_return directory.status();
      continue;
    }
    RecoveryVector<GroupedRecordLocation> locations;
    locations.reserve(directory->groups().size() +
                      directory->retired_groups().size());
    auto append_location = [&](const RecoveredGroupedRecord& selected) {
      RecoveryAuxiliaryRecord& physical = records.at(selected.record_token_);
      physical.grouped_reachable_ = true;
      locations.push_back(GroupedRecordLocation{
          .id_ = selected.id_,
          .location_ = physical.location_,
          .extents_ = physical.extents_,
          .retired_ = selected.retired_,
      });
    };
    for (const auto& [prefix, selected] : directory->groups()) {
      append_location(selected);
    }
    // A split's retired parent remains live evidence while old parent bytes
    // can still be scanned. Forgetting it makes a later boot resurrect an
    // overlapping routing leaf even though the visible root did not change.
    for (const auto& [id, selected] : directory->retired_groups()) {
      append_location(selected);
    }
    auto checked = co_await validate_selected();
    if (!checked.ok()) {
      if (!discard_expired_graph(checked)) co_return checked;
      continue;
    }
    auto object =
        GroupedObject::Create(version, std::move(*directory), locations,
                              store.record_index_entry_arena_);
    if (!object.ok()) co_return object.status();
    auto published = partition.grouped_objects_[root_db].Publish(
        key, nullptr, std::move(*object));
    if (!published.ok()) co_return published;
    auto accounted = co_await account_selected();
    if (!accounted.ok()) co_return accounted;
  }
  roots.rehash(0);
  mi_collect(true);
  co_return co_await ApplyRecoveryLiveReferenceBatches(store, &live);
}

Task<absl::StatusOr<GroupedObject::Handle>>
StorageEngine::Impl::RecoverOrderedObject(WorkerStore& store,
                                          const OrderedCollectionRoot& root,
                                          GroupedObjectVersion version,
                                          RecoveryAuxiliaryRecords& records) {
  const auto revision =
      root.revision_ == 0 ? version.root_.mutation_sequence_ : root.revision_;
  RecoveryVector<RecoveredGroupedRecord> member_candidates;
  RecoveryVector<RecoveredOrderedGroup> candidates;
  candidates.reserve(std::min<std::size_t>(records.size(), root.group_count_));
  for (std::size_t token = 0; token < records.size(); ++token) {
    auto& physical = records[token];
    auto header = physical.AdjudicatedGroup();
    if (!IsOrderedPageId(header.id_)) {
      header.record_token_ = token;
      member_candidates.push_back(header);
      continue;
    }
    const auto id = header.id_.prefix_;
    RecoveredOrderedGroup candidate{{
        .incarnation_ = header.incarnation_,
        .id_ = id,
        .sequence_ = header.sequence_,
        .lsn_ = header.lsn_,
        .item_count_ = header.field_count_,
        .encoded_bytes_ = header.encoded_bytes_,
        // The standalone ordered codec reserves zero as an invalid token.
        .record_token_ = token + 1,
        .retired_ = header.retired_,
    }};
    if (physical.location_.external()) {
      const ExtentManifest& extents = physical.extents_;
      if (extents == nullptr) {
        co_return absl::DataLossError("ordered page has no extent manifest");
      }
      std::size_t bytes = 0;
      for (const auto& extent : *extents) {
        if (bytes > kMaxRecordPayloadBytes - extent.payload_bytes_)
          co_return absl::DataLossError("ordered page payload is too large");
        bytes += extent.payload_bytes_;
      }
      // Only the highest committed revision of each stable id reaches IO.
      // Superseded value-only extents may already be recycled. The selected
      // page is checked completely. Stream framing and scores into bounded
      // state while the same checksum pass skips member payloads; only the
      // routing envelope and two score bounds survive, even for huge members.
      OrderedGroupMetadataDecoder decoder(bytes);
      auto prefix = co_await LoadRecoveryPayloadPrefix(
          store, extents, kOrderedGroupHeaderBytes, &decoder);
      if (!prefix.ok()) co_return prefix.status();
      auto metadata = decoder.Finish();
      if (!metadata.ok()) co_return metadata.status();
      if (metadata->kind_ != root.kind_ ||
          metadata->incarnation_ != candidate.incarnation_ ||
          metadata->id_ != candidate.id_ ||
          metadata->retired_ != candidate.retired_ ||
          metadata->item_count_ != candidate.item_count_) {
        co_return absl::DataLossError(
            "ordered page envelope disagrees with its record identity");
      }
      candidate.previous_ = metadata->previous_;
      candidate.next_ = metadata->next_;
      candidate.min_score_ = metadata->min_score_;
      candidate.max_score_ = metadata->max_score_;
    } else {
      if (!physical.ordered_group_)
        co_return absl::DataLossError("ordered inline page has no metadata");
      candidate.previous_ = physical.ordered_group_->previous_;
      candidate.next_ = physical.ordered_group_->next_;
      if (root.kind_ == OrderedCollectionKind::kStream) {
        candidate.max_key_ = physical.ordered_group_->max_key_;
      } else {
        candidate.min_score_ = physical.ordered_group_->scores_.min_;
        candidate.max_score_ = physical.ordered_group_->scores_.max_;
      }
      // From here on the winner only supplies physical coordinates and
      // decision tags. Its routing envelope now lives in the candidate.
      physical.ordered_group_.reset();
    }
    candidates.push_back(candidate);
  }
  std::optional<HashGroupDirectory> members;
  if (root.member_index_) {
    auto recovered = HashGroupDirectory::Recover(
        *root.member_index_, version.root_.mutation_sequence_,
        member_candidates, {});
    if (!recovered.ok()) co_return recovered.status();
    members = std::move(*recovered);
    RecoveryVector<RecoveredGroupedRecord>().swap(member_candidates);
  }
  auto directory = OrderedGroupDirectory::Recover(
      root, revision, candidates, {}, version.root_.mutation_sequence_,
      std::move(members),
      [&] { RecoveryVector<RecoveredOrderedGroup>().swap(candidates); });
  if (!directory.ok()) co_return directory.status();
  RecoveryVector<GroupedRecordLocation> locations;
  locations.reserve(records.size());
  const auto append = [&](const OrderedGroupEntry& candidate) {
    auto& physical = records[candidate.record_token_ - 1];
    physical.grouped_reachable_ = true;
    locations.push_back(GroupedRecordLocation{
        .id_ = {.prefix_ = candidate.id_, .bits_ = 0},
        .location_ = physical.location_,
        .extents_ = physical.extents_,
        .retired_ = candidate.retired_,
    });
  };
  for (const auto& candidate : directory->groups()) append(candidate);
  for (const auto& candidate : directory->retired_groups()) append(candidate);
  if (const auto* member_directory = directory->member_directory()) {
    auto append_member = [&](const RecoveredGroupedRecord& candidate) {
      auto& physical = records[candidate.record_token_];
      physical.grouped_reachable_ = true;
      locations.push_back({.id_ = candidate.id_,
                           .location_ = physical.location_,
                           .extents_ = physical.extents_,
                           .retired_ = candidate.retired_});
    };
    for (const auto& [prefix, member] : member_directory->groups())
      append_member(member);
    for (const auto& [id, member] : member_directory->retired_groups())
      append_member(member);
  }
  co_return GroupedObject::CreateOrdered(version, std::move(*directory),
                                         locations,
                                         store.record_index_entry_arena_);
}

Task<absl::Status> StorageEngine::Impl::ValidateRecoveredGroup(
    WorkerStore& store, const RecoveryAuxiliaryRecord& record) {
  if (!record.location_.external()) co_return absl::OkStatus();
  // Ordered winners passed their CRC policy while resolving their links;
  // there is no reason to read their potentially huge bodies twice.
  if ((record.location_.value_type() == ValueType::kString ||
       record.location_.value_type() == ValueType::kList ||
       record.location_.value_type() == ValueType::kSortedSet ||
       record.location_.value_type() == ValueType::kStream) &&
      IsOrderedPageId(record.AdjudicatedGroup().id_))
    co_return absl::OkStatus();
  const ExtentManifest& extents = record.extents_;
  if (extents == nullptr) {
    co_return absl::DataLossError(
        "live recovered group has no extent manifest");
  }
  std::size_t encoded_bytes = 0;
  for (const ExtentRef& ref : *extents) {
    if (encoded_bytes > kMaxRecordPayloadBytes - ref.payload_bytes_) {
      co_return absl::DataLossError(
          "live recovered group payload is too large");
    }
    encoded_bytes += ref.payload_bytes_;
  }
  // This retains only a bounded envelope, but checks every byte of every
  // selected extent. Unreachable groups never reach this read: a freed or
  // reused obsolete extent cannot make an otherwise valid startup fail.
  auto prefix =
      co_await LoadRecoveryPayloadPrefix(store, extents, kHashGroupHeaderBytes);
  if (!prefix.ok()) co_return prefix.status();
  auto decoded = DecodeHashGroupMetadata(*prefix, encoded_bytes);
  if (!decoded.ok()) co_return decoded.status();
  const auto expected = record.AdjudicatedGroup();
  if (decoded->incarnation_ != expected.incarnation_ ||
      decoded->id_ != expected.id_ ||
      decoded->field_count_ != expected.field_count_ ||
      decoded->retired_ != expected.retired_) {
    co_return absl::DataLossError(
        "live Hash group envelope disagrees with its record identity");
  }
  co_return absl::OkStatus();
}

}  // namespace lavik::storage
