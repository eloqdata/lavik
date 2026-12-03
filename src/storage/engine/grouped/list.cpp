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
#include "lavik/error_detail.h"
#include "lavik/storage/detail/grouped/scratch.h"
#include "read_window.h"

namespace lavik::storage {
namespace {

std::uint64_t Magnitude(std::int64_t value) {
  return value < 0 ? static_cast<std::uint64_t>(-(value + 1)) + 1
                   : static_cast<std::uint64_t>(value);
}

std::optional<std::uint64_t> ListIndex(std::int64_t index,
                                       std::uint64_t count) {
  if (index < 0) {
    const auto distance = Magnitude(index);
    return distance <= count ? std::optional(count - distance) : std::nullopt;
  }
  return static_cast<std::uint64_t>(index) < count
             ? std::optional(static_cast<std::uint64_t>(index))
             : std::nullopt;
}

std::pair<std::uint64_t, std::uint64_t> ListRange(std::int64_t first,
                                                  std::int64_t last,
                                                  std::uint64_t count) {
  if (count == 0) return {0, 0};
  const auto begin = first < 0 && Magnitude(first) > count
                         ? 0
                         : ListIndex(first, count).value_or(count);
  if (last < 0 && Magnitude(last) > count) return {count, count};
  const auto end = last >= 0 && static_cast<std::uint64_t>(last) >= count
                       ? count
                       : ListIndex(last, count).value_or(count - 1) + 1;
  return begin < end ? std::pair(begin, end) : std::pair(count, count);
}

absl::Status AppendPosition(std::uint64_t position, ListResult* result) {
  auto& output = result->positions_;
  if (output.size() == output.capacity()) {
    if (output.capacity() >
        std::numeric_limits<std::size_t>::max() / (2 * sizeof(std::int64_t)))
      return absl::ResourceExhaustedError("List position output overflow");
    const auto capacity = std::max<std::size_t>(8, output.capacity() * 2);
    auto admission = TryReserveMemory(capacity * sizeof(std::int64_t));
    if (!admission) {
      RecordMemoryRejection();
      return MemoryLimitError("OOM List position output");
    }
    output.reserve(capacity);
    result->retained_charge_.Adopt(&*admission,
                                   output.capacity() * sizeof(std::int64_t));
  }
  output.push_back(position);
  return absl::OkStatus();
}

}  // namespace

Task<absl::StatusOr<std::optional<ListResult>>>
StorageEngine::Impl::TryConcurrentListSet(
    std::uint8_t db_id, std::string_view key, const Digest& digest,
    const ListOperation& operation, ReplicationCommandAppend* replication,
    const MutationPrecondition* mutation_precondition) {
  auto& store = CurrentStore();
  auto& partition = PartitionForKey(store, key);
  auto* index = partition.indexes_.Get(db_id);
  const auto* found = index ? index->Find(digest, key) : nullptr;
  if (!CanPrepareGroupedWriteUnlocked(partition) || !found ||
      !found->key_complete() || !found->value_.grouped() ||
      found->value_.value_type() != ValueType::kList ||
      found->value_.has_expiry())
    co_return std::nullopt;
  const auto population = CaptureCompactWriteSnapshot(store, partition, db_id);
  auto lookup = partition.grouped_objects_[db_id].Lookup(
      key, GroupedObjectVersion{
               .root_ = MaterializeIndexLocation(*found),
               .db_epoch_ = EffectiveRecordDbEpoch(partition, db_id),
               .replication_epoch_ = partition.replication_epoch_,
               .index_generation_ = partition.grouped_generations_[db_id]});
  if (!lookup.ok()) co_return lookup.status();
  auto object = std::move(*lookup);
  const auto& directory = object->ordered_directory();
  const auto count = directory.root().item_count_;
  const auto rank = ListIndex(operation.first_, count);
  if (!rank) co_return absl::OutOfRangeError("index out of range");
  if (operation.value_.size() > kMaxStringBytes)
    co_return absl::OutOfRangeError("List element exceeds storage limits");
  const auto position = directory.FindRank(*rank);
  if (!position) co_return absl::DataLossError("missing List rank");
  const auto& route = directory.groups()[position->group_index_];
  // A legacy page can change encoded size when rewritten as v2. Leave
  // enough untouched bytes to rule out demotion under intent.
  if (directory.total_group_bytes() - route.encoded_bytes_ <
      kCollectionDemotionBytes)
    co_return std::nullopt;
  const GroupedRecordId id{route.id_, 0};
  if (!store.group_locks_)
    store.group_locks_ = std::make_unique<GroupedLockTable>(*store.worker_);
  auto holds = store.group_locks_->MakeLockSet(
      {db_id, tx::FingerprintOf(digest), object->incarnation()});
  co_await holds.Acquire({GroupedLockIndex::kOrdered, id},
                         GroupedLockMode::kExclusive);
  // IX excludes rank-changing operations. Another LSET on this page may
  // have won the queue, so read its current image after acquiring the hold.
  auto current = partition.grouped_objects_[db_id].CurrentForMutation(key);
  if (!current || current->incarnation() != object->incarnation())
    co_return std::nullopt;
  const auto* physical = current->FindGroup(id);
  if (!physical) co_return absl::DataLossError("missing List target page");
  GroupedScratchBudget budget;
  auto status = budget.AddGroup(*physical, current->ExtentsFor(id));
  if (!status.ok()) co_return status;
  auto admission = budget.Reserve(4);
  if (!admission.ok()) co_return admission.status();
  auto page = co_await LoadOrderedGroupSnapshot(
      store, partition, db_id, key, digest, current, id.prefix_, false, nullptr,
      SortedSetMemberValidation::kVerifyUnique, true, operation.diagnostics_);
  if (!page.ok()) co_return page.status();
  if (position->offset_ >= page->snapshot_.entries_.size())
    co_return absl::DataLossError("List replacement rank exceeds page");
  auto& value = page->snapshot_.entries_[position->offset_].value_;
  if (value.size() != operation.value_.size()) co_return std::nullopt;
  value.assign(operation.value_);

  // Disjoint pages prepare concurrently. The existing single-index commit
  // requires an exact source root through resource waits. Order publications
  // per incarnation and attach this unchanged-layout page to the latest root.
  co_await holds.Acquire({GroupedLockIndex::kPublication, {}},
                         GroupedLockMode::kExclusive);
  co_await store.store_state_mutex_.Lock();
  UnlockGuard unlock(&store.store_state_mutex_, store.worker_);
  auto refreshed = RefreshLockedGroup(partition, db_id, key, current, id);
  if (!refreshed.ok()) co_return refreshed.status();
  current = std::move(*refreshed);
  const auto& latest = current->ordered_directory();
  if (latest.total_group_bytes() - latest.Find(id.prefix_)->encoded_bytes_ <
      kCollectionDemotionBytes)
    co_return std::nullopt;
  status = ValidateGroupedWriteSnapshot(store, partition, db_id, key, current,
                                        population, mutation_precondition);
  if (!status.ok()) co_return status;
  OrderedCollectionMutationPlan plan{
      .root_ = current->ordered_directory().root(),
      .expected_sequence_ = current->revision(),
      .changed_ = true,
      .writes_ = {}};
  plan.root_.revision_ = 0;
  plan.writes_.push_back(std::move(page->snapshot_));
  status = co_await CommitGroupedOrderedMutationLocked(
      store, partition, db_id, key, digest, current, std::move(plan), 0,
      nullptr, replication, mutation_precondition, nullptr, nullptr,
      operation.diagnostics_);
  if (!status.ok()) co_return status;
  ListResult result;
  result.changed_ = result.key_exists_ = true;
  result.length_ = count;
  co_return result;
}

Task<absl::StatusOr<ListResult>> StorageEngine::Impl::ExecuteGroupedListLocked(
    WorkerStore& store, WorkerStore::PartitionStore& partition,
    std::uint8_t db_id, std::string_view key, const Digest& digest,
    const ListOperation& operation, GroupedObject::Handle object,
    TxShardWrites* tx, ReplicationCommandAppend* replication,
    const MutationPrecondition* mutation_precondition,
    PreparedOrderedMutation* prepared) {
  if (object == nullptr || !object->is_ordered() ||
      object->ordered_directory().root().kind_ !=
          OrderedCollectionKind::kList) {
    co_return absl::DataLossError("invalid grouped List view");
  }
  const auto& directory = object->ordered_directory();
  const auto count = directory.root().item_count_;
  ListResult result;
  result.key_exists_ = true;
  result.length_ = count;
  if (operation.kind_ == ListOperationKind::kLength) co_return result;
  const bool read_only = operation.kind_ == ListOperationKind::kLength ||
                         operation.kind_ == ListOperationKind::kIndex ||
                         operation.kind_ == ListOperationKind::kRange ||
                         operation.kind_ == ListOperationKind::kPosition;
  // A full-range trim changes neither values nor WATCH state. Its range is
  // determined by resident cardinality; no payload validation/read is needed.
  if (operation.kind_ == ListOperationKind::kTrim &&
      ListRange(operation.first_, operation.second_, count) ==
          std::pair<std::uint64_t, std::uint64_t>{0, count})
    co_return result;
  // Searching a disk-backed List must not retain its unrelated values. Only
  // LPOS's actual output and one decoded page survive each iteration. LINSERT
  // retains the matched page with its admission for mutation preparation.
  const bool find_pivot = operation.kind_ == ListOperationKind::kInsertBefore ||
                          operation.kind_ == ListOperationKind::kInsertAfter;
  std::optional<MemoryReservation> pivot_scratch;
  std::optional<LoadedOrderedGroup> pivot_page;
  std::optional<std::uint64_t> pivot_rank;
  if (find_pivot || operation.kind_ == ListOperationKind::kPosition) {
    {
      const bool reverse = !find_pivot && operation.rank_ < 0;
      const auto wanted = Magnitude(operation.rank_);
      const auto limit = !operation.count_provided_ ? 1
                         : operation.count_ == 0
                             ? std::numeric_limits<std::uint64_t>::max()
                             : operation.count_;
      const auto inspect = !find_pivot && operation.max_length_provided_ &&
                                   operation.max_length_ != 0
                               ? std::min(count, operation.max_length_)
                               : count;
      std::uint64_t visited = 0, matches = 0;
      for (std::size_t step = 0;
           step < directory.groups().size() && visited < inspect &&
           !pivot_rank && (find_pivot || result.positions_.size() < limit);
           ++step) {
        if (shutdown_flush_requested_)
          co_return absl::CancelledError("List search interrupted by shutdown");
        if (step != 0) co_await bycorf::Yield(*store.worker_);
        const auto index =
            reverse ? directory.groups().size() - 1 - step : step;
        const GroupedRecordId id{directory.groups()[index].id_, 0};
        const auto* physical = object->FindGroup(id);
        if (physical == nullptr)
          co_return absl::DataLossError("missing List search page");
        GroupedScratchBudget budget;
        auto added = budget.AddGroup(*physical, object->ExtentsFor(id));
        if (!added.ok()) co_return added;
        auto scratch = budget.Reserve(1);
        if (!scratch.ok()) co_return scratch.status();
        auto page = co_await LoadOrderedGroupSnapshot(
            store, partition, db_id, key, digest, object, id.prefix_, false,
            nullptr, SortedSetMemberValidation::kVerifyUnique, false,
            operation.diagnostics_);
        if (!page.ok()) co_return page.status();
        const auto& entries = page->snapshot_.entries_;
        for (std::size_t item = 0; item < entries.size() && visited < inspect;
             ++item, ++visited) {
          const auto offset = reverse ? entries.size() - 1 - item : item;
          const auto position = reverse ? count - 1 - visited : visited;
          if (entries[offset].value_ !=
              (find_pivot ? operation.pivot_ : operation.value_))
            continue;
          if (find_pivot) {
            pivot_rank = position;
            pivot_scratch.emplace(std::move(*scratch));
            pivot_page.emplace(std::move(*page));
            break;
          }
          if (++matches >= wanted) {
            auto appended = AppendPosition(position, &result);
            if (!appended.ok()) co_return appended;
            if (result.positions_.size() >= limit) break;
          }
        }
      }
    }
    if (!find_pivot) co_return result;
    if (!pivot_rank) {
      result.integer_ = -1;
      co_return result;
    }
  }
  // Incoming items are copied before page selection. Hold their independent
  // admission through the command, including the final mutation snapshots.
  GroupedScratchBudget incoming_budget;
  for (const auto value : operation.values_) {
    auto added = incoming_budget.AddBytes(value.size());
    if (!added.ok()) co_return added;
    added = incoming_budget.AddBytes(256);
    if (!added.ok()) co_return added;
  }
  const auto incoming_added = incoming_budget.AddBytes(operation.value_.size());
  if (!incoming_added.ok()) co_return incoming_added;
  auto incoming_scratch = incoming_budget.Reserve(4);
  if (!incoming_scratch.ok()) co_return incoming_scratch.status();
  std::uint64_t rank = 0;
  std::uint64_t erase_count = 0;
  std::vector<OrderedCollectionEntry> insertions;
  bool scan = false;
  switch (operation.kind_) {
    case ListOperationKind::kLength:
      co_return result;
    case ListOperationKind::kIndex: {
      const auto index = ListIndex(operation.first_, count);
      if (!index) co_return result;
      rank = *index;
      erase_count = 1;
      break;
    }
    case ListOperationKind::kRange: {
      const auto range = ListRange(operation.first_, operation.second_, count);
      rank = range.first;
      erase_count = range.second - range.first;
      if (erase_count == 0) co_return result;
      break;
    }
    case ListOperationKind::kPushLeft:
    case ListOperationKind::kPushLeftIfExists:
    case ListOperationKind::kPushRight:
    case ListOperationKind::kPushRightIfExists: {
      if (operation.values_.empty()) co_return result;
      const bool left = operation.kind_ == ListOperationKind::kPushLeft ||
                        operation.kind_ == ListOperationKind::kPushLeftIfExists;
      rank = left ? 0 : count;
      for (auto value : operation.values_) {
        if (value.size() > kMaxStringBytes) {
          co_return absl::OutOfRangeError(
              "List element exceeds storage limits");
        }
        insertions.push_back({.value_ = std::string(value)});
      }
      if (left) std::reverse(insertions.begin(), insertions.end());
      break;
    }
    case ListOperationKind::kPopLeft:
    case ListOperationKind::kPopRight:
      erase_count = std::min(count, operation.count_);
      if (erase_count == 0) co_return result;
      rank = operation.kind_ == ListOperationKind::kPopLeft
                 ? 0
                 : count - erase_count;
      break;
    case ListOperationKind::kSet: {
      const auto index = ListIndex(operation.first_, count);
      if (!index) co_return absl::OutOfRangeError("index out of range");
      if (operation.value_.size() > kMaxStringBytes) {
        co_return absl::OutOfRangeError("List element exceeds storage limits");
      }
      rank = *index;
      erase_count = 1;
      insertions.push_back({.value_ = std::string(operation.value_)});
      break;
    }
    case ListOperationKind::kInsertBefore:
    case ListOperationKind::kInsertAfter:
      if (operation.value_.size() > kMaxStringBytes)
        co_return absl::OutOfRangeError("List element exceeds storage limits");
      rank = *pivot_rank + (operation.kind_ == ListOperationKind::kInsertAfter);
      insertions.push_back({.value_ = std::string(operation.value_)});
      result.integer_ = count + 1;
      break;
    case ListOperationKind::kRemove:
    case ListOperationKind::kTrim:
    case ListOperationKind::kMoveWithin:
      scan = true;
      erase_count = count;
      break;
    case ListOperationKind::kPosition:
      co_return absl::InternalError("List position search was not dispatched");
  }

  const auto first = directory.FindRank(std::min(rank, count - 1));
  const auto last =
      erase_count == 0 ? first : directory.FindRank(rank + erase_count - 1);
  std::size_t begin_page = first->group_index_;
  std::size_t end_page = last->group_index_ + 1;
  if (!read_only) {
    // Tail insertion retains the old tail's identity even when it splits, so
    // its predecessor cannot change. A pop that leaves its one touched page
    // nonempty also preserves both links. Avoid reading/decoding neighbours
    // in these cases; page retirement still needs their complete snapshots.
    const bool append = rank == count && erase_count == 0;
    const bool partial_pop =
        (operation.kind_ == ListOperationKind::kPopLeft ||
         operation.kind_ == ListOperationKind::kPopRight) &&
        begin_page + 1 == end_page &&
        erase_count < directory.groups()[begin_page].item_count_;
    // A nonempty one-page splice retains its first page id, including a
    // split. Only its successor can acquire a different previous link.
    const bool retains_first =
        begin_page + 1 == end_page &&
        (!insertions.empty() ||
         erase_count < directory.groups()[begin_page].item_count_);
    bool fits = false;
    if (begin_page + 1 == end_page && erase_count == 0 &&
        end_page != directory.groups().size()) {
      std::uint64_t bytes = directory.groups()[begin_page].encoded_bytes_;
      fits = bytes <= kCollectionGroupTargetBytes;
      for (const auto& entry : insertions) {
        const auto extra = OrderedEntryOverhead(OrderedCollectionKind::kList) +
                           entry.value_.size();
        if (!fits || extra > kCollectionGroupTargetBytes - bytes) {
          fits = false;
          break;
        }
        bytes += extra;
      }
    }
    if (!append && !partial_pop && !retains_first && begin_page != 0)
      --begin_page;
    if (!partial_pop && !fits && end_page != directory.groups().size())
      ++end_page;
  }
  GroupedScratchBudget page_budget;
  for (std::size_t i = begin_page; i < end_page; ++i) {
    const GroupedRecordId id{directory.groups()[i].id_, 0};
    const auto* entry = object->FindGroup(id);
    if (entry == nullptr)
      co_return absl::DataLossError("missing List scratch page");
    const auto added = page_budget.AddGroup(*entry, object->ExtentsFor(id));
    if (!added.ok()) co_return added;
  }
  // Reads own each requested value once: page blocks or strings move into
  // the reply. The per-entry allowance covers slices/string headers; physical
  // read buffers have independent accounting, including oversized pages.
  // No mutation/encoding copies are needed, even with a wave in flight.
  auto page_scratch = page_budget.Reserve(read_only ? 1 : 4);
  if (!page_scratch.ok()) co_return page_scratch.status();
  auto retain_output = [&]() -> absl::Status {
    std::size_t bytes = result.values_.capacity() * sizeof(std::string);
    const auto* blocks = &result.values_;
    if (result.packed_values_) {
      const auto& packed = *result.packed_values_;
      bytes = sizeof(PackedValues) +
              packed.values_.capacity() * sizeof(PackedValues::Slice) +
              packed.blocks_.capacity() * sizeof(std::string);
      blocks = &packed.blocks_;
    }
    for (const auto& value : *blocks) {
      if (value.capacity() >= std::numeric_limits<std::size_t>::max() - bytes)
        return absl::ResourceExhaustedError("List reply size overflow");
      bytes += value.capacity() + 1;
    }
    if (bytes > page_scratch->bytes())
      return absl::ResourceExhaustedError("List reply exceeds admission");
    // Keep the scratch reservation through publication too. A write reply
    // takes its retained charge before mutation; handing it off afterward
    // must not introduce a new failure after the root is already visible.
    result.retained_charge_.Account(CurrentMemoryAccountingShard(), bytes);
    return absl::OkStatus();
  };
  if (read_only) {
    using PageValues = ListResult;
    const bool packed_output = operation.kind_ == ListOperationKind::kRange &&
                               operation.packed_output_;
    if (packed_output) {
      result.packed_values_ = std::make_unique<PackedValues>();
      result.packed_values_->blocks_.resize(end_page - begin_page);
      result.packed_values_->values_.resize(erase_count);
    }
    auto merge_packed = [&](std::size_t ordinal, std::size_t output,
                            std::size_t count,
                            ListResult& page) -> absl::Status {
      if (!page.packed_values_ || page.value_count() != count ||
          page.packed_values_->blocks_.size() != 1)
        return absl::DataLossError("List packed range page count mismatch");
      auto& packed = *result.packed_values_;
      packed.blocks_[ordinal] = std::move(page.packed_values_->blocks_[0]);
      for (std::size_t j = 0; j < count; ++j) {
        auto slice = page.packed_values_->values_[j];
        slice.block_ = ordinal;
        packed.values_[output + j] = slice;
      }
      return absl::OkStatus();
    };
    const auto groups = directory.groups();
    auto plan = GroupReadPlan::TryCreate(worker_count_, end_page - begin_page);
    if (plan) {
      for (std::size_t i = begin_page; i < end_page; ++i) {
        const auto* entry = object->FindGroup({groups[i].id_, 0});
        // This hint only fills initial owner buckets. The loader refreshes the
        // location and takes the actual owner's permit on every GC retry.
        auto owner = BlockOwner(entry->block_id());
        if (owner >= worker_count_) owner = store.worker_->id();
        plan->Add(owner, i - begin_page);
      }
      // The required aggregate budget already covers every selected payload
      // and both vectors' string headers. Extra loader frames and scheduling
      // metadata are optional; scarce headroom retains the serial read path.
      if (!plan->ReserveWindow<PageValues>(4096)) plan.reset();
    }
    auto population_changed = [&] {
      return EffectiveRecordDbEpoch(partition, db_id) !=
                 object->version().db_epoch_ ||
             partition.replication_epoch_ !=
                 object->version().replication_epoch_ ||
             partition.grouped_generations_[db_id] !=
                 object->version().index_generation_;
    };
    absl::Status read_status;
    if (!plan) {
      // A single page, including LINDEX, needs no task window or reply copy.
      std::uint64_t remaining = erase_count;
      std::size_t offset = first->offset_;
      if (!packed_output && end_page - begin_page > 1)
        result.values_.reserve(erase_count);
      for (std::size_t i = begin_page; i < end_page; ++i) {
        const auto take =
            std::min<std::uint64_t>(remaining, groups[i].item_count_ - offset);
        auto values = co_await LoadOrderedListRange(
            store, partition, db_id, key, digest, object, groups[i].id_, offset,
            take, nullptr, packed_output, operation.diagnostics_);
        if (!values.ok()) {
          read_status = values.status();
          break;
        }
        if (packed_output) {
          read_status = merge_packed(i - begin_page, erase_count - remaining,
                                     take, *values);
          if (!read_status.ok()) break;
        } else if (end_page - begin_page == 1) {
          result.values_ = std::move(values->values_);
        } else {
          for (auto& value : values->values_)
            result.values_.push_back(std::move(value));
        }
        remaining -= take;
        offset = 0;
      }
    } else {
      struct PageRange {
        std::size_t first_;
        std::size_t count_;
        std::size_t output_;
      };
      auto page_range = [&](std::size_t ordinal) {
        const auto i = begin_page + ordinal;
        const auto page_rank = directory.CountBefore(i);
        const auto begin = std::max(rank, page_rank);
        const auto end =
            std::min(rank + erase_count, page_rank + groups[i].item_count_);
        return PageRange{static_cast<std::size_t>(begin - page_rank),
                         static_cast<std::size_t>(end - begin),
                         static_cast<std::size_t>(begin - rank)};
      };
      // Owner buckets and completion order do not follow rank order. Fill
      // preassigned reply slots after each join without retaining another
      // complete vector of decoded pages. The window dies before the output,
      // routing view and admission borrowed by its children.
      if (!packed_output) result.values_.resize(erase_count);
      GroupReadWindow<PageValues> window(store.worker_, worker_count_,
                                         plan->width());
      while (!plan->empty()) {
        for (unsigned owner = 0; owner < plan->owner_count(); ++owner) {
          for (std::size_t n = 0; n < GroupReadLimiter::kWidth; ++n) {
            const auto ordinal = plan->Pop(owner);
            if (!ordinal) break;
            // Exercise failure after a child starts without recovering from
            // a C++ allocation exception, which remains fatal by policy.
            if (window.size() == 1 &&
                LAVIK_FAULT_MATCHES("LAVIK_FAIL_LIST_READ_BATCH_START_KEY",
                                    key)) {
              read_status =
                  MemoryLimitError("OOM grouped List read batch admission");
              break;
            }
            const auto range = page_range(*ordinal);
            window.Add(LoadOrderedListRange(
                           store, partition, db_id, key, digest, object,
                           groups[begin_page + *ordinal].id_, range.first_,
                           range.count_, window.limiter(), packed_output,
                           operation.diagnostics_),
                       *ordinal);
          }
          if (!read_status.ok()) break;
        }
        co_await window.Join();
        // The join adds a scheduling boundary after the last loader's
        // checks. A flush/population replacement can run in that gap even
        // when every child returned a successfully decoded old page.
        if (population_changed()) co_return ListResult{};
        const auto readable = object->ReadStatus();
        if (!readable.ok()) co_return readable;
        const auto completed = window.Collect(
            [&](std::size_t ordinal, PageValues&& values) -> absl::Status {
              const auto range = page_range(ordinal);
              if (packed_output)
                return merge_packed(ordinal, range.output_, range.count_,
                                    values);
              if (values.values_.size() != range.count_)
                return absl::DataLossError("List range page count mismatch");
              for (std::size_t j = 0; j < values.values_.size(); ++j)
                result.values_[range.output_ + j] =
                    std::move(values.values_[j]);
              return absl::OkStatus();
            });
        if (read_status.ok()) read_status = completed;
        if (!read_status.ok()) break;
      }
    }
    if (!read_status.ok()) {
      if (population_changed()) co_return ListResult{};
      co_return read_status;
    }
    const auto retained = retain_output();
    if (!retained.ok()) co_return retained;
    co_return result;
  }
  std::vector<LoadedOrderedGroup> loaded;
  loaded.reserve(end_page - begin_page);
  std::optional<LoadedOrderedGroup> set_page;
  if (operation.kind_ == ListOperationKind::kSet) {
    if (prepared != nullptr) co_await bycorf::Yield(*store.worker_);
    auto page = co_await LoadOrderedGroupSnapshot(
        store, partition, db_id, key, digest, object,
        directory.groups()[first->group_index_].id_, false, nullptr,
        SortedSetMemberValidation::kVerifyUnique, false,
        operation.diagnostics_);
    if (!page.ok()) co_return page.status();
    if (first->offset_ >= page->snapshot_.entries_.size())
      co_return absl::DataLossError("List replacement rank exceeds page");
    const auto old_size =
        page->snapshot_.entries_[first->offset_].value_.size();
    const auto bytes = directory.groups()[first->group_index_].encoded_bytes_;
    // Equal-sized oversized items keep the planner's existing fast path.
    // Other replacements need a successor only if the page actually splits.
    if (old_size == operation.value_.size() ||
        bytes - old_size + operation.value_.size() <=
            kCollectionGroupTargetBytes ||
        page->snapshot_.entries_.size() == 1) {
      begin_page = first->group_index_;
      end_page = begin_page + 1;
    }
    set_page.emplace(std::move(*page));
  }
  for (std::size_t i = begin_page; i < end_page; ++i) {
    if (set_page && i == first->group_index_) {
      loaded.push_back(std::move(*set_page));
      continue;
    }
    if (pivot_page && pivot_page->snapshot_.id_ == directory.groups()[i].id_) {
      loaded.push_back(std::move(*pivot_page));
      pivot_page.reset();
      continue;
    }
    if (prepared != nullptr) co_await bycorf::Yield(*store.worker_);
    auto page = co_await LoadOrderedGroupSnapshot(
        store, partition, db_id, key, digest, object, directory.groups()[i].id_,
        false, nullptr, SortedSetMemberValidation::kVerifyUnique, false,
        operation.diagnostics_);
    if (!page.ok()) co_return page.status();
    loaded.push_back(std::move(*page));
  }
  // The mutation's page reservation now covers reused payloads too. A pivot
  // at the preceding page's end may lie outside the actual insertion page.
  pivot_page.reset();
  pivot_scratch.reset();
  if (operation.kind_ == ListOperationKind::kPopLeft ||
      operation.kind_ == ListOperationKind::kPopRight) {
    std::uint64_t remaining = erase_count;
    std::uint64_t offset = first->offset_;
    for (std::size_t i = first->group_index_;
         remaining != 0 && i <= last->group_index_; ++i) {
      const auto& entries = loaded[i - begin_page].snapshot_.entries_;
      for (; remaining != 0 && offset < entries.size(); ++offset, --remaining) {
        result.values_.push_back(entries[offset].value_);
      }
      offset = 0;
    }
    if (operation.kind_ == ListOperationKind::kPopRight) {
      std::reverse(result.values_.begin(), result.values_.end());
    }
    const auto retained = retain_output();
    if (!retained.ok()) co_return retained;
  }

  if (scan) {
    // Scanning commands inspect complete pages, but views borrow their item
    // strings. We copy only the actual replacement interval into the writer;
    // a search or no-op does not serialize or rewrite the collection.
    std::vector<std::string_view> before;
    before.reserve(count);
    for (const auto& page : loaded) {
      for (const auto& entry : page.snapshot_.entries_) {
        before.push_back(entry.value_);
      }
    }
    auto after = before;
    switch (operation.kind_) {
      case ListOperationKind::kRemove: {
        const auto limit = operation.first_ == 0
                               ? std::numeric_limits<std::uint64_t>::max()
                               : Magnitude(operation.first_);
        std::uint64_t removed = 0;
        if (operation.first_ >= 0) {
          auto end =
              std::remove_if(after.begin(), after.end(), [&](auto value) {
                if (value != operation.value_ || removed == limit) return false;
                ++removed;
                return true;
              });
          after.erase(end, after.end());
        } else {
          for (std::size_t i = after.size(); i != 0 && removed < limit;) {
            if (after[--i] == operation.value_) {
              after.erase(after.begin() + i);
              ++removed;
            }
          }
        }
        result.integer_ = removed;
        break;
      }
      case ListOperationKind::kTrim: {
        const auto range =
            ListRange(operation.first_, operation.second_, count);
        after = std::vector<std::string_view>(before.begin() + range.first,
                                              before.begin() + range.second);
        break;
      }
      case ListOperationKind::kMoveWithin: {
        const bool source_left = operation.first_ != 0;
        const bool destination_left = operation.second_ != 0;
        const auto moved = source_left ? after.front() : after.back();
        result.values_.emplace_back(moved);
        const auto retained = retain_output();
        if (!retained.ok()) co_return retained;
        if (source_left == destination_left || count == 1) co_return result;
        if (source_left)
          after.erase(after.begin());
        else
          after.pop_back();
        if (destination_left)
          after.insert(after.begin(), moved);
        else
          after.push_back(moved);
        break;
      }
      default:
        co_return absl::InternalError("invalid grouped List scan operation");
    }
    std::size_t common_prefix = 0;
    while (common_prefix < before.size() && common_prefix < after.size() &&
           before[common_prefix] == after[common_prefix])
      ++common_prefix;
    std::size_t common_suffix = 0;
    while (common_suffix < before.size() - common_prefix &&
           common_suffix < after.size() - common_prefix &&
           before[before.size() - common_suffix - 1] ==
               after[after.size() - common_suffix - 1])
      ++common_suffix;
    rank = common_prefix;
    erase_count = before.size() - common_prefix - common_suffix;
    for (std::size_t i = common_prefix; i < after.size() - common_suffix; ++i) {
      insertions.push_back({.value_ = std::string(after[i])});
    }
    if (erase_count == 0 && insertions.empty()) {
      if (operation.kind_ != ListOperationKind::kMoveWithin) co_return result;
      // Rotating equal strings still constitutes a List mutation for WATCH,
      // like the compact path. Force one complete page's identical
      // after-image instead of falsely classifying that operation as a no-op.
      rank = 0;
      erase_count = 1;
      insertions.push_back({.value_ = std::string(before.front())});
    }
  }
  auto plan = PlanOrderedCollectionSplice(directory, std::move(loaded), rank,
                                          erase_count, std::move(insertions));
  if (!plan.ok()) co_return plan.status();
  result.changed_ = plan->changed_;
  result.length_ = plan->root_.item_count_;
  if (!result.changed_) co_return result;
  if (prepared != nullptr) {
    prepared->pages_ = std::move(*page_scratch);
    prepared->inputs_ = std::move(*incoming_scratch);
    prepared->plan_ = std::move(*plan);
    co_return result;
  }
  const auto status = co_await CommitGroupedOrderedMutationLocked(
      store, partition, db_id, key, digest, object, std::move(*plan),
      object->version().root_.expire_at_ms_, tx, replication,
      mutation_precondition, nullptr, nullptr, operation.diagnostics_);
  if (!status.ok()) co_return status;
  co_return result;
}

}  // namespace lavik::storage
