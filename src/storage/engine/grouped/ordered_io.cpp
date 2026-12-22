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

#include <array>

#include "../impl.h"
#include "lavik/error_detail.h"
#include "lavik/storage/detail/grouped/scratch.h"
#include "read_window.h"

namespace lavik::storage {
namespace {

// Aligned bytes of one String run read. The default flush size and defrag's
// read chunk have the same bound: it limits how much one device command can
// put ahead of an unrelated small read.
constexpr std::size_t kStringRunBytes = 128 * 1024;
// Run bytes one request keeps in flight per physical block owner. Reads of
// single segments reach GroupReadLimiter::kWidth before this limit.
constexpr std::size_t kStringWaveBytes = 512 * 1024;
// Only a value's last segment can be shorter than kStringGroupBytes. Each full
// one also has a header, so a run holds fewer than this many full segments.
constexpr std::size_t kMaxStringRunSegments =
    kStringRunBytes / kStringGroupBytes;

// Reconciles a checked page with the directory the parent retained, then
// copies its bytes. Callers have verified the record, its CRC if present, and
// the page envelope behind `route`.
absl::StatusOr<std::size_t> CopyStringSegment(std::string_view payload,
                                              const OrderedGroupEntry& route,
                                              const OrderedGroupEntry& metadata,
                                              std::span<std::byte> output) {
  const auto bytes = payload.substr(kOrderedGroupHeaderBytes);
  if (route.previous_ != metadata.previous_ || route.next_ != metadata.next_ ||
      bytes.size() != metadata.item_count_)
    return absl::DataLossError("ordered page links disagree with directory");
  const std::size_t offset = (metadata.id_ - 1) * kStringGroupBytes;
  if (offset > output.size() || bytes.size() > output.size() - offset)
    return absl::DataLossError("grouped String aggregate mismatch");
  std::memcpy(output.data() + offset, bytes.data(), bytes.size());
  return bytes.size();
}

// Concurrent pages never write into a shared command trace. This temporary
// sidecar exists only for timed reads and is bounded by the existing read
// window. Its physical reads may hop workers; merge only after returning to
// this key owner, without changing the parent's routing or clock anchor.
class PageReadTrace {
 public:
  PageReadTrace(ReadLatencyTrace* parent, OnlineLatencyTrace* diagnostics)
      : parent_(parent),
        observer_(diagnostics ? diagnostics
                              : (parent ? parent->diagnostics_ : nullptr)),
        detail_(parent || observer_ ? std::make_unique<ReadLatencyTrace>()
                                    : nullptr) {
    if (detail_) [[unlikely]]
      detail_->diagnostics_ = observer_;
  }
  PageReadTrace(const PageReadTrace&) = delete;
  PageReadTrace& operator=(const PageReadTrace&) = delete;
  ~PageReadTrace() {
    // Online intervals already reached the root; merge standalone observers
    // only.
    if (!parent_ || observer_) [[likely]]
      return;
    parent_->buffer_timing_.Merge(detail_->buffer_timing_);
    parent_->io_timing_.Merge(detail_->io_timing_);
    parent_->flight_wait_timing_.Merge(detail_->flight_wait_timing_);
    parent_->disk_read_ |= detail_->disk_read_ ||
                           detail_->io_timing_.count != 0 ||
                           detail_->flight_wait_timing_.count != 0;
    parent_->io_submit_ns_ = parent_->io_timing_.first_ns;
    parent_->io_complete_ns_ = parent_->io_timing_.last_ns;
  }

  OnlineLatencyTrace* observer() const noexcept { return observer_; }
  ReadLatencyTrace* get() const noexcept { return detail_.get(); }

 private:
  ReadLatencyTrace* parent_;
  OnlineLatencyTrace* observer_;
  std::unique_ptr<ReadLatencyTrace> detail_;
};

}  // namespace

absl::StatusOr<GroupedObject::Handle> StorageEngine::Impl::RefreshOrderedView(
    WorkerStore::PartitionStore& partition, std::uint8_t db_id,
    std::string_view key, const Digest& digest, const GroupedObject& object,
    const RecordIndex::Entry* entry) const {
  const auto& original = object.version();
  if (entry == nullptr || !entry->value_.grouped() ||
      entry->value_.mutation_sequence_ != original.root_.mutation_sequence_) {
    return absl::NotFoundError("ordered root changed during read");
  }
  auto current = partition.grouped_objects_[db_id].Lookup(
      digest, key,
      GroupedObjectVersion{.root_ = MaterializeIndexLocation(*entry),
                           .db_epoch_ = original.db_epoch_,
                           .replication_epoch_ = original.replication_epoch_,
                           .index_generation_ = original.index_generation_});
  if (!current.ok()) return current.status();
  if (*current == nullptr || !(*current)->is_ordered() ||
      (*current)->ordered_directory().root() !=
          object.ordered_directory().root()) {
    return absl::NotFoundError("ordered logical version changed");
  }
  return current;
}

absl::StatusOr<const OrderedGroupEntry*> StorageEngine::Impl::CheckOrderedPage(
    const GroupedObject& object, std::uint64_t page_id,
    const RecordLocation& location, std::string_view payload) {
  const auto envelope = DecodeOrderedGroupMetadata(payload, payload.size());
  if (!envelope.ok()) return envelope.status();
  // The external page admission uses the captured count; validate it
  // before decoding can reserve storage from untrusted payload metadata.
  const auto& root = object.ordered_directory().root();
  const auto* route = object.ordered_directory().Find(page_id);
  if (envelope->kind_ != root.kind_ ||
      envelope->incarnation_ != root.incarnation_ || envelope->id_ != page_id ||
      envelope->retired_ || envelope->item_count_ != location.logical_size_ ||
      route == nullptr || envelope->previous_ != route->previous_ ||
      envelope->next_ != route->next_) {
    return absl::DataLossError("ordered page physical identity mismatch");
  }
  return route;
}

template <typename Result, typename Decode>
Task<absl::StatusOr<Result>> StorageEngine::Impl::LoadOrderedGroup(
    WorkerStore& store, WorkerStore::PartitionStore& partition,
    std::uint8_t db_id, std::string_view key, const Digest& digest,
    GroupedObject::Handle object, std::uint64_t page_id, bool pinned,
    Decode decode, GroupReadLimiter* limiter, ReadLatencyTrace* trace,
    bool group_locked, OnlineLatencyTrace* diagnostics) {
  if (object == nullptr || !object->is_ordered()) {
    co_return absl::DataLossError("missing ordered collection view");
  }
  const PageReadTrace detail(trace, diagnostics);
  const auto original = object->version();
  const GroupedRecordId id{page_id, 0};
  for (;;) {
    const auto readable = object->ReadStatus();
    if (!readable.ok()) co_return readable;
    if (EffectiveRecordDbEpoch(partition, db_id) != original.db_epoch_ ||
        partition.replication_epoch_ != original.replication_epoch_ ||
        partition.grouped_generations_[db_id] != original.index_generation_) {
      co_return absl::NotFoundError("ordered population changed before read");
    }
    const RecordIndexValue* entry = nullptr;
    if (group_locked) {
      auto refreshed =
          RefreshLockedGroup(partition, db_id, key, object, id, &entry);
      if (!refreshed.ok()) co_return refreshed.status();
      object = std::move(*refreshed);
    } else if (!pinned) {
      auto resolved = co_await FindVerifiedEntry(
          store, partition.indexes_[db_id], digest, key, original.root_);
      if (!resolved.ok()) co_return resolved.status();
      auto refreshed =
          RefreshOrderedView(partition, db_id, key, digest, *object, *resolved);
      if (!refreshed.ok()) co_return refreshed.status();
      object = std::move(*refreshed);
    }
    if (!group_locked) entry = object->FindGroup(id);
    if (entry == nullptr) co_return absl::DataLossError("missing ordered page");
    // A retained side view owns metadata, not allocation lifetime. Capture the
    // current physical epoch before suspending, and retry a GC move only while
    // the logical root is unchanged. Historical snapshots instead own pins.
    const auto location = MaterializeIndexLocation(*entry);
    // Inline records carry their full layout; only external pages need the
    // separate manifest lookup and ownership across suspension.
    const auto extents =
        location.external() ? object->ExtentsFor(id) : ExtentManifest{};
    GroupReadLimiter::Permit permit;
    if (limiter != nullptr) {
      if (location.block_owner() >= worker_count_)
        co_return absl::DataLossError("ordered page has no physical owner");
      permit = co_await limiter->Acquire(location.block_owner());
    }
    // The read lease must be released before handing this owner's permit to
    // another child. Completed children retain owned results, not read leases.
    // Only the concrete group's physical record joins on its block owner.
    // The root may publish unrelated groups while this record is unchanged;
    // every caller retains its own locks, view and post-I/O envelope checks.
    // Mutation planners also consume these immutable snapshots, then edit
    // owned outputs; sharing never grants mutable access to the DMA payload.
    absl::StatusOr<LoadedValue> loaded;
    if (location.external()) {
      loaded = co_await LoadExternalValueLocal(store, location, extents, true,
                                               detail.get());
    } else if (location.block_owner() == store.worker_->id()) {
      loaded = co_await LoadValueLocal(
          store, db_id, key, location, original.replication_epoch_,
          original.db_epoch_, /*coalesce=*/true, detail.get());
    } else {
      const unsigned owner = location.block_owner();
      // The caller keeps key alive across this awaited hop. Borrowing it avoids
      // copying a multi-megabyte parent once for every small ordered page.
      loaded = co_await bycorf::SubmitTaskTo(
          owner,
          [this, owner, db_id, key, location, detail = detail.get(),
           epoch = original.replication_epoch_,
           db_epoch =
               original.db_epoch_]() -> Task<absl::StatusOr<LoadedValue>> {
            co_return co_await LoadValueLocal(*stores_[owner], db_id, key,
                                              location, epoch, db_epoch,
                                              /*coalesce=*/true, detail);
          });
    }
    if (EffectiveRecordDbEpoch(partition, db_id) != original.db_epoch_ ||
        partition.replication_epoch_ != original.replication_epoch_ ||
        partition.grouped_generations_[db_id] != original.index_generation_) {
      co_return absl::NotFoundError("ordered population changed during read");
    }
    const auto after_io = object->ReadStatus();
    if (!after_io.ok()) co_return after_io;
    if (loaded.ok()) {
      TraceSpanScope decode_scope(detail.observer(), TraceStage::kDecode);
      const auto bytes = loaded->value();
      const std::string_view payload(
          reinterpret_cast<const char*>(bytes.data()), bytes.size());
      const auto route = CheckOrderedPage(*object, page_id, location, payload);
      if (!route.ok()) co_return route.status();
      co_return decode(payload, location.mutation_sequence_, **route,
                       std::move(*loaded));
    }
    if (pinned || !absl::IsAborted(loaded.status())) co_return loaded.status();
    // The next iteration refreshes the view before materializing an entry.
    // A persistent IO abort without relocation is corruption, not a spin.
    const auto current =
        partition.grouped_objects_[db_id].CurrentForMutation(key);
    const auto* moved = current == nullptr ? nullptr : current->FindGroup(id);
    if (moved == nullptr ||
        MaterializeIndexLocation(*moved).SamePhysicalRecord(location)) {
      co_return absl::DataLossError(loaded.status().message());
    }
  }
}

Task<absl::StatusOr<LoadedOrderedGroup>>
StorageEngine::Impl::LoadOrderedGroupSnapshot(
    WorkerStore& store, WorkerStore::PartitionStore& partition,
    std::uint8_t db_id, std::string_view key, const Digest& digest,
    GroupedObject::Handle object, std::uint64_t page_id, bool pinned,
    GroupReadLimiter* limiter, SortedSetMemberValidation validation,
    bool group_locked, OnlineLatencyTrace* diagnostics) {
  return LoadOrderedGroup<LoadedOrderedGroup>(
      store, partition, db_id, key, digest, std::move(object), page_id, pinned,
      [validation](std::string_view payload, std::uint64_t sequence,
                   const OrderedGroupEntry& route,
                   LoadedValue&&) -> absl::StatusOr<LoadedOrderedGroup> {
        auto decoded = DecodeOrderedGroup(payload, validation);
        if (!decoded.ok()) return decoded.status();
        if (decoded->kind_ == OrderedCollectionKind::kSortedSet) {
          if (decoded->entries_.front().score_ != route.min_score_ ||
              decoded->entries_.back().score_ != route.max_score_)
            return absl::DataLossError("ordered page score bounds mismatch");
        }
        return LoadedOrderedGroup{.sequence_ = sequence,
                                  .snapshot_ = std::move(*decoded)};
      },
      limiter, nullptr, group_locked, diagnostics);
}

Task<absl::StatusOr<LoadedOrderedGroup>>
StorageEngine::Impl::LoadEncodedSortedSetGroupSnapshot(
    WorkerStore& store, WorkerStore::PartitionStore& partition,
    std::uint8_t db_id, std::string_view key, const Digest& digest,
    GroupedObject::Handle object, std::uint64_t page_id,
    GroupReadLimiter* limiter, bool group_locked,
    OnlineLatencyTrace* diagnostics) {
  return LoadOrderedGroup<LoadedOrderedGroup>(
      store, partition, db_id, key, digest, std::move(object), page_id, false,
      [](std::string_view payload, std::uint64_t sequence,
         const OrderedGroupEntry& route,
         LoadedValue&&) -> absl::StatusOr<LoadedOrderedGroup> {
        auto decoded = DecodeEncodedSortedSetGroup(payload);
        if (!decoded.ok()) return decoded.status();
        const auto entries = decoded->encoded_sorted_set_->entries();
        if (entries.front().score_ != route.min_score_ ||
            entries.back().score_ != route.max_score_)
          return absl::DataLossError("ordered page score bounds mismatch");
        return LoadedOrderedGroup{.sequence_ = sequence,
                                  .snapshot_ = std::move(*decoded)};
      },
      limiter, nullptr, group_locked, diagnostics);
}

Task<absl::StatusOr<ListResult>> StorageEngine::Impl::LoadOrderedListRange(
    WorkerStore& store, WorkerStore::PartitionStore& partition,
    std::uint8_t db_id, std::string_view key, const Digest& digest,
    GroupedObject::Handle object, std::uint64_t page_id, std::size_t first,
    std::size_t count, GroupReadLimiter* limiter, bool packed_output,
    OnlineLatencyTrace* diagnostics) {
  return LoadOrderedGroup<ListResult>(
      store, partition, db_id, key, digest, std::move(object), page_id, false,
      [first, count, packed_output](
          std::string_view payload, std::uint64_t, const OrderedGroupEntry&,
          LoadedValue&&) -> absl::StatusOr<ListResult> {
        // The parent holds aggregate scratch until every child is joined.
        // Pages own no charge: only the final result retains the admitted
        // bytes, after this loader has released its physical read lease.
        ListResult result;
        if (packed_output) {
          auto decoded = DecodePackedOrderedListRange(payload, first, count);
          if (!decoded.ok()) return decoded.status();
          result.packed_values_ =
              std::make_unique<PackedValues>(std::move(*decoded));
        } else {
          auto decoded = DecodeOrderedListRange(payload, first, count);
          if (!decoded.ok()) return decoded.status();
          result.values_ = std::move(*decoded);
        }
        return result;
      },
      limiter, nullptr, false, diagnostics);
}

Task<absl::StatusOr<StorageEngine::Impl::LoadedSortedSetPage>>
StorageEngine::Impl::LoadSortedSetPage(
    WorkerStore& store, WorkerStore::PartitionStore& partition,
    std::uint8_t db_id, std::string_view key, const Digest& digest,
    GroupedObject::Handle object, std::uint64_t page_id,
    SortedSetMemberValidation validation, SortedSetPageReadMode mode,
    bool group_locked, OnlineLatencyTrace* diagnostics) {
  return LoadOrderedGroup<LoadedSortedSetPage>(
      store, partition, db_id, key, digest, std::move(object), page_id, false,
      [validation, mode](
          std::string_view payload, std::uint64_t,
          const OrderedGroupEntry& route,
          LoadedValue&& loaded) -> absl::StatusOr<LoadedSortedSetPage> {
        if (mode == SortedSetPageReadMode::kIndexedProjection &&
            validation == SortedSetMemberValidation::kTrustStored) {
          auto metadata = DecodeOrderedGroupMetadata(payload, payload.size());
          if (!metadata.ok()) return metadata.status();
          if (metadata->version_ == 2) {
            auto reader = IndexedOrderedReader::Open(
                metadata->kind_, payload.substr(kOrderedGroupHeaderBytes),
                metadata->item_count_);
            if (!reader.ok()) return reader.status();
            const auto first = reader->Score(0),
                       last = reader->Score(reader->size() - 1);
            if (!first.ok()) return first.status();
            if (!last.ok()) return last.status();
            if (*first != route.min_score_ || *last != route.max_score_)
              return absl::DataLossError("ordered page score bounds mismatch");
            return LoadedSortedSetPage{std::move(loaded), {}, *reader};
          }
        }
        auto entries = DecodeSortedSetGroupViews(payload, validation);
        if (!entries.ok()) return entries.status();
        if (entries->front().score_ != route.min_score_ ||
            entries->back().score_ != route.max_score_)
          return absl::DataLossError("ordered page score bounds mismatch");
        return LoadedSortedSetPage{std::move(loaded), std::move(*entries),
                                   std::nullopt};
      },
      nullptr, nullptr, group_locked, diagnostics);
}

absl::StatusOr<PackedSortedSetValues> StorageEngine::Impl::PackSortedSetPage(
    std::span<const OrderedCollectionEntryView> entries) {
  std::size_t bytes = 0;
  for (const auto& entry : entries) {
    if (entry.value_.size() > SIZE_MAX - bytes)
      return absl::ResourceExhaustedError("Sorted Set page size overflow");
    bytes += entry.value_.size();
  }
  PackedSortedSetValues result;
  result.members_.blocks_.emplace_back(bytes, '\0');
  result.members_.values_.reserve(entries.size());
  result.scores_.reserve(entries.size());
  auto& block = result.members_.blocks_.front();
  std::size_t offset = 0;
  for (const auto& entry : entries) {
    result.members_.values_.push_back({0, offset, entry.value_.size()});
    if (!entry.value_.empty())
      std::memcpy(block.data() + offset, entry.value_.data(),
                  entry.value_.size());
    offset += entry.value_.size();
    result.scores_.push_back(entry.score_);
  }
  return result;
}

Task<absl::StatusOr<PackedSortedSetValues>>
StorageEngine::Impl::LoadPackedSortedSetPage(
    WorkerStore& store, WorkerStore::PartitionStore& partition,
    std::uint8_t db_id, std::string_view key, const Digest& digest,
    GroupedObject::Handle object, std::uint64_t page_id,
    GroupReadLimiter* limiter, bool group_locked,
    OnlineLatencyTrace* diagnostics) {
  return LoadOrderedGroup<PackedSortedSetValues>(
      store, partition, db_id, key, digest, std::move(object), page_id, false,
      [](std::string_view payload, std::uint64_t,
         const OrderedGroupEntry& route,
         LoadedValue&&) -> absl::StatusOr<PackedSortedSetValues> {
        auto entries = DecodeSortedSetGroupViews(
            payload, SortedSetMemberValidation::kTrustStored);
        if (!entries.ok()) return entries.status();
        if (entries->front().score_ != route.min_score_ ||
            entries->back().score_ != route.max_score_)
          return absl::DataLossError("ordered page score bounds mismatch");
        return PackSortedSetPage(*entries);
      },
      limiter, nullptr, group_locked, diagnostics);
}

Task<absl::StatusOr<std::vector<OrderedCollectionEntry>>>
StorageEngine::Impl::LoadGroupedOrderedValue(
    WorkerStore& store, WorkerStore::PartitionStore& partition,
    std::uint8_t db_id, std::string_view key, const Digest& digest,
    GroupedObject::Handle object, bool pinned,
    OnlineLatencyTrace* diagnostics) {
  if (object == nullptr || !object->is_ordered()) {
    co_return absl::DataLossError("missing ordered collection view");
  }
  std::vector<OrderedCollectionEntry> result;
  std::uint64_t logical_size = 0;
  for (const auto& metadata : object->ordered_directory().groups()) {
    auto page = co_await LoadOrderedGroupSnapshot(
        store, partition, db_id, key, digest, object, metadata.id_, pinned,
        nullptr, SortedSetMemberValidation::kVerifyUnique, false, diagnostics);
    if (!page.ok()) co_return page.status();
    TraceSpanScope process(diagnostics, TraceStage::kValueProcess);
    if (page->snapshot_.previous_ != metadata.previous_ ||
        page->snapshot_.next_ != metadata.next_ ||
        OrderedGroupSize(page->snapshot_) != metadata.item_count_) {
      co_return absl::DataLossError(
          "ordered page links disagree with directory");
    }
    if (!result.empty()) {
      auto boundary = ValidateOrderedEntryBoundary(
          object->ordered_directory().root().kind_, result.back(),
          page->snapshot_.entries_.front());
      if (!boundary.ok()) co_return boundary;
    }
    logical_size += OrderedGroupSize(page->snapshot_);
    for (auto& entry : page->snapshot_.entries_) {
      result.push_back(std::move(entry));
    }
  }
  if (logical_size != object->ordered_directory().root().item_count_) {
    co_return absl::DataLossError("ordered collection aggregate mismatch");
  }
  co_return result;
}

std::size_t StorageEngine::Impl::StringRunEnd(const GroupedObject& object,
                                              std::size_t first) const {
  const auto groups = object.ordered_directory().groups();
  std::size_t end = first + 1;
  const auto* previous = object.FindGroup({groups[first].id_, 0});
  if (previous == nullptr || previous->external()) return end;
  // Blocks start on a direct I/O boundary, so offsets within the block align
  // exactly like the device offsets that the read uses.
  const std::size_t mask = direct_io_alignment_ - 1;
  const std::size_t begin = previous->record_offset() & ~mask;
  for (; end < groups.size() && end - first < kMaxStringRunSegments; ++end) {
    const auto* next = object.FindGroup({groups[end].id_, 0});
    const std::size_t previous_end =
        previous->record_offset() + previous->total_disk_bytes();
    // A flush pads its tail to a kDirectIoAlignment boundary, so a shorter gap
    // can be padding. Reading through it costs at most that much extra data.
    if (next == nullptr || next->external() ||
        next->block_id() != previous->block_id() ||
        next->record_offset() < previous_end ||
        next->record_offset() - previous_end >= kDirectIoAlignment)
      break;
    const std::size_t next_end =
        next->record_offset() + next->total_disk_bytes();
    if (((next_end + mask) & ~mask) - begin > kStringRunBytes) break;
    previous = next;
  }
  return end;
}

Task<absl::StatusOr<std::size_t>> StorageEngine::Impl::LoadStringSegment(
    const StringAssembly& assembly, std::size_t ordinal) {
  const auto groups = assembly.object_->ordered_directory().groups();
  const auto& metadata = groups[ordinal];
  return LoadOrderedGroup<std::size_t>(
      assembly.store_, assembly.partition_, assembly.db_id_, assembly.key_,
      assembly.digest_, assembly.object_, metadata.id_, assembly.pinned_,
      [&metadata, output = assembly.output_](
          std::string_view payload, std::uint64_t,
          const OrderedGroupEntry& route, LoadedValue&&) {
        return CopyStringSegment(payload, route, metadata, output);
      },
      assembly.limiter_, assembly.trace_);
}

Task<absl::StatusOr<std::size_t>> StorageEngine::Impl::LoadStringRun(
    const StringAssembly& assembly, std::size_t first, std::size_t count) {
  assert(count > 1 && count <= kMaxStringRunSegments);
  auto& store = assembly.store_;
  auto& partition = assembly.partition_;
  const auto db_id = assembly.db_id_;
  const auto key = assembly.key_;
  const auto groups = assembly.object_->ordered_directory().groups();
  const auto& original = assembly.object_->version();
  const auto population_changed = [&] {
    return EffectiveRecordDbEpoch(partition, db_id) != original.db_epoch_ ||
           partition.replication_epoch_ != original.replication_epoch_ ||
           partition.grouped_generations_[db_id] != original.index_generation_;
  };
  {
    const PageReadTrace detail(assembly.trace_, nullptr);
    auto object = assembly.object_;
    const auto readable = object->ReadStatus();
    if (!readable.ok()) co_return readable;
    if (population_changed())
      co_return absl::NotFoundError("ordered population changed before read");
    if (!assembly.pinned_) {
      auto resolved =
          co_await FindVerifiedEntry(store, partition.indexes_[db_id],
                                     assembly.digest_, key, original.root_);
      if (!resolved.ok()) co_return resolved.status();
      auto refreshed = RefreshOrderedView(partition, db_id, key,
                                          assembly.digest_, *object, *resolved);
      if (!refreshed.ok()) co_return refreshed.status();
      object = std::move(*refreshed);
    }
    // The parent planned from an older view, and any segment may have moved
    // since. Capture all locations before suspending again: the view does not
    // keep their blocks allocated.
    std::array<RecordLocation, kMaxStringRunSegments> records;
    const bool adjacent = StringRunEnd(*object, first) >= first + count;
    if (adjacent) {
      for (std::size_t i = 0; i < count; ++i)
        records[i] = MaterializeIndexLocation(
            *object->FindGroup({groups[first + i].id_, 0}));
    }
    const unsigned owner = adjacent ? records[0].block_owner() : worker_count_;
    if (owner < worker_count_) {
      // Declared before the run, whose buffer must be returned first.
      GroupReadLimiter::Permit permit;
      if (assembly.limiter_ != nullptr)
        permit = co_await assembly.limiter_->Acquire(owner);
      const auto& last = records[count - 1];
      absl::StatusOr<LoadedRecordRun> run;
      if (owner == store.worker_->id()) {
        run = co_await ReadRecordRunLocal(
            store, db_id, key, records[0], last, original.db_epoch_,
            original.replication_epoch_, detail.get());
      } else {
        run = co_await bycorf::SubmitTaskTo(
            owner,
            [this, owner, db_id, key, first = records[0], last,
             db_epoch = original.db_epoch_, epoch = original.replication_epoch_,
             detail = detail.get()]() -> Task<absl::StatusOr<LoadedRecordRun>> {
              co_return co_await ReadRecordRunLocal(*stores_[owner], db_id, key,
                                                    first, last, db_epoch,
                                                    epoch, detail);
            });
      }
      if (population_changed())
        co_return absl::NotFoundError("ordered population changed during read");
      const auto after_io = object->ReadStatus();
      if (!after_io.ok()) co_return after_io;
      if (absl::IsCancelled(run.status())) co_return run.status();
      const bool staged = run.ok() && !run->buffer_.valid();
      std::size_t copied = 0;
      std::size_t checked = 0;
      if (run.ok() && !staged) {
        TraceSpanScope decode_scope(detail.observer(), TraceStage::kDecode);
        const auto* data = run->buffer_.io_data() + run->headroom_;
        // One read proves nothing about any single record. Give each the same
        // checks as its own read would; bytes between them have no meaning.
        for (; checked < count; ++checked) {
          const auto& location = records[checked];
          const auto* bytes =
              data + (location.record_offset() - records[0].record_offset());
          RecordHeader record{};
          if (!CheckInlineRecord(bytes, location, db_id, key,
                                 original.db_epoch_,
                                 original.replication_epoch_, &record)
                   .ok())
            break;
          const std::span payload(bytes + record.header_bytes_,
                                  record.payload_bytes_);
          if (!ValidateRecordPayload(record, payload)) break;
          const auto& metadata = groups[first + checked];
          const std::string_view page(
              reinterpret_cast<const char*>(payload.data()), payload.size());
          const auto route =
              CheckOrderedPage(*object, metadata.id_, location, page);
          if (!route.ok()) break;
          const auto segment =
              CopyStringSegment(page, **route, metadata, assembly.output_);
          if (!segment.ok()) break;
          copied += *segment;
        }
      }
      if (checked == count) {
        ++store.string_run_reads_;
        co_return copied;
      }
      if (!staged) ++store.string_run_fallbacks_;
    } else {
      ++store.string_run_fallbacks_;
    }
    // Return the buffer and the permit here. The segment reads below acquire
    // their own, so runs still holding theirs could wait for each other.
  }
  // These reads follow relocations, copy staged records, may wait for buffers,
  // and report the exact error of a bad segment. They also overwrite whatever
  // a partly usable run already copied.
  std::size_t copied = 0;
  for (std::size_t i = first; i < first + count; ++i) {
    auto segment = co_await LoadStringSegment(assembly, i);
    if (!segment.ok()) co_return segment.status();
    copied += *segment;
  }
  co_return copied;
}

Task<absl::StatusOr<StorageEngine::Impl::LoadedValue>>
StorageEngine::Impl::LoadGroupedStringValue(
    WorkerStore& store, WorkerStore::PartitionStore& partition,
    std::uint8_t db_id, std::string_view key, const Digest& digest,
    GroupedObject::Handle object, bool pinned, ReadLatencyTrace* trace,
    PinnedString* resident_output) {
  const auto& directory = object->ordered_directory();
  const auto& root = directory.root();
  if (root.item_count_ == 0 || root.item_count_ > kMaxBitmapBytes ||
      root.item_count_ != object->version().root_.logical_size_ ||
      root.group_count_ !=
          (root.item_count_ + kStringGroupBytes - 1) / kStringGroupBytes ||
      root.first_group_ != 1 || root.last_group_ != root.group_count_ ||
      root.next_group_id_ != root.last_group_ + 1) {
    co_return absl::DataLossError("grouped String aggregate mismatch");
  }
  const auto size = static_cast<std::size_t>(root.item_count_);
  const auto& options = options_.buffers_;
  // The output is assembled by copying pages, so it needs no DMA allocation.
  // It must not hold a fixed slot while children wait for their read buffers.
  // Match AllocateReadOutputBuffer's capacity for scratch admission.
  const auto minimum_output = std::max(size, options.alignment_);
  constexpr auto limit = std::numeric_limits<std::uint32_t>::max();
  if (options.alignment_ == 0 || options.alignment_ > limit ||
      minimum_output > limit - (options.alignment_ - 1)) {
    co_return absl::ResourceExhaustedError(
        "grouped String output size overflow");
  }
  const auto aligned_output =
      (minimum_output + options.alignment_ - 1) & ~(options.alignment_ - 1);
  if (options.read_headroom_bytes_ > limit - aligned_output ||
      options.read_tailroom_bytes_ >
          limit - aligned_output - options.read_headroom_bytes_) {
    co_return absl::ResourceExhaustedError(
        "grouped String output size overflow");
  }
  const auto output_bytes = aligned_output + options.read_headroom_bytes_ +
                            options.read_tailroom_bytes_;
  std::size_t page_scratch = 0;
  const auto groups = directory.groups();
  std::size_t ordinal = 0;
  for (const auto& metadata : directory.groups()) {
    // Fixed segment positions let children copy into disjoint output slices,
    // independently of owner and completion order. Validate before launching.
    if (metadata.id_ != ordinal + 1 ||
        metadata.item_count_ !=
            std::min(kStringGroupBytes, size - ordinal * kStringGroupBytes))
      co_return absl::DataLossError("grouped String segment layout mismatch");
    ++ordinal;
    const GroupedRecordId id{metadata.id_, 0};
    const auto* entry = object->FindGroup(id);
    if (entry == nullptr)
      co_return absl::DataLossError("missing grouped materialization page");
    GroupedScratchBudget page;
    const auto status = page.AddGroup(*entry, object->ExtentsFor(id));
    if (!status.ok()) co_return status;
    page_scratch = std::max(page_scratch, page.bytes());
  }
  // The required admission preserves the serial reader's memory floor. Extra
  // window metadata and page scratch are optional: scarce headroom reduces
  // concurrency instead of rejecting a read that can still run serially.
  // No decoded segment strings or second whole-value image coexist here.
  GroupedScratchBudget budget;
  auto status = budget.AddBytes(
      resident_output ? 0 : AllocatorUsableSizeForRequest(output_bytes));
  if (!status.ok()) co_return status;
  status = budget.AddBytes(page_scratch);
  if (!status.ok()) co_return status;
  auto scratch = budget.Reserve(1);
  if (!scratch.ok()) co_return scratch.status();

  auto plan = GroupReadPlan::TryCreate(worker_count_, groups.size());
  if (plan) {
    std::size_t runs = 0;
    for (std::size_t i = 0; i < groups.size(); i = StringRunEnd(*object, i)) {
      const auto* entry = object->FindGroup({groups[i].id_, 0});
      // Retained metadata can predate relocation. Read only an atomic owner
      // hint here; each child refreshes before acquiring its actual permit.
      auto owner = BlockOwner(entry->block_id());
      if (owner >= worker_count_) owner = store.worker_->id();
      // A run is planned under its first segment.
      plan->Add(owner, i);
      ++runs;
    }
    // One run needs no window. Page scratch also covers a run's child: its
    // payload stays in the read arena.
    if (runs <= 1 || !plan->ReserveWindow<std::size_t>(page_scratch))
      plan.reset();
  }

  ReadBufferLease buffer;
  bycorf::FixedBuffer output;
  if (resident_output) {
    output = {.data_ = reinterpret_cast<std::byte*>(resident_output->data()),
              .size_ = resident_output->view().size()};
  } else {
    auto allocated = store.buffers_.AllocateReadOutputBuffer(minimum_output);
    if (!allocated.ok()) co_return allocated.status();
    buffer = std::move(*allocated);
    output = buffer.io_buffer();
  }
  if (output.size_ < size)
    co_return absl::ResourceExhaustedError("grouped output buffer too small");
  StringAssembly assembly{.store_ = store,
                          .partition_ = partition,
                          .db_id_ = db_id,
                          .pinned_ = pinned,
                          .key_ = key,
                          .digest_ = digest,
                          .object_ = object,
                          .output_ = std::span(output.data_, size),
                          .limiter_ = nullptr,
                          .trace_ = trace};
  // Destroy children before the assembly and everything it borrows. No child
  // is detached, including when shutdown destroys this parent.
  std::optional<GroupReadWindow<std::size_t>> window;
  if (plan) {
    window.emplace(store.worker_, worker_count_, plan->width());
    assembly.limiter_ = window->limiter();
  }
  // Both only build the lazy task; `end` comes from the same immutable view as
  // the plan. A lone segment has nothing to share a read with.
  auto read = [&](std::size_t first, std::size_t end) {
    return end - first == 1 ? LoadStringSegment(assembly, first)
                            : LoadStringRun(assembly, first, end - first);
  };
  std::size_t written = 0;
  if (!window) {
    for (std::size_t i = 0; i < groups.size();) {
      const auto end = StringRunEnd(*object, i);
      auto copied = co_await read(i, end);
      if (!copied.ok()) co_return copied.status();
      written += *copied;
      i = end;
    }
  } else {
    while (!plan->empty()) {
      absl::Status start_status;
      for (unsigned owner = 0; owner < plan->owner_count(); ++owner) {
        // Charge what a read can span at most: twice its segments' bytes,
        // which headers, padding and alignment never exceed, up to a full run.
        // Short runs then cannot leave fewer segments in flight than the
        // reader limit allows single ones.
        std::size_t wave_bytes = 0;
        for (std::size_t n = 0;
             n < GroupReadLimiter::kWidth &&
             wave_bytes + kStringRunBytes <= kStringWaveBytes;
             ++n) {
          const auto i = plan->Pop(owner);
          if (!i) break;
          // Exercise a partial start without recovering from C++ allocation
          // failure, which remains fatal by policy.
          if (window->size() == 1 &&
              LAVIK_FAULT_MATCHES("LAVIK_FAIL_STRING_READ_BATCH_START_KEY",
                                  key)) {
            start_status =
                MemoryLimitError("OOM grouped String read batch admission");
            break;
          }
          const auto end = StringRunEnd(*object, *i);
          wave_bytes +=
              std::min(kStringRunBytes, 2 * kStringGroupBytes * (end - *i));
          window->Add(read(*i, end), *i);
        }
        if (!start_status.ok()) break;
      }
      co_await window->Join();
      // Joining adds a scheduling gap after the last child's validation.
      // A population replacement in that gap invalidates even successful I/O.
      const auto& version = object->version();
      if (EffectiveRecordDbEpoch(partition, db_id) != version.db_epoch_ ||
          partition.replication_epoch_ != version.replication_epoch_ ||
          partition.grouped_generations_[db_id] != version.index_generation_)
        co_return absl::NotFoundError("ordered population changed during read");
      const auto readable = object->ReadStatus();
      if (!readable.ok()) co_return readable;
      const auto completed =
          window->Collect([&](std::size_t, std::size_t bytes) {
            written += bytes;
            return absl::OkStatus();
          });
      if (!start_status.ok()) co_return start_status;
      if (!completed.ok()) co_return completed;
    }
  }
  if (written != size)
    co_return absl::DataLossError("grouped String aggregate mismatch");
  if (resident_output)
    co_return LoadedValue{ReadResultBuffer::FromPin(PinSlot(resident_output)),
                          0, written};
  const auto offset =
      static_cast<std::size_t>(output.data_ - buffer.bytes().data());
  if (trace) [[unlikely]]
    trace->decode_done_ns_ = trace->NowNanos();
  co_return LoadedValue{std::move(buffer), offset, written};
}

}  // namespace lavik::storage
