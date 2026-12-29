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

#include "grouped/read_window.h"
#include "impl.h"
#include "lavik/error_detail.h"
#include "lavik/storage/detail/grouped/scratch.h"
#include "lavik/storage/detail/stream_records.h"

namespace lavik::storage {

namespace {

// An owner-local, admitted window of decoded pages. Child tasks borrow the
// source's key and pins, so every started task must finish before any error
// returns to its caller. The source is released on its owner after readers
// settle; shutdown reclaims this owned tree only after storage I/O quiesces.
class StreamPageWindow {
 public:
  static constexpr std::size_t kBytes = 512 * 1024;
  using Reads = GroupReadWindow<LoadedOrderedGroup>;
  using Read = Reads::Read;

  static std::size_t StorageBytes(unsigned owners, std::size_t size) {
    constexpr auto limit = std::numeric_limits<std::size_t>::max();
    if (size > limit / sizeof(std::optional<LoadedOrderedGroup>)) return limit;
    const auto pages = AllocatorUsableSizeForRequest(
        size * sizeof(std::optional<LoadedOrderedGroup>));
    const auto reads = Reads::StorageBytes(owners, size);
    const auto object = AllocatorUsableSizeForRequest(sizeof(StreamPageWindow));
    if (pages > limit - object || reads > limit - object - pages) return limit;
    return object + pages + reads;
  }

  StreamPageWindow(MemoryReservation admission, bycorf::Worker* worker,
                   unsigned owners, std::size_t size)
      : admission_(std::move(admission)),
        pages_(size),
        size_(size),
        reads_(worker, owners, size) {}

  void Start(std::size_t slot, Read read) {
    assert(slot < size_ && !pages_[slot]);
    reads_.Add(std::move(read), slot);
  }

  GroupReadLimiter* limiter() noexcept { return reads_.limiter(); }
  auto Join() { return reads_.Join(); }

  absl::Status Collect() {
    return reads_.Collect([&](std::size_t i, LoadedOrderedGroup&& page) {
      pages_[i].emplace(std::move(page));
      return absl::OkStatus();
    });
  }

  // The complete window becomes one logical output page. Its reservation
  // covers concurrent decoders, this metadata and the combined output vector.
  MemoryReservation admission_;
  std::vector<std::optional<LoadedOrderedGroup>> pages_;
  std::size_t size_;

 private:
  // Child frames and limiter waiters die before their output/admission.
  Reads reads_;
};

}  // namespace

Task<absl::StatusOr<TransferValue>>
StorageEngine::Impl::ReadValueForTransferLocked(
    std::uint8_t db_id, std::string_view key, const Digest& digest,
    std::optional<StreamRangeAccess> stream_range, std::uint64_t now_ms,
    OnlineLatencyTrace* diagnostics) {
  // Only the callback escapes this coroutine. Its shared owner pins the exact
  // source graph, so RENAME may delete the source on another shard while the
  // destination continues reading pages. It does not borrow an RDB session.
  struct Source {
    OnlineLatencyTrace* diagnostics_ = nullptr;
    RetainedMemoryCharge charge_;
    WorkerStore* store_ = nullptr;
    WorkerStore::PartitionStore* partition_ = nullptr;
    WorkerStore::PartitionStore::RdbSnapshotValue saved_;
    std::string key_;
    Digest digest_{};
    std::uint8_t db_id_ = 0;
    HashGroupMap<std::uint64_t>::const_iterator hash_cursor_;
    std::size_t cursor_ = 0;
    std::uint64_t emitted_ = 0;
    std::optional<StreamRangeAccess> range_;
    std::string first_, last_;
    std::size_t first_page_ = 0, end_page_ = 0;
    std::uint64_t range_count_ = 0;
    std::optional<LoadedOrderedGroup> probe_page_;
    std::optional<MemoryReservation> probe_reservation_;
    std::size_t probe_index_ = 0;

    // Resident maximum keys identify the candidate page. Unknown external
    // boundaries are learned lazily; only the candidate page needs a full
    // decode to locate the record within it.
    static Task<absl::StatusOr<std::pair<std::size_t, std::uint64_t>>> Bound(
        Impl* engine, Source& source, std::string_view key, bool upper) {
      const auto object = source.saved_.grouped_;
      const auto& directory = object->ordered_directory();
      const auto& groups = directory.groups();
      std::size_t lo = 0, hi = groups.size();
      auto load = [&](std::size_t index)
          -> Task<absl::StatusOr<const LoadedOrderedGroup*>> {
        if (source.probe_page_ && source.probe_index_ == index)
          co_return &*source.probe_page_;
        const GroupedRecordId id{groups[index].id_, 0};
        const auto* physical = object->FindGroup(id);
        if (!physical)
          co_return absl::DataLossError("missing Stream range page");
        GroupedScratchBudget budget;
        auto status = budget.AddGroup(*physical, object->ExtentsFor(id));
        if (!status.ok()) co_return status;
        auto admission = budget.Reserve(1);
        if (!admission.ok()) co_return admission.status();
        auto page = co_await engine->LoadOrderedGroupSnapshot(
            *source.store_, *source.partition_, source.db_id_, source.key_,
            source.digest_, object, id.prefix_, false, nullptr,
            SortedSetMemberValidation::kVerifyUnique, false,
            source.diagnostics_);
        if (!page.ok()) co_return page.status();
        auto max_key = StreamRecordKey(page->snapshot_.entries_.back().value_);
        if (!max_key.ok()) co_return max_key.status();
        auto remembered = directory.RememberPageMaxKey(index, *max_key);
        if (!remembered.ok()) co_return remembered;
        // Retain one admitted probe. Exact-ID ranges use the same page for
        // both bounds and the eventual reply.
        source.probe_page_.emplace(std::move(*page));
        source.probe_reservation_.emplace(std::move(*admission));
        source.probe_index_ = index;
        co_return &*source.probe_page_;
      };
      while (lo < hi) {
        const auto mid = lo + (hi - lo) / 2;
        auto less = upper ? groups[mid].max_key_.LessThanOrEqual(key)
                          : groups[mid].max_key_.LessThan(key);
        if (!less) {
          auto page = co_await load(mid);
          if (!page.ok()) co_return page.status();
          auto max_key =
              StreamRecordKey((*page)->snapshot_.entries_.back().value_);
          if (!max_key.ok()) co_return max_key.status();
          less = upper ? *max_key <= key : *max_key < key;
        }
        if (*less)
          lo = mid + 1;
        else
          hi = mid;
      }
      if (lo == groups.size())
        co_return std::pair{lo, directory.root().item_count_};
      auto page = co_await load(lo);
      if (!page.ok()) co_return page.status();
      std::size_t at = 0;
      for (const auto& entry : (*page)->snapshot_.entries_) {
        auto entry_key = StreamRecordKey(entry.value_);
        if (!entry_key.ok()) co_return entry_key.status();
        if (upper ? *entry_key > key : *entry_key >= key) break;
        ++at;
      }
      co_return std::pair{lo, directory.CountBefore(lo) + at};
    }
    bool done_ = false;
    bool reading_ = false;

    bool Valid(const Impl& engine) const {
      const auto& version = saved_.grouped_->version();
      return !engine.shutdown_flush_requested_ &&
             engine.EffectiveRecordDbEpoch(*partition_, db_id_) ==
                 version.db_epoch_ &&
             partition_->replication_epoch_ == version.replication_epoch_ &&
             partition_->grouped_generations_[db_id_] ==
                 version.index_generation_;
    }

    static Task<absl::StatusOr<std::unique_ptr<StreamPageWindow>>> ReadWindow(
        Impl* engine, Source& source, std::size_t first) {
      // The first boundary page has already been consumed. Interior counts
      // bound COUNT without reading past its last required page. Sparse
      // selected-ID history never enters this path.
      const auto object = source.saved_.grouped_;
      const auto& groups = object->ordered_directory().groups();
      const auto available =
          source.end_page_ - source.first_page_ - source.cursor_;
      auto remaining = source.range_count_ - source.emitted_;
      // Keep a contiguous logical window for network backpressure and COUNT.
      // Owner-local permits bound its actual I/O independently of page order;
      // several owners may each have sixteen reads in flight. The byte cap
      // still bounds decoded pages, queued tasks and their scheduling metadata.
      const auto width =
          std::min(available, std::size_t(engine->worker_count_) *
                                  GroupReadLimiter::kWidth);
      constexpr std::size_t kFrameBytes = 4096;
      std::size_t size = 0, payload = 0, bytes = 0;
      for (; size < width && remaining != 0; ++size) {
        const auto index =
            source.range_->reverse_ ? first - size : first + size;
        const auto& group = groups[index];
        const GroupedRecordId id{group.id_, 0};
        const auto* physical = object->FindGroup(id);
        if (!physical)
          co_return absl::DataLossError("missing Stream read-window page");
        GroupedScratchBudget budget;
        auto status = budget.AddGroup(*physical, object->ExtentsFor(id));
        if (!status.ok()) co_return status;
        const auto metadata =
            StreamPageWindow::StorageBytes(engine->worker_count_, size + 1);
        if (metadata > StreamPageWindow::kBytes - kFrameBytes ||
            payload > StreamPageWindow::kBytes - kFrameBytes - metadata ||
            budget.bytes() >
                StreamPageWindow::kBytes - kFrameBytes - metadata - payload)
          break;
        payload += budget.bytes();
        bytes = kFrameBytes + metadata + payload;
        remaining -= std::min(remaining, group.item_count_);
      }
      if (size < 2) co_return std::unique_ptr<StreamPageWindow>{};
      // Admit once for the complete window before allocating slots or
      // starting I/O. Optional admission failure preserves the original
      // single-page path; no unfinished child or retained page can escape it.
      auto admission = TryReserveMemory(bytes);
      if (!admission ||
          LAVIK_FAULT_MATCHES("LAVIK_FAIL_STREAM_READ_WINDOW_ADMISSION_KEY",
                              source.key_))
        co_return std::unique_ptr<StreamPageWindow>{};
      auto window = std::make_unique<StreamPageWindow>(
          std::move(*admission), source.store_->worker_, engine->worker_count_,
          size);
      absl::Status status;
      for (std::size_t j = 0; j < size; ++j) {
        if (j == 1 &&
            LAVIK_FAULT_MATCHES("LAVIK_FAIL_STREAM_READ_WINDOW_START_KEY",
                                source.key_)) {
          status = MemoryLimitError("OOM Stream read window start");
          break;
        }
        const auto index = source.range_->reverse_ ? first - j : first + j;
        if (source.probe_page_ && source.probe_index_ == index) {
          window->pages_[j].emplace(std::move(*source.probe_page_));
          source.probe_page_.reset();
          source.probe_reservation_.reset();
        } else {
          window->Start(
              j,
              engine->LoadOrderedGroupSnapshot(
                  *source.store_, *source.partition_, source.db_id_,
                  source.key_, source.digest_, object, groups[index].id_, true,
                  window->limiter(), SortedSetMemberValidation::kVerifyUnique,
                  false, source.diagnostics_));
        }
      }
      co_await window->Join();
      auto collected = window->Collect();
      if (!source.Valid(*engine))
        co_return absl::CancelledError("Stream read-window population changed");
      if (!status.ok()) co_return status;
      if (!collected.ok()) co_return collected;
      co_return std::move(window);
    }

    static Task<absl::Status> Release(Impl* engine,
                                      std::unique_ptr<Source> source) {
      const auto owner = source->store_->worker_->id();
      if (owner != bycorf::ThisWorker().id_) {
        // Metadata may be the last owner of source index pages. Destroy that
        // metadata on its owner too, not just the physical block pin
        // counters.
        co_return co_await bycorf::SubmitTaskTo(
            owner, [engine, source = std::move(source)]() mutable {
              return Release(engine, std::move(source));
            });
      }
      // Register once when the source is allocated, not when its last reader
      // disappears. Shutdown cannot miss a callback held on a different
      // shard.
      struct Settlement {
        Impl* engine_;
        std::unique_ptr<Source>* source_;
        ~Settlement() {
          source_->reset();
          engine_->active_settlements_.fetch_sub(1, std::memory_order_acq_rel);
        }
      } settlement{engine, &source};
      co_return co_await engine->ReleaseRdbSnapshotValue(&source->saved_);
    }

    static Task<absl::StatusOr<CollectionPage>> Read(
        Impl* engine, std::shared_ptr<Source> source) {
      const auto owner = source->store_->worker_->id();
      if (owner != bycorf::ThisWorker().id_) {
        co_return co_await bycorf::SubmitTaskTo(
            owner, [engine, source] { return Read(engine, source); });
      }
      if (!source->Valid(*engine) || source->done_ || source->reading_)
        co_return absl::CancelledError(
            "collection transfer source is not active");
      struct ReadGuard {
        bool& reading_;
        ~ReadGuard() { reading_ = false; }
      } read_guard{source->reading_};
      source->reading_ = true;
      const auto object = source->saved_.grouped_;
      if (source->range_ && source->range_count_ == 0) {
        source->done_ = true;
        co_return CollectionPage{.value_type_ = ValueType::kStream,
                                 .done_ = true};
      }
      GroupedRecordId id;
      // This credit also outlives the decoded window on early return.
      MemoryReservation admission;
      std::unique_ptr<StreamPageWindow> window;
      std::size_t read_pages = 1;
      if (object->is_ordered()) {
        if (source->cursor_ >= object->ordered_directory().groups().size())
          co_return absl::DataLossError("collection transfer cursor overflow");
        const auto& groups = object->ordered_directory().groups();
        auto index = source->range_
                         ? (source->range_->reverse_
                                ? source->end_page_ - 1 - source->cursor_
                                : source->first_page_ + source->cursor_)
                         : source->cursor_;
        if (source->range_ && !source->range_->selected_ids_.empty()) {
          std::string wanted(1, '\1');
          for (auto part : source->range_->selected_ids_[source->emitted_])
            for (unsigned i = 8; i != 0; --i)
              wanted.push_back(part >> ((i - 1) * 8));
          auto bound = co_await Bound(engine, *source, wanted, false);
          if (!bound.ok()) co_return bound.status();
          index = bound->first;
          if (index >= groups.size())
            co_return absl::DataLossError("missing selected Stream message");
        }
        id = {groups[index].id_, 0};
        if (source->range_ && source->range_->selected_ids_.empty() &&
            source->cursor_ != 0 &&
            source->cursor_ + 1 < source->end_page_ - source->first_page_ &&
            groups[index].item_count_ <
                source->range_count_ - source->emitted_) {
          auto read = co_await ReadWindow(engine, *source, index);
          if (!read.ok()) co_return read.status();
          window = std::move(*read);
          if (window) read_pages = window->size_;
        }
      } else {
        if (source->hash_cursor_ == object->directory().groups().end())
          co_return absl::DataLossError("collection transfer cursor overflow");
        id = source->hash_cursor_->second.id_;
      }
      if (window) {
        admission = std::move(window->admission_);
      } else {
        const auto* physical = object->FindGroup(id);
        if (physical == nullptr)
          co_return absl::DataLossError("collection transfer page is missing");
        GroupedScratchBudget budget;
        const auto included =
            budget.AddGroup(*physical, object->ExtentsFor(id));
        if (!included.ok()) co_return included;
        auto reserved = budget.Reserve(1);
        if (!reserved.ok()) co_return reserved.status();
        admission = std::move(*reserved);
      }
      CollectionPage page{.value_type_ = source->saved_.location_.value_type()};
      if (object->is_ordered()) {
        std::optional<LoadedOrderedGroup> loaded;
        if (!window && source->range_ && source->probe_page_ &&
            source->probe_page_->snapshot_.id_ == id.prefix_) {
          loaded.emplace(std::move(*source->probe_page_));
          source->probe_page_.reset();
          // The page/output reservation above now covers these bytes.
          source->probe_reservation_.reset();
        } else if (!window) {
          auto from_disk = co_await engine->LoadOrderedGroupSnapshot(
              *source->store_, *source->partition_, source->db_id_,
              source->key_, source->digest_, object, id.prefix_, true, nullptr,
              SortedSetMemberValidation::kVerifyUnique, false,
              source->diagnostics_);
          if (!from_disk.ok()) co_return from_disk.status();
          loaded.emplace(std::move(*from_disk));
        }
        std::size_t count = 0;
        if (window) {
          for (std::size_t j = 0; j < read_pages; ++j) {
            assert(window->pages_[j]);
            count += window->pages_[j]->snapshot_.entries_.size();
          }
        } else {
          count = loaded->snapshot_.entries_.size();
        }
        if (page.value_type_ == ValueType::kList ||
            page.value_type_ == ValueType::kStream)
          page.elements_.reserve(count);
        else
          page.scored_members_.reserve(count);
        for (std::size_t j = 0; j < read_pages; ++j) {
          auto& entries = window ? window->pages_[j]->snapshot_.entries_
                                 : loaded->snapshot_.entries_;
          if (page.value_type_ == ValueType::kList ||
              page.value_type_ == ValueType::kStream) {
            if (source->range_ && source->range_->reverse_)
              std::reverse(entries.begin(), entries.end());
            for (auto& entry : entries) {
              if (source->range_) {
                auto key = StreamRecordKey(entry.value_);
                if (!key.ok()) co_return key.status();
                const auto& range = *source->range_;
                if ((range.first_exclusive_ ? *key <= source->first_
                                            : *key < source->first_) ||
                    (range.last_exclusive_ ? *key >= source->last_
                                           : *key > source->last_))
                  continue;
                if (!range.selected_ids_.empty()) {
                  if (key->size() != 17) continue;
                  std::array<std::uint64_t, 2> id{};
                  for (unsigned part = 0; part < 2; ++part)
                    for (unsigned byte = 0; byte < 8; ++byte)
                      id[part] =
                          (id[part] << 8) | static_cast<unsigned char>(
                                                (*key)[1 + part * 8 + byte]);
                  if (!std::binary_search(range.selected_ids_.begin(),
                                          range.selected_ids_.end(), id))
                    continue;
                }
                if (page.elements_.size() ==
                    source->range_count_ - source->emitted_)
                  break;
              }
              page.elements_.push_back(std::move(entry.value_));
            }
          } else {
            for (auto& entry : entries)
              page.scored_members_.push_back(
                  {std::move(entry.value_), entry.score_});
          }
        }
        page.done_ =
            source->range_
                ? (page.size() == source->range_count_ - source->emitted_ ||
                   (source->range_->selected_ids_.empty() &&
                    source->cursor_ + read_pages ==
                        source->end_page_ - source->first_page_))
                : source->cursor_ + 1 ==
                      object->ordered_directory().groups().size();
      } else {
        auto loaded = co_await engine->LoadHashGroupSnapshot(
            *source->store_, *source->partition_, source->db_id_, source->key_,
            source->digest_, object, id, true, nullptr, false,
            source->diagnostics_);
        if (!loaded.ok()) co_return loaded.status();
        const auto count = loaded->snapshot_.value_.entries_.size();
        if (page.value_type_ == ValueType::kHash)
          page.fields_.reserve(count);
        else
          page.elements_.reserve(count);
        for (auto& entry : loaded->snapshot_.value_.entries_) {
          if (page.value_type_ == ValueType::kHash) {
            page.fields_.push_back(
                {std::move(entry.field_), std::move(entry.value_)});
          } else {
            if (!entry.value_.empty())
              co_return absl::DataLossError(
                  "Set transfer contains Hash payload");
            page.elements_.push_back(std::move(entry.field_));
          }
        }
        ++source->hash_cursor_;
        page.done_ = source->hash_cursor_ == object->directory().groups().end();
      }
      if (!source->Valid(*engine))
        co_return absl::CancelledError(
            "collection transfer population changed");
      // A completed batch resumes through the worker queue. Recheck poison
      // as well as population after that boundary, even if every child passed.
      const auto readable = object->ReadStatus();
      if (!readable.ok()) co_return readable;
      const auto total = source->range_ ? source->range_count_
                         : object->is_ordered()
                             ? object->ordered_directory().root().item_count_
                             : source->saved_.location_.logical_size_;
      if (source->emitted_ > total || page.size() > total - source->emitted_ ||
          (page.done_ && page.size() != total - source->emitted_))
        co_return absl::DataLossError("collection transfer count mismatch");
      source->emitted_ += page.size();
      source->done_ = page.done_;
      source->cursor_ += read_pages;
      page.next_cursor_ = source->cursor_;
      const auto bytes = page.RetainedBytes();
      if (bytes > admission.bytes())
        co_return absl::ResourceExhaustedError(
            "collection transfer page exceeds admission");
      page.retained_charge_.Adopt(&admission, bytes);
      co_return page;
    }
  };

  auto& store = CurrentStore();
  auto& partition = PartitionForKey(store, key);
  for (;;) {
    TraceSpanScope store_lock(diagnostics, TraceStage::kStoreLock);
    co_await store.store_state_mutex_.Lock();
    store_lock.End();
    UnlockGuard unlock(&store.store_state_mutex_, store.worker_);
    TraceSpanScope lookup(diagnostics, TraceStage::kLookup);
    if (!partition.indexes_.Get(db_id))
      co_return absl::NotFoundError("key not found");
    auto found = co_await FindVerifiedEntry(store, partition.indexes_[db_id],
                                            digest, key);
    lookup.End();
    if (!found.ok()) co_return found.status();
    if (*found == nullptr || (*found)->value_.kind() != RecordKind::kValue)
      co_return absl::NotFoundError("key not found");
    const auto location = MaterializeIndexLocation(**found);
    if (!location.grouped() || location.value_type() == ValueType::kString) {
      if (IsExpiredAt(**found, now_ms))
        co_return absl::NotFoundError("key not found");
      unlock.Unlock();
      auto raw =
          co_await ReadRawValueLocked(db_id, key, digest, now_ms, diagnostics);
      if (!raw.ok()) co_return raw.status();
      co_return TransferValue{.metadata_ = std::move(*raw), .reader_ = {}};
    }
    auto object = partition.grouped_objects_[db_id].Lookup(
        key, GroupedObjectVersion{
                 .root_ = location,
                 .db_epoch_ = EffectiveRecordDbEpoch(partition, db_id),
                 .replication_epoch_ = partition.replication_epoch_,
                 .index_generation_ = partition.grouped_generations_[db_id]});
    if (!object.ok()) co_return object.status();
    // A failed publication is an error even if its uncommitted TTL would
    // make the key appear expired. Never disguise an uncertain root as nil.
    if (IsExpiredAt(**found, now_ms))
      co_return absl::NotFoundError("key not found");
    if (*object == nullptr)
      co_return absl::DataLossError("collection transfer view is missing");
    if (key.size() >
        std::numeric_limits<std::size_t>::max() - sizeof(Source) - 256)
      co_return absl::ResourceExhaustedError(
          "collection transfer metadata overflow");
    const auto selected_bytes = stream_range
                                    ? stream_range->selected_ids_.size() *
                                          sizeof(std::array<std::uint64_t, 2>)
                                    : 0;
    if (selected_bytes > SIZE_MAX - sizeof(Source) - key.size() - 256)
      co_return absl::ResourceExhaustedError("Stream selection size overflow");
    const auto budget = sizeof(Source) + key.size() + 256 + selected_bytes;
    auto admission = TryReserveMemory(budget);
    if (!admission) {
      RecordMemoryRejection();
      co_return MemoryLimitError("OOM collection transfer metadata");
    }
    // The callback may die on the destination owner. Its deleter schedules an
    // explicitly tracked release; it never modifies source pin state
    // remotely.
    auto raw_source = std::make_unique<Source>();
    raw_source->diagnostics_ = diagnostics;
    raw_source->store_ = &store;
    raw_source->partition_ = &partition;
    active_settlements_.fetch_add(1, std::memory_order_acq_rel);
    std::shared_ptr<Source> source(raw_source.release(), [this](Source* value) {
      // Reader calls have joined before the last owner reaches this deleter.
      // Its asynchronous pin cleanup must not retain the diagnostic borrow.
      value->diagnostics_ = nullptr;
      bycorf::ThisWorker().self_->Spawn(
          Source::Release(this, std::unique_ptr<Source>(value)));
    });
    source->key_ = key;
    source->db_id_ = db_id;
    source->digest_ = digest;
    if (location.value_type() == ValueType::kStream)
      source->range_ = stream_range;
    source->saved_.location_ = location;
    source->saved_.extents_ = ExtentsFor(store, *found);
    source->saved_.grouped_ = std::move(*object);
    source->charge_.Adopt(&*admission, budget);
    // An ordinary collection transfer can stream every page, so it pins the
    // complete graph. Stream range reads establish their page interval
    // first, then pin exactly that interval plus the root. Boundary probes
    // use relocating reads until the selected physical identities are held.
    if (source->range_) {
      unlock.Unlock();
      const auto& range = *source->range_;
      const auto make_key = [](const std::array<std::uint64_t, 2>& id) {
        std::string key(1, '\1');
        for (auto part : id)
          for (unsigned i = 8; i != 0; --i)
            key.push_back(part >> ((i - 1) * 8));
        return key;
      };
      source->first_ = make_key(range.first_);
      source->last_ = make_key(range.last_);
      if (range.count_ && range.first_ <= range.last_) {
        auto first = co_await Source::Bound(this, *source, source->first_,
                                            range.first_exclusive_);
        if (!first.ok()) co_return first.status();
        auto end = co_await Source::Bound(this, *source, source->last_,
                                          !range.last_exclusive_);
        if (!end.ok()) co_return end.status();
        source->first_page_ = first->first;
        const auto& directory = source->saved_.grouped_->ordered_directory();
        // Bound returns an exclusive record rank. A bound at the start of
        // the next page contributes no records, so do not pin or visit it.
        // In reverse order that empty boundary would otherwise consume the
        // first demand read and enable a window before any message is emitted.
        source->end_page_ = end->first;
        if (end->first < directory.groups().size() &&
            end->second > directory.CountBefore(end->first))
          ++source->end_page_;
        source->range_count_ =
            range.selected_ids_.empty()
                ? std::min(range.count_, end->second > first->second
                                             ? end->second - first->second
                                             : 0)
                : std::min<std::uint64_t>(range.count_,
                                          range.selected_ids_.size());
      }
      // Boundary probes can suspend long enough for GC to relocate and free
      // the captured blocks. Key intent preserves the logical ranks, not those
      // physical coordinates. Refresh the matching graph before materializing
      // its pin list, with no suspension between lookup and capture.
      TraceSpanScope refresh_lock(diagnostics, TraceStage::kStoreLock);
      co_await store.store_state_mutex_.Lock();
      refresh_lock.End();
      unlock.Adopt();
      TraceSpanScope refresh_lookup(diagnostics, TraceStage::kLookup);
      auto resolved = co_await FindVerifiedEntry(
          store, partition.indexes_[db_id], digest, key, location);
      refresh_lookup.End();
      if (!resolved.ok()) co_return resolved.status();
      if (!source->Valid(*this))
        co_return absl::CancelledError(
            "collection transfer population changed during boundary reads");
      if (*resolved == nullptr || !(*resolved)->value_.grouped() ||
          (*resolved)->value_.mutation_sequence() !=
              location.mutation_sequence_)
        co_return absl::NotFoundError(
            "Stream root changed during boundary reads");
      auto version = source->saved_.grouped_->version();
      version.root_ = MaterializeIndexLocation(**resolved);
      auto current =
          partition.grouped_objects_[db_id].Lookup(digest, key, version);
      if (!current.ok()) co_return current.status();
      if (*current == nullptr ||
          !source->saved_.grouped_->SameLogicalRoot(**current))
        co_return absl::NotFoundError(
            "Stream logical version changed during boundary reads");
      source->saved_.location_ = version.root_;
      source->saved_.extents_ = ExtentsFor(store, *resolved);
      source->saved_.grouped_ = std::move(*current);
    }
    auto prepared = source->range_
                        ? PrepareOrderedRangeSnapshotPins(
                              &source->saved_, source->first_page_,
                              source->range_count_ ? source->end_page_
                                                   : source->first_page_)
                        : PrepareGroupedSnapshotPins(&source->saved_);
    if (!prepared.ok()) co_return prepared;
    unlock.Unlock();
    const auto pinned = co_await PinRdbSnapshotValue(&source->saved_);
    if (!pinned.ok()) {
      if (pinned.code() == absl::StatusCode::kAborted &&
          !shutdown_flush_requested_) {
        // GC may need this same owner to finish relocating the block. Release
        // the failed snapshot and yield so neither GC nor pin cleanup
        // starves.
        source.reset();
        co_await bycorf::Yield(*store.worker_);
        continue;
      }
      co_return pinned;
    }
    if (!source->Valid(*this))
      co_return absl::CancelledError("collection transfer population changed");
    if (!source->saved_.grouped_->is_ordered())
      source->hash_cursor_ =
          source->saved_.grouped_->directory().groups().begin();
    TransferValue result;
    result.metadata_.logical_size_ =
        source->range_ ? source->range_count_ : location.logical_size_;
    result.metadata_.expire_at_ms_ = location.expire_at_ms_;
    result.metadata_.value_type_ = location.value_type();
    result.reader_ = [this, source] { return Source::Read(this, source); };
    co_return result;
  }
}

Task<absl::Status> StorageEngine::Impl::WriteValueForTransferLocked(
    std::uint8_t db_id, std::string_view key, const Digest& digest,
    const TransferValue& value, TxShardWrites* tx,
    ReplicationCommandAppend* replication,
    const MutationPrecondition* mutation_precondition, std::uint64_t now_ms) {
  if (!value.reader_)
    co_return co_await WriteRawValueLocked(db_id, key, digest, value.metadata_,
                                           tx, replication,
                                           mutation_precondition);
  auto restored = co_await RestoreCollectionValueLocked(
      db_id, key, digest, value.metadata_.value_type_,
      value.metadata_.expire_at_ms_, true, value.metadata_.logical_size_,
      value.reader_, tx, replication, mutation_precondition, now_ms);
  co_return restored.ok() ? absl::OkStatus() : restored.status();
}

Task<absl::StatusOr<TransferValue>> StorageEngine::ReadValueForTransferLocked(
    std::uint8_t db_id, std::string_view key, const Digest& digest,
    std::optional<StreamRangeAccess> stream_range, std::uint64_t now_ms,
    OnlineLatencyTrace* diagnostics) {
  return impl_->ReadValueForTransferLocked(db_id, key, digest, stream_range,
                                           now_ms, diagnostics);
}

Task<absl::Status> StorageEngine::WriteValueForTransferLocked(
    std::uint8_t db_id, std::string_view key, const Digest& digest,
    const TransferValue& value, TxShardWrites* tx,
    ReplicationCommandAppend* replication,
    const MutationPrecondition* mutation_precondition, std::uint64_t now_ms) {
  return impl_->WriteValueForTransferLocked(db_id, key, digest, value, tx,
                                            replication, mutation_precondition,
                                            now_ms);
}

}  // namespace lavik::storage
