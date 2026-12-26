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

#include "slot_capture.h"

#include <algorithm>
#include <limits>
#include <unordered_set>

#include "../../replication/value_stream.h"
#include "absl/cleanup/cleanup.h"
#include "bycorf/net/tcp_stream.h"
#include "impl.h"
#include "lavik/command.h"
#include "publisher_capacity.h"
#include "slot_import.h"
#include "slot_wire.h"

namespace lavik::storage {
namespace {

using Failure = SlotCaptureState::Failure;
using Kind = SlotCaptureKind;

absl::Status Stale() {
  return absl::FailedPreconditionError("stale slot capture or wrong owner");
}

// The boot id fences process restarts. Never wrap the process-local part,
// even if an old caller retains a reference to the same approved plan.
std::uint64_t NewGeneration() {
  static std::atomic<std::uint64_t> next{1};
  auto id = next.load(std::memory_order_relaxed);
  while (id != UINT64_MAX) {
    if (next.compare_exchange_weak(id, id + 1, std::memory_order_relaxed))
      return id;
  }
  return 0;
}

bool ValidPlan(const SlotCapturePlan& plan, const SlotCaptureView& view) {
  if (!ValidSlotImportClaim(plan.claim_) || !plan.log_bytes_ ||
      !plan.staging_bytes_ || !plan.bytes_per_second_ ||
      !plan.max_write_pause_ms_ || plan.source_owned_ != view.owned_ ||
      view.local_assignment_ == decltype(view.local_assignment_){} ||
      view.local_assignment_ != plan.source_assignment_ ||
      view.local_assignment_ == plan.claim_.id_.target_assignment_ ||
      view.boot_ == decltype(view.boot_){} ||
      view.history_ == decltype(view.history_){} ||
      view.owned_ != view.manifest_ ||
      view.owned_.count() <= plan.claim_.slots_.size())
    return false;
  for (auto slot : plan.claim_.slots_)
    if (!view.owned_.test(slot)) return false;
  return true;
}

// Include room for the per-slot queue, event position, shared ownership
// and unused vector capacity. A deferred event keeps its charge through
// handoff and retries until the consumer acknowledges it.
constexpr std::size_t kRecordOverhead =
    sizeof(SlotCaptureFlow::Buffered) + 2 * sizeof(SnapshotRecord) + 128;

}  // namespace

std::chrono::steady_clock::time_point SlotCaptureState::Deadline(
    std::uint64_t ms) {
  using Clock = std::chrono::steady_clock;
  const auto now = Clock::now();
  const auto remaining = std::chrono::duration_cast<std::chrono::milliseconds>(
                             Clock::time_point::max() - now)
                             .count();
  if (ms >= static_cast<std::uint64_t>(remaining))
    return Clock::time_point::max();
  return now + std::chrono::milliseconds(ms);
}

bool SlotCaptureSource::Active(StorageEngine& engine) noexcept {
  return engine.impl_->slot_capture_active_.load(std::memory_order_acquire);
}

SlotCaptureSource::WriteAdmission::~WriteAdmission() {
  if (bytes_)
    state_->admitted_bytes_.fetch_sub(bytes_, std::memory_order_release);
}

bool SlotCaptureSource::WriteAdmission::Select(StorageEngine& engine,
                                               std::uint16_t slot) {
  const auto& flow = engine.impl_->CurrentStore().slot_capture_;
  if (!flow || !flow->Includes(slot) ||
      flow->state_->failure_.load() != Failure::kNone)
    return false;
  state_ = flow->state_;
  return true;
}

Task<absl::Status> SlotCaptureSource::WriteAdmission::Acquire(
    std::size_t bytes, std::size_t keys, std::function<bool()> cancelled) {
  if (!state_ || !keys) co_return absl::OkStatus();
  assert(!bytes_);
  const auto estimate = keys > (SIZE_MAX - bytes) / kRecordOverhead
                            ? SIZE_MAX
                            : bytes + keys * kRecordOverhead;
  auto& state = *state_;
  const auto deadline =
      SlotCaptureState::Deadline(state.plan_.max_write_pause_ms_);
  bool waited = false;
  for (;;) {
    if (!state.admission_open_.load() ||
        state.failure_.load() != Failure::kNone)
      co_return absl::OkStatus();
    auto admitted = state.admitted_bytes_.load(std::memory_order_acquire);
    // This is the native publisher's capacity rule applied to a distinct
    // session. An estimate can differ from a logical after-image, especially
    // for grouped updates. Record still enforces the exact retained limit.
    if (PublisherHasCapacity(estimate, state.plan_.log_bytes_,
                             state.log_bytes_.load(std::memory_order_relaxed),
                             admitted)) {
      if (!state.admitted_bytes_.compare_exchange_weak(
              admitted, admitted + estimate, std::memory_order_relaxed))
        continue;
      bytes_ = estimate;
      co_return absl::OkStatus();
    }
    if (cancelled && cancelled())
      co_return absl::CancelledError("slot admission cancelled");
    if (!waited) {
      state.backpressure_waits_.fetch_add(1, std::memory_order_relaxed);
      waited = true;
    }
    // ACKs can come from any source flow. Never enqueue this wait in the
    // native worker FIFO: an unrelated slot on that worker must progress.
    // No worker object is borrowed across the sleep, even after Cancel.
    const auto now = std::chrono::steady_clock::now();
    if (now >= deadline) {
      if (state.admission_open_.exchange(false)) state.Fail(Failure::kOverflow);
      co_return absl::OkStatus();
    }
    auto st = co_await bycorf::SleepFor(
        *bycorf::ThisWorker().self_,
        std::min<std::chrono::steady_clock::duration>(
            deadline - now, std::chrono::milliseconds(1)));
    if (!st.ok()) co_return st;
  }
}

bool SlotCaptureState::Reserve(std::atomic<std::uint64_t>& used,
                               std::uint64_t limit, std::uint64_t bytes) {
  auto current = used.load(std::memory_order_relaxed);
  do {
    if (bytes > limit - current) {
      Fail(Failure::kOverflow);
      return false;
    }
  } while (!used.compare_exchange_weak(current, current + bytes,
                                       std::memory_order_relaxed));
  return true;
}

std::uint64_t SlotCaptureState::Baseline(std::uint16_t slot) const {
  const auto& slots = plan_.claim_.slots_;
  const auto it = std::lower_bound(slots.begin(), slots.end(), slot);
  assert(it != slots.end() && *it == slot);
  return cut_.baseline_[it - slots.begin()];
}

bool SlotCaptureFlow::ReserveShadow(std::uint16_t slot, std::size_t bytes) {
  if (state_->failure_.load() != Failure::kNone ||
      !state_->Reserve(state_->staging_bytes_, state_->plan_.staging_bytes_,
                       bytes))
    return false;
  shadow_bytes_[slot] += bytes;
  return true;
}

bool SlotCaptureFlow::FinishShadow(std::uint16_t slot) {
  auto it = shadow_bytes_.find(slot);
  if (it != shadow_bytes_.end()) {
    state_->staging_bytes_.fetch_sub(it->second, std::memory_order_relaxed);
    shadow_bytes_.erase(it);
  }
  return deferred_.contains(slot);
}

absl::Status SlotCaptureState::Status() const {
  switch (failure_.load()) {
    case Failure::kNone:
      return absl::OkStatus();
    case Failure::kCancelled:
      return absl::CancelledError("slot capture ended");
    case Failure::kOverflow:
      return absl::ResourceExhaustedError("slot capture budget exhausted");
    case Failure::kUnsupported:
      return absl::UnimplementedError(
          "slot capture requires a complete logical image");
    case Failure::kGap:
      return absl::AbortedError("slot capture lost its continuous history");
  }
  return Stale();
}

void SlotCaptureState::Fail(Failure reason) noexcept {
  auto expected = Failure::kNone;
  failure_.compare_exchange_strong(expected, reason);
}

absl::Status SlotCaptureFlow::Check(const SlotCaptureToken& token,
                                    unsigned owner) const {
  if (worker_ != owner || state_->cut_.token_ != token) return Stale();
  return state_->Status();
}

void SlotCaptureFlow::Release(std::size_t bytes) {
  assert(progress_.retained_bytes_ >= bytes);
  progress_.retained_bytes_ -= bytes;
  state_->log_bytes_.fetch_sub(bytes, std::memory_order_relaxed);
}

void SlotCaptureFlow::Publish(std::unique_ptr<Buffered> frame) {
  // A native event after the cut cannot extend its Skip tail. A selected
  // event here would mean the admission drain missed a real effect.
  if (state_->cut_frozen_.load()) {
    if (frame) state_->Fail(Failure::kGap);
    return;
  }
  auto& position = progress_.produced_position_;
  if (position == UINT64_MAX) {
    state_->Fail(Failure::kGap);
    return;
  }
  // Unselected runs cost a counter, never a node or a copy of the key.
  // The reader synthesizes an explicit Skip up to the next queued event.
  if (frame) {
    const auto slot = RedisSlot(frame->records_.front().key_);
    if (Folding(slot) && Fold(slot, frame->records_)) {
      // The scan or a coalesced replacement owns this effect. No logical
      // transfer position has been assigned, so there is no gap to skip.
      Release(frame->charge_.bytes());
      return;
    }
    if (frame->kind_ != Kind::kHashEdit) frame->kind_ = Kind::kDelta;
    positions_.push_back(position);
    auto& events = state_->plan_.rolling_snapshot_ || slot < snapshot_limit_
                       ? ready_
                       : deferred_[slot];
    events.push_back(std::move(frame));
  }
  ++position;
}

void SlotCaptureFlow::ProjectHash(std::uint64_t txid,
                                  const HashOperation& operation) {
  if (!state_->plan_.rolling_snapshot_ ||
      state_->failure_.load() != Failure::kNone)
    return;
  const auto found = pending_.find(txid);
  if (found == pending_.end() || found->second->records_.size() != 1 ||
      operation.fields_.size() != 1)
    return;
  auto& item = *found->second;
  auto& record = item.records_.front();
  if (!item.needs_images_ || record.kind_ != SnapshotRecord::Kind::kValueBegin)
    return;
  const bool remove = operation.kind_ == HashOperationKind::kDelete;
  const bool value = !remove && record.value_type_ == ValueType::kHash;
  if ((!remove && operation.kind_ != HashOperationKind::kSet &&
       operation.kind_ != HashOperationKind::kSetIfAbsent) ||
      (value && operation.values_.size() != 1))
    return;
  // Only the deterministic committed effect is replayed. In particular,
  // an NX condition has already succeeded. Expiry remains absolute.
  const auto field = operation.fields_.front();
  const auto bytes =
      16 + field.size() + (value ? 8 + operation.values_.front().size() : 0);
  auto memory = TryReserveMemory(bytes);
  if (!memory ||
      !state_->Reserve(state_->log_bytes_, state_->plan_.log_bytes_, bytes)) {
    state_->Fail(Failure::kOverflow);
    return;
  }
  progress_.retained_bytes_ += bytes;
  item.charge_.Resize(item.charge_.bytes() + bytes);
  slot_wire::Writer payload;
  payload.bytes.reserve(bytes);
  payload.U(remove);
  payload.Blob(field);
  if (value) payload.Blob(operation.values_.front());
  record.value_ = std::move(payload.bytes);
  record.kind_ = SnapshotRecord::Kind::kValue;
  item.kind_ = Kind::kHashEdit;
  item.needs_images_ = false;
}

bool SlotCaptureFlow::Folding(std::uint16_t slot) const {
  return state_->plan_.rolling_snapshot_ && slot >= snapshot_limit_;
}

// Called under the same worker-local publication boundary as the ordinary
// FULL subscriber. Only the scan consumes overrides. Once a key is covered
// all subsequent effects must retain their commit order in the flow FIFO.
bool SlotCaptureFlow::Fold(std::uint16_t slot,
                           std::span<const SnapshotRecord> records) {
  if (!scanning_ || slot != snapshot_limit_) return true;
  auto& e = *engine_->impl_;
  auto& store = e.CurrentStore();
  auto scan =
      StorageEngine::Impl::ScanSession::Slot(state_->cut_.token_.generation_);
  auto& capture = store.selected_scan_->capture_;
  using Capture = StorageEngine::Impl::WorkerStore::FullSyncCapture;
  for (const auto& record : records) {
    const auto digest = ComputeDigest(record.key_);
    if (capture.key_phases_.Find(digest, record.key_)) continue;
    if (records.size() == 1) {
      // A replacement is a versioned identity. FULL reads the latest
      // committed logical image under the key lock when draining it.
      const SnapshotRecord replacement{
          .kind_ = record.kind_,
          .db_epoch_ = record.db_epoch_,
          .mutation_sequence_ = record.mutation_sequence_,
          .expire_at_ms_ = record.expire_at_ms_,
          .value_type_ = record.value_type_,
          .logical_size_ = record.logical_size_,
          .key_ = record.key_,
          .value_ = {}};
      e.FullSyncCaptureOnCommit(store, scan, capture, replacement, digest);
      return true;
    }
    // A transaction spanning covered and unseen keys supplies the first
    // complete image for its unseen participants. Transfer their coverage
    // to the same ordered event, never enqueue separate replacements. A
    // superseded override can have a reader in flight (see ReadBaseline).
    if (capture.latest_by_key_[0].contains(record.key_)) {
      e.AcknowledgePartitionFullSyncOverrides(scan, slot,
                                              std::span(&record, 1));
      if (!capture.key_phases_.Find(digest, record.key_)) {
        state_->Fail(Failure::kGap);
        return true;
      }
    } else if (!e.TryConsumeFullSyncCoverageCredit(
                   store, scan, capture,
                   Capture::KeyPhaseMap::Entry::KeyPayloadBytesFor(
                       record.key_.size()),
                   true) ||
               capture.key_phases_
                   .InsertOrAssign(digest, record.key_,
                                   Capture::KeyPhase::kTailing)
                   .rejected_) {
      state_->Fail(Failure::kOverflow);
      return true;
    }
  }
  return false;
}

void SlotCaptureFlow::EndScan() {
  auto& e = *engine_->impl_;
  auto& store = e.CurrentStore();
  if (!store.selected_scan_) return;
  const auto scan =
      StorageEngine::Impl::ScanSession::Slot(state_->cut_.token_.generation_);
  e.EndPartitionReplication(scan, store.selected_scan_->slot_);
  const auto& session = store.selected_scan_->session_;
  assert(session.available_memory_bytes_ == session.reserved_memory_bytes_);
  ReleaseFullSyncMemory(session.available_memory_bytes_);
  state_->staging_bytes_.fetch_sub(session.reserved_memory_bytes_,
                                   std::memory_order_relaxed);
  store.selected_scan_.reset();
  scanning_ = false;
  baseline_page_.clear();
}

Task<absl::StatusOr<std::unique_ptr<SlotCaptureFlow::Buffered>>>
SlotCaptureFlow::ReadBaseline() {
  auto& e = *engine_->impl_;
  auto& store = e.CurrentStore();
  const auto& slots = state_->plan_.claim_.slots_;
  const auto scan =
      StorageEngine::Impl::ScanSession::Slot(state_->cut_.token_.generation_);
  const auto budget = state_->plan_.staging_bytes_;
  std::unique_ptr<Buffered> none;
  if (!scanning_) {
    while (next_slot_ < slots.size() &&
           slots[next_slot_] % state_->cut_.flows_ != worker_)
      ++next_slot_;
    if (next_slot_ == slots.size()) {
      snapshot_limit_ = kLogicalStorageShards;
      auto end = std::make_unique<Buffered>();
      end->kind_ = Kind::kSnapshotEnd;
      co_return end;
    }
    const auto slot = slots[next_slot_];
    // A pending write may roll back to a previously live key. Do not
    // classify the partition as empty or start its scan until it settles.
    for (const auto& [_, tx] : pending_) {
      if (!tx->records_.empty() && RedisSlot(tx->records_.front().key_) == slot)
        co_return none;
    }
    auto& partition = e.PartitionFor(store, slot);
    if (partition.active_slot_mutations_) co_return none;
    snapshot_limit_ = slot;
    ++next_slot_;
    store.selected_scan_ =
        std::make_unique<StorageEngine::Impl::WorkerStore::SelectedScan>();
    store.selected_scan_->slot_ = slot;
    store.selected_scan_->generation_ = scan.id_;
    auto& session = store.selected_scan_->session_;
    session.db_epochs_[0] = state_->cut_.db_epoch_;
    auto start = e.BeginPartitionReplication(scan, slot, 1);
    if (!start.ok()) co_return start.status();
    auto empty = e.TrySkipEmptyPartitionDbReplication(scan, slot, 0);
    if (!empty.ok()) co_return empty.status();
    if (*empty) {
      auto done = e.CompletePartitionReplication(scan, slot);
      if (!done.ok()) co_return done;
      EndScan();
      snapshot_limit_ =
          std::min<unsigned>(kLogicalStorageShards, slot + state_->cut_.flows_);
      delta_burst_ = 0;
      co_return none;
    }
    // Match FULL's coverage reservation, bounded by this migration's
    // aggregate staging limit. Only one partition per worker is live.
    constexpr auto fixed = StorageEngine::Impl::WorkerStore::kScanFixedBytes;
    const auto bytes = partition.fullsync_coverage_bytes_[0];
    if (bytes > SIZE_MAX - fixed ||
        !state_->Reserve(state_->staging_bytes_, budget, fixed + bytes))
      co_return absl::ResourceExhaustedError(
          "slot coverage exceeds staging limit");
    if (!TryReserveFullSyncMemory(fixed + bytes)) {
      state_->staging_bytes_.fetch_sub(fixed + bytes);
      co_return absl::ResourceExhaustedError(
          "slot coverage memory unavailable");
    }
    session.reserved_memory_bytes_ = session.available_memory_bytes_ =
        fixed + bytes;
    auto status = e.BeginPartitionDbReplication(scan, slot, 0);
    if (!status.ok()) co_return status;
    scan_cursor_ = 0;
    scan_done_ = read_replacement_ = false;
    scanning_ = true;
  }

  auto& capture = store.selected_scan_->capture_;
  const auto slot = snapshot_limit_;
  if (!value_stream_ && baseline_page_.empty()) {
    auto stage = [&](SnapshotRecord&& record, Kind kind) -> absl::Status {
      auto item = std::make_unique<Buffered>();
      item->kind_ = kind;
      const auto bytes =
          kRecordOverhead + record.key_.size() + record.value_.size();
      auto memory = TryReserveMemory(bytes);
      if (!memory || !state_->Reserve(state_->staging_bytes_, budget, bytes))
        return absl::ResourceExhaustedError(
            "slot scan page exceeds staging limit");
      item->charge_.Adopt(&*memory, bytes);
      item->records_.push_back(std::move(record));
      baseline_page_.push_back(std::move(item));
      return absl::OkStatus();
    };
    auto used = state_->staging_bytes_.load();
    auto window =
        std::min<std::size_t>(budget - used, kReplicationTransferBytes);
    if (!window)
      co_return absl::ResourceExhaustedError("no room for slot scan page");
    if ((read_replacement_ || scan_done_) && !capture.overrides_.empty()) {
      read_replacement_ = false;
      auto batch =
          co_await e.ReadPartitionFullSyncOverrides(scan, slot, 1, window);
      if (!batch.ok()) co_return batch.status();
      if (batch->records_.empty()) co_return none;
      auto& record = batch->records_.front();
      // A transaction may have taken this key into its FIFO while the
      // replacement reader waited for the lock. Its after-image wins.
      if (capture.key_phases_.Find(ComputeDigest(record.key_), record.key_)) {
        e.ReleaseFullSyncValue(scan, slot, record.source_id_);
        co_return none;
      }
      auto staged = stage(std::move(record), Kind::kReplacement);
      if (!staged.ok()) co_return staged;
    } else if (!scan_done_) {
      // Release the whole sampled page before draining writes. Reads can
      // mark a key covered before its own baseline reaches the wire.
      auto batch = co_await e.SnapshotPartition(scan, slot, 0, scan_cursor_, 64,
                                                4, window);
      if (!batch.ok()) co_return batch.status();
      scan_cursor_ = batch->cursor_;
      scan_done_ = scan_cursor_ == 0;
      read_replacement_ = true;
      for (auto& r : batch->records_) {
        auto staged = stage(std::move(r), Kind::kSnapshot);
        if (!staged.ok()) co_return staged;
      }
      if (baseline_page_.empty()) co_return none;
    } else {
      auto done = e.CompletePartitionDbReplication(scan, slot, 0);
      if (!done.ok()) co_return done;
      done = e.CompletePartitionReplication(scan, slot);
      if (!done.ok()) co_return done;
      EndScan();
      // The wire boundary must stay aligned with the source worker.
      snapshot_limit_ =
          std::min<unsigned>(kLogicalStorageShards, slot + state_->cut_.flows_);
      delta_burst_ = 0;
      co_return none;
    }
  }

  if (!value_stream_) {
    auto item = std::move(baseline_page_.front());
    baseline_page_.pop_front();
    if (!item->records_.front().source_id_) co_return item;
    value_stream_ = std::move(item);
    stream_step_ = 0;
  }

  // The pinned record, including its source-local handle and digest,
  // lives until the Commit ACK. No handle can escape into a wire record.
  const auto& record = value_stream_->records_.front();
  const auto chunks = ValueChunkCount(record.source_value_bytes_);
  if (!chunks || chunks > UINT32_MAX || stream_step_ > chunks + 1)
    co_return absl::ResourceExhaustedError("invalid slot value length");
  using Part = SnapshotRecord::Kind;
  const auto kind = !stream_step_            ? Part::kValueBegin
                    : stream_step_ <= chunks ? Part::kValueChunk
                                             : Part::kValueCommit;
  const auto ordinal = stream_step_ ? stream_step_ - 1 : 0;
  const auto offset = ordinal * kReplicationTransferBytes;
  const auto payload =
      kind == Part::kValueChunk
          ? std::min<std::uint64_t>(record.source_value_bytes_ - offset,
                                    kReplicationTransferBytes)
          : sizeof(std::uint64_t);
  const auto bytes = kRecordOverhead + record.key_.size() + payload;
  auto memory = TryReserveMemory(bytes);
  if (!memory || !state_->Reserve(state_->staging_bytes_, budget, bytes))
    co_return absl::ResourceExhaustedError(
        "slot value chunk exceeds staging limit");
  auto item = std::make_unique<Buffered>();
  item->charge_.Adopt(&*memory, bytes);
  item->kind_ = value_stream_->kind_;
  std::string chunk;
  if (kind == Part::kValueChunk) {
    auto data = co_await e.ReadFullSyncValueChunk(
        scan, slot, record.source_id_, offset, kReplicationTransferBytes);
    if (!data.ok()) co_return data.status();
    if (data->size() != payload)
      co_return absl::DataLossError("short slot value chunk");
    chunk = std::move(*data);
  }
  item->records_.push_back(ValueStreamRecord(
      record, kind, static_cast<std::uint32_t>(ordinal), std::move(chunk)));
  ++stream_step_;
  co_return item;
}

void SlotCaptureFlow::AdvanceSnapshot(RdbSnapshotCursor cursor) {
  // ReadRdbSnapshotBatch advances a partition only after its dirty keys
  // drain. The single outstanding frame rule means every earlier snapshot
  // record has already been acknowledged. Include empty and sparse slots.
  // Crossing an empty partition also constitutes scan progress.
  if (cursor.partition_index_ != cursor_.partition_index_) delta_burst_ = 0;
  cursor_ = cursor;
  snapshot_limit_ = std::min<std::size_t>(
      kLogicalStorageShards,
      worker_ + cursor.partition_index_ * state_->cut_.flows_);
  while (!deferred_.empty() && deferred_.begin()->first < snapshot_limit_) {
    auto it = deferred_.begin();
    ready_.splice(ready_.end(), it->second);
    deferred_.erase(it);
  }
}

void SlotCaptureFlow::Record(std::uint16_t slot, std::string_view key,
                             std::string_view value, ValueType type,
                             std::uint64_t logical_size,
                             std::uint64_t expire_at, std::uint64_t sequence,
                             std::uint64_t txid, bool deleted, bool grouped) {
  if (state_->failure_.load() != Failure::kNone) return;
  if (!Includes(slot)) {
    if (!txid) Publish(nullptr);
    return;
  }
  if (RedisSlot(key) != slot || sequence <= state_->Baseline(slot)) {
    state_->Fail(Failure::kGap);
    return;
  }
  // The scan will see a committed write to an unstarted partition. An
  // undecided transaction still needs its command rollback checkpoint.
  if (!txid && Folding(slot)) {
    if (!scanning_ || slot != snapshot_limit_) return;
    // A latest-version lookup needs only the identity. In particular an
    // unseen large value must not overflow the ordered delta log first.
    const SnapshotRecord identity{.kind_ = deleted
                                               ? SnapshotRecord::Kind::kDelete
                                               : SnapshotRecord::Kind::kValue,
                                  .db_epoch_ = state_->cut_.db_epoch_,
                                  .mutation_sequence_ = sequence,
                                  .key_ = std::string(key),
                                  .value_ = {}};
    if (Fold(slot, std::span(&identity, 1))) return;
  }
  // Group root bytes contain local physical references. They must never be
  // treated as a logical value by a receiving storage engine.
  if (grouped) value = {};
  if ((grouped && !txid) ||
      (!grouped && !deleted && type == ValueType::kString &&
       logical_size != value.size())) {
    state_->Fail(Failure::kUnsupported);
    return;
  }
  const auto bytes = kRecordOverhead + key.size() + value.size();
  if (!state_->Reserve(state_->log_bytes_, state_->plan_.log_bytes_, bytes))
    return;
  auto memory = TryReserveMemory(bytes);
  if (!memory) {
    state_->log_bytes_.fetch_sub(bytes, std::memory_order_relaxed);
    state_->Fail(Failure::kOverflow);
    return;
  }
  progress_.retained_bytes_ += bytes;
  std::unique_ptr<Buffered> standalone;
  Buffered* item = nullptr;
  if (txid) {
    auto& batch = pending_[txid];
    if (!batch) batch = std::make_unique<Buffered>();
    item = batch.get();
  } else {
    standalone = std::make_unique<Buffered>();
    item = standalone.get();
  }
  if (item->charge_.bytes()) {
    item->charge_.Resize(item->charge_.bytes() + bytes);
    memory->Release();
  } else {
    item->charge_.Adopt(&*memory, bytes);
  }
  item->txid_ = txid;
  item->needs_images_ |= grouped;
  ++item->effects_;
  item->records_.push_back(SnapshotRecord{
      .kind_ = deleted   ? SnapshotRecord::Kind::kDelete
               : grouped ? SnapshotRecord::Kind::kValueBegin
                         : SnapshotRecord::Kind::kValue,
      .db_epoch_ = state_->cut_.db_epoch_,
      .mutation_sequence_ = sequence,
      .expire_at_ms_ = deleted ? 0 : expire_at,
      .value_type_ = deleted ? ValueType::kNone : type,
      .logical_size_ = deleted ? 0 : logical_size,
      .key_ = std::string(key),
      .value_ = deleted ? std::string{} : std::string(value),
  });
  if (!txid) Publish(std::move(standalone));
}

Task<absl::Status> StorageEngine::Impl::FinishCapturedTx(TxShardWrites& shard) {
  co_await ResolveCapturedGroups(shard, false);
  PublishCommittedFullSyncEffects(&shard);
  co_return co_await DiscardTxUndoLocal(shard.txid_);
}

// The caller still holds the participant's key locks. A grouped mutation
// may have published several transient roots (including incomplete Stream
// pages). Only the final root for a key is a portable transaction effect.
// Failure belongs to the migration, never to the committed client write.
Task<bool> StorageEngine::Impl::ResolveCapturedGroups(TxShardWrites& shard,
                                                      bool locked) {
  auto& store = CurrentStore();
  auto flow = store.slot_capture_;
  if (!flow) co_return true;
  auto found = flow->pending_.find(shard.txid_);
  if (found == flow->pending_.end() || !found->second->needs_images_)
    co_return true;
  // The participant decision owns this entry until return. flow keeps
  // its pending table alive even if cancellation detaches the worker.
  auto* event = found->second.get();
  auto& state = *flow->state_;
  if (state.failure_.load() != Failure::kNone) co_return false;
  std::optional<UnlockGuard> guard;
  if (!locked) {
    co_await store.store_state_mutex_.Lock();
    guard.emplace(&store.store_state_mutex_, store.worker_);
  }

  using Record = SnapshotRecord::Kind;
  auto& records = event->records_;
  // A pending transaction keeps an unstarted partition from entering
  // the scan. Its committed root will be read by that scan. Avoid a
  // whole-object read (and a log charge) merely to discard it at Commit.
  const auto slot = RedisSlot(records.front().key_);
  if (flow->Folding(slot) &&
      (!flow->scanning_ || slot != flow->snapshot_limit_)) {
    event->needs_images_ = false;
    co_return true;
  }
  std::unordered_set<std::string_view> seen;
  for (auto i = records.rbegin(); i != records.rend(); ++i) {
    if (!seen.emplace(i->key_).second) {
      i->mutation_sequence_ = 0;
      continue;
    }
    if (i->kind_ != Record::kValueBegin) continue;
    auto& p = PartitionForKey(store, i->key_);
    // Compensation may have restored a grouped predecessor as a compact
    // value. Resolve the exact restored version under the same key hold.
    const auto digest = ComputeDigest(i->key_);
    auto current =
        co_await FindVerifiedEntry(store, p.indexes_[0], digest, i->key_);
    if (!current.ok() || !*current ||
        (*current)->value_.mutation_sequence_ != i->mutation_sequence_) {
      state.Fail(Failure::kGap);
      co_return false;
    }
    const auto location = MaterializeIndexLocation(**current);
    auto loaded = co_await LoadValue(store, p, 0, i->key_, digest, location,
                                     ExtentsFor(store, *current));
    if (!loaded.ok() || state.failure_.load() != Failure::kNone) {
      state.Fail(Failure::kGap);
      co_return false;
    }
    auto bytes = loaded->value();
    auto memory = TryReserveMemory(bytes.size());
    if (!memory || !state.Reserve(state.log_bytes_, state.plan_.log_bytes_,
                                  bytes.size())) {
      state.Fail(Failure::kOverflow);
      co_return false;
    }
    flow->progress_.retained_bytes_ += bytes.size();
    event->charge_.Resize(event->charge_.bytes() + bytes.size());
    i->kind_ = Record::kValue;
    i->value_.assign(reinterpret_cast<const char*>(bytes.data()), bytes.size());
    i->logical_size_ = location.logical_size_;
    i->expire_at_ms_ = location.expire_at_ms_;
  }
  seen.clear();
  std::erase_if(records, [](const auto& r) { return !r.mutation_sequence_; });
  event->needs_images_ = false;
  co_return true;
}

void SlotCaptureFlow::Commit(const TxShardWrites& tx) {
  if (state_->failure_.load() != Failure::kNone) return;
  // The storage fence excludes selected mutations. Later transactions on
  // incumbent slots can neither extend nor invalidate the frozen history.
  if (state_->cut_frozen_.load()) {
    if (pending_.contains(tx.txid_)) state_->Fail(Failure::kGap);
    return;
  }
  if (tx.slot_rollback_changes_ > tx.dataset_changes_) {
    state_->Fail(Failure::kGap);
    return;
  }
  const auto changes = tx.dataset_changes_ - tx.slot_rollback_changes_;
  auto entry = pending_.find(tx.txid_);
  if (entry == pending_.end()) {
    if (!changes) return;
    // A transaction that reached the cut without an image is safe to
    // filter only if every published key belongs to another slot.
    if (tx.dataset_changes_ != tx.expiration_effects_.size() ||
        std::any_of(
            tx.expiration_effects_.begin(), tx.expiration_effects_.end(),
            [this](const auto& e) { return Includes(RedisSlot(e.key_)); })) {
      state_->Fail(Failure::kGap);
      return;
    }
    if (tx.dataset_changes_) Publish(nullptr);
    return;
  }
  // Cluster admits only same-slot transactions. Guard that assumption at
  // the storage boundary too. Never send a participant's partial effects.
  const auto& records = entry->second->records_;
  auto slot = RedisSlot(records.front().key_);
  if (entry->second->needs_images_ || entry->second->effects_ != changes ||
      !std::all_of(records.begin(), records.end(), [slot](const auto& r) {
        return RedisSlot(r.key_) == slot;
      })) {
    state_->Fail(Failure::kGap);
    return;
  }
  Publish(std::move(entry->second));
  pending_.erase(entry);
}

std::size_t SlotCaptureFlow::PendingCount(std::uint64_t txid) const {
  const auto it = pending_.find(txid);
  return it == pending_.end() ? 0 : it->second->records_.size();
}

void SlotCaptureFlow::Rebase(std::uint64_t txid, std::string_view key,
                             std::uint64_t sequence) {
  auto entry = pending_.find(txid);
  if (entry == pending_.end() || !entry->second->needs_images_) return;
  auto& records = entry->second->records_;
  for (auto i = records.rbegin(); i != records.rend(); ++i) {
    if (i->key_ != key) continue;
    if (i->kind_ == SnapshotRecord::Kind::kValueBegin)
      i->mutation_sequence_ = sequence;
    return;
  }
}

// Collection ingest publishes intermediate roots under an isolated undo
// journal, then counts one logical change. Keep the final image and reuse
// rollback accounting for only the superseded records of this command.
void SlotCaptureFlow::SquashRestore(std::uint64_t txid, std::size_t prefix,
                                    std::string_view key) {
  auto entry = pending_.find(txid);
  if (entry == pending_.end()) return;
  auto& records = entry->second->records_;
  if (prefix >= records.size() || records.size() - prefix == 1) return;
  for (std::size_t i = prefix; i < records.size(); ++i) {
    if (records[i].key_ != key) {
      state_->Fail(Failure::kGap);
      return;
    }
  }
  std::swap(records[prefix], records.back());
  Rollback(txid, prefix + 1);
}

void SlotCaptureFlow::Rollback(std::uint64_t txid, std::size_t keep) {
  auto entry = pending_.find(txid);
  if (entry == pending_.end()) return;
  auto& item = *entry->second;
  if (!keep) {
    Release(item.charge_.bytes());
    pending_.erase(entry);
    return;
  }
  if (keep > item.records_.size()) {
    state_->Fail(Failure::kGap);
    return;
  }
  // No grouped payload has been materialized yet. Return the same byte
  // charge that Record reserved, without touching earlier commands.
  std::size_t bytes = 0;
  while (item.records_.size() > keep) {
    const auto& r = item.records_.back();
    bytes += kRecordOverhead + r.key_.size() + r.value_.size();
    item.records_.pop_back();
  }
  Release(bytes);
  item.charge_.Resize(item.charge_.bytes() - bytes);
  item.effects_ = keep;
  item.needs_images_ = std::any_of(
      item.records_.begin(), item.records_.end(), [](const auto& r) {
        return r.kind_ == SnapshotRecord::Kind::kValueBegin;
      });
}

Task<absl::StatusOr<SlotCaptureCut>> SlotCaptureSource::Begin(
    StorageEngine& engine, const SlotCapturePlan& plan,
    const SlotCaptureView& view) {
  auto& e = *engine.impl_;
  if (bycorf::ThisWorker().id_ != 0 || e.options_.database_count_ != 1 ||
      !ValidPlan(plan, view))
    co_return absl::InvalidArgumentError("invalid slot capture plan or source");

  // An admitted command can itself need the system root lock. Drain first
  // and bound the wait so a long command cannot stall new traffic. Active
  // retries only read the existing cut and need no admission barrier.
  using Clock = std::chrono::steady_clock;
  const auto deadline = SlotCaptureState::Deadline(plan.max_write_pause_ms_);
  const auto over_budget = [&] { return Clock::now() >= deadline; };
  if (engine.SlotTransferPaused())
    co_return absl::UnavailableError("another slot cut is in progress");
  const bool gated = !e.slot_capture_active_.load();
  absl::Cleanup gates = [&] {
    if (gated) e.slot_gate_.Open();
  };
  if (gated) {
    e.slot_gate_.Close(plan.claim_.slots_);
    auto drained =
        co_await e.DrainSlotGate(engine, plan.claim_.slots_, deadline);
    if (!drained.ok()) co_return drained;
  }
  if (over_budget() || !TrySlotCutLock(e.system_state_mutex_))
    co_return absl::UnavailableError(
        "retry slot cut after system state update");
  UnlockGuard guard(&e.system_state_mutex_, bycorf::ThisWorker().self_);
  if (e.RuntimeFailureLatched() || e.import_active_.load() ||
      e.slot_paused_.load() || e.system_state_.full_sync_session_id_ ||
      e.db_changes_ || e.replica_loading_.load() ||
      e.replica_recovery_fenced_.load())
    co_return Stale();

  if (const auto& previous = e.slot_capture_state_) {
    if (e.slot_capture_active_.load()) {
      if (previous->plan_ != plan || previous->view_ != view) co_return Stale();
      auto status = previous->Status();
      if (!status.ok()) co_return status;
      co_return previous->cut_;
    }
    const auto& old = previous->cut_.token_.id_;
    const auto& id = plan.claim_.id_;
    if (old.cluster_root_ != id.cluster_root_ ||
        old.genesis_commit_index_ != id.genesis_commit_index_ ||
        old.resize_seq_ >= id.resize_seq_ ||
        old.claim_index_ >= id.claim_index_)
      co_return Stale();
  }

  if (!gated) co_return Stale();
  auto state = std::make_shared<SlotCaptureState>();
  state->plan_ = plan;
  state->view_ = view;
  for (auto slot : plan.claim_.slots_) state->slots_.set(slot);
  auto& cut = state->cut_;
  cut.token_ = {plan.claim_.id_, plan.source_assignment_, view.boot_,
                view.history_, NewGeneration()};
  if (!cut.token_.generation_)
    co_return absl::OutOfRangeError("slot capture generation exhausted");
  cut.flows_ = e.worker_count_;
  cut.baseline_.resize(plan.claim_.slots_.size());

  // The scoped drain also covers active expiration, including its
  // disk-full fallback. Other partitions can continue expiring keys.
  e.slot_capture_active_.store(true);
  cut.time_ms_ = UnixTimeMillis();
  cut.db_epoch_ = e.DbEpoch(0);
  const auto prior = std::exchange(e.slot_capture_state_, state);

  for (unsigned w = 0; w < e.worker_count_; ++w) {
    auto install = [&e, &engine, &state, w, deadline]() -> Task<absl::Status> {
      auto& store = e.CurrentStore();
      if (Clock::now() >= deadline ||
          !TrySlotCutLock(store.replica_apply_mutex_))
        co_return absl::UnavailableError("retry slot cut after replica apply");
      UnlockGuard replica(&store.replica_apply_mutex_, store.worker_);
      if (!TrySlotCutLock(store.store_state_mutex_))
        co_return absl::UnavailableError("retry slot cut after storage update");
      UnlockGuard writer(&store.store_state_mutex_, store.worker_);
      if (store.rdb_snapshot_ || store.slot_capture_ ||
          !store.tx_undo_.empty() || e.RuntimeFailureLatched())
        co_return Stale();
      const auto& slots = state->plan_.claim_.slots_;
      for (std::size_t i = 0; i < slots.size(); ++i) {
        if (slots[i] % e.worker_count_ != w) continue;
        const auto& p = e.PartitionFor(store, slots[i]);
        if (p.active_slot_mutations_ || p.indexes_.hidden_ || p.replica_sync_ ||
            p.replica_value_stage_ ||
            p.replica_candidate_epoch_ != p.replication_epoch_ ||
            p.mutation_sequence_ == UINT64_MAX)
          co_return Stale();
        state->cut_.baseline_[i] = p.mutation_sequence_;
      }
      // Install the worker's publication hook before reopening admission.
      // Rolling capture subscribes each partition lazily, like native FULL.
      auto flow = std::make_shared<SlotCaptureFlow>();
      flow->state_ = state;
      flow->worker_ = w;
      flow->engine_ = &engine;
      store.slot_capture_ = std::move(flow);
      if (state->plan_.rolling_snapshot_) co_return absl::OkStatus();
      auto status = e.BeginRdbSnapshot(state->cut_.token_.generation_,
                                       state->cut_.time_ms_);
      if (!status.ok()) store.slot_capture_.reset();
      co_return status;
    };
    absl::Status status;
    if (w == 0)
      status = co_await install();
    else
      status = co_await bycorf::SubmitTaskTo(w, install);
    // An owner hop already in progress must finish even on timeout.
    // Never return a successful cut after exhausting the pause budget.
    if (status.ok() && over_budget())
      status = absl::DeadlineExceededError("slot capture pause limit reached");
    if (!status.ok()) {
      // A partial installation is never published. Do not extend the slot
      // pause to cover cleanup on a busy worker. Keep competing cuts out
      // with the active token until every installed reader is gone.
      state->Fail(Failure::kCancelled);
      state->draining_ = true;
      guard.Unlock();
      std::move(gates).Invoke();
      auto cleanup = co_await Drain(engine);
      state->draining_ = false;
      if (!cleanup.ok()) co_return cleanup;
      e.slot_capture_state_ = prior;
      e.slot_capture_active_.store(false);
      co_return status;
    }
  }
  co_return cut;
}

Task<absl::Status> SlotCaptureSource::Drain(StorageEngine& engine) {
  auto& e = *engine.impl_;
  for (unsigned w = 0; w < e.worker_count_; ++w) {
    auto end = [&e]() -> Task<absl::Status> {
      auto& store = e.CurrentStore();
      auto flow = store.slot_capture_;
      if (!flow) co_return absl::OkStatus();
      if (!flow->state_->plan_.rolling_snapshot_) {
        auto status =
            co_await e.EndRdbSnapshot(flow->state_->cut_.token_.generation_);
        if (!status.ok()) co_return status;
      }
      // Drain yielding snapshot readers and local pacing waits. An in-flight
      // exchange can wait on a peer indefinitely, so it keeps its own flow
      // reference and must pass the revocation check before sending again.
      if (flow->channel_) flow->channel_->Abort();
      while (flow->reading_ || flow->pacing_ || flow->channel_) {
        auto wait = co_await bycorf::SleepFor(*store.worker_,
                                              std::chrono::milliseconds(1));
        if (!wait.ok()) co_return wait;
      }
      flow->EndScan();
      flow->Release(flow->progress_.retained_bytes_);
      store.slot_capture_.reset();
      co_return absl::OkStatus();
    };
    absl::Status status;
    if (w == 0)
      status = co_await end();
    else
      status = co_await bycorf::SubmitTaskTo(w, end);
    if (!status.ok()) co_return status;
  }
  co_return absl::OkStatus();
}

Task<absl::Status> SlotCaptureSource::Cancel(StorageEngine& engine,
                                             const SlotCaptureToken& token) {
  if (bycorf::ThisWorker().id_ != 0) co_return Stale();
  auto& e = *engine.impl_;
  co_await e.system_state_mutex_.Lock();
  UnlockGuard guard(&e.system_state_mutex_, bycorf::ThisWorker().self_);
  auto state = e.slot_capture_state_;
  if (e.slot_paused_.load()) co_return Stale();
  if (!state || state->cut_.token_ != token) co_return Stale();
  if (!e.slot_capture_active_.load()) co_return absl::OkStatus();
  if (state->draining_)
    co_return absl::UnavailableError("slot capture is draining");
  state->draining_ = true;
  state->Fail(Failure::kCancelled);
  // A snapshot reader may be queued behind an EXEC holding its key while
  // FUNCTION FLUSH needs this lock. Revoke before unlock, then let EXEC
  // finish. Keep the cut active through Drain so no other cut can reuse it.
  guard.Unlock();
  absl::Cleanup done = [&] { state->draining_ = false; };
  auto status = co_await Drain(engine);
  if (status.ok()) e.slot_capture_active_.store(false);
  co_return status;
}

absl::StatusOr<SlotCaptureProgress> SlotCaptureSource::Progress(
    StorageEngine& engine, const SlotCaptureToken& token, unsigned flow) {
  auto& e = *engine.impl_;
  auto& store = e.CurrentStore();
  const auto& local = store.slot_capture_;
  if (!local) return Stale();
  if (auto check = local->Check(token, flow); !check.ok()) return check;
  const bool invalid =
      local->state_->plan_.rolling_snapshot_
          ? store.selected_scan_ &&
                store.selected_scan_->session_.db_epoch_invalidated_
          : !store.rdb_snapshot_ || store.rdb_snapshot_->invalidated_ ||
                store.rdb_snapshot_->id_ != token.generation_;
  if (e.RuntimeFailureLatched() || invalid) {
    local->state_->Fail(Failure::kGap);
    return local->state_->Status();
  }
  auto progress = local->progress_;
  progress.pending_transactions_ = local->pending_.size();
  progress.inflight_frames_ = local->outstanding_.size();
  for (const auto& item : local->outstanding_)
    progress.inflight_bytes_ += item->charge_.bytes();
  progress.admitted_bytes_ = local->state_->admitted_bytes_.load();
  progress.backpressure_waits_ = local->state_->backpressure_waits_.load();
  return progress;
}

Task<absl::StatusOr<SlotCaptureSource::Frame>> SlotCaptureSource::Peek(
    StorageEngine& engine, const SlotCaptureToken& token, unsigned flow) {
  auto initial = Progress(engine, token, flow);
  if (!initial.ok()) co_return initial.status();
  auto& e = *engine.impl_;
  auto& store = e.CurrentStore();
  auto local = store.slot_capture_;
  auto& state = *local->state_;
  auto& progress = local->progress_;
  if (local->reading_)
    co_return absl::FailedPreconditionError("slot capture read already active");
  if (!local->outstanding_.empty()) co_return local->outstanding_.front().get();
  if (progress.acknowledged_frame_ == UINT64_MAX) {
    state.Fail(Failure::kGap);
    co_return state.Status();
  }
  local->reading_ = true;
  absl::Cleanup reading = [&local] { local->reading_ = false; };

  std::unique_ptr<SlotCaptureFlow::Buffered> item;
  // Drain a bounded burst from completed partitions between baseline
  // records. A continuous writer must not starve the remaining scan.
  while (!progress.snapshot_complete_ &&
         (local->value_stream_ || !local->baseline_page_.empty() ||
          local->ready_.empty() ||
          local->delta_burst_ >= SlotCaptureFlow::kMaxDeltaBurst)) {
    if (auto status = state.Status(); !status.ok()) co_return status;
    if (state.plan_.rolling_snapshot_) {
      auto result = co_await local->ReadBaseline();
      if (!result.ok()) {
        state.Fail(Failure::kGap);
        co_return result.status();
      }
      item = std::move(*result);
      if (!item) {
        co_await bycorf::Yield(*store.worker_);
        continue;
      }
      item->first_ = item->next_ = progress.acknowledged_position_;
      break;
    }
    auto batch = co_await e.ReadRdbSnapshotBatch(
        token.generation_, local->cursor_, 1, state.plan_.staging_bytes_);
    if (!batch.ok()) {
      state.Fail(Failure::kGap);
      co_return batch.status();
    }
    if (auto status = state.Status(); !status.ok()) co_return status;
    local->AdvanceSnapshot(batch->cursor_);
    if (batch->values_.empty() && !batch->done_) {
      co_await bycorf::Yield(*store.worker_);
      continue;
    }
    item = std::make_unique<SlotCaptureFlow::Buffered>();
    item->first_ = item->next_ = progress.acknowledged_position_;
    if (batch->values_.empty()) {
      item->kind_ = Kind::kSnapshotEnd;
      break;
    }
    if (batch->values_.size() != 1) {
      state.Fail(Failure::kGap);
      co_return state.Status();
    }
    auto& v = batch->values_.front();
    if (v.collection_token_) {
      state.Fail(Failure::kUnsupported);
      co_return state.Status();
    }
    const auto slot = RedisSlot(v.key_);
    if (v.db_id_ || !local->Includes(slot) || slot != local->snapshot_limit_ ||
        !v.mutation_sequence_ || v.mutation_sequence_ > state.Baseline(slot)) {
      state.Fail(Failure::kGap);
      co_return state.Status();
    }
    const auto bytes =
        kRecordOverhead + v.key_.size() + v.value_.encoded_.size();
    auto memory = TryReserveMemory(bytes);
    if (!memory || !state.Reserve(state.staging_bytes_,
                                  state.plan_.staging_bytes_, bytes)) {
      state.Fail(Failure::kOverflow);
      co_return state.Status();
    }
    item->charge_.Adopt(&*memory, bytes);
    item->records_.push_back(SnapshotRecord{
        .db_epoch_ = state.cut_.db_epoch_,
        .mutation_sequence_ = v.mutation_sequence_,
        .expire_at_ms_ = v.value_.expire_at_ms_,
        .value_type_ = v.value_.value_type_,
        .logical_size_ = v.value_.logical_size_,
        .key_ = std::move(v.key_),
        .value_ = std::move(v.value_.encoded_),
    });
    break;
  }
  if (!item) {
    const auto current = progress.acknowledged_position_;
    const auto next = local->positions_.empty() ? progress.produced_position_
                                                : local->positions_.front();
    if (current < next) {
      item = std::make_unique<SlotCaptureFlow::Buffered>();
      item->kind_ = Kind::kSkip;
      item->first_ = current;
      item->next_ = next;
    } else if (!local->ready_.empty() && current == next) {
      item = std::move(local->ready_.front());
      local->ready_.pop_front();
      item->first_ = current;
      item->next_ = current + 1;
    } else if (current == progress.produced_position_) {
      if (!local->final_position_ || local->sent_.ended_) co_return Frame{};
      if (current != *local->final_position_ || !local->pending_.empty()) {
        state.Fail(Failure::kGap);
        co_return state.Status();
      }
      item = std::make_unique<SlotCaptureFlow::Buffered>();
      item->kind_ = Kind::kEndCut;
      item->first_ = item->next_ = current;
    } else {
      state.Fail(Failure::kGap);
      co_return state.Status();
    }
  }
  if (auto status = Progress(engine, token, flow); !status.ok())
    co_return status.status();
  item->snapshot_limit_ = local->snapshot_limit_;
  item->flow_ = flow;
  item->number_ = progress.acknowledged_frame_ + 1;
  local->outstanding_.push_back(std::move(item));
  co_return local->outstanding_.front().get();
}

absl::Status SlotCaptureSource::Ack(StorageEngine& engine,
                                    const SlotCaptureToken& token,
                                    unsigned flow, std::uint64_t number) {
  auto status = Progress(engine, token, flow);
  if (!status.ok()) return status.status();
  auto& local = *engine.impl_->CurrentStore().slot_capture_;
  if (local.sending_)
    return absl::FailedPreconditionError("transport owns frame");
  return local.Acknowledge(engine, token, number);
}

absl::Status SlotCaptureFlow::Acknowledge(StorageEngine& engine,
                                          const SlotCaptureToken& token,
                                          std::uint64_t number) {
  auto& local = *this;
  auto& progress = local.progress_;
  if (number && number == progress.acknowledged_frame_) return absl::OkStatus();
  if (local.outstanding_.empty() ||
      number != local.outstanding_.front()->number_)
    return absl::InvalidArgumentError(
        "noncontiguous slot capture acknowledgement");
  const auto& item = local.outstanding_.front();
  if (item->kind_ == Kind::kSnapshotEnd) progress.snapshot_complete_ = true;
  if (item->kind_ == Kind::kSnapshot || item->kind_ == Kind::kReplacement) {
    const bool committed =
        !local.value_stream_ ||
        item->records_.front().kind_ == SnapshotRecord::Kind::kValueCommit;
    if (local.state_->plan_.rolling_snapshot_ && committed) {
      auto& e = *engine.impl_;
      const auto& records =
          local.value_stream_ ? local.value_stream_->records_ : item->records_;
      const auto scan =
          StorageEngine::Impl::ScanSession::Slot(token.generation_);
      if (item->kind_ == Kind::kSnapshot) {
        e.AcknowledgePartitionSnapshotRecords(scan, item->snapshot_limit_,
                                              records);
      } else {
        e.AcknowledgePartitionFullSyncOverrides(scan, item->snapshot_limit_,
                                                records);
      }
      if (local.value_stream_) {
        local.state_->staging_bytes_.fetch_sub(
            local.value_stream_->charge_.bytes(), std::memory_order_relaxed);
        local.value_stream_.reset();
      }
    }
    local.delta_burst_ = 0;
    local.state_->staging_bytes_.fetch_sub(item->charge_.bytes(),
                                           std::memory_order_relaxed);
  }
  if (item->kind_ == Kind::kDelta || item->kind_ == Kind::kHashEdit) {
    assert(!local.positions_.empty() &&
           local.positions_.front() == item->first_);
    local.Release(item->charge_.bytes());
    local.positions_.pop_front();
    if (!progress.snapshot_complete_) ++local.delta_burst_;
  }
  progress.acknowledged_frame_ = number;
  progress.acknowledged_position_ = item->next_;
  local.outstanding_.pop_front();
  return absl::OkStatus();
}

}  // namespace lavik::storage
