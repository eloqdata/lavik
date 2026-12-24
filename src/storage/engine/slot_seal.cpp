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

#include <algorithm>
#include <chrono>

#include "absl/cleanup/cleanup.h"
#include "impl.h"
#include "lavik/command.h"
#include "slot_capture.h"
#include "slot_import.h"
#include "slot_transfer.h"
#include "slot_wire.h"

namespace lavik::storage {
namespace {
using Phase = SlotSealPhase;
using slot_wire::Reader;
using slot_wire::Writer;

absl::Status Conflict() {
  return absl::FailedPreconditionError(
      "slot barrier does not match active migration");
}

bool ValidFrontier(const DurabilityFrontier& f) {
  return !f.history_context_.empty() && f.history_context_.size() <= 4096 &&
         !f.flow_cursors_.empty() && f.flow_cursors_.size() <= 16384 &&
         std::all_of(f.flow_cursors_.begin(), f.flow_cursors_.end(),
                     [](auto n) { return n != 0; });
}

void PutFrontier(Writer& w, const DurabilityFrontier& f) {
  w.Blob(f.history_context_);
  w.Positions(f.flow_cursors_);
}

bool ReadFrontier(Reader& r, DurabilityFrontier& f) {
  return r.Blob(f.history_context_) && r.Positions(f.flow_cursors_);
}

// SnapshotEnd and EndCut both consume a frame number even on an empty
// flow. A matching tail position alone cannot prove either boundary.
bool AtCut(const SlotTransferProgress& flow, std::uint64_t position) {
  return flow.snapshot_done_ && flow.ended_ && flow.number_ >= 2 &&
         flow.next_ == position;
}

}  // namespace

SlotDigest SlotEpochDigest(const std::vector<std::uint64_t>& epochs) {
  Writer w;
  w.Positions(epochs);
  return SlotHash(w.bytes);
}

std::string EncodeSlotSeal(const SlotSeal& s) {
  Writer w;
  w.U(1);
  w.U(static_cast<unsigned>(s.phase_));
  w.U(s.target_);
  w.Fixed(s.session_);
  w.U(s.storage_set_id_);
  w.U(s.db_epoch_);
  w.U(s.claim_index_);
  w.U(s.slots_.size());
  for (auto slot : s.slots_) w.U(slot);
  w.U(s.stop_index_);
  w.U(s.time_ms_);
  w.U(s.catalog_.catalog_generation_);
  w.U(s.catalog_.dump_crc64_);
  PutFrontier(w, s.source_);
  PutFrontier(w, s.target_frontier_);
  w.Positions(s.positions_);
  w.Fixed(s.transcript_);
  w.Fixed(s.epochs_);
  w.Fixed(s.source_receipt_);
  return std::move(w.bytes);
}

absl::StatusOr<SlotSeal> DecodeSlotSeal(std::string_view bytes) {
  Reader r{bytes};
  SlotSeal s;
  std::uint64_t version, count;
  if (!r.U(version) || version != 1 || !r.U(s.phase_) ||
      s.phase_ < Phase::kReceiving || s.phase_ > Phase::kSealed ||
      !r.U(s.target_) || !r.Fixed(s.session_) || s.session_ == SlotDigest{} ||
      !r.U(s.storage_set_id_) || !s.storage_set_id_ || !r.U(s.db_epoch_) ||
      !s.db_epoch_ || !r.U(s.claim_index_) || !s.claim_index_ || !r.U(count) ||
      !count || count >= kLogicalStorageShards)
    return absl::DataLossError("malformed slot barrier identity");
  s.slots_.resize(count);
  for (std::size_t i = 0; i < count; ++i) {
    auto& slot = s.slots_[i];
    if (!r.U(slot) || slot >= kLogicalStorageShards ||
        (i && slot <= s.slots_[i - 1]))
      return absl::DataLossError("invalid slot barrier coverage");
  }
  if (!r.U(s.stop_index_) || !r.U(s.time_ms_) ||
      !r.U(s.catalog_.catalog_generation_) || !r.U(s.catalog_.dump_crc64_) ||
      !ReadFrontier(r, s.source_) || !ReadFrontier(r, s.target_frontier_) ||
      !r.Positions(s.positions_) || !r.Fixed(s.transcript_) ||
      !r.Fixed(s.epochs_) || !r.Fixed(s.source_receipt_) || !r.bytes.empty())
    return absl::DataLossError("malformed slot barrier");
  if (s.phase_ == Phase::kReceiving) {
    if (!s.target_ || s.stop_index_ || s.time_ms_ || !s.positions_.empty() ||
        s.epochs_ != SlotDigest{} || s.source_receipt_ != SlotDigest{} ||
        s.transcript_ != SlotDigest{} ||
        s.catalog_ != CatalogDurabilityToken{} ||
        s.source_ != DurabilityFrontier{} ||
        s.target_frontier_ != DurabilityFrontier{})
      return absl::DataLossError("invalid receiving marker");
  } else if (s.stop_index_ <= s.claim_index_ || !s.time_ms_ ||
             !ValidFrontier(s.source_) || s.epochs_ == SlotDigest{} ||
             s.target_ != (s.source_receipt_ != SlotDigest{}) ||
             s.positions_.size() != s.source_.flow_cursors_.size() ||
             (s.target_ ? !ValidFrontier(s.target_frontier_)
                        : s.target_frontier_ != DurabilityFrontier{}) ||
             // A stops before sending EndCut. B can only stop after it
             // has matched the complete transcript in A's sealed receipt.
             ((s.phase_ == Phase::kSealed || s.target_) !=
              (s.transcript_ != SlotDigest{}))) {
    return absl::DataLossError("invalid stopped or sealed frontier");
  }
  return s;
}

SlotDigest SlotTransfer::Receipt(const SlotSeal& seal) {
  return SlotHash(EncodeSlotSeal(seal));
}

absl::StatusOr<SlotBarrier> SlotTransfer::Evidence(const SlotTransferSession& s,
                                                   const SlotSeal* a,
                                                   const SlotSeal* b) {
  if (!ValidSlotSession(s) || (b && !a)) return Conflict();
  SlotBarrier out{.source_storage_ = s.source_storage_,
                  .session_ = Identity(s)};
  if (!a) return out;
  auto matches = [&](const SlotSeal& proof) {
    return proof.phase_ == Phase::kSealed && proof.session_ == out.session_ &&
           proof.claim_index_ == s.plan_.claim_.id_.claim_index_ &&
           proof.slots_ == s.plan_.claim_.slots_ &&
           proof.source_.history_context_ == s.source_context_ &&
           proof.positions_.size() == s.cut_.flows_ &&
           DecodeSlotSeal(EncodeSlotSeal(proof)).ok();
  };
  if (!matches(*a) || a->target_ || a->storage_set_id_ != s.source_storage_ ||
      a->db_epoch_ != s.cut_.db_epoch_)
    return Conflict();
  out.source_stop_index_ = a->stop_index_;
  out.source_receipt_ = Receipt(*a);
  if (!b) return out;
  if (!matches(*b) || !b->target_ ||
      b->storage_set_id_ != s.plan_.claim_.id_.storage_set_id_ ||
      b->target_frontier_.flow_cursors_.size() != s.target_flows_ ||
      b->target_frontier_.history_context_ != s.target_context_ ||
      b->stop_index_ <= a->stop_index_ ||
      b->source_receipt_ != out.source_receipt_ || b->source_ != a->source_ ||
      b->positions_ != a->positions_ || b->transcript_ != a->transcript_ ||
      b->catalog_.dump_crc64_ != a->catalog_.dump_crc64_)
    return Conflict();
  out.target_stop_index_ = b->stop_index_;
  out.target_receipt_ = Receipt(*b);
  return out;
}

void StorageEngine::Impl::SlotGate::Close(
    std::span<const std::uint16_t> slots) noexcept {
  assert(!closed_.load());
  std::array<std::uint64_t, kLogicalStorageShards / 64> bits{};
  for (auto slot : slots) bits[slot / 64] |= std::uint64_t{1} << (slot % 64);
  for (std::size_t i = 0; i < bits.size(); ++i)
    words_[i].store(bits[i], std::memory_order_relaxed);
  closed_.store(true, std::memory_order_release);
}

bool StorageEngine::SlotTransferPaused() const noexcept {
  return impl_->slot_gate_.closed_.load(std::memory_order_acquire);
}

bool StorageEngine::SlotTransferPaused(std::uint16_t slot) const noexcept {
  return impl_->slot_gate_.Contains(slot);
}

// A request stays on its coordinator's list across owner hops. The message
// to each worker is ordered after publication of the mask. An entrant must
// either see the mask or already be visible to that worker's drain. Do not
// hold the system lock while draining commands: an admitted EXEC can
// still need it.
Task<absl::Status> StorageEngine::Impl::DrainSlotGate(
    StorageEngine& engine, std::span<const std::uint16_t> slots,
    std::chrono::steady_clock::time_point deadline) {
  // The second pass runs under the system lock after closing storage
  // publication. It only observes outstanding low-level mutations.
  const bool commands = !slot_paused_.load();
  for (unsigned w = 0; w < worker_count_; ++w) {
    auto drain = [&]() -> Task<absl::Status> {
      auto& store = CurrentStore();
      auto busy = [&] {
        if (commands && SlotCommandGuard::Conflicts(engine)) return true;
        for (auto slot : slots)
          if (slot % worker_count_ == w &&
              PartitionFor(store, slot).active_slot_mutations_)
            return true;
        return false;
      };
      while (busy()) {
        const auto now = std::chrono::steady_clock::now();
        if (now >= deadline)
          co_return absl::DeadlineExceededError("slot drain timed out");
        auto waited = co_await bycorf::SleepFor(
            *store.worker_, std::min<std::chrono::steady_clock::duration>(
                                deadline - now, std::chrono::milliseconds(1)));
        if (!waited.ok()) co_return waited;
      }
      co_return absl::OkStatus();
    };
    auto status = co_await bycorf::SubmitTaskTo(w, drain);
    if (!status.ok()) co_return status;
  }
  co_return absl::OkStatus();
}

// MakeDurable requires a quiescent population. Here an unrelated write
// may start at any point. First wait for previously accepted transaction
// decisions (which can append on another owner), then fence each owner's
// accepted block prefixes. Neither wait follows a moving high-water mark.
Task<absl::Status> StorageEngine::Impl::FlushSlotCut(
    std::chrono::steady_clock::time_point deadline) {
  using Clock = std::chrono::steady_clock;
  for (unsigned w = 0; w < worker_count_; ++w) {
    auto decisions = [&]() -> Task<absl::Status> {
      auto& store = CurrentStore();
      const auto accepted = store.tx_commit_accepted_;
      while (store.tx_commit_completed_ < accepted) {
        if (DurabilityFailed())
          co_return absl::FailedPreconditionError("transaction commit failed");
        if (Clock::now() >= deadline)
          co_return absl::DeadlineExceededError("slot commit drain timed out");
        auto waited = co_await bycorf::SleepFor(*store.worker_,
                                                std::chrono::milliseconds(1));
        if (!waited.ok()) co_return waited;
      }
      co_return absl::OkStatus();
    };
    auto status = co_await bycorf::SubmitTaskTo(w, decisions);
    if (!status.ok()) co_return status;
  }
  for (unsigned w = 0; w < worker_count_; ++w) {
    if (Clock::now() >= deadline)
      co_return absl::DeadlineExceededError("slot flush timed out");
    auto flush = [this] { return FlushAcceptedPrefixLocal(CurrentStore()); };
    auto status = co_await bycorf::SubmitTaskTo(w, flush);
    if (!status.ok()) co_return status;
  }
  if (DurabilityFailed())
    co_return absl::FailedPreconditionError("slot durability failed");
  co_return absl::OkStatus();
}

std::optional<SlotSeal> SlotTransfer::Inspect(StorageEngine& engine) {
  assert(bycorf::ThisWorker().id_ == 0);
  if (auto& seal = engine.impl_->system_state_.slot_seal_) return *seal;
  return std::nullopt;
}

// Caller holds the worker-zero system lock. The same common root commit
// used by Claim prevents a partially written device set from proving Seal.
Task<absl::Status> SlotTransfer::Persist(StorageEngine& engine,
                                         std::shared_ptr<const SlotSeal> seal) {
  auto& e = *engine.impl_;
  if (seal) {
    auto check = DecodeSlotSeal(EncodeSlotSeal(*seal));
    if (!check.ok()) co_return check.status();
  }
  auto next = e.system_state_;
  next.slot_seal_ = std::move(seal);
  next.clean_shutdown_proof_.clear();
  co_return co_await e.CommitSystemState(std::move(next), {}, false, true);
}

Task<absl::Status> SlotTransfer::StopSource(StorageEngine& engine,
                                            const SlotTransferSession& s,
                                            const SlotBarrier& committed,
                                            const Sample& sample) {
  if (committed.source_storage_ != s.source_storage_ ||
      committed.session_ != Identity(s))
    co_return Conflict();
  co_return co_await Pause(engine, s, committed.source_stop_index_, nullptr,
                           sample);
}

Task<absl::Status> SlotTransfer::Pause(StorageEngine& engine,
                                       const SlotTransferSession& s,
                                       std::uint64_t index,
                                       const SlotSeal* source,
                                       const Sample& sample) {
  if (bycorf::ThisWorker().id_ || !sample || !ValidSlotSession(s) ||
      index <= s.cut_.token_.id_.claim_index_ || !s.plan_.max_write_pause_ms_)
    co_return Conflict();
  auto& e = *engine.impl_;
  const auto identity = Identity(s);
  const bool target = source != nullptr;
  if (source && (source->stop_index_ >= index || !Evidence(s, source).ok()))
    co_return Conflict();
  if (auto old = Inspect(engine); old && old->phase_ != Phase::kReceiving) {
    if (old->session_ != identity || old->stop_index_ != index ||
        old->target_ != target || old->slots_ != s.plan_.claim_.slots_ ||
        (target && old->source_receipt_ != Receipt(*source)))
      co_return Conflict();
    co_return absl::OkStatus();
  }

  const auto deadline = SlotCaptureState::Deadline(s.plan_.max_write_pause_ms_);
  auto expired = [&] { return std::chrono::steady_clock::now() >= deadline; };
  if (engine.SlotTransferPaused()) co_return Conflict();
  // Do not install even a transient mask on behalf of a stale or unrelated
  // session. Repeat the checks under the lock after the worker drain.
  if (target) {
    if (!e.slot_transfer_ || e.slot_transfer_->identity_ != identity)
      co_return Conflict();
  } else if (!e.slot_capture_active_.load() || !e.slot_capture_state_ ||
             e.slot_capture_state_->plan_ != s.plan_ ||
             e.slot_capture_state_->cut_ != s.cut_ ||
             e.storage_set_id_ != s.source_storage_) {
    co_return Conflict();
  }
  e.slot_gate_.Close(s.plan_.claim_.slots_);
  absl::Cleanup gate = [&] { e.slot_gate_.Open(); };
  auto status =
      co_await e.DrainSlotGate(engine, s.plan_.claim_.slots_, deadline);
  if (!status.ok()) co_return status;
  if (expired() || !TrySlotCutLock(e.system_state_mutex_))
    co_return absl::UnavailableError(
        "slot stop blocked by system state update");
  UnlockGuard lock(&e.system_state_mutex_, bycorf::ThisWorker().self_);
  if (!e.system_state_.generation_ || e.RuntimeFailureLatched() ||
      e.slot_paused_.load() || e.db_changes_ || e.replica_loading_.load() ||
      e.system_state_.full_sync_session_id_)
    co_return Conflict();
  auto marker = std::make_shared<SlotSeal>();
  marker->session_ = identity;
  marker->target_ = target;
  marker->storage_set_id_ = e.storage_set_id_;
  marker->claim_index_ = s.cut_.token_.id_.claim_index_;
  marker->slots_ = s.plan_.claim_.slots_;
  marker->stop_index_ = index;
  marker->db_epoch_ = e.DbEpoch(0);
  marker->phase_ = Phase::kStopping;
  marker->catalog_ = e.system_state_.catalog_token_;
  marker->epochs_ = SlotEpochDigest(e.epoch_values_);
  // From here, reject new publication on the selected partitions. Drain
  // raw storage calls that could have started during command drain. Redis
  // commands and expiration can no longer start in this range.
  e.slot_paused_.store(true, std::memory_order_release);
  std::shared_ptr<SlotCaptureState> frozen;
  absl::Cleanup release = [&] {
    if (frozen) frozen->cut_frozen_.store(false);
    e.slot_paused_.store(false, std::memory_order_release);
  };
  status = co_await e.DrainSlotGate(engine, marker->slots_, deadline);
  if (!status.ok()) co_return status;
  if (target) {
    const auto& manifest = e.system_state_.slot_import_;
    auto state = e.slot_transfer_;
    if (!manifest || manifest->phase_ != SlotImportPhase::kImporting ||
        manifest->claim_ != s.plan_.claim_ || e.import_retiring_.load() ||
        !state || state->identity_ != identity || state->closing_ ||
        state->failed_ || state->retained_ ||
        state->flows_.size() != source->positions_.size() ||
        marker->catalog_.dump_crc64_ != source->catalog_.dump_crc64_)
      co_return Conflict();
    // Receive advances each flow only after a complete frame has applied.
    // Reconstruct B's cut independently, in source flow order. A lost ACK
    // or a different receiver worker layout cannot change this vector.
    SlotDigest chain = identity;
    for (unsigned i = 0; i < state->flows_.size(); ++i) {
      const auto& f = state->flows_[i];
      if (f.busy_ || !f.bytes_.empty() || !AtCut(f, source->positions_[i]))
        co_return Conflict();
      marker->positions_.push_back(f.next_);
      chain = slot_wire::Extend(chain, f.chain_);
    }
    if (chain != source->transcript_) co_return Conflict();
    marker->source_receipt_ = Receipt(*source);
    marker->transcript_ = chain;
    marker->source_ = source->source_;
  } else {
    if (!e.slot_capture_active_.load() || !e.slot_capture_state_ ||
        e.slot_capture_state_->cut_ != s.cut_ ||
        e.slot_capture_state_->plan_ != s.plan_ ||
        e.storage_set_id_ != s.source_storage_ ||
        !e.slot_capture_state_->Status().ok())
      co_return Conflict();
    frozen = e.slot_capture_state_;
    frozen->cut_frozen_.store(true);
    for (unsigned i = 0; i < e.worker_count_; ++i) {
      auto collect = [&]() -> absl::Status {
        auto f = e.CurrentStore().slot_capture_;
        // A stop may drain the tail, but must not turn a missing or
        // unacknowledged baseline into an unbounded business pause.
        if (!f || !f->pending_.empty() || !f->sent_.snapshot_done_ ||
            f->session_ != identity)
          return Conflict();
        marker->positions_.push_back(f->progress_.produced_position_);
        return absl::OkStatus();
      };
      if (!i)
        status = collect();
      else
        status = co_await bycorf::SubmitTo(i, collect);
      if (!status.ok()) co_return status;
    }
  }
  if (expired()) co_return absl::DeadlineExceededError("slot pause timed out");
  auto frontier = sample();
  if (!frontier.ok()) co_return frontier.status();
  if (!ValidFrontier(*frontier) ||
      frontier->history_context_ !=
          (target ? s.target_context_ : s.source_context_) ||
      frontier->flow_cursors_.size() != e.worker_count_)
    co_return Conflict();
  if (target)
    marker->target_frontier_ = *frontier;
  else
    marker->source_ = *frontier;
  marker->time_ms_ = UnixTimeMillis();
  if (source &&
      (source->time_ms_ > marker->time_ms_
           ? source->time_ms_ - marker->time_ms_ > s.plan_.max_clock_skew_ms_
           : marker->time_ms_ - source->time_ms_ >=
                 s.plan_.max_write_pause_ms_))
    co_return absl::DeadlineExceededError(
        "slot source pause or clock skew exceeds plan");
  // Waiting publishers own no DB gate and are absent from the drained
  // command count. Race their timeout here, before any durable side effect.
  if (!target && !e.slot_capture_state_->admission_open_.exchange(false))
    co_return Conflict();
  // The stop is a recovery point even if no EndCut or seal reply ever
  // arrives. Flush both the native population and accepted hidden writes
  // before making the stop observable on any device.
  status = co_await e.FlushSlotCut(deadline);
  if (status.ok() && expired())
    status = absl::DeadlineExceededError("slot durable drain timed out");
  if (status.ok()) status = co_await Persist(engine, marker);
  if (!status.ok() && !e.RuntimeFailureLatched()) {
    if (frozen) frozen->admission_open_.store(true);
    co_return status;
  }
  // An uncertain common-root write is also fail-closed. Recovery will
  // decide which root won before any slot can be admitted again.
  std::move(release).Cancel();
  std::move(gate).Cancel();
  if (!status.ok()) co_return status;
  LAVIK_MAYBE_CRASH_AT("slot-stop-durable");
  for (unsigned i = 0; i < e.worker_count_; ++i) {
    auto freeze = [&] {
      if (!target) {
        auto& f = *e.CurrentStore().slot_capture_;
        f.session_ = identity;
        f.final_position_ = marker->positions_[i];
        f.pause_deadline_ = deadline;
      }
      WakeStoppedSlotWaiters(engine);
      return absl::OkStatus();
    };
    if (!i)
      status = freeze();
    else
      status = co_await bycorf::SubmitTo(i, freeze);
    if (!status.ok()) co_return status;
  }
  co_return absl::OkStatus();
}

Task<absl::StatusOr<SlotSeal>> SlotTransfer::SealSource(
    StorageEngine& engine, const SlotTransferSession& s) {
  return Finish(engine, s, nullptr);
}

Task<absl::StatusOr<SlotSeal>> SlotTransfer::SealTarget(
    StorageEngine& engine, const SlotTransferSession& s,
    const SlotBarrier& committed, const SlotSeal& source,
    const Sample& sample) {
  auto previous = Evidence(s, &source);
  if (!previous.ok()) co_return previous.status();
  previous->target_stop_index_ = committed.target_stop_index_;
  previous->target_receipt_ = committed.target_receipt_;
  if (*previous != committed) co_return Conflict();
  auto stopped =
      co_await Pause(engine, s, committed.target_stop_index_, &source, sample);
  if (!stopped.ok()) co_return stopped;
  auto proof = co_await Finish(engine, s, &source);
  if (proof.ok() && committed.target_receipt_ != SlotDigest{} &&
      committed.target_receipt_ != Receipt(*proof))
    co_return Conflict();
  co_return proof;
}

Task<absl::StatusOr<SlotSeal>> SlotTransfer::Finish(
    StorageEngine& engine, const SlotTransferSession& s,
    const SlotSeal* source) {
  if (bycorf::ThisWorker().id_ || !ValidSlotSession(s)) co_return Conflict();
  auto& e = *engine.impl_;
  co_await e.system_state_mutex_.Lock();
  UnlockGuard lock(&e.system_state_mutex_, bycorf::ThisWorker().self_);
  auto marker = e.system_state_.slot_seal_;
  if (!marker || !e.slot_paused_.load() || marker->target_ != bool(source) ||
      marker->session_ != Identity(s) || e.RuntimeFailureLatched() ||
      marker->storage_set_id_ != e.storage_set_id_ ||
      marker->claim_index_ != s.plan_.claim_.id_.claim_index_ ||
      marker->slots_ != s.plan_.claim_.slots_ ||
      marker->positions_.size() != s.cut_.flows_ ||
      marker->catalog_ != e.system_state_.catalog_token_ ||
      marker->epochs_ != SlotEpochDigest(e.epoch_values_) ||
      marker->db_epoch_ != e.DbEpoch(0))
    co_return Conflict();

  // The durability barrier precedes the marker. With selected writes and
  // expiration fenced, the cut and transcript suffice for a retry.
  // Recovery validates the storage epochs and the common system root.
  // A partial stop cannot reconstruct the live ACK window after restart.
  const auto validate = [&](const SlotSeal* seal) {
    return source ? Evidence(s, source, seal) : Evidence(s, seal);
  };
  if (marker->phase_ == Phase::kSealed) {
    if (!validate(marker.get()).ok()) co_return Conflict();
    co_return *marker;
  }
  if (marker->phase_ != Phase::kStopping ||
      (source ? !e.slot_transfer_ : !e.slot_capture_active_.load()))
    co_return Conflict();
  auto proof = std::make_shared<SlotSeal>(*marker);
  absl::Status status;
  if (!source) {
    if (e.worker_count_ != marker->positions_.size()) co_return Conflict();
    SlotDigest chain = marker->session_;
    for (unsigned i = 0; i < e.worker_count_; ++i) {
      auto inspect = [&]() -> absl::Status {
        const auto& f = e.CurrentStore().slot_capture_;
        const auto position = marker->positions_[i];
        if (!f || f->session_ != marker->session_ ||
            f->final_position_ != position || !AtCut(f->sent_, position) ||
            !f->state_->Status().ok() || f->sending_ || f->reading_ ||
            !f->progress_.snapshot_complete_ ||
            f->progress_.produced_position_ != position ||
            f->progress_.acknowledged_position_ != position ||
            f->progress_.acknowledged_frame_ != f->sent_.number_ ||
            !f->pending_.empty() || !f->outstanding_.empty() ||
            !f->ready_.empty() || !f->deferred_.empty() ||
            !f->positions_.empty())
          return Conflict();
        chain = slot_wire::Extend(chain, f->sent_.chain_);
        return absl::OkStatus();
      };
      if (!i)
        status = inspect();
      else
        status = co_await bycorf::SubmitTo(i, inspect);
      if (!status.ok()) co_return status;
    }
    proof->transcript_ = chain;
  }

  // Both peers extend the transcript during transfer. Closing a durable
  // cut only joins flow metadata, independent of the number of keys in
  // either population or the size of an individual value.
  proof->phase_ = Phase::kSealed;
  auto evidence = validate(proof.get());
  if (!evidence.ok()) co_return evidence.status();
  if (e.RuntimeFailureLatched()) co_return Conflict();
  const auto since = source ? source->time_ms_ : marker->time_ms_;
  const auto now = UnixTimeMillis();
  if (now > since && now - since >= s.plan_.max_write_pause_ms_)
    co_return absl::DeadlineExceededError("slot seal exceeded pause budget");
  LAVIK_MAYBE_CRASH_AT("slot-seal-after-data");
  status = co_await Persist(engine, proof);
  if (!status.ok()) co_return status;
  LAVIK_MAYBE_CRASH_AT("slot-seal-durable");
  co_return *proof;
}

Task<absl::Status> SlotTransfer::Abort(StorageEngine& engine,
                                       const SlotImportClaim& claim,
                                       const SlotBarrier& barrier,
                                       std::uint64_t index) {
  auto& e = *engine.impl_;
  if (bycorf::ThisWorker().id_ || !ValidSlotImportClaim(claim) ||
      index <= std::max({claim.id_.claim_index_, barrier.source_stop_index_,
                         barrier.target_stop_index_}))
    co_return Conflict();
  co_await e.system_state_mutex_.Lock();
  UnlockGuard lock(&e.system_state_mutex_, bycorf::ThisWorker().self_);
  const bool target = claim.id_.storage_set_id_ == e.storage_set_id_;
  if (e.RuntimeFailureLatched() ||
      (!target && barrier.source_storage_ &&
       barrier.source_storage_ != e.storage_set_id_))
    co_return Conflict();
  std::optional<SlotCaptureToken> token;
  if (!target && e.slot_capture_active_.load()) {
    if (!e.slot_capture_state_ || e.slot_capture_state_->plan_.claim_ != claim)
      co_return Conflict();
    token = e.slot_capture_state_->cut_.token_;
  }
  auto marker = e.system_state_.slot_seal_;
  if (!marker) {
    lock.Unlock();
    if (target) co_return co_await engine.AbortImportPartitions(claim, index);
    if (!token) co_return absl::OkStatus();
    co_return co_await SlotCaptureSource::Cancel(engine, *token);
  }
  // A receiving marker may predate the first Meta stop. Once either side
  // is stopped, match the exact session and that side's committed index.
  if (marker->target_ != target ||
      marker->claim_index_ != claim.id_.claim_index_ ||
      marker->slots_ != claim.slots_ ||
      (marker->stop_index_ &&
       (marker->session_ != barrier.session_ ||
        marker->stop_index_ != (target ? barrier.target_stop_index_
                                       : barrier.source_stop_index_))))
    co_return Conflict();
  if (auto& state = e.slot_transfer_) {
    state->closing_ = true;
    for (auto& f : state->flows_) {
      while (f.busy_) {
        auto wait = co_await bycorf::SleepFor(*bycorf::ThisWorker().self_,
                                              std::chrono::milliseconds(1));
        if (!wait.ok()) co_return wait;
      }
    }
  }
  auto next = e.system_state_;
  next.slot_seal_.reset();
  if (marker->target_) {
    // Removing the barrier and revoking this import are a single durable
    // decision. A crash cannot reopen the old receiving capability.
    if (!next.slot_import_ || next.slot_import_->claim_ != claim)
      co_return Conflict();
    auto m = std::make_shared<SlotImportManifest>(*next.slot_import_);
    m->phase_ = SlotImportPhase::kRetiring;
    m->abort_index_ = index;
    next.slot_import_ = m;
    e.import_retiring_.store(true);
  } else if (e.slot_capture_state_) {
    e.slot_capture_state_->Fail(SlotCaptureState::Failure::kCancelled);
  }
  auto status = co_await e.CommitSystemState(std::move(next), {}, false, true);
  if (!status.ok()) co_return status;
  if (marker->phase_ != Phase::kReceiving) {
    e.slot_paused_.store(false, std::memory_order_release);
    e.slot_gate_.Open();
  }
  e.slot_receiver_attached_.store(false);
  e.slot_transfer_.reset();
  lock.Unlock();
  if (marker->target_)
    co_return co_await engine.AbortImportPartitions(claim, index);
  if (!token) co_return absl::OkStatus();
  co_return co_await SlotCaptureSource::Cancel(engine, *token);
}

}  // namespace lavik::storage
