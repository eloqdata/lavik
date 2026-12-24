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

#include "slot_transfer.h"

#include <openssl/sha.h>

#include <algorithm>
#include <array>
#include <chrono>
#include <cstring>

#include "../../net/transfer/stream.h"
#include "absl/cleanup/cleanup.h"
#include "bycorf/net/tcp_stream.h"
#include "impl.h"
#include "slot_capture.h"
#include "slot_import.h"
#include "slot_wire.h"

namespace lavik::storage {
namespace {

using Kind = SlotCaptureKind;
using Part = SnapshotRecord::Kind;

bool IsStream(Part part) {
  return part == Part::kValueBegin || part == Part::kValueChunk ||
         part == Part::kValueCommit;
}
using slot_wire::Reader;
using slot_wire::Writer;

// v0.8.0 had no slot transfer protocol. Use the same eight bytes (including
// both trailing zeros) in the offer digest and every fragment. Scan mode
// is bound separately in the offer and never inferred from the magic.
using SlotMagic = std::array<std::uint8_t, 8>;
constexpr SlotMagic kMagic{"LSLOT1"};
constexpr std::size_t kHeaderBytes = kMagic.size() + 4 * 8 + 64;
constexpr std::size_t kFragment = SlotTransfer::kFragmentBytes;
constexpr std::size_t kLengthBytes = sizeof(std::uint64_t);

using Clock = std::chrono::steady_clock;

Clock::duration FragmentDelay(const SlotTransferSession& s,
                              std::size_t packet_bytes) {
  // Split the approved rate equally across source flows. ExchangePacket
  // adds a length prefix to the complete packet (header, data and digest).
  // At most 64 KiB of data and 16384 flows fit even at one byte per second.
  const auto scaled =
      (packet_bytes + kLengthBytes) * s.cut_.flows_ * 1'000'000'000ULL;
  const auto ns = 1 + (scaled - 1) / s.plan_.bytes_per_second_;
  return std::chrono::ceil<Clock::duration>(std::chrono::nanoseconds(ns));
}

absl::Status Stale() {
  return absl::FailedPreconditionError("stale slot transfer session");
}

absl::Status BadPacket() {
  return absl::DataLossError("invalid or discontinuous slot transfer frame");
}

std::string AckBytes(const SlotDigest& packet) {
  return std::string(reinterpret_cast<const char*>(packet.data()),
                     packet.size());
}

}  // namespace

bool ValidSlotSession(const SlotTransferSession& s) {
  const auto& cut = s.cut_;
  const auto& plan = s.plan_;
  if (!ValidSlotImportClaim(plan.claim_) ||
      plan.source_owned_.count() <= plan.claim_.slots_.size())
    return false;
  for (auto slot : plan.claim_.slots_)
    if (!plan.source_owned_.test(slot)) return false;
  return cut.token_.boot_ != decltype(cut.token_.boot_){} &&
         cut.token_.history_ != decltype(cut.token_.history_){} &&
         plan.source_assignment_ != decltype(plan.source_assignment_){} &&
         plan.source_assignment_ != plan.claim_.id_.target_assignment_ &&
         plan.bytes_per_second_ && plan.max_batch_bytes_ &&
         plan.max_clock_skew_ms_ && !s.source_context_.empty() &&
         s.source_context_.size() <= 4096 && !s.target_context_.empty() &&
         s.target_context_.size() <= 4096 &&
         plan.staging_bytes_ <= (SIZE_MAX - 1024) / 6 &&
         cut.token_.id_ == plan.claim_.id_ &&
         cut.token_.source_assignment_ == plan.source_assignment_ &&
         cut.token_.generation_ && cut.flows_ && cut.flows_ <= 16384 &&
         cut.time_ms_ && cut.db_epoch_ && s.source_storage_ &&
         s.source_storage_ != plan.claim_.id_.storage_set_id_ &&
         cut.baseline_.size() == plan.claim_.slots_.size() && s.target_flows_ &&
         s.target_flows_ <= 16384 &&
         s.target_boot_ != decltype(s.target_boot_){} &&
         s.target_history_ != decltype(s.target_history_){} &&
         plan.log_bytes_ && plan.staging_bytes_ && plan.max_write_pause_ms_;
}

namespace {
std::string Encode(const SlotCaptureFrame& item) {
  Writer w;
  w.U(static_cast<unsigned>(item.kind_));
  w.U(item.first_);
  w.U(item.next_);
  w.U(item.txid_);
  w.U(item.records_.size());
  w.U(item.snapshot_limit_);
  for (const auto& r : item.records_) {
    w.U(static_cast<unsigned>(r.kind_));
    w.U(r.db_epoch_);
    w.U(r.mutation_sequence_);
    w.U(r.expire_at_ms_);
    w.U(static_cast<unsigned>(r.value_type_));
    w.U(r.logical_size_);
    w.Blob(r.key_);
    w.Blob(r.value_);
    if (IsStream(r.kind_)) {
      w.U(r.chunk_index_);
      w.U(r.chunk_count_);
    }
  }
  return std::move(w.bytes);
}

absl::StatusOr<SlotCaptureFrame> Decode(const SlotTransferSession& s,
                                        const SlotReceiveFlow& f,
                                        unsigned flow) {
  Reader reader{f.bytes_};
  SlotCaptureFrame item;
  item.flow_ = flow;
  item.number_ = f.number_ + 1;
  std::uint64_t count;
  if (!reader.U(item.kind_) || !reader.U(item.first_) ||
      !reader.U(item.next_) || !reader.U(item.txid_) || !reader.U(count) ||
      !reader.U(item.snapshot_limit_) ||
      item.snapshot_limit_ < f.snapshot_limit_ ||
      item.snapshot_limit_ > kLogicalStorageShards ||
      (item.snapshot_limit_ != kLogicalStorageShards &&
       item.snapshot_limit_ % s.cut_.flows_ != flow) ||
      count > reader.bytes.size() / 64 || item.kind_ > Kind::kHashEdit ||
      f.ended_ || item.first_ != f.next_)
    return BadPacket();
  const bool snapshot = item.kind_ == Kind::kSnapshot;
  const bool rolling = s.plan_.rolling_snapshot_;
  const bool replacement = item.kind_ == Kind::kReplacement;
  const bool baseline = snapshot || replacement;
  if (baseline || item.kind_ == Kind::kSnapshotEnd) {
    if ((replacement && !rolling) || f.snapshot_done_ ||
        count != (baseline ? 1u : 0u) || item.next_ != f.next_ || item.txid_ ||
        (!baseline && item.snapshot_limit_ != kLogicalStorageShards))
      return BadPacket();
  } else if (item.kind_ == Kind::kDelta || item.kind_ == Kind::kHashEdit) {
    if (item.kind_ == Kind::kHashEdit &&
        (!rolling || count != 1 || !item.txid_))
      return BadPacket();
    if (!count || (!item.txid_ && count != 1) || f.next_ == UINT64_MAX ||
        item.next_ != f.next_ + 1)
      return BadPacket();
  } else if (count || item.txid_ ||
             !((item.kind_ == Kind::kSkip && item.next_ > f.next_) ||
               (item.kind_ == Kind::kEndCut && f.snapshot_done_ &&
                item.next_ == f.next_))) {
    return BadPacket();
  }
  if (f.stream_kind_ &&
      (*f.stream_kind_ != item.kind_ ||
       item.snapshot_limit_ != f.snapshot_limit_ || count != 1))
    return BadPacket();
  std::optional<std::uint16_t> participant;
  const auto& slots = s.plan_.claim_.slots_;
  for (std::uint64_t n = 0; n < count; ++n) {
    SnapshotRecord r;
    if (!reader.U(r.kind_) || !reader.U(r.db_epoch_) ||
        !reader.U(r.mutation_sequence_) || !reader.U(r.expire_at_ms_) ||
        !reader.U(r.value_type_) || !reader.U(r.logical_size_) ||
        !reader.Blob(r.key_) || !reader.Blob(r.value_) ||
        r.db_epoch_ != s.cut_.db_epoch_ || !r.mutation_sequence_)
      return BadPacket();
    if (IsStream(r.kind_)) {
      if (!rolling || !baseline || !reader.U(r.chunk_index_) ||
          !reader.U(r.chunk_count_) ||
          (r.kind_ == Part::kValueBegin ? (f.stream_kind_ || r.chunk_index_)
                                        : !f.stream_kind_))
        return BadPacket();
    } else if (f.stream_kind_ || (r.kind_ != Part::kValue &&
                                  (snapshot || r.kind_ != Part::kDelete))) {
      return BadPacket();
    }
    const auto slot = RedisSlot(r.key_);
    auto it = std::lower_bound(slots.begin(), slots.end(), slot);
    // A fixed cut has a single sequence boundary. A rolling scan may
    // observe a later version, but a delta or replacement must always
    // be newer than admission. Check same-partition coverage at apply.
    if (it == slots.end() || *it != slot || slot % s.cut_.flows_ != flow ||
        (participant && *participant != slot) ||
        (baseline ? slot != item.snapshot_limit_
                  : slot > item.snapshot_limit_ ||
                        (!rolling && slot == item.snapshot_limit_)))
      return BadPacket();
    const auto cut = s.cut_.baseline_[it - slots.begin()];
    if (snapshot ? (!rolling && r.mutation_sequence_ > cut)
                 : r.mutation_sequence_ <= cut)
      return BadPacket();
    participant = slot;
    item.records_.push_back(std::move(r));
  }
  if (!reader.bytes.empty()) return BadPacket();
  return item;
}

void Advance(SlotTransferProgress& p, const SlotCaptureFrame& item,
             const SlotDigest& digest) {
  p.number_ = item.number_;
  p.next_ = item.next_;
  p.snapshot_limit_ = item.snapshot_limit_;
  p.snapshot_done_ |= item.kind_ == Kind::kSnapshotEnd;
  p.ended_ = item.kind_ == Kind::kEndCut;
  p.chain_ = slot_wire::Extend(p.chain_, digest);
}

}  // namespace

SlotDigest SlotHash(std::string_view bytes) {
  SlotDigest digest;
  SHA256(reinterpret_cast<const unsigned char*>(bytes.data()), bytes.size(),
         digest.data());
  return digest;
}

SlotDigest SlotTransfer::Identity(const SlotTransferSession& s) {
  const auto& c = s.cut_;
  const auto& id = c.token_.id_;
  Writer w;
  w.Fixed(kMagic);
  w.Fixed(id.cluster_root_);
  w.U(id.genesis_commit_index_);
  w.Fixed(id.operation_id_);
  w.U(id.resize_seq_);
  w.U(id.batch_id_);
  w.U(id.attempt_);
  w.Blob(id.source_group_);
  w.Blob(id.target_group_);
  w.Fixed(id.plan_digest_);
  w.U(id.claim_index_);
  w.Fixed(id.target_assignment_);
  w.U(id.storage_set_id_);
  w.Fixed(c.token_.source_assignment_);
  w.U(s.source_storage_);
  w.Fixed(c.token_.boot_);
  w.Fixed(c.token_.history_);
  w.U(c.token_.generation_);
  w.Fixed(s.target_boot_);
  w.Fixed(s.target_history_);
  w.U(c.flows_);
  w.U(s.target_flows_);
  w.U(c.db_epoch_);
  w.U(c.time_ms_);
  w.Blob(s.source_context_);
  w.Blob(s.target_context_);
  w.Blob(s.plan_.source_owned_.to_string());
  w.U(s.plan_.max_clock_skew_ms_);
  w.U(s.plan_.max_batch_bytes_);
  w.U(s.plan_.staging_bytes_);
  w.U(s.plan_.log_bytes_);
  w.U(s.plan_.bytes_per_second_);
  w.U(s.plan_.max_write_pause_ms_);
  w.U(s.plan_.rolling_snapshot_);
  w.U(s.plan_.claim_.slots_.size());
  for (auto slot : s.plan_.claim_.slots_) w.U(slot);
  w.Positions(c.baseline_);
  return SlotHash(w.bytes);
}

Task<absl::Status> SlotTransfer::Attach(StorageEngine& engine,
                                        const SlotTransferSession& s) {
  auto& e = *engine.impl_;
  if (bycorf::ThisWorker().id_ || !ValidSlotSession(s) ||
      s.target_flows_ != e.worker_count_ ||
      e.storage_set_id_ != s.cut_.token_.id_.storage_set_id_)
    co_return Stale();
  co_await e.system_state_mutex_.Lock();
  UnlockGuard guard(&e.system_state_mutex_, bycorf::ThisWorker().self_);
  const auto& m = e.system_state_.slot_import_;
  if (!m || m->phase_ != SlotImportPhase::kImporting ||
      m->claim_ != s.plan_.claim_ || e.slot_paused_.load() ||
      e.import_retiring_.load() || e.RuntimeFailureLatched())
    co_return Stale();
  if (const auto& active = e.slot_transfer_) {
    if (active->session_ == s && !active->failed_ && !active->closing_)
      co_return absl::OkStatus();
    co_return Stale();
  }
  // Process loss discards the duplicate window. A recovered receiving
  // marker or even one unaccounted candidate forces Abort and a fresh Claim.
  if (e.system_state_.slot_seal_) co_return Stale();
  auto state = std::make_shared<SlotTransferState>();
  state->session_ = s;
  state->identity_ = Identity(s);
  state->flows_.resize(s.cut_.flows_);
  auto seal = std::make_shared<SlotSeal>();
  seal->target_ = true;
  seal->slots_ = m->claim_.slots_;
  seal->storage_set_id_ = e.storage_set_id_;
  seal->session_ = state->identity_;
  seal->claim_index_ = m->claim_.id_.claim_index_;
  seal->db_epoch_ = m->db_epoch_;
  e.slot_receiver_attached_.store(true);
  // Exclude the single-record API first, then drain a possible in-flight
  // writer on every owner. Its older candidate has no transport transcript.
  for (unsigned i = 0; i < e.worker_count_; ++i) {
    auto clean = [&]() -> Task<absl::Status> {
      auto& store = e.CurrentStore();
      co_await store.replica_apply_mutex_.Lock();
      UnlockGuard gate(&store.replica_apply_mutex_, store.worker_);
      for (std::size_t n = 0; n < m->claim_.slots_.size(); ++n) {
        const auto slot = m->claim_.slots_[n];
        if (slot % e.worker_count_ != i) continue;
        auto check = engine.ValidateImportTarget(m->claim_.id_, slot,
                                                 m->reserved_epochs_[n]);
        if (!check.ok()) co_return check;
        auto& p = e.PartitionFor(store, slot);
        const auto* index = p.indexes_.Physical(0);
        if ((index && !index->empty()) || p.live_key_count_[0])
          co_return Stale();
      }
      co_return absl::OkStatus();
    };
    absl::Status checked;
    if (!i)
      checked = co_await clean();
    else
      checked = co_await bycorf::SubmitTaskTo(i, clean);
    if (!checked.ok()) {
      e.slot_receiver_attached_.store(false);
      co_return checked;
    }
  }
  auto status = co_await Persist(engine, seal);
  if (!status.ok()) {
    e.slot_receiver_attached_.store(false);
    co_return status;
  }
  e.slot_transfer_ = std::move(state);
  co_return absl::OkStatus();
}

namespace {

std::uint64_t EncodedSize(const SlotCaptureFrame& item) {
  std::uint64_t bytes = 6 * sizeof(std::uint64_t);
  for (const auto& r : item.records_)
    bytes += (IsStream(r.kind_) ? 80 : 64) + r.key_.size() + r.value_.size();
  return bytes;
}

// Only extend a fresh window from an already admitted page or a contiguous
// run of ready events. Never speculate across an override, a pinned value,
// a skip, a partition handoff or an outstanding retry.
void FillWindow(SlotCaptureFlow& flow) {
  auto& frames = flow.outstanding_;
  if (frames.size() != 1 || flow.value_stream_) return;
  auto& first = *frames.front();
  const bool snapshot = first.kind_ == Kind::kSnapshot;
  if (!snapshot && first.kind_ != Kind::kDelta &&
      first.kind_ != Kind::kHashEdit)
    return;
  std::size_t limit = kSlotWindowFrames;
  if (!snapshot && !flow.progress_.snapshot_complete_)
    limit = SlotCaptureFlow::kMaxDeltaBurst - flow.delta_burst_;
  const transfer::BatchLimits limits{kSlotWindowBytes, limit};
  auto bytes = EncodedSize(first);
  while (frames.size() < limit && bytes < kSlotWindowBytes &&
         frames.back()->number_ != UINT64_MAX) {
    auto& last = *frames.back();
    if (snapshot) {
      if (flow.baseline_page_.empty() ||
          flow.baseline_page_.front()->records_.front().source_id_)
        break;
    } else if (flow.ready_.empty() || flow.positions_.size() <= frames.size() ||
               flow.positions_[frames.size()] != last.next_) {
      break;
    }
    auto& next = snapshot ? flow.baseline_page_.front() : flow.ready_.front();
    const auto size = EncodedSize(*next);
    if (!limits.CanAppend(frames.size(), bytes, size)) break;
    next->first_ = last.next_;
    next->next_ = last.next_ + !snapshot;
    next->number_ = last.number_ + 1;
    next->flow_ = first.flow_;
    next->snapshot_limit_ = first.snapshot_limit_;
    bytes += size;
    frames.push_back(std::move(next));
    if (snapshot)
      flow.baseline_page_.pop_front();
    else
      flow.ready_.pop_front();
  }
}

// A single worker-local timer can span successive windows. It never owns
// the socket. The sender revokes the pointer after joining its reader.
Task<absl::Status> WatchChannel(std::weak_ptr<SlotCaptureFlow> weak) {
  for (;;) {
    auto wait = co_await bycorf::SleepFor(*bycorf::ThisWorker().self_,
                                          std::chrono::milliseconds(2));
    auto flow = weak.lock();
    if (!flow) co_return absl::OkStatus();
    if (flow->channel_) {
      const auto now = Clock::now();
      flow->timed_out_ = now >= flow->pause_deadline_ ||
                         ((!flow->pacing_ || flow->waiting_ack_) &&
                          flow->watchdog_->Stalled(0, false, now));
      if (wait.ok() && !flow->timed_out_ && flow->state_->Status().ok())
        continue;
      flow->channel_->Abort();
    }
    flow->watching_ = false;
    co_return absl::OkStatus();
  }
}

// The reader may finish before WriteAllV resumes. A matching ACK releases
// only fragment credit. The caller retires frames after both halves join,
// so a failed batch can replay its entire immutable window.
struct SendChannel {
  struct Expected {
    SlotDigest digest;
    std::uint64_t number;
    std::uint64_t offset;
  };
  static constexpr std::size_t kPackets = 16;
  SlotCaptureFlow& flow;
  bycorf::TcpStream& stream;
  bycorf::Worker& worker;
  std::deque<Expected> expected;
  std::vector<std::string> packets;
  transfer::FrameBatch batch{kPackets};
  std::array<Writer, kPackets> lengths;
  std::vector<Expected> pending;
  bycorf::AsyncNotification changed;
  absl::Status failure;
  bool done = false;
  bool joined = false;

  SendChannel(SlotCaptureFlow& owner, bycorf::TcpStream& socket)
      : flow(owner), stream(socket), worker(*bycorf::ThisWorker().self_) {}

  Task<absl::Status> ReadAcks() {
    while (failure.ok()) {
      if (expected.empty()) {
        if (done) break;
        co_await changed.Wait();
        continue;
      }
      SlotDigest ack;
      auto read = co_await transfer::ReadExact(
          stream, std::as_writable_bytes(std::span(ack)),
          "slot ACK stream disconnected");
      if (!read.ok() || ack != expected.front().digest) {
        failure = read.ok() ? BadPacket() : read;
        stream.Abort();
        break;
      }
      const auto cursor =
          std::pair(expected.front().number, expected.front().offset);
      if (cursor > flow.last_ack_) {
        flow.last_ack_ = cursor;
        flow.watchdog_->Observe(0, ++flow.ack_generation_, Clock::now());
      }
      expected.pop_front();
      flow.waiting_ack_ = !expected.empty();
      changed.NotifyAll(worker);
    }
    joined = true;
    changed.NotifyAll(worker);
    co_return absl::OkStatus();
  }

  Task<absl::Status> Flush() {
    if (!failure.ok() || pending.empty()) co_return failure;
    while (expected.size() + pending.size() > kPackets) {
      co_await changed.Wait();
      if (!failure.ok()) co_return failure;
    }
    if (auto check = flow.state_->Status(); !check.ok()) co_return check;
    for (std::size_t i = 0; i < packets.size(); ++i) {
      lengths[i].bytes.clear();
      lengths[i].U(packets[i].size());
      batch.Append(lengths[i].bytes, packets[i]);
      expected.push_back(pending[i]);
    }
    flow.waiting_ack_ = true;
    changed.NotifyAll(worker);
    flow.progress_.sent_bytes_ += batch.bytes();
    auto write = co_await batch.Write(stream);
    batch.Reset();
    pending.clear();
    packets.clear();
    co_return failure.ok() ? write : failure;
  }

  Task<absl::Status> Finish(absl::Status status) {
    if (status.ok()) status = co_await Flush();
    if (!status.ok()) {
      if (failure.ok()) failure = status;
      stream.Abort();
    }
    done = true;
    changed.NotifyAll(worker);
    while (!joined) co_await changed.Wait();
    if (flow.timed_out_)
      co_return absl::DeadlineExceededError("slot transfer stalled");
    if (auto check = flow.state_->Status(); !check.ok()) co_return check;
    co_return failure;
  }
};

}  // namespace

Task<absl::StatusOr<bool>> SlotTransfer::SendNext(StorageEngine& engine,
                                                  const SlotTransferSession& s,
                                                  unsigned flow,
                                                  const Exchange& exchange) {
  if (!exchange) co_return Stale();
  auto sent = co_await Send(engine, s, flow, &exchange, nullptr, {});
  if (!sent.ok()) co_return sent.status();
  co_return *sent != 0;
}

Task<absl::StatusOr<std::size_t>> SlotTransfer::SendWindow(
    StorageEngine& engine, const SlotTransferSession& s, unsigned flow,
    bycorf::TcpStream& stream, std::chrono::milliseconds timeout) {
  if (timeout <= std::chrono::milliseconds::zero() ||
      timeout > std::chrono::duration_cast<std::chrono::milliseconds>(
                    Clock::duration::max()))
    co_return absl::InvalidArgumentError("invalid slot ACK timeout");
  co_return co_await Send(engine, s, flow, nullptr, &stream, timeout);
}

Task<absl::StatusOr<std::size_t>> SlotTransfer::Send(
    StorageEngine& engine, const SlotTransferSession& s, unsigned flow,
    const Exchange* exchange, bycorf::TcpStream* stream,
    std::chrono::milliseconds timeout) {
  auto& e = *engine.impl_;
  auto local = e.CurrentStore().slot_capture_;
  if (!local || local->sending_ || local->worker_ != flow ||
      e.storage_set_id_ != s.source_storage_)
    co_return Stale();
  if (local->offer_) {
    if (*local->offer_ != s) co_return Stale();
  } else {
    if (!ValidSlotSession(s) || s.plan_ != local->state_->plan_ ||
        s.cut_ != local->state_->cut_)
      co_return Stale();
    const auto identity = Identity(s);
    if (local->session_ != SlotDigest{} && local->session_ != identity)
      co_return Stale();
    local->session_ = identity;
    local->offer_ = s;
  }
  const auto& offer = *local->offer_;
  local->sending_ = true;
  absl::Cleanup done = [&] {
    local->sending_ = false;
    local->waiting_ack_ = false;
    local->channel_ = nullptr;
  };
  // A single outstanding event can also be a complete failed window.
  // Do not extend it with writes that arrived while reconnecting.
  const bool retry = !local->outstanding_.empty();
  auto frame =
      co_await SlotCaptureSource::Peek(engine, offer.cut_.token_, flow);
  if (!frame.ok()) co_return frame.status();
  if (!*frame) co_return 0;
  if (stream && !retry) FillWindow(*local);
  const std::size_t count = stream ? local->outstanding_.size() : 1;
  if ((*frame)->number_ != local->sent_.number_ + 1 ||
      (*frame)->first_ != local->sent_.next_)
    co_return BadPacket();

  const auto reserve =
      stream ? SendChannel::kPackets * (kHeaderBytes + kFragment + 64) : 0;
  auto memory = TryReserveMemory(reserve + count * sizeof(SlotDigest));
  if (!memory)
    co_return absl::ResourceExhaustedError("slot send window admission failed");
  std::optional<SendChannel> channel;
  if (stream) {
    if (!local->watchdog_) local->watchdog_.emplace(1, Clock::now(), timeout);
    local->timed_out_ = false;
    local->channel_ = stream;
    channel.emplace(*local, *stream);
    channel->worker.Spawn(channel->ReadAcks());
    if (!local->watching_) {
      local->watching_ = true;
      channel->worker.Spawn(WatchChannel(local));
    }
  }

  std::vector<SlotDigest> digests;
  digests.reserve(count);
  auto transmit = [&](const SlotCaptureFrame& item) -> Task<absl::Status> {
    const auto size = EncodedSize(item);
    if (size > offer.plan_.staging_bytes_)
      co_return absl::ResourceExhaustedError(
          "slot event exceeds receiver budget");
    auto admitted = TryReserveMemory(2 * size + 2 * kFragment);
    if (!admitted)
      co_return absl::ResourceExhaustedError("slot sender admission failed");
    const auto bytes = Encode(item);
    const auto digest = SlotHash(bytes);
    digests.push_back(digest);
    for (std::size_t offset = 0; offset < bytes.size(); offset += kFragment) {
      if (auto check = local->state_->Status(); !check.ok()) co_return check;
      // Flush every eligible batch before sleeping. Time spent waiting
      // for credit cannot be accumulated to send an oversized burst.
      if (channel && Clock::now() < local->next_send_ &&
          !channel->pending.empty()) {
        auto flushed = co_await channel->Flush();
        if (!flushed.ok()) co_return flushed;
      }
      auto now = Clock::now();
      if (now < local->next_send_) {
        local->pacing_ = true;
        const auto start = now;
        absl::Cleanup paced = [&] {
          local->pacing_ = false;
          if (channel && channel->expected.empty())
            local->watchdog_->Exclude(start, Clock::now());
        };
        do {
          auto wait = co_await bycorf::SleepFor(
              *bycorf::ThisWorker().self_,
              std::min<Clock::duration>(std::chrono::milliseconds(5),
                                        local->next_send_ - now));
          if (!wait.ok()) co_return wait;
          if (auto check = local->state_->Status(); !check.ok())
            co_return check;
          if (channel && !channel->failure.ok()) co_return channel->failure;
          now = Clock::now();
          if (now >= local->pause_deadline_)
            co_return absl::DeadlineExceededError("slot pause exhausted");
        } while (now < local->next_send_);
      }
      if (now >= local->pause_deadline_)
        co_return absl::DeadlineExceededError("slot pause exhausted");
      Writer packet;
      packet.Fixed(kMagic);
      packet.Fixed(local->session_);
      packet.U(flow);
      packet.U(item.number_);
      packet.U(bytes.size());
      packet.U(offset);
      packet.Fixed(digest);
      packet.bytes.append(bytes, offset, kFragment);
      const auto fingerprint = SlotHash(packet.bytes);
      packet.Fixed(fingerprint);
      const auto delay = FragmentDelay(offer, packet.bytes.size());
      now = Clock::now();
      local->next_send_ = now > Clock::time_point::max() - delay
                              ? Clock::time_point::max()
                              : now + delay;
      if (channel) {
        channel->pending.push_back({fingerprint, item.number_, offset});
        channel->packets.push_back(std::move(packet.bytes));
        if (channel->pending.size() == SendChannel::kPackets) {
          auto flushed = co_await channel->Flush();
          if (!flushed.ok()) co_return flushed;
        }
      } else {
        local->progress_.sent_bytes_ += packet.bytes.size() + kLengthBytes;
        auto ack = co_await (*exchange)(packet.bytes);
        if (!ack.ok()) co_return ack.status();
        if (*ack != AckBytes(fingerprint)) co_return BadPacket();
      }
    }
    co_return absl::OkStatus();
  };

  absl::Status status;
  for (std::size_t i = 0; i < count; ++i) {
    status = co_await transmit(*local->outstanding_[i]);
    if (!status.ok()) break;
  }
  if (channel) status = co_await channel->Finish(status);
  if (!status.ok()) co_return status;
  auto check = SlotCaptureSource::Progress(engine, offer.cut_.token_, flow);
  if (!check.ok()) co_return check.status();
  // All writes and reads have joined. No retry can use a partial chain.
  for (const auto& digest : digests) {
    const auto& item = *local->outstanding_.front();
    Advance(local->sent_, item, digest);
    status = local->Acknowledge(engine, offer.cut_.token_, item.number_);
    if (!status.ok()) co_return status;
  }
  local->watchdog_.reset();
  co_return count;
}

Task<absl::StatusOr<std::string>> SlotTransfer::Receive(
    StorageEngine& engine, std::string_view packet) {
  if (bycorf::ThisWorker().id_ != 0) co_return Stale();
  auto& e = *engine.impl_;
  auto state = e.slot_transfer_;
  if (!state || state->failed_ || state->closing_ ||
      e.RuntimeFailureLatched() || e.slot_paused_.load())
    co_return Stale();
  Reader r{packet};
  SlotMagic magic;
  std::uint64_t number, total, offset;
  unsigned flow;
  SlotDigest identity, digest;
  if (!r.Fixed(magic) || magic != kMagic || !r.Fixed(identity) ||
      identity != state->identity_)
    co_return Stale();
  // An old connection cannot poison a new session. A malformed packet
  // authenticated for this session, however, breaks its continuity.
  auto fail = [&]() {
    state->failed_ = true;
    return BadPacket();
  };
  if (!r.U(flow) || flow >= state->flows_.size() || !r.U(number) || !number ||
      !r.U(total) || !total || !r.U(offset) || offset >= total ||
      offset % kFragment || !r.Fixed(digest) ||
      total > state->session_.plan_.staging_bytes_ ||
      r.bytes.size() != transfer::FragmentSize(total, offset, kFragment) + 32)
    co_return fail();
  const auto fingerprint = SlotHash(packet.substr(0, packet.size() - 32));
  const auto payload = r.bytes.substr(0, r.bytes.size() - 32);
  if (r.bytes.substr(payload.size()) != AckBytes(fingerprint)) co_return fail();
  auto& f = state->flows_[flow];
  if (f.busy_)
    co_return absl::UnavailableError("slot transfer apply in progress");
  const bool partial = f.total_ != 0 && !f.bytes_.empty();
  const auto chunk = offset / kFragment;
  if (number <= f.number_) {
    // An ACK can disappear after later events have already applied. Never
    // re-run the decoder, consume a budget or extend the chain on replay.
    const auto age = f.number_ - number;
    if (age >= f.receipts_.size()) co_return fail();
    const auto& old = f.receipts_[f.receipts_.size() - 1 - age];
    if (old.number_ != number || old.total_ != total || old.digest_ != digest ||
        chunk >= old.chunks_.size() || old.chunks_[chunk] != fingerprint)
      co_return fail();
    co_return AckBytes(fingerprint);
  }
  if (partial && offset < f.bytes_.size()) {
    if (number != f.number_ + 1 || total != f.total_ || f.digest_ != digest ||
        chunk >= f.chunks_.size() || f.chunks_[chunk] != fingerprint)
      co_return fail();
    co_return AckBytes(fingerprint);
  }
  if (number != f.number_ + 1 || offset != f.bytes_.size() || f.ended_)
    co_return fail();
  if (!partial) {
    if (total > state->session_.plan_.staging_bytes_ - state->retained_)
      co_return absl::ResourceExhaustedError("slot receiver queue is full");
    if (total > (SIZE_MAX - 1024) / 6) co_return fail();
    // Bound the aggregate reassembly and admit temporary decoder and
    // transaction metadata before accepting the first fragment.
    auto memory = TryReserveMemory(6 * total + 1024);
    if (!memory)
      co_return absl::ResourceExhaustedError("slot receiver admission failed");
    f.charge_.Adopt(&*memory, 6 * total + 1024);
    f.chunks_.clear();
    f.digest_ = digest;
    f.total_ = total;
    state->retained_ += total;
  }
  if (f.total_ != total || f.digest_ != digest) co_return fail();
  f.chunks_.push_back(fingerprint);
  f.bytes_.append(payload);
  if (f.bytes_.size() != total) co_return AckBytes(fingerprint);
  if (SlotHash(f.bytes_) != digest) co_return fail();
  auto item = Decode(state->session_, f, flow);
  if (!item.ok()) co_return fail();
  if (item->kind_ == Kind::kSnapshot || item->kind_ == Kind::kReplacement) {
    if (total >
        state->session_.plan_.max_batch_bytes_ - state->baseline_bytes_) {
      state->failed_ = true;
      co_return absl::ResourceExhaustedError(
          "slot baseline exceeds approved batch");
    }
    state->baseline_bytes_ += total;
  }
  f.busy_ = true;
  absl::Cleanup clear = [&] { f.busy_ = false; };
  if (!item->records_.empty()) {
    const auto& head = item->records_.front();
    const auto part = head.kind_;
    if (part == Part::kValueBegin) {
      // The decoder streams collection pages. Ordinary values, as in FULL,
      // additionally retain the entire encoded string until Commit.
      const auto limit = state->session_.plan_.staging_bytes_;
      const auto value =
          head.value_type_ == ValueType::kString ? head.logical_size_ : 0;
      const auto overhead = head.key_.size() + 4096;
      if (overhead > limit - state->retained_ ||
          value > limit - state->retained_ - overhead ||
          std::min<std::uint64_t>(head.logical_size_,
                                  kReplicationTransferBytes) >
              limit - state->retained_ - overhead - value) {
        state->failed_ = true;
        co_return absl::ResourceExhaustedError(
            "slot stream exceeds staging limit");
      }
      f.stream_bytes_ = value + overhead;
      state->retained_ += f.stream_bytes_;
    }
    auto manifest = e.system_state_.slot_import_;
    if (!manifest || manifest->phase_ != SlotImportPhase::kImporting ||
        manifest->claim_ != state->session_.plan_.claim_)
      co_return fail();
    const auto& slots = manifest->claim_.slots_;
    const auto slot = RedisSlot(item->records_.front().key_);
    auto pos =
        std::lower_bound(slots.begin(), slots.end(), slot) - slots.begin();
    auto apply = [&engine, &manifest, &item, &state, slot, pos,
                  part]() -> Task<absl::Status> {
      // One source flow owns this slot and keeps busy_ set across the
      // owner hop. No other receiver may change the hidden index during
      // the coverage check. A multi-key transaction supplies complete
      // first images for any participants still unseen by the scanner.
      auto& impl = *engine.impl_;
      auto& store = impl.CurrentStore();
      auto& partition = impl.PartitionFor(store, slot);
      if (state->session_.plan_.rolling_snapshot_ &&
          slot == item->snapshot_limit_ && part != Part::kValueChunk &&
          part != Part::kValueCommit) {
        co_await store.store_state_mutex_.Lock();
        UnlockGuard writer(&store.store_state_mutex_, store.worker_);
        auto* index = partition.indexes_.Physical(0);
        for (const auto& record : item->records_) {
          bool covered = false;
          if (index) {
            auto prior = co_await impl.FindVerifiedEntry(
                store, *index, ComputeDigest(record.key_), record.key_);
            if (!prior.ok()) co_return prior.status();
            covered = *prior != nullptr;
            if (covered && (*prior)->value_.mutation_sequence_ >=
                               record.mutation_sequence_)
              co_return BadPacket();
          }
          if ((item->kind_ == Kind::kSnapshot && covered) ||
              (item->kind_ == Kind::kDelta && !covered &&
               item->records_.size() == 1))
            co_return BadPacket();
        }
      }
      if (IsStream(part) || item->kind_ == Kind::kHashEdit) {
        co_await store.replica_apply_mutex_.Lock();
        UnlockGuard replica(&store.replica_apply_mutex_, store.worker_);
        auto valid = engine.ValidateImportTarget(
            manifest->claim_.id_, slot, manifest->reserved_epochs_[pos]);
        if (!valid.ok() || !impl.slot_receiver_attached_.load())
          co_return Stale();
        if (item->kind_ == Kind::kHashEdit)
          co_return co_await impl.ApplyImportHash(store, partition,
                                                  item->records_.front());
        std::optional<SnapshotRecord> value;
        auto staged = co_await impl.StageReplicaValue(
            store, partition, item->records_.front(), true, value);
        if (!staged.ok()) {
          auto aborted = co_await impl.AbortReplicaValueStage(store, partition);
          co_return aborted.ok() ? staged : aborted;
        }
        // Collections have their own decision in the shared stream
        // decoder. Plain strings use the same scoped root as inline data.
        if (!value) co_return absl::OkStatus();
        item->records_.front() = std::move(*value);
      }
      co_return co_await engine.ApplyImportBatch(
          manifest->claim_.id_, slot, manifest->reserved_epochs_[pos],
          item->records_, true);
    };
    absl::Status status;
    const unsigned owner = slot % e.worker_count_;
    if (owner == 0)
      status = co_await apply();
    else
      status = co_await bycorf::SubmitTaskTo(owner, apply);
    if (!status.ok()) {
      state->failed_ = true;
      co_return status;
    }
    if (part == Part::kValueBegin) f.stream_kind_ = item->kind_;
    if (part == Part::kValueCommit) {
      f.stream_kind_.reset();
      state->retained_ -= f.stream_bytes_;
      f.stream_bytes_ = 0;
    }
  }
  if (state->failed_ || state->closing_) co_return Stale();
  Advance(f, *item, digest);
  std::string{}.swap(f.bytes_);
  state->retained_ -= total;
  // Only fingerprints survive apply. The same window cannot contain a
  // second event beside an oversized one, so its history can retire early.
  if (total > kSlotWindowBytes ||
      (!f.receipts_.empty() && f.receipts_.back().total_ > kSlotWindowBytes))
    f.receipts_.clear();
  if (f.receipts_.size() == kSlotWindowFrames) f.receipts_.pop_front();
  f.charge_.Resize(sizeof(SlotReceipt) +
                   f.chunks_.capacity() * sizeof(SlotDigest));
  f.receipts_.push_back(
      {number, total, digest, std::move(f.chunks_), std::move(f.charge_)});
  co_return AckBytes(fingerprint);
}

namespace {

auto ReadPacketBytes(bycorf::TcpStream& stream, std::span<char> dst) {
  return transfer::ReadExact(stream, std::as_writable_bytes(dst),
                             "slot transfer disconnected");
}

}  // namespace

Task<absl::StatusOr<std::string>> SlotTransfer::ExchangePacket(
    bycorf::TcpStream& stream, std::string_view packet) {
  if (packet.size() <= kHeaderBytes + 32 ||
      packet.size() > kHeaderBytes + kFragment + 32)
    co_return BadPacket();
  Writer w;
  w.U(packet.size());
  transfer::FrameBatch batch(1);
  batch.Append(w.bytes, packet);
  auto sent = co_await batch.Write(stream);
  if (!sent.ok()) co_return sent;
  std::string ack(32, 0);
  auto read = co_await ReadPacketBytes(stream, ack);
  if (!read.ok()) co_return read;
  co_return ack;
}

Task<absl::Status> SlotTransfer::ReceivePacket(StorageEngine& engine,
                                               bycorf::TcpStream& stream) {
  std::string prefix(kLengthBytes, 0);
  auto status = co_await ReadPacketBytes(stream, prefix);
  if (!status.ok()) co_return status;
  std::uint64_t bytes;
  if (!Reader{prefix}.U(bytes) || bytes <= kHeaderBytes + 32 ||
      bytes > kHeaderBytes + kFragment + 32)
    co_return BadPacket();
  std::string packet(bytes, 0);
  status = co_await ReadPacketBytes(stream, packet);
  if (!status.ok()) co_return status;
  auto receive = [&] { return Receive(engine, packet); };
  absl::StatusOr<std::string> ack = Stale();
  if (bycorf::ThisWorker().id_ == 0)
    ack = co_await receive();
  else
    ack = co_await bycorf::SubmitTaskTo(0, receive);
  if (!ack.ok()) co_return ack.status();
  co_return co_await stream.WriteAll(std::as_bytes(std::span(*ack)));
}

}  // namespace lavik::storage
