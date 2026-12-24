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
#include <chrono>
#include <cstring>

#include "absl/cleanup/cleanup.h"
#include "bycorf/net/tcp_stream.h"
#include "impl.h"
#include "slot_capture.h"
#include "slot_import.h"
#include "slot_wire.h"

namespace lavik::storage {
namespace {

using Kind = SlotCaptureKind;
using slot_wire::Reader;
using slot_wire::Writer;
// Bind the interleaved frame layout to the offer as well as each packet.
// A peer expecting a snapshot-only prefix cannot join this session.
constexpr std::uint64_t kMagic = 0x32544f4c534cULL;
constexpr std::size_t kHeaderBytes = 5 * 8 + 64;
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
      count > reader.bytes.size() / 64 || item.kind_ > Kind::kEndCut ||
      f.ended_ || item.first_ != f.next_)
    return BadPacket();
  const bool snapshot = item.kind_ == Kind::kSnapshot;
  if (snapshot || item.kind_ == Kind::kSnapshotEnd) {
    if (f.snapshot_done_ || count != (snapshot ? 1u : 0u) ||
        item.next_ != f.next_ || item.txid_ ||
        (!snapshot && item.snapshot_limit_ != kLogicalStorageShards))
      return BadPacket();
  } else if (item.kind_ == Kind::kDelta) {
    if (!count || (!item.txid_ && count != 1) || f.next_ == UINT64_MAX ||
        item.next_ != f.next_ + 1)
      return BadPacket();
  } else if (count || item.txid_ ||
             !((item.kind_ == Kind::kSkip && item.next_ > f.next_) ||
               (item.kind_ == Kind::kEndCut && f.snapshot_done_ &&
                item.next_ == f.next_))) {
    return BadPacket();
  }
  std::optional<std::uint16_t> participant;
  const auto& slots = s.plan_.claim_.slots_;
  for (std::uint64_t n = 0; n < count; ++n) {
    SnapshotRecord r;
    if (!reader.U(r.kind_) || !reader.U(r.db_epoch_) ||
        !reader.U(r.mutation_sequence_) || !reader.U(r.expire_at_ms_) ||
        !reader.U(r.value_type_) || !reader.U(r.logical_size_) ||
        !reader.Blob(r.key_) || !reader.Blob(r.value_) ||
        r.db_epoch_ != s.cut_.db_epoch_ || !r.mutation_sequence_ ||
        (r.kind_ != SnapshotRecord::Kind::kValue &&
         (snapshot || r.kind_ != SnapshotRecord::Kind::kDelete)))
      return BadPacket();
    const auto slot = RedisSlot(r.key_);
    auto it = std::lower_bound(slots.begin(), slots.end(), slot);
    // The exclusive handoff boundary only advances. Once any delta for
    // a slot is accepted a late baseline can never overwrite that slot.
    if (it == slots.end() || *it != slot || slot % s.cut_.flows_ != flow ||
        (snapshot ? slot != item.snapshot_limit_
                  : slot >= item.snapshot_limit_) ||
        (participant && *participant != slot) ||
        snapshot !=
            (r.mutation_sequence_ <= s.cut_.baseline_[it - slots.begin()]))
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
  w.U(kMagic);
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

Task<absl::StatusOr<bool>> SlotTransfer::SendNext(StorageEngine& engine,
                                                  const SlotTransferSession& s,
                                                  unsigned flow,
                                                  const Exchange& exchange) {
  auto& e = *engine.impl_;
  auto local = e.CurrentStore().slot_capture_;
  if (!local || !ValidSlotSession(s) || !exchange ||
      e.storage_set_id_ != s.source_storage_ ||
      s.plan_ != local->state_->plan_ || s.cut_ != local->state_->cut_ ||
      local->sending_ || local->worker_ != flow)
    co_return Stale();
  const auto identity = Identity(s);
  if (local->session_ != SlotDigest{} && local->session_ != identity)
    co_return Stale();
  local->session_ = identity;
  local->sending_ = true;
  absl::Cleanup done = [&] { local->sending_ = false; };
  auto frame = co_await SlotCaptureSource::Peek(engine, s.cut_.token_, flow);
  if (!frame.ok()) co_return frame.status();
  if (!*frame) co_return false;
  const auto& item = **frame;
  if (item.number_ != local->sent_.number_ + 1 ||
      item.first_ != local->sent_.next_)
    co_return BadPacket();
  std::uint64_t size = 6 * sizeof(std::uint64_t);
  for (const auto& r : item.records_)
    size += 64 + r.key_.size() + r.value_.size();
  if (size > s.plan_.staging_bytes_)
    co_return absl::ResourceExhaustedError(
        "slot event exceeds receiver budget");
  auto admitted = TryReserveMemory(2 * size + 2 * kFragment);
  if (!admitted)
    co_return absl::ResourceExhaustedError("slot sender admission failed");
  const auto bytes = Encode(item);
  const auto digest = SlotHash(bytes);
  for (std::size_t offset = 0; offset < bytes.size(); offset += kFragment) {
    if (auto status = local->state_->Status(); !status.ok()) co_return status;
    Writer packet;
    packet.U(kMagic);
    packet.Fixed(identity);
    packet.U(flow);
    packet.U(item.number_);
    packet.U(bytes.size());
    packet.U(offset);
    packet.Fixed(digest);
    packet.bytes.append(bytes, offset, kFragment);
    const auto fingerprint = SlotHash(packet.bytes);
    packet.Fixed(fingerprint);

    // Charge every attempt before handing it to the transport. A missing
    // ACK leaves the frame outstanding and the flow's deadline intact.
    // Never bank idle time for a burst of fragments on reconnect.
    auto now = Clock::now();
    if (now < local->next_send_) {
      local->pacing_ = true;
      absl::Cleanup paced = [&] { local->pacing_ = false; };
      do {
        // Bound cancellation latency even at one byte per second.
        auto wait = co_await bycorf::SleepFor(
            *bycorf::ThisWorker().self_,
            std::min<Clock::duration>(std::chrono::milliseconds(5),
                                      local->next_send_ - now));
        if (!wait.ok()) co_return wait;
        if (auto status = local->state_->Status(); !status.ok())
          co_return status;
        now = Clock::now();
      } while (now < local->next_send_);
    }
    const auto delay = FragmentDelay(s, packet.bytes.size());
    local->next_send_ = now > Clock::time_point::max() - delay
                            ? Clock::time_point::max()
                            : now + delay;
    auto ack = co_await exchange(packet.bytes);
    if (!ack.ok()) co_return ack.status();
    if (*ack != AckBytes(fingerprint)) co_return BadPacket();
  }
  // Transport fragments can be retried in full. No source offset moves
  // until the target has also acknowledged the logical event decision.
  auto ack = SlotCaptureSource::Ack(engine, s.cut_.token_, flow, item.number_);
  if (!ack.ok()) co_return ack;
  Advance(local->sent_, item, digest);
  co_return true;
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
  std::uint64_t magic, number, total, offset;
  unsigned flow;
  SlotDigest identity, digest;
  if (!r.U(magic) || magic != kMagic || !r.Fixed(identity) ||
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
      r.bytes.size() != std::min<std::uint64_t>(total - offset, kFragment) + 32)
    co_return fail();
  const auto fingerprint = SlotHash(packet.substr(0, packet.size() - 32));
  const auto payload = r.bytes.substr(0, r.bytes.size() - 32);
  if (r.bytes.substr(payload.size()) != AckBytes(fingerprint)) co_return fail();
  auto& f = state->flows_[flow];
  if (f.busy_)
    co_return absl::UnavailableError("slot transfer apply in progress");
  const bool partial = f.total_ != 0 && !f.bytes_.empty();
  const auto chunk = offset / kFragment;
  if (number == f.number_ || (partial && offset < f.bytes_.size())) {
    if (number != f.number_ + static_cast<unsigned>(partial) ||
        total != f.total_ || f.digest_ != digest || chunk >= f.chunks_.size() ||
        f.chunks_[chunk] != fingerprint)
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
  if (item->kind_ == Kind::kSnapshot) {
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
    auto manifest = e.system_state_.slot_import_;
    if (!manifest || manifest->phase_ != SlotImportPhase::kImporting ||
        manifest->claim_ != state->session_.plan_.claim_)
      co_return fail();
    const auto& slots = manifest->claim_.slots_;
    const auto slot = RedisSlot(item->records_.front().key_);
    auto pos =
        std::lower_bound(slots.begin(), slots.end(), slot) - slots.begin();
    auto apply = [&engine, &manifest, &item, slot, pos] {
      return engine.ApplyImportBatch(manifest->claim_.id_, slot,
                                     manifest->reserved_epochs_[pos],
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
  }
  if (state->failed_ || state->closing_) co_return Stale();
  Advance(f, *item, digest);
  std::string{}.swap(f.bytes_);
  state->retained_ -= total;
  f.charge_.Reset();
  co_return AckBytes(fingerprint);
}

namespace {

Task<absl::Status> ReadPacketBytes(bycorf::TcpStream& stream,
                                   std::span<char> dst) {
  while (!dst.empty()) {
    auto n = co_await stream.ReadSome(std::as_writable_bytes(dst));
    if (!n.ok()) co_return n.status();
    if (!*n) co_return absl::UnavailableError("slot transfer disconnected");
    dst = dst.subspan(*n);
  }
  co_return absl::OkStatus();
}

}  // namespace

Task<absl::StatusOr<std::string>> SlotTransfer::ExchangePacket(
    bycorf::TcpStream& stream, std::string_view packet) {
  if (packet.size() <= kHeaderBytes + 32 ||
      packet.size() > kHeaderBytes + kFragment + 32)
    co_return BadPacket();
  Writer w;
  w.Blob(packet);
  auto sent = co_await stream.WriteAll(std::as_bytes(std::span(w.bytes)));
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
