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

#pragma once

#include <chrono>
#include <functional>

#include "lavik/storage/slot_barrier.h"
#include "lavik/storage/slot_capture.h"

namespace bycorf {
class TcpStream;
}

namespace lavik::storage {

// Both peers obtain this offer from authenticated controller channels.
// Equality includes the cut, both installations, and the complete slot list.
// Neither a packet nor a peer-provided map can grant permission to write.
struct SlotTransferSession {
  SlotCapturePlan plan_;
  SlotCaptureCut cut_;
  std::uint64_t source_storage_ = 0;
  std::array<std::uint8_t, 16> target_boot_{};
  std::array<std::uint8_t, 16> target_history_{};
  unsigned target_flows_ = 0;
  // The installed native context can contain more than its history UUID.
  std::string source_context_;
  std::string target_context_;
  bool operator==(const SlotTransferSession&) const = default;
};

enum class SlotSealPhase : std::uint8_t { kReceiving = 1, kStopping, kSealed };

// Proof for one storage set. Both native frontiers are sampled by their
// replication coordinators under closed admission. The transfer cut uses
// source flow order even when the destination has a different worker count.
struct SlotSeal {
  SlotSealPhase phase_ = SlotSealPhase::kReceiving;
  bool target_ = false;
  SlotDigest session_{};
  std::uint64_t storage_set_id_ = 0;
  std::uint64_t db_epoch_ = 0;
  std::uint64_t claim_index_ = 0;
  // Sorted Claim slots. A source has no import manifest from which to
  // reconstruct its admission fence after a crash.
  std::vector<std::uint16_t> slots_;
  std::uint64_t stop_index_ = 0;
  std::uint64_t time_ms_ = 0;
  CatalogDurabilityToken catalog_;
  DurabilityFrontier source_;
  DurabilityFrontier target_frontier_;
  // Positions count post-cut events, including deltas and skips sent
  // before SnapshotEnd. The transcript also covers baseline records and
  // both end markers, even on a flow with no post-cut events.
  std::vector<std::uint64_t> positions_;
  SlotDigest transcript_{};
  SlotDigest epochs_{};
  SlotDigest source_receipt_{};
  bool operator==(const SlotSeal&) const = default;
};

// A link sends one complete checksummed fragment and returns the exact
// acknowledgement. Socket and in-process links implement the same contract.
// Losing an ACK permits retransmission within this live session only.
class SlotTransfer {
 public:
  using Exchange = std::function<bycorf::Task<absl::StatusOr<std::string>>(
      std::string_view)>;
  using Sample = std::function<absl::StatusOr<DurabilityFrontier>()>;
  static constexpr std::size_t kFragmentBytes = 64 * 1024;

  // Worker zero on B. Persist the session before accepting its first byte.
  static bycorf::Task<absl::Status> Attach(StorageEngine& engine,
                                           const SlotTransferSession& session);

  // Source owner. True means a complete frame is acknowledged. A false
  // result is a temporary idle point until StopSource has frozen the cut.
  // Every length-prefixed fragment attempt consumes the flow's share of
  // the plan's byte rate, including retries of an unacknowledged frame.
  static bycorf::Task<absl::StatusOr<bool>> SendNext(
      StorageEngine& engine, const SlotTransferSession& session, unsigned flow,
      const Exchange& exchange);

  // Send a bounded window on a dedicated authenticated TCP/TLS stream.
  // The caller owns the socket until return and reconnects on error. A
  // failed window retains its unacknowledged prefix for exact replay.
  // Zero means the source currently has nothing to send. Timeout measures
  // missing ACK progress, excluding locally imposed bandwidth waits.
  static bycorf::Task<absl::StatusOr<std::size_t>> SendWindow(
      StorageEngine& engine, const SlotTransferSession& session, unsigned flow,
      bycorf::TcpStream& stream,
      std::chrono::milliseconds timeout = std::chrono::minutes(10));

  // Target worker zero demultiplexes source flows and routes each complete
  // event to the destination slot owner. Incoming bytes remain borrowed.
  static bycorf::Task<absl::StatusOr<std::string>> Receive(
      StorageEngine& engine, std::string_view packet);

  // Length-bounded TCP/TLS adapter for an already authenticated Data
  // connection. The channel owner closes the connection on any error.
  static bycorf::Task<absl::StatusOr<std::string>> ExchangePacket(
      bycorf::TcpStream& stream, std::string_view packet);
  static bycorf::Task<absl::Status> ReceivePacket(StorageEngine& engine,
                                                  bycorf::TcpStream& stream);

  // A committed stop intent is required. Drain only the claimed slots,
  // sample the native cursor and publish an EndCut on each source flow.
  static bycorf::Task<absl::Status> StopSource(
      StorageEngine& engine, const SlotTransferSession& session,
      const SlotBarrier& committed, const Sample& sample);
  // Require every EndCut ACK and a durable local data frontier. A retry
  // after recovery uses the sealed cut without reading business values.
  static bycorf::Task<absl::StatusOr<SlotSeal>> SealSource(
      StorageEngine& engine, const SlotTransferSession& session);
  // Match A's cut against B's applied flows and persist both histories
  // after B's durability fence. B continues serving its incumbent slots.
  static bycorf::Task<absl::StatusOr<SlotSeal>> SealTarget(
      StorageEngine& engine, const SlotTransferSession& session,
      const SlotBarrier& committed, const SlotSeal& source,
      const Sample& sample);
  // On worker zero, including after recovery. Receiving/stopping evidence
  // cannot substitute for a sealed proof.
  static std::optional<SlotSeal> Inspect(StorageEngine& engine);
  // Abort takes only durable Meta fields. It remains possible after both
  // peers lose the offer and ACK window. Before StoppingA, the barrier is
  // empty. A later Abort must supersede both committed stop decisions.
  static bycorf::Task<absl::Status> Abort(StorageEngine& engine,
                                          const SlotImportClaim& claim,
                                          const SlotBarrier& barrier,
                                          std::uint64_t abort_index);
  // Canonical reference for the out-of-band offer and the Meta receipt.
  static SlotDigest Identity(const SlotTransferSession& session);
  static SlotDigest Receipt(const SlotSeal& seal);
  // Build the next Meta proposal only from matching, sealed root reports.
  // Without receipts this binds StoppingA to the live offer. The caller
  // must compare the offer with the active committed plan first.
  static absl::StatusOr<SlotBarrier> Evidence(
      const SlotTransferSession& session, const SlotSeal* source = nullptr,
      const SlotSeal* target = nullptr);

 private:
  static bycorf::Task<absl::StatusOr<std::size_t>> Send(
      StorageEngine& engine, const SlotTransferSession& session, unsigned flow,
      const Exchange* exchange, bycorf::TcpStream* stream,
      std::chrono::milliseconds timeout);
  static bycorf::Task<absl::Status> Pause(StorageEngine&,
                                          const SlotTransferSession&,
                                          std::uint64_t, const SlotSeal*,
                                          const Sample&);
  static bycorf::Task<absl::StatusOr<SlotSeal>> Finish(
      StorageEngine&, const SlotTransferSession&, const SlotSeal*);
  static bycorf::Task<absl::Status> Persist(StorageEngine&,
                                            std::shared_ptr<const SlotSeal>);
};

}  // namespace lavik::storage
