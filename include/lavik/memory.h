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

#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>

#include "absl/status/status.h"

namespace lavik {

class RetainedMemoryCharge;

// Worker IDs occupy ten bits in storage's runtime record-location index. Keep
// memory admission and that representation on the same process-wide limit.
inline constexpr unsigned kMaxMemoryWorkers = 1024;

// Client buffer limits accept absolute bytes or a percentage of effective
// maxmemory after host/cgroup sizing. Each option defines its zero policy.
struct ClientBufferLimit {
  std::uint64_t value_ = 5;
  bool percentage_ = true;

  // Resolve a validated percentage (0..100) with integer rounding down.
  std::uint64_t Bytes(std::uint64_t maximum) const noexcept {
    return percentage_ ? maximum / 100 * value_ + maximum % 100 * value_ / 100
                       : value_;
  }
  // Divide the resolved cap among Data workers, distributing leftover bytes.
  std::uint64_t WorkerShare(std::uint64_t maximum, unsigned worker,
                            unsigned workers) const noexcept;
};

struct MemoryStats {
  std::uint64_t used_bytes_ = 0;
  std::uint64_t rss_bytes_ = 0;
  std::uint64_t committed_bytes_ = 0;
  std::uint64_t reserved_bytes_ = 0;
  std::uint64_t peak_used_bytes_ = 0;
  std::uint64_t max_bytes_ = 0;
  std::uint64_t client_buffer_limit_bytes_ = 0;
  std::uint64_t client_buffered_bytes_ = 0;
  std::uint64_t fullsync_reserved_bytes_ = 0;
  std::uint64_t admission_pending_bytes_ = 0;
  std::uint64_t rejected_commands_ = 0;
};

// Snapshot of the accounting inputs used by one worker's memory gates.
// Retained bytes include that worker's deterministic share of allocations
// created outside a bound worker, so retained + pending + full-sync reserved
// reconciles with the worker-local admission decision. Accounted recovery
// containers are included while live; ordinary scratch and RSS remain
// process-wide diagnostics and are intentionally absent.
struct WorkerMemoryStats {
  std::uint64_t retained_bytes_ = 0;
  std::uint64_t admission_pending_bytes_ = 0;
  std::uint64_t fullsync_reserved_bytes_ = 0;
  std::uint64_t client_buffered_bytes_ = 0;
  std::uint64_t retained_limit_bytes_ = 0;
};

// kReclaim is for the short-lived bookkeeping of an operation that frees memory
// or space, such as a deletion. It may use half of the 10% headroom, so that
// such an operation still works on a worker whose share is full.
enum class MemoryAdmission : std::uint8_t { kGrowth, kReclaim };

// Holds retained-memory headroom while a long-lived allocation is being
// constructed. It is intentionally short-lived: the retained owner takes over
// the actual usable bytes once allocation succeeds.
class MemoryReservation {
 public:
  MemoryReservation() noexcept = default;
  MemoryReservation(const MemoryReservation&) = delete;
  MemoryReservation& operator=(const MemoryReservation&) = delete;
  MemoryReservation(MemoryReservation&& other) noexcept;
  MemoryReservation& operator=(MemoryReservation&& other) noexcept;
  ~MemoryReservation();

  explicit operator bool() const noexcept { return admitted_; }
  std::size_t bytes() const noexcept { return bytes_; }

  // Converts this pending admission into live retained-memory accounting.
  // The retained owner must later return the same byte count with
  // ReleaseRetainedMemory.
  void Commit(std::size_t retained_bytes) noexcept;
  // Releases an unconsumed reservation on its owner worker. Shared publisher
  // tokens call this before they return to a coordinating worker; the later
  // destructor is then inert and cannot corrupt another worker's local cache.
  void Release() noexcept;

 private:
  friend class RetainedMemoryCharge;
  friend std::optional<MemoryReservation> TryReserveMemory(
      std::size_t bytes, MemoryAdmission admission) noexcept;
  MemoryReservation(std::size_t bytes, unsigned shard, bool admitted) noexcept
      : bytes_(bytes), shard_(shard), admitted_(admitted) {}

  std::size_t bytes_ = 0;
  unsigned shard_ = 0;
  bool admitted_ = false;
};

// Move-only ownership of an explicitly accounted retained-memory estimate.
// It is suitable for queue items and staging objects whose destructor may run
// on a worker other than the allocator origin.
class RetainedMemoryCharge {
 public:
  RetainedMemoryCharge() noexcept = default;
  RetainedMemoryCharge(const RetainedMemoryCharge&) = delete;
  RetainedMemoryCharge& operator=(const RetainedMemoryCharge&) = delete;
  RetainedMemoryCharge(RetainedMemoryCharge&& other) noexcept;
  RetainedMemoryCharge& operator=(RetainedMemoryCharge&& other) noexcept;
  ~RetainedMemoryCharge();

  // Takes over an already admitted reservation after its allocation succeeds.
  void Adopt(MemoryReservation* reservation,
             std::size_t retained_bytes) noexcept;
  // Accounts an existing logical retained owner. Callers that require
  // admission must reserve before using this operation.
  void Account(unsigned owner_shard, std::size_t retained_bytes) noexcept;
  // Adjusts an existing charge owned by the same shard. Callers that require
  // admission must reserve before growing the charge.
  void Resize(std::size_t retained_bytes) noexcept;
  void Reset() noexcept;

  std::size_t bytes() const noexcept { return bytes_; }

 private:
  unsigned owner_shard_ = 0;
  std::size_t bytes_ = 0;
};

// Accounts received request bytes and prepaid direct-bulk destinations from
// ordinary client connections until their command finishes or the connection
// closes. One instance belongs to one connection and must remain on the worker
// where it was created; acquire/release touches only that worker's cache line.
class ClientBufferReservation {
 public:
  ClientBufferReservation() noexcept;
  ClientBufferReservation(const ClientBufferReservation&) = delete;
  ClientBufferReservation& operator=(const ClientBufferReservation&) = delete;
  ~ClientBufferReservation();

  // Acquires bytes from the calling worker's configured client-buffer share.
  // Ordinary reads acquire received bytes; direct bulk reads acquire a bounded
  // destination before allocation and do not recharge it as data arrives.
  // Failure leaves the reservation unchanged.
  [[nodiscard]] bool TryAcquire(std::size_t bytes) noexcept;
  // Releases bytes after parser-discarded input or a completed command. The
  // caller must not release more than it has acquired.
  void Release(std::size_t bytes) noexcept;
  [[nodiscard]] std::size_t bytes() const noexcept { return bytes_; }

 private:
  std::size_t bytes_ = 0;
  unsigned shard_ = 0;
};

// A configured value of zero selects 80% of the host or process-cgroup memory
// capacity, whichever is smaller.
absl::Status InitMemoryLimit(std::uint64_t configured_max_bytes,
                             unsigned worker_count,
                             ClientBufferLimit client_buffer_limit = {});

// Startup-only budget: recovery may use the entire configured worker share.
// Create before starting workers and destroy after joining them. Finish must
// run at a startup barrier, after every worker has released recovery scratch;
// it rejects usage above the full process or worker budget. Recovered
// state above the online 90% share restricts new growth until it drains.
// Destruction also restores the normal policy on failed/abandoned startup.
class RecoveryMemoryBudget {
 public:
  RecoveryMemoryBudget() noexcept;
  ~RecoveryMemoryBudget();
  RecoveryMemoryBudget(const RecoveryMemoryBudget&) = delete;
  RecoveryMemoryBudget& operator=(const RecoveryMemoryBudget&) = delete;
  absl::Status Finish();
  // Background index maintenance must wait for the online policy. Otherwise
  // it could consume recovery headroom while Finish checks another worker.
  static bool Active() noexcept;

 private:
  bool active_ = true;
};

// Associates subsequent admission and retained allocations with one worker.
// This does not replace the thread's default mimalloc heap: ordinary C++
// allocations use mimalloc without participating in maxmemory accounting.
void BindMemoryAccountingShard(unsigned worker_id) noexcept;

// Returns the process accounting slot bound to this thread. Slot zero is the
// fallback for startup and non-worker threads; worker N owns slot N+1.
unsigned CurrentMemoryAccountingShard() noexcept;

// Explicit accumulating-memory ownership, including recovery containers.
// These functions do not instrument global new/delete. The owner slot
// travels with the allocation domain, so cross-worker destruction returns
// bytes to the origin without a pointer-to-owner index.
void AccountRetainedMemory(unsigned owner_shard, std::size_t bytes) noexcept;
void ReleaseRetainedMemory(unsigned owner_shard, std::size_t bytes) noexcept;

// Returns retained bytes owned by one worker. Ordinary C++ and request-
// temporary allocations remain visible through RSS and allocator diagnostics.
std::int64_t WorkerMemoryAccountingBytes(unsigned worker_id) noexcept;

// Exposes bounded, scrape-time worker snapshots without adding counters to the
// command path. The returned worker count is stable after server startup; an
// out-of-range worker ID returns an empty snapshot.
unsigned MemoryAccountingWorkerCount() noexcept;
WorkerMemoryStats GetWorkerMemoryStats(unsigned worker_id) noexcept;

// Periodically publishes the cheap per-worker retained-counter sum.
void RefreshMemoryStats() noexcept;
// Explicit INFO/metrics path: refreshes RSS and allocator-wide diagnostics.
void RefreshMemoryDiagnostics() noexcept;
MemoryStats GetMemoryStats() noexcept;

// Conservative preflight for retained allocations. Ten percent of configured
// maxmemory is withheld from retained state during normal operation (startup
// RecoveryMemoryBudget temporarily uses the full share); the client-buffer
// quota may consume five percentage points, leaving five for allocator, IO, and
// request-time peaks. Ordinary temporary allocations do not participate in
// admission; explicitly accounted recovery containers share this budget.
// This boundary controls state that can accumulate. It never calls
// into mimalloc and performs only relaxed atomic loads.
bool WouldExceedMemoryLimit(std::size_t additional_bytes) noexcept;
// Reserves headroom in the calling worker's fixed share. Worker reservations
// touch only that worker's cache line; they never contend for a process-global
// balance. A configured limit of zero (before InitMemoryLimit) is treated as
// unlimited so allocator-backed containers remain usable in isolated tests.
std::optional<MemoryReservation> TryReserveMemory(
    std::size_t bytes,
    MemoryAdmission admission = MemoryAdmission::kGrowth) noexcept;
// Returns mimalloc's usable size for an ordinary allocation, or SIZE_MAX when
// the request cannot be represented safely.
std::size_t AllocatorUsableSizeForRequest(std::size_t requested_bytes) noexcept;
// Reserves retained-memory headroom for a full-sync coverage map. The
// reservation is logical until ConsumeFullSyncMemory converts slices into
// parent-accounted capture ownership; cleared partitions restore those slices
// so the same largest-partition budget can be reused at the next handoff.
bool TryReserveFullSyncMemory(std::size_t bytes) noexcept;
// Converts logical full-sync headroom into retained bytes immediately before a
// coverage structure grows. The coverage allocators are marked externally
// accounted, so this conservative parent credit is the sole charge. Restoring
// is used only after the corresponding structures have been cleared.
void ConsumeFullSyncMemory(std::size_t bytes) noexcept;
void RestoreFullSyncMemory(std::size_t bytes) noexcept;
void ReleaseFullSyncMemory(std::size_t bytes) noexcept;
void RecordMemoryRejection() noexcept;

std::string HumanReadableMemory(std::uint64_t bytes);

}  // namespace lavik
