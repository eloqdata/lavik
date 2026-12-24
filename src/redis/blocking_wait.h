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

#include <atomic>
#include <chrono>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <stop_token>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "bycorf/runtime/task.h"
#include "lavik/cluster/authority.h"
#include "lavik/command.h"

namespace lavik {

// One client command owns a cascade. Every asynchronous readiness hop holds
// one pending unit, so the command can yield until nested blocking operations
// have reached a stable state without synchronously resuming coroutines.
class BlockingWakeCascade {
 public:
  void Add() noexcept { pending_.fetch_add(1, std::memory_order_relaxed); }
  void Done() noexcept;
  [[nodiscard]] bool empty() const noexcept {
    return pending_.load(std::memory_order_acquire) == 0;
  }

 private:
  std::atomic<std::uint64_t> pending_{0};
};

bycorf::Task<absl::Status> DrainBlockingWakeCascade(
    BlockingWakeCascade& cascade);

enum class BlockingWakeReason : std::uint8_t {
  kWaiting,
  kReady,
  kTimeout,
  kUnblockedError,
  kCancelled,
};

enum class ClientUnblockMode : std::uint8_t { kTimeout, kError };

enum class BlockingQueuePolicy : std::uint8_t { kFifo, kBroadcast };

enum class BlockingAttemptState : std::uint8_t { kUnavailable, kComplete };

struct BlockingAttemptResult {
  BlockingAttemptState state_ = BlockingAttemptState::kUnavailable;
  CommandReply reply_;
};

using BlockingAttempt =
    std::function<bycorf::Task<BlockingAttemptResult>(BlockingWakeCascade*)>;
using BlockingReplyFactory = std::function<CommandReply()>;
using BlockingStatusReplyFactory =
    std::function<CommandReply(const absl::Status&)>;

// Re-admits one concrete blocking-write attempt and atomically registers its
// assignment in-flight guards. A successful caller retains `guards` only
// while touching storage; dormant waiter registration and sleep must happen
// after clearing or destroying them so a control-plane fence can drain.
std::optional<CommandReply> RegisterClusterBlockingWriteAttempt(
    const CommandRequest& request, ReplyBuilder& reply_builder,
    cluster::AuthorityInFlightGuards* guards);

absl::StatusOr<std::optional<std::chrono::steady_clock::time_point>>
BlockingDeadlineFromSeconds(double timeout_seconds);

// Blocking readiness is type-specific. A write of a different Redis type to
// the same physical key must not wake a waiter and turn an otherwise valid
// block into a spurious WRONGTYPE reply.
enum class BlockingValueType : std::uint8_t { kList, kSortedSet, kStream };

// A wait lane distinguishes independent consumers of the same physical key.
// List waits use an empty lane, XREAD uses a connection-unique lane, and
// XREADGROUP uses the group name so consumers in one group remain FIFO.
struct BlockingWaitSpec {
  std::string key_;
  std::string lane_;
  BlockingValueType value_type_ = BlockingValueType::kList;
  BlockingQueuePolicy policy_ = BlockingQueuePolicy::kFifo;
  std::optional<std::pair<std::uint64_t, std::uint64_t>> stream_after_;
};

class BlockingWaitHandle {
 public:
  BlockingWaitHandle(BlockingWaitHandle&&) noexcept;
  BlockingWaitHandle& operator=(BlockingWaitHandle&&) noexcept;
  ~BlockingWaitHandle();

  BlockingWaitHandle(const BlockingWaitHandle&) = delete;
  BlockingWaitHandle& operator=(const BlockingWaitHandle&) = delete;

 private:
  friend class BlockingAdmission;
  static std::unique_ptr<BlockingWaitHandle> RegisterClient(
      std::uint64_t client_id,
      std::optional<std::chrono::steady_clock::time_point> deadline);
  struct Impl;
  explicit BlockingWaitHandle(std::unique_ptr<Impl> impl);

  std::unique_ptr<Impl> impl_;

  friend bycorf::Task<absl::StatusOr<std::unique_ptr<BlockingWaitHandle>>>
  RegisterBlockingWait(std::uint8_t, std::vector<BlockingWaitSpec>,
                       std::uint64_t,
                       std::optional<std::chrono::steady_clock::time_point>);
  friend bycorf::Task<absl::StatusOr<std::unique_ptr<BlockingWaitHandle>>>
  RegisterClientBlockingWait(
      std::uint64_t, std::optional<std::chrono::steady_clock::time_point>);
  friend bycorf::Task<BlockingWakeReason> WaitForBlockingReady(
      BlockingWaitHandle&);
  friend BlockingWakeReason BlockingWaitState(const BlockingWaitHandle&);
  friend BlockingWakeCascade* ResetBlockingReady(BlockingWaitHandle&);
  friend void FinishBlockingWait(BlockingWaitHandle&);
};

bycorf::Task<absl::StatusOr<std::unique_ptr<BlockingWaitHandle>>>
RegisterBlockingWait(std::uint8_t db_id, std::vector<BlockingWaitSpec> specs,
                     std::uint64_t client_id,
                     std::optional<std::chrono::steady_clock::time_point>
                         deadline = std::nullopt);
// Registers a keyless blocking command for timeout, CLIENT UNBLOCK, and
// connection-cancellation handling. Readiness remains the caller's concern.
bycorf::Task<absl::StatusOr<std::unique_ptr<BlockingWaitHandle>>>
RegisterClientBlockingWait(std::uint64_t client_id,
                           std::optional<std::chrono::steady_clock::time_point>
                               deadline = std::nullopt);
bycorf::Task<BlockingWakeReason> WaitForBlockingReady(
    BlockingWaitHandle& handle);
BlockingWakeReason BlockingWaitState(const BlockingWaitHandle& handle);
BlockingWakeCascade* ResetBlockingReady(BlockingWaitHandle& handle);
void FinishBlockingWait(BlockingWaitHandle& handle);

// Command-worker only. Reuse the key waiter on retries. If the initial
// attempt encounters backpressure before inspecting any key, register only
// the client and timer until capacity is granted. Never enter a key FIFO
// or report an uncontended first attempt as a blocked client.
class BlockingAdmission {
 public:
  BlockingAdmission(
      std::unique_ptr<BlockingWaitHandle>& waiter, std::uint64_t client_id,
      std::optional<std::chrono::steady_clock::time_point> deadline)
      : waiter_(waiter), client_id_(client_id), deadline_(deadline) {}

  // Arm only while actually waiting. Terminal notifications run callbacks
  // synchronously on this worker. Readiness alone never cancels admission.
  std::stop_token Arm();
  bool Cancelled();
  // Final check before entering storage. A cancellation leaves the waiter
  // intact so the outer loop can produce its command-specific terminal reply.
  bool BeginAttempt();

 private:
  std::unique_ptr<BlockingWaitHandle>& waiter_;
  std::uint64_t client_id_;
  std::optional<std::chrono::steady_clock::time_point> deadline_;
  bool temporary_ = false;
  bool started_ = false;
};

// Runs the common check/register/recheck/wait state machine used by blocking
// collection commands. The attempt callback explicitly distinguishes an
// unavailable value from a completed command, so reply encodings never become
// control-flow signals.
bycorf::Task<CommandReply> ExecuteBlockingWaitLoop(
    const CommandRequest& request, ReplyBuilder& reply_builder,
    std::uint64_t client_id, std::vector<BlockingWaitSpec> specs,
    std::optional<std::chrono::steady_clock::time_point> deadline,
    std::string cancellation_message, BlockingAttempt attempt,
    BlockingReplyFactory timeout_reply,
    BlockingReplyFactory unblock_error_reply,
    BlockingStatusReplyFactory status_reply, bool yield_before_retry = false);

// Dataset generation changes invalidate every currently blocked external
// request, independent of its key or FIFO lane. The broadcast is asynchronous
// across workers and is a no-op before the runtime starts.
void NotifyServingGenerationChanged() noexcept;

// Called on the worker owning the blocked command coroutine. CLIENT UNBLOCK
// fans out to these worker-local indexes without introducing a shared mutex.
bool UnblockClientOnCurrentWorker(std::uint64_t client_id,
                                  ClientUnblockMode mode) noexcept;
bool CancelBlockedClientOnCurrentWorker(std::uint64_t client_id) noexcept;

void InitBlockingWaitStorage(storage::StorageEngine* engine);
void NotifyListBlockingKey(std::uint8_t db_id, std::string_view key,
                           BlockingWakeCascade* cascade = nullptr);
void NotifyListBlockingKey(const CommandRequest& request, std::string_view key);
void NotifyZSetBlockingKey(std::uint8_t db_id, std::string_view key,
                           BlockingWakeCascade* cascade = nullptr);
void NotifyZSetBlockingKey(const CommandRequest& request, std::string_view key);
void NotifyStreamBlockingKey(std::uint8_t db_id, std::string_view key,
                             std::uint64_t id_ms, std::uint64_t id_seq,
                             BlockingWakeCascade* cascade = nullptr);
void NotifyStreamBlockingKey(const CommandRequest& request,
                             std::string_view key, std::uint64_t id_ms,
                             std::uint64_t id_seq);
void NotifyStreamBlockingKey(std::uint8_t db_id, std::string_view key,
                             BlockingWakeCascade* cascade = nullptr);
void NotifyStreamBlockingKey(const CommandRequest& request,
                             std::string_view key);
bycorf::Task<absl::Status> FlushBlockingNotifications(
    BlockingNotificationCapture& capture,
    BlockingWakeCascade* cascade = nullptr);
bycorf::Task<absl::Status> NotifyBlockingDb(std::uint8_t db_id);

}  // namespace lavik
