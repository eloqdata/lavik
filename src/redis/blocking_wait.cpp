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

#include "blocking_wait.h"

#include <algorithm>
#include <cassert>
#include <chrono>
#include <cmath>
#include <coroutine>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <iterator>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <tuple>
#include <utility>
#include <vector>

#include "absl/container/flat_hash_map.h"
#include "absl/hash/hash.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "bycorf/runtime/cross_core.h"
#include "bycorf/runtime/cycle_clock.h"
#include "bycorf/runtime/worker.h"
#include "cluster_gate.h"
#include "lavik/cluster/authority.h"
#include "lavik/cluster/runtime.h"
#include "lavik/latency_stage.h"
#include "lavik/metrics.h"
#include "lavik/resp.h"
#include "lavik/storage/engine.h"

namespace lavik {
using namespace bycorf;

void BlockingWakeCascade::Done() noexcept {
  const std::uint64_t previous =
      pending_.fetch_sub(1, std::memory_order_acq_rel);
  assert(previous != 0);
  (void)previous;
}

Task<absl::Status> DrainBlockingWakeCascade(BlockingWakeCascade& cascade) {
  while (!cascade.empty()) {
    co_await bycorf::Yield(*bycorf::ThisWorker().self_);
  }
  co_return absl::OkStatus();
}

BlockingNotificationCapture::BlockingNotificationCapture(unsigned worker_count)
    : per_worker_(worker_count) {}

void BlockingNotificationCapture::Record(std::uint8_t db_id, std::string key,
                                         storage::ValueType value_type) {
  const unsigned worker_id = bycorf::ThisWorker().id_;
  assert(worker_id < per_worker_.size());
  per_worker_[worker_id].push_back(
      CapturedBlockingNotification{db_id, std::move(key), value_type});
}

std::vector<CapturedBlockingNotification> BlockingNotificationCapture::Take() {
  std::size_t count = 0;
  for (const auto& slot : per_worker_) count += slot.size();

  std::vector<CapturedBlockingNotification> notifications;
  notifications.reserve(count);
  for (auto& slot : per_worker_) {
    notifications.insert(notifications.end(),
                         std::make_move_iterator(slot.begin()),
                         std::make_move_iterator(slot.end()));
    slot.clear();
  }
  return notifications;
}

namespace {

storage::StorageEngine* g_storage = nullptr;

// The registry is worker-local; cross-worker registration and wakeup use
// runtime notifications instead of a process-wide mutex.
struct BlockingKey {
  std::uint8_t db_id_ = 0;
  std::string key_;
  BlockingValueType value_type_ = BlockingValueType::kList;
};

struct BlockingKeyView {
  BlockingKeyView(std::uint8_t db_id, std::string_view key,
                  BlockingValueType value_type)
      : db_id_(db_id), key_(key), value_type_(value_type) {}
  // Lets the hash table hash and compare a stored key as a view.
  BlockingKeyView(
      const BlockingKey& key)  // NOLINT(google-explicit-constructor)
      : BlockingKeyView(key.db_id_, key.key_, key.value_type_) {}

  bool operator==(const BlockingKeyView&) const = default;

  template <typename H>
  friend H AbslHashValue(H hash, const BlockingKeyView& value) {
    return H::combine(std::move(hash), value.db_id_, value.key_,
                      value.value_type_);
  }

  std::uint8_t db_id_ = 0;
  std::string_view key_;
  BlockingValueType value_type_ = BlockingValueType::kList;
};

struct BlockingKeyHash {
  using is_transparent = void;
  std::size_t operator()(const BlockingKeyView& value) const {
    return absl::HashOf(value);
  }
};

struct BlockingKeyEqual {
  using is_transparent = void;
  bool operator()(const BlockingKeyView& left,
                  const BlockingKeyView& right) const {
    return left == right;
  }
};

struct WaitRegistration {
  unsigned owner_ = 0;
  BlockingKey key_;
  std::string lane_;
  BlockingQueuePolicy policy_ = BlockingQueuePolicy::kFifo;
  std::optional<std::pair<std::uint64_t, std::uint64_t>> stream_after_;
};

using WakeReason = BlockingWakeReason;

// A waiter is simultaneously referenced by the command worker, its timer,
// and worker-local registries on every key owner. Those references can cross
// cores, so this is one of the cases where atomic shared_ptr ownership is
// required rather than worker-local ownership.
class BlockingWaiter : public std::enable_shared_from_this<BlockingWaiter> {
 public:
  BlockingWaiter(bycorf::Worker* worker, std::uint64_t ticket)
      : worker_(worker), ticket_(ticket) {}

  class Awaiter {
   public:
    explicit Awaiter(std::shared_ptr<BlockingWaiter> waiter)
        : waiter_(std::move(waiter)) {}
    Awaiter(const Awaiter&) = delete;
    Awaiter& operator=(const Awaiter&) = delete;
    ~Awaiter() {
      if (handle_ && !resumed_) {
        if (BlockingWakeCascade* cascade = waiter_->Cancel()) cascade->Done();
      }
    }

    bool await_ready() const noexcept {
      return waiter_->reason() != WakeReason::kWaiting;
    }

    bool await_suspend(std::coroutine_handle<> handle) {
      handle_ = handle;
      return waiter_->Suspend(handle);
    }

    WakeReason await_resume() noexcept {
      resumed_ = true;
      return waiter_->reason();
    }

   private:
    std::shared_ptr<BlockingWaiter> waiter_;
    std::coroutine_handle<> handle_{};
    bool resumed_ = false;
  };

  Awaiter Wait() { return Awaiter(shared_from_this()); }

  std::uint64_t ticket() const noexcept { return ticket_; }
  unsigned worker_id() const noexcept { return worker_->id(); }

  WakeReason reason() const noexcept { return reason_; }

  BlockingWakeCascade* ResetReady() noexcept {
    if (reason_ != WakeReason::kReady) return nullptr;
    reason_ = WakeReason::kWaiting;
    return std::exchange(cascade_, nullptr);
  }

  bool Signal(WakeReason reason,
              BlockingWakeCascade* cascade = nullptr) noexcept {
    if (reason_ != WakeReason::kWaiting) return false;
    reason_ = reason;
    cascade_ = cascade;
    std::coroutine_handle<> handle = std::exchange(handle_, {});
    if (handle) worker_->Enqueue(handle);
    return true;
  }

  void SetAdmissionCancel(std::function<void()> cancel) {
    assert(!cancel || !cancel_admission_);
    cancel_admission_ = std::move(cancel);
  }

  bool SignalTerminal(WakeReason reason) noexcept {
    if (reason_ != WakeReason::kWaiting && reason_ != WakeReason::kReady) {
      return false;
    }
    if (cascade_ != nullptr) {
      cascade_->Done();
      cascade_ = nullptr;
    }
    reason_ = reason;
    if (cancel_admission_) cancel_admission_();
    std::coroutine_handle<> handle = std::exchange(handle_, {});
    if (handle) worker_->Enqueue(handle);
    return true;
  }

  void SignalTimeout() noexcept {
    // Deadline is terminal even if readiness was already latched. If the
    // woken attempt loses the element to an earlier waiter, it must observe
    // the expired deadline instead of sleeping after its timer has exited.
    (void)SignalTerminal(WakeReason::kTimeout);
  }

  BlockingWakeCascade* Cancel() noexcept {
    // Cancellation is the final lifecycle state, including after a terminal
    // timeout or CLIENT UNBLOCK wake. This also lets the detached deadline
    // task retire instead of sleeping until its original (possibly distant)
    // deadline after the command has already replied.
    BlockingWakeCascade* cascade = std::exchange(cascade_, nullptr);
    reason_ = WakeReason::kCancelled;
    handle_ = {};
    return cascade;
  }

 private:
  bool Suspend(std::coroutine_handle<> handle) noexcept {
    if (reason_ != WakeReason::kWaiting) return false;
    handle_ = handle;
    return true;
  }

  bycorf::Worker* worker_ = nullptr;
  std::uint64_t ticket_ = 0;
  WakeReason reason_ = WakeReason::kWaiting;
  BlockingWakeCascade* cascade_ = nullptr;
  std::function<void()> cancel_admission_;
  std::coroutine_handle<> handle_{};
};

struct BlockingReadyNotification {
  std::shared_ptr<BlockingWaiter> waiter_;
  BlockingWakeCascade* cascade_ = nullptr;
};

void RunBlockingReadyNotification(void* context, std::uint64_t) noexcept {
  std::unique_ptr<BlockingReadyNotification> notification(
      static_cast<BlockingReadyNotification*>(context));
  if (!notification->waiter_->Signal(WakeReason::kReady,
                                     notification->cascade_) &&
      notification->cascade_ != nullptr) {
    notification->cascade_->Done();
  }
}

void SignalBlockingReady(const std::shared_ptr<BlockingWaiter>& waiter,
                         BlockingWakeCascade* cascade) {
  if (cascade != nullptr) cascade->Add();
  const bycorf::CurrentWorker& current = bycorf::ThisWorker();
  if (waiter->worker_id() == current.id_) {
    if (!waiter->Signal(WakeReason::kReady, cascade) && cascade != nullptr) {
      cascade->Done();
    }
    return;
  }
  auto context = std::make_unique<BlockingReadyNotification>(
      BlockingReadyNotification{waiter, cascade});
  bycorf::PostNotification(
      current.cross_core_, waiter->worker_id(),
      bycorf::RemoteNotification{.context_ = context.release(),
                                 .value_ = 0,
                                 .run_fn_ = &RunBlockingReadyNotification});
}

class BlockingWaitRegistry {
 public:
  void Register(const WaitRegistration& registration,
                const std::shared_ptr<BlockingWaiter>& waiter) {
    Queue& queue = keys_[registration.key_][registration.lane_];
    std::erase_if(
        queue, [](const Entry& current) { return current.waiter_.expired(); });
    const auto position =
        std::find_if(queue.begin(), queue.end(), [&](const Entry& current) {
          const std::shared_ptr<BlockingWaiter> value = current.waiter_.lock();
          return value != nullptr && value->ticket() > waiter->ticket();
        });
    queue.insert(position, Entry{waiter, registration.policy_,
                                 registration.stream_after_});
  }

  void Unregister(const BlockingKey& key, std::string_view lane,
                  std::uint64_t ticket) {
    const auto lanes = keys_.find(key);
    if (lanes == keys_.end()) return;
    const auto found = lanes->second.find(lane);
    if (found == lanes->second.end()) return;
    Queue& queue = found->second;
    for (auto it = queue.begin(); it != queue.end();) {
      const std::shared_ptr<BlockingWaiter> value = it->waiter_.lock();
      if (value == nullptr || value->ticket() == ticket) {
        it = queue.erase(it);
      } else {
        ++it;
      }
    }
    if (queue.empty()) EraseLane(lanes, found);
  }

  // Pass FIFO ownership only within the lane whose active waiter completed.
  // A physical-key notification here would spuriously wake every private
  // XREAD broadcast lane whenever an unrelated waiter timed out.
  void NotifyLane(const BlockingKey& key, std::string_view lane,
                  BlockingWakeCascade* cascade = nullptr) {
    const auto lanes = keys_.find(key);
    if (lanes == keys_.end()) return;
    const auto found = lanes->second.find(lane);
    if (found == lanes->second.end()) return;
    Queue& queue = found->second;
    std::erase_if(queue,
                  [](const Entry& entry) { return entry.waiter_.expired(); });
    if (queue.empty()) {
      EraseLane(lanes, found);
      return;
    }
    if (queue.front().policy_ == BlockingQueuePolicy::kBroadcast) {
      for (const Entry& entry : queue) {
        if (const auto waiter = entry.waiter_.lock()) {
          SignalBlockingReady(waiter, cascade);
        }
      }
      return;
    }
    if (const auto waiter = queue.front().waiter_.lock()) {
      SignalBlockingReady(waiter, cascade);
    }
  }

  void Notify(std::uint8_t db_id, std::string_view key,
              BlockingValueType value_type,
              std::optional<std::pair<std::uint64_t, std::uint64_t>> stream_id =
                  std::nullopt,
              BlockingWakeCascade* cascade = nullptr) {
    // Every push asks, usually without any waiter.
    if (keys_.empty()) return;
    const auto lanes = keys_.find(BlockingKeyView(db_id, key, value_type));
    if (lanes == keys_.end()) return;
    for (auto found = lanes->second.begin(); found != lanes->second.end();) {
      Queue& queue = found->second;
      std::erase_if(queue,
                    [](const Entry& entry) { return entry.waiter_.expired(); });
      if (queue.empty()) {
        lanes->second.erase(found++);
        continue;
      }
      auto matches = [&](const Entry& entry) {
        return !entry.stream_after_.has_value() || !stream_id.has_value() ||
               *stream_id > *entry.stream_after_;
      };
      if (queue.front().policy_ == BlockingQueuePolicy::kBroadcast) {
        for (const Entry& entry : queue) {
          if (!matches(entry)) continue;
          if (const auto waiter = entry.waiter_.lock())
            SignalBlockingReady(waiter, cascade);
        }
      } else {
        for (const Entry& entry : queue) {
          if (!matches(entry)) continue;
          if (const auto waiter = entry.waiter_.lock()) {
            SignalBlockingReady(waiter, cascade);
            break;
          }
        }
      }
      ++found;
    }
    if (lanes->second.empty()) keys_.erase(lanes);
  }

  // Wakes every XREADGROUP on the key: with the stream its groups are gone, so
  // there is no message to hand out in FIFO order. XREAD keeps waiting for a
  // new stream, as in Redis, even while the key has another type.
  void NotifyStreamGroups(std::uint8_t db_id, std::string_view key) {
    // Every removed stream asks, usually without any waiter.
    if (keys_.empty()) return;
    const auto lanes =
        keys_.find(BlockingKeyView(db_id, key, BlockingValueType::kStream));
    if (lanes == keys_.end()) return;
    for (const auto& [lane, queue] : lanes->second) {
      for (const Entry& entry : queue) {
        if (entry.policy_ != BlockingQueuePolicy::kFifo) continue;
        if (const auto waiter = entry.waiter_.lock()) {
          SignalBlockingReady(waiter, nullptr);
        }
      }
    }
  }

  void NotifyDb(std::uint8_t db_id) {
    for (const auto& [key, lanes] : keys_) {
      if (key.db_id_ != db_id) continue;
      for (const auto& [lane, queue] : lanes) {
        for (const Entry& entry : queue) {
          if (const auto waiter = entry.waiter_.lock()) {
            SignalBlockingReady(waiter, nullptr);
            if (entry.policy_ == BlockingQueuePolicy::kFifo) break;
          }
        }
      }
    }
  }

  void NotifyAll() {
    // A generation fence invalidates every waiter rather than transferring
    // FIFO ownership for one key. Signal all registrations; a waiter present
    // in several lanes accepts only its first idempotent ready transition.
    for (const auto& [key, lanes] : keys_) {
      for (const auto& [lane, queue] : lanes) {
        for (const Entry& entry : queue) {
          if (const auto waiter = entry.waiter_.lock()) {
            SignalBlockingReady(waiter, nullptr);
          }
        }
      }
    }
  }

 private:
  struct Entry {
    std::weak_ptr<BlockingWaiter> waiter_;
    BlockingQueuePolicy policy_ = BlockingQueuePolicy::kFifo;
    std::optional<std::pair<std::uint64_t, std::uint64_t>> stream_after_;
  };
  using Queue = std::deque<Entry>;
  using Lanes = absl::flat_hash_map<std::string, Queue>;
  // A write names only the physical key, so its lanes hang off that key
  // instead of being found among all waiters of the worker.
  using Keys = absl::flat_hash_map<BlockingKey, Lanes, BlockingKeyHash,
                                   BlockingKeyEqual>;

  void EraseLane(Keys::iterator lanes, Lanes::iterator lane) {
    lanes->second.erase(lane);
    if (lanes->second.empty()) keys_.erase(lanes);
  }

  Keys keys_;
};

BlockingWaitRegistry& LocalBlockingWaiters() {
  static thread_local BlockingWaitRegistry registry;
  return registry;
}

absl::flat_hash_map<std::uint64_t, std::weak_ptr<BlockingWaiter>>&
LocalBlockedClients() {
  static thread_local absl::flat_hash_map<std::uint64_t,
                                          std::weak_ptr<BlockingWaiter>>
      clients;
  return clients;
}

void RegisterBlockedClient(std::uint64_t client_id,
                           const std::shared_ptr<BlockingWaiter>& waiter) {
  if (client_id == 0) return;
  LocalBlockedClients()[client_id] = waiter;
  SetClientBlocked(client_id, true);
}

void UnregisterBlockedClient(
    std::uint64_t client_id,
    const std::shared_ptr<BlockingWaiter>& waiter) noexcept {
  if (client_id == 0) return;
  auto& clients = LocalBlockedClients();
  const auto found = clients.find(client_id);
  bool cleared = false;
  if (found != clients.end()) {
    const std::shared_ptr<BlockingWaiter> current = found->second.lock();
    if (current == nullptr || current == waiter) {
      clients.erase(found);
      cleared = true;
    }
  }
  if (cleared) SetClientBlocked(client_id, false);
}

Task<absl::Status> TimeoutBlockingWaiter(
    std::shared_ptr<BlockingWaiter> waiter,
    std::chrono::steady_clock::time_point deadline) {
  constexpr auto kCancellationGranularity = std::chrono::seconds(1);
  for (;;) {
    if (waiter->reason() == WakeReason::kCancelled) {
      co_return absl::OkStatus();
    }
    const auto now = std::chrono::steady_clock::now();
    if (now >= deadline) break;
    absl::Status slept = co_await bycorf::SleepFor(
        *bycorf::ThisWorker().self_,
        std::min(
            deadline - now,
            std::chrono::duration_cast<std::chrono::steady_clock::duration>(
                kCancellationGranularity)));
    if (!slept.ok()) co_return slept;
  }
  waiter->SignalTimeout();
  co_return absl::OkStatus();
}

unsigned ShardForKey(std::string_view key) {
  return g_storage->OwnerForKey(key);
}

// Re-admission for blocking writes. Capture alone is not sufficient: a fence
// can publish between that decision and the storage attempt. Registration on
// the admitted snapshot closes that race and gives NodeControl a drain token
// only for the concrete attempt, never for the following dormant wait.
//
// A contended wait can iterate many attempts, so each attempt first
// re-registers the admission the request already carries: when nothing has
// published, the fingerprint comparison inside RegisterAndRecheck costs a few
// atomic loads and no allocation. Only a genuine authority change pays for a
// fresh capture, which then becomes the proof later attempts reuse.
std::optional<CommandReply> RegisterClusterBlockingWriteAttemptImpl(
    const CommandRequest& request, ReplyBuilder& reply_builder,
    cluster::AuthorityInFlightGuards* guards) {
  assert(guards != nullptr);
  guards->clear();
  const std::span<const std::uint16_t> slots = request.ClusterSlots();
  if (!cluster::MetaManaged() || request.replication_origin_ || slots.empty()) {
    return std::nullopt;
  }
  cluster::ClusterRuntime* runtime = cluster::GetClusterRuntime();
  if (request.cluster_authority_admission_ != nullptr) {
    const auto& admission = request.cluster_authority_admission_;
    // The previous attempt's storage work has fully settled before the loop
    // iterates, so the per-attempt markers are safe to clear for reuse.
    admission->ResetMutationMarkers();
    if (runtime->authority_guard_.RegisterAndRecheck(
            *admission, bycorf::ThisWorker().id_, cluster::LeaseClockNow(),
            guards) == cluster::RecheckResult::kOk) {
      return std::nullopt;
    }
    guards->clear();
  }
  const cluster::RequestView view{
      .slots_ = slots,
      .is_write_ = true,
      .connection_readonly_ = false,
      .loading_allowed_ = false,
      .client_mode_ = cluster::GetClientMode(),
  };
  for (;;) {
    auto admission = std::make_shared<const cluster::AuthorityAdmission>(
        runtime->authority_guard_.CaptureAndAdmit(view,
                                                  cluster::LeaseClockNow()));
    const cluster::Decision& decision = admission->decision();
    if (decision.kind_ == cluster::Decision::Kind::kServe) {
      if (runtime->authority_guard_.RegisterAndRecheck(
              *admission, bycorf::ThisWorker().id_, cluster::LeaseClockNow(),
              guards) == cluster::RecheckResult::kOk) {
        // Per-type mutation callbacks still perform their owner-side recheck;
        // point them at the same fresh proof protected by `guards`.
        request.cluster_authority_admission_ = std::move(admission);
        return std::nullopt;
      }
      // A publication crossed registration before any side effect. Drop the
      // guards and retry against one coherent current snapshot.
      guards->clear();
      continue;
    }

    CommandReply reply;
    if (decision.kind_ == cluster::Decision::Kind::kServeStaleRead) {
      // A write view cannot legitimately receive stale-read authority. Keep
      // that impossible state fail-closed alongside an explicit close.
      reply.close_connection_ = true;
      return reply;
    }
    if (EmitClusterDecision(decision, request.connection_tls_, reply_builder,
                            &reply)) {
      return reply;
    }
    std::terminate();  // unreachable: kServe returns above and every other
                       // write-view decision is terminal in EmitClusterDecision
  }
}

struct WaiterCleanup {
  BlockingKey key_;
  std::string lane_;
  std::uint64_t ticket_ = 0;
  BlockingWakeCascade* cascade_ = nullptr;
};

void RunWaiterCleanup(void* context, std::uint64_t) noexcept {
  std::unique_ptr<WaiterCleanup> cleanup(static_cast<WaiterCleanup*>(context));
  LocalBlockingWaiters().Unregister(cleanup->key_, cleanup->lane_,
                                    cleanup->ticket_);
  LocalBlockingWaiters().NotifyLane(cleanup->key_, cleanup->lane_,
                                    cleanup->cascade_);
  if (cleanup->cascade_ != nullptr) cleanup->cascade_->Done();
}

void PostWaiterCleanup(const WaitRegistration& registration,
                       std::uint64_t ticket,
                       BlockingWakeCascade* cascade) noexcept {
  if (cascade != nullptr) cascade->Add();
  auto cleanup = std::make_unique<WaiterCleanup>(
      WaiterCleanup{registration.key_, registration.lane_, ticket, cascade});
  const bycorf::CurrentWorker& current = bycorf::ThisWorker();
  if (registration.owner_ == current.id_) {
    RunWaiterCleanup(cleanup.release(), 0);
    return;
  }
  bycorf::PostNotification(current.cross_core_, registration.owner_,
                           bycorf::RemoteNotification{
                               .context_ = cleanup.release(),
                               .value_ = 0,
                               .run_fn_ = &RunWaiterCleanup,
                           });
}

Task<absl::Status> RegisterBlockingWaiter(
    const std::shared_ptr<BlockingWaiter>& waiter,
    const std::vector<WaitRegistration>& registrations) {
  for (const WaitRegistration& registration : registrations) {
    (void)co_await bycorf::SubmitTo(
        registration.owner_, [registration, waiter] {
          LocalBlockingWaiters().Register(registration, waiter);
          return true;
        });
  }
  co_return absl::OkStatus();
}

void UnregisterBlockingWaiter(
    const std::shared_ptr<BlockingWaiter>& waiter,
    const std::vector<WaitRegistration>& registrations) {
  BlockingWakeCascade* cascade = waiter->Cancel();
  for (const WaitRegistration& registration : registrations) {
    PostWaiterCleanup(registration, waiter->ticket(), cascade);
  }
  if (cascade != nullptr) cascade->Done();
}

struct BlockingKeyNotification {
  BlockingKey key_;
  std::optional<std::pair<std::uint64_t, std::uint64_t>> stream_id_;
  BlockingWakeCascade* cascade_ = nullptr;
};

void RunBlockingKeyNotification(void* context, std::uint64_t) noexcept {
  std::unique_ptr<BlockingKeyNotification> notification(
      static_cast<BlockingKeyNotification*>(context));
  LocalBlockingWaiters().Notify(
      notification->key_.db_id_, notification->key_.key_,
      notification->key_.value_type_, notification->stream_id_,
      notification->cascade_);
  if (notification->cascade_ != nullptr) notification->cascade_->Done();
}

void NotifyBlockingKey(std::uint8_t db_id, std::string_view key,
                       BlockingValueType value_type,
                       std::optional<std::pair<std::uint64_t, std::uint64_t>>
                           stream_id = std::nullopt,
                       BlockingWakeCascade* cascade = nullptr) {
  const unsigned owner = ShardForKey(key);
  const bycorf::CurrentWorker& current = bycorf::ThisWorker();
  if (owner == current.id_) {
    LocalBlockingWaiters().Notify(db_id, key, value_type, stream_id, cascade);
    return;
  }
  if (cascade != nullptr) cascade->Add();
  auto notification = std::make_unique<BlockingKeyNotification>(
      BlockingKeyNotification{BlockingKey{db_id, std::string(key), value_type},
                              stream_id, cascade});
  bycorf::PostNotification(current.cross_core_, owner,
                           bycorf::RemoteNotification{
                               .context_ = notification.release(),
                               .value_ = 0,
                               .run_fn_ = &RunBlockingKeyNotification,
                           });
}

void RunServingGenerationNotification(void*, std::uint64_t) noexcept {
  LocalBlockingWaiters().NotifyAll();
}

}  // namespace

std::optional<CommandReply> RegisterClusterBlockingWriteAttempt(
    const CommandRequest& request, ReplyBuilder& reply_builder,
    cluster::AuthorityInFlightGuards* guards) {
  return RegisterClusterBlockingWriteAttemptImpl(request, reply_builder,
                                                 guards);
}

void NotifyServingGenerationChanged() noexcept {
  const bycorf::CurrentWorker& current = bycorf::ThisWorker();
  if (current.self_ == nullptr || current.cross_core_ == nullptr) return;
  for (unsigned worker = 0; worker < current.cross_core_->size(); ++worker) {
    if (worker == current.id_) {
      LocalBlockingWaiters().NotifyAll();
      continue;
    }
    bycorf::PostNotification(current.cross_core_, worker,
                             bycorf::RemoteNotification{
                                 .context_ = nullptr,
                                 .value_ = 0,
                                 .run_fn_ = &RunServingGenerationNotification,
                             });
  }
}

bool UnblockClientOnCurrentWorker(std::uint64_t client_id,
                                  ClientUnblockMode mode) noexcept {
  auto& clients = LocalBlockedClients();
  const auto found = clients.find(client_id);
  if (found == clients.end()) return false;
  const std::shared_ptr<BlockingWaiter> waiter = found->second.lock();
  if (waiter == nullptr) {
    clients.erase(found);
    SetClientBlocked(client_id, false);
    return false;
  }
  const WakeReason reason = mode == ClientUnblockMode::kTimeout
                                ? WakeReason::kTimeout
                                : WakeReason::kUnblockedError;
  return waiter->SignalTerminal(reason);
}

bool CancelBlockedClientOnCurrentWorker(std::uint64_t client_id) noexcept {
  auto& clients = LocalBlockedClients();
  const auto found = clients.find(client_id);
  if (found == clients.end()) return false;
  const std::shared_ptr<BlockingWaiter> waiter = found->second.lock();
  if (waiter == nullptr) {
    clients.erase(found);
    SetClientBlocked(client_id, false);
    return false;
  }
  return waiter->SignalTerminal(WakeReason::kCancelled);
}

struct BlockingWaitHandle::Impl {
  std::shared_ptr<BlockingWaiter> waiter_;
  std::vector<WaitRegistration> registrations_;
  std::optional<std::chrono::steady_clock::time_point> deadline_;
  std::uint64_t client_id_ = 0;
  bool active_ = true;
};

BlockingWaitHandle::BlockingWaitHandle(std::unique_ptr<Impl> impl)
    : impl_(std::move(impl)) {}

BlockingWaitHandle::BlockingWaitHandle(BlockingWaitHandle&&) noexcept = default;

BlockingWaitHandle& BlockingWaitHandle::operator=(
    BlockingWaitHandle&& other) noexcept {
  if (this == &other) return *this;
  FinishBlockingWait(*this);
  impl_ = std::move(other.impl_);
  return *this;
}

BlockingWaitHandle::~BlockingWaitHandle() { FinishBlockingWait(*this); }

Task<absl::StatusOr<std::unique_ptr<BlockingWaitHandle>>> RegisterBlockingWait(
    std::uint8_t db_id, std::vector<BlockingWaitSpec> specs,
    std::uint64_t client_id,
    std::optional<std::chrono::steady_clock::time_point> deadline) {
  auto impl = std::make_unique<BlockingWaitHandle::Impl>();
  impl->client_id_ = client_id;
  impl->deadline_ = deadline;
  impl->waiter_ = std::make_shared<BlockingWaiter>(
      bycorf::ThisWorker().self_, storage::StorageEngine::AllocateWriteTxid());
  impl->registrations_.reserve(specs.size());
  // One command waits in one lane and for one value type, so its keys alone
  // tell its waits apart. The reserved registrations keep the views and the
  // pointers valid.
  absl::flat_hash_map<std::string_view, WaitRegistration*> seen;
  if (specs.size() > 1) seen.reserve(specs.size());
  for (BlockingWaitSpec& spec : specs) {
    assert(spec.lane_ == specs.front().lane_ &&
           spec.value_type_ == specs.front().value_type_);
    if (const auto repeated = seen.find(spec.key_); repeated != seen.end()) {
      // XREAD can name a stream twice with different IDs. An entry above the
      // lowest one serves it. No ID means any entry, and orders lowest.
      auto& stream_after = repeated->second->stream_after_;
      stream_after = std::min(stream_after, spec.stream_after_);
      continue;
    }
    impl->registrations_.push_back(WaitRegistration{
        ShardForKey(spec.key_),
        BlockingKey{db_id, std::move(spec.key_), spec.value_type_}, spec.lane_,
        spec.policy_, spec.stream_after_});
    if (specs.size() > 1) {
      WaitRegistration& registration = impl->registrations_.back();
      seen.emplace(registration.key_.key_, &registration);
    }
  }
  if (impl->registrations_.empty()) {
    co_return absl::InvalidArgumentError("blocking wait has no keys");
  }
  absl::Status registered =
      co_await RegisterBlockingWaiter(impl->waiter_, impl->registrations_);
  if (!registered.ok()) co_return registered;
  RegisterBlockedClient(impl->client_id_, impl->waiter_);
  RecordClientBlocked();
  if (deadline.has_value()) {
    bycorf::SpawnOnCurrentWorker(
        TimeoutBlockingWaiter(impl->waiter_, *deadline));
  }
  co_return std::unique_ptr<BlockingWaitHandle>(
      new BlockingWaitHandle(std::move(impl)));
}

Task<absl::StatusOr<std::unique_ptr<BlockingWaitHandle>>>
RegisterClientBlockingWait(
    std::uint64_t client_id,
    std::optional<std::chrono::steady_clock::time_point> deadline) {
  auto impl = std::make_unique<BlockingWaitHandle::Impl>();
  impl->client_id_ = client_id;
  impl->deadline_ = deadline;
  impl->waiter_ = std::make_shared<BlockingWaiter>(
      bycorf::ThisWorker().self_, storage::StorageEngine::AllocateWriteTxid());
  RegisterBlockedClient(impl->client_id_, impl->waiter_);
  RecordClientBlocked();
  if (deadline.has_value()) {
    bycorf::SpawnOnCurrentWorker(
        TimeoutBlockingWaiter(impl->waiter_, *deadline));
  }
  co_return std::unique_ptr<BlockingWaitHandle>(
      new BlockingWaitHandle(std::move(impl)));
}

Task<BlockingWakeReason> WaitForBlockingReady(BlockingWaitHandle& handle) {
  if (!handle.impl_ || !handle.impl_->active_) {
    co_return BlockingWakeReason::kCancelled;
  }
  co_return co_await handle.impl_->waiter_->Wait();
}

BlockingWakeReason BlockingWaitState(const BlockingWaitHandle& handle) {
  if (!handle.impl_ || !handle.impl_->active_) {
    return BlockingWakeReason::kCancelled;
  }
  return handle.impl_->waiter_->reason();
}

bool BlockingWaitHandle::IsTerminal() const {
  if (!impl_ || !impl_->active_) return true;
  if (impl_->deadline_ && std::chrono::steady_clock::now() >= *impl_->deadline_)
    impl_->waiter_->SignalTimeout();
  const auto reason = impl_->waiter_->reason();
  return reason != WakeReason::kWaiting && reason != WakeReason::kReady;
}

void BlockingWaitHandle::SetAdmissionCancel(std::function<void()> cancel) {
  impl_->waiter_->SetAdmissionCancel(std::move(cancel));
}

BlockingWakeCascade* ResetBlockingReady(BlockingWaitHandle& handle) {
  return handle.impl_ && handle.impl_->active_
             ? handle.impl_->waiter_->ResetReady()
             : nullptr;
}

void FinishBlockingWait(BlockingWaitHandle& handle) {
  if (!handle.impl_ || !handle.impl_->active_) return;
  handle.impl_->active_ = false;
  RecordClientUnblocked();
  UnregisterBlockedClient(handle.impl_->client_id_, handle.impl_->waiter_);
  UnregisterBlockingWaiter(handle.impl_->waiter_, handle.impl_->registrations_);
}

Task<CommandReply> ExecuteBlockingWaitLoop(
    const CommandRequest& request, ReplyBuilder& reply_builder,
    std::uint64_t client_id, std::vector<BlockingWaitSpec> specs,
    std::optional<std::chrono::steady_clock::time_point> deadline,
    std::string cancellation_message, BlockingAttempt attempt,
    BlockingReplyFactory timeout_reply,
    BlockingReplyFactory unblock_error_reply,
    BlockingStatusReplyFactory status_reply, bool yield_before_retry) {
  class AttemptDbGuard {
   public:
    explicit AttemptDbGuard(std::uint8_t db_id) : db_id_(db_id) {}
    ~AttemptDbGuard() { Release(); }

    void Release() {
      if (!active_) return;
      EndCommandDbOperation(db_id_);
      active_ = false;
    }

   private:
    std::uint8_t db_id_;
    bool active_ = true;
  };

  // The order in which FLUSH and FULLSYNC_CUT drain them: publication order,
  // snapshot transactions, databases. Entering a transaction gate while
  // admitted to the database would block both drains for good.
  class AttemptTransactionGates {
   public:
    AttemptTransactionGates() = default;
    AttemptTransactionGates(const AttemptTransactionGates&) = delete;
    AttemptTransactionGates& operator=(const AttemptTransactionGates&) = delete;
    ~AttemptTransactionGates() { Release(); }

    bool TryEnter() noexcept {
      if (!order_active_) order_active_ = TryBeginReplicationTransactionOrder();
      if (order_active_ && !snapshot_active_) {
        snapshot_active_ = TryBeginSnapshotTransaction();
      }
      if (order_active_ && !snapshot_active_) {
        EndReplicationTransactionOrder();
        order_active_ = false;
      }
      return snapshot_active_;
    }
    void Release() noexcept {
      if (snapshot_active_) EndSnapshotTransaction();
      if (order_active_) EndReplicationTransactionOrder();
      snapshot_active_ = false;
      order_active_ = false;
    }

   private:
    bool order_active_ = false;
    bool snapshot_active_ = false;
  };

  std::unique_ptr<BlockingWaitHandle> waiter;
  std::optional<TraceSpanScope> wake_resume;
  // Blocking waits outlive the admission that accepted them. The
  // dispatch-time slot set is a pure function of these immutable wait keys;
  // every concrete attempt re-admits that set against the current state.
  for (;;) {
    BlockingWakeCascade* attempt_cascade = nullptr;
    if (waiter) {
      const BlockingWakeReason state = BlockingWaitState(*waiter);
      if (state == BlockingWakeReason::kTimeout) co_return timeout_reply();
      if (state == BlockingWakeReason::kUnblockedError) {
        co_return unblock_error_reply();
      }
      if (state == BlockingWakeReason::kCancelled) {
        co_return status_reply(absl::CancelledError(cancellation_message));
      }
      if (state == BlockingWakeReason::kReady) {
        attempt_cascade = ResetBlockingReady(*waiter);
      }
    }

    struct CascadeCompletion {
      BlockingWakeCascade* cascade_ = nullptr;
      ~CascadeCompletion() { Finish(); }
      void Finish() noexcept {
        if (cascade_ == nullptr) return;
        cascade_->Done();
        cascade_ = nullptr;
      }
    } cascade_completion{attempt_cascade};

    // Reserve publisher space for this attempt only. A sleeping client must not
    // keep a reservation: the write that would wake it may need the space.
    BlockingAttemptResult result;
    std::optional<CommandReply> refused;
    auto admitted_attempt = [&]() -> Task<absl::Status> {
      AttemptTransactionGates transaction_gates;
      for (;;) {
        // Admission can resume after a deadline or CLIENT UNBLOCK even if
        // the gates are now open. Never start a new pop for a retired wait.
        if (waiter && waiter->IsTerminal())
          co_return absl::CancelledError("blocking wait ended");
        const bool needs_transaction_gates =
            !request.replication_origin_ && g_storage->ReplicationLogActive();
        if (!needs_transaction_gates || transaction_gates.TryEnter()) {
          if (TryBeginCommandDbOperation(request.db_id_)) break;
          // The gates serve all databases; do not keep them while this one is
          // closed.
          transaction_gates.Release();
        }
        const auto admission_start = bycorf::ReadCycleCounter();
        TraceSpanScope admission(request.latency_trace_,
                                 TraceStage::kAdmissionWait);
        absl::Status slept = co_await bycorf::SleepFor(
            *bycorf::ThisWorker().self_, std::chrono::milliseconds(1));
        reply_builder.ExcludeExecutionTicks(bycorf::ReadCycleCounter() -
                                            admission_start);
        if (!slept.ok()) co_return slept;
      }
      AttemptDbGuard gate(request.db_id_);
      if (!CommandWriteAdmissionIsCurrent(request)) {
        co_return absl::AbortedError("replication role changed; retry command");
      }
      if (const char* error = CommandServingGenerationError(request);
          error != nullptr) [[unlikely]] {
        CommandReply reply;
        reply.encoded_ = reply_builder.AppendRejectedError(
            CommandErrorReason::kAuthority, error);
        refused = std::move(reply);
        co_return absl::OkStatus();
      }

      // This guard covers only the storage attempt. In particular it is gone
      // before RegisterBlockingWait or WaitForBlockingReady can suspend for an
      // unbounded client timeout, allowing a Meta fence/FDS transition to
      // drain the retired assignment independently of dormant clients.
      cluster::AuthorityInFlightGuards attempt_guards;
      if (std::optional<CommandReply> fenced =
              RegisterClusterBlockingWriteAttempt(request, reply_builder,
                                                  &attempt_guards);
          fenced.has_value()) {
        refused = std::move(*fenced);
        co_return absl::OkStatus();
      }
      wake_resume.reset();  // Retry admission ends before active storage work.
      result = co_await attempt(attempt_cascade);
      co_return absl::OkStatus();
    };
    absl::Status admitted = co_await RunReplicationAdmittedAttempt(
        request, admitted_attempt, waiter.get());
    cascade_completion.Finish();
    // A complete attempt may have removed an element. Its reply must not be
    // lost to an error from returning the reservation.
    if (result.state_ == BlockingAttemptState::kComplete) {
      co_return std::move(result.reply_);
    }
    if (refused.has_value()) co_return std::move(*refused);
    if (absl::IsCancelled(admitted) && waiter && waiter->IsTerminal()) continue;
    if (!admitted.ok()) co_return status_reply(admitted);
    if (deadline && std::chrono::steady_clock::now() >= *deadline) {
      co_return timeout_reply();
    }

    if (!waiter) {
      auto registered = co_await RegisterBlockingWait(
          request.db_id_, std::move(specs), client_id, deadline);
      if (!registered.ok()) co_return status_reply(registered.status());
      waiter = std::move(*registered);
      continue;  // closes the unavailable-check/register race
    }

    const auto wait_start = bycorf::ReadCycleCounter();
    TraceSpanScope blocking(request.latency_trace_, TraceStage::kBlockingWait);
    const BlockingWakeReason woke = co_await WaitForBlockingReady(*waiter);
    blocking.End();
    reply_builder.ExcludeExecutionTicks(bycorf::ReadCycleCounter() -
                                        wait_start);
    if (woke == BlockingWakeReason::kTimeout) co_return timeout_reply();
    if (woke == BlockingWakeReason::kUnblockedError) {
      co_return unblock_error_reply();
    }
    if (woke == BlockingWakeReason::kCancelled) {
      co_return status_reply(absl::CancelledError(cancellation_message));
    }
    wake_resume.emplace(request.latency_trace_, TraceStage::kWakeResume);
    // Readiness is not an ownership handoff. A blocking move may write a
    // destination unrelated to the key that woke it. Let requests already
    // admitted on other connections establish their destination lock queue
    // positions before the move retries. This is deliberately restricted to
    // moves and costs no timer sleep or ordinary-command latency.
    if (yield_before_retry) {
      co_await bycorf::Yield(*bycorf::ThisWorker().self_);
    }
  }
}

absl::StatusOr<std::optional<std::chrono::steady_clock::time_point>>
BlockingDeadlineFromSeconds(double timeout_seconds) {
  if (timeout_seconds == 0) return std::nullopt;
  constexpr long double kNanosecondsPerSecond = 1'000'000'000.0L;
  const long double nanoseconds =
      static_cast<long double>(timeout_seconds) * kNanosecondsPerSecond;
  const auto now = std::chrono::steady_clock::now();
  const auto maximum = std::chrono::duration_cast<std::chrono::nanoseconds>(
      std::chrono::steady_clock::time_point::max() - now);
  if (!std::isfinite(timeout_seconds) || nanoseconds < 0 ||
      nanoseconds > static_cast<long double>(maximum.count())) {
    return absl::InvalidArgumentError("timeout is out of range");
  }
  return now + std::chrono::nanoseconds(static_cast<std::int64_t>(nanoseconds));
}

void InitBlockingWaitStorage(storage::StorageEngine* engine) {
  g_storage = engine;
  if (engine == nullptr) return;
  // Without its stream, a blocked XREADGROUP can only fail. Its next attempt
  // waits for the key lock and reports the state after the removal.
  engine->SetStreamRemovedCallback(
      [](std::uint8_t db_id, std::string_view key) {
        LocalBlockingWaiters().NotifyStreamGroups(db_id, key);
      });
}

void NotifyListBlockingKey(std::uint8_t db_id, std::string_view key,
                           BlockingWakeCascade* cascade) {
  NotifyBlockingKey(db_id, key, BlockingValueType::kList, std::nullopt,
                    cascade);
}

void NotifyListBlockingKey(const CommandRequest& request,
                           std::string_view key) {
  if (request.blocking_notification_capture_ != nullptr) {
    request.blocking_notification_capture_->Record(
        request.db_id_, std::string(key), storage::ValueType::kList);
    return;
  }
  NotifyListBlockingKey(request.db_id_, key, request.blocking_wake_cascade_);
}

void NotifyZSetBlockingKey(std::uint8_t db_id, std::string_view key,
                           BlockingWakeCascade* cascade) {
  NotifyBlockingKey(db_id, key, BlockingValueType::kSortedSet, std::nullopt,
                    cascade);
}

void NotifyZSetBlockingKey(const CommandRequest& request,
                           std::string_view key) {
  if (request.blocking_notification_capture_ != nullptr) {
    request.blocking_notification_capture_->Record(
        request.db_id_, std::string(key), storage::ValueType::kSortedSet);
    return;
  }
  NotifyZSetBlockingKey(request.db_id_, key, request.blocking_wake_cascade_);
}

void NotifyStreamBlockingKey(std::uint8_t db_id, std::string_view key,
                             std::uint64_t id_ms, std::uint64_t id_seq,
                             BlockingWakeCascade* cascade) {
  NotifyBlockingKey(db_id, key, BlockingValueType::kStream,
                    std::pair{id_ms, id_seq}, cascade);
}

void NotifyStreamBlockingKey(const CommandRequest& request,
                             std::string_view key, std::uint64_t id_ms,
                             std::uint64_t id_seq) {
  if (request.blocking_notification_capture_ != nullptr) {
    request.blocking_notification_capture_->Record(
        request.db_id_, std::string(key), storage::ValueType::kStream);
    return;
  }
  NotifyStreamBlockingKey(request.db_id_, key, id_ms, id_seq,
                          request.blocking_wake_cascade_);
}

void NotifyStreamBlockingKey(std::uint8_t db_id, std::string_view key,
                             BlockingWakeCascade* cascade) {
  NotifyBlockingKey(db_id, key, BlockingValueType::kStream, std::nullopt,
                    cascade);
}

void NotifyStreamBlockingKey(const CommandRequest& request,
                             std::string_view key) {
  if (request.blocking_notification_capture_ != nullptr) {
    request.blocking_notification_capture_->Record(
        request.db_id_, std::string(key), storage::ValueType::kStream);
    return;
  }
  NotifyStreamBlockingKey(request.db_id_, key, request.blocking_wake_cascade_);
}

Task<absl::Status> FlushBlockingNotifications(
    BlockingNotificationCapture& capture, BlockingWakeCascade* cascade) {
  std::vector<CapturedBlockingNotification> notifications = capture.Take();
  std::sort(notifications.begin(), notifications.end(),
            [](const CapturedBlockingNotification& left,
               const CapturedBlockingNotification& right) {
              return std::tie(left.db_id_, left.key_, left.value_type_) <
                     std::tie(right.db_id_, right.key_, right.value_type_);
            });
  notifications.erase(
      std::unique(notifications.begin(), notifications.end(),
                  [](const CapturedBlockingNotification& left,
                     const CapturedBlockingNotification& right) {
                    return left.db_id_ == right.db_id_ &&
                           left.key_ == right.key_ &&
                           left.value_type_ == right.value_type_;
                  }),
      notifications.end());

  for (std::size_t begin = 0; begin < notifications.size();) {
    std::size_t end = begin + 1;
    while (end < notifications.size() &&
           notifications[end].db_id_ == notifications[begin].db_id_ &&
           notifications[end].key_ == notifications[begin].key_) {
      ++end;
    }
    const std::uint8_t db_id = notifications[begin].db_id_;
    const std::string& key = notifications[begin].key_;
    const storage::ExpirationInfo info = co_await bycorf::SubmitTaskTo(
        ShardForKey(key),
        [db_id, key] { return g_storage->GetExpiration(db_id, key); });
    if (info.exists_) {
      const auto matching = std::find_if(
          notifications.begin() + static_cast<std::ptrdiff_t>(begin),
          notifications.begin() + static_cast<std::ptrdiff_t>(end),
          [&](const CapturedBlockingNotification& notification) {
            return notification.value_type_ == info.value_type_;
          });
      if (matching !=
          notifications.begin() + static_cast<std::ptrdiff_t>(end)) {
        if (info.value_type_ == storage::ValueType::kList) {
          NotifyListBlockingKey(db_id, key, cascade);
        } else if (info.value_type_ == storage::ValueType::kSortedSet) {
          NotifyZSetBlockingKey(db_id, key, cascade);
        } else if (info.value_type_ == storage::ValueType::kStream) {
          NotifyStreamBlockingKey(db_id, key, cascade);
        }
      }
    }
    begin = end;
  }
  co_return absl::OkStatus();
}

Task<absl::Status> NotifyBlockingDb(std::uint8_t db_id) {
  for (unsigned worker = 0; worker < g_storage->worker_count(); ++worker) {
    (void)co_await bycorf::SubmitTo(worker, [db_id] {
      LocalBlockingWaiters().NotifyDb(db_id);
      return true;
    });
  }
  co_return absl::OkStatus();
}

}  // namespace lavik
