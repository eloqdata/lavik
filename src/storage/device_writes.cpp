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
#include "lavik/storage/device_writes.h"

#include <algorithm>
#include <atomic>
#include <chrono>

namespace lavik::storage {
namespace {

std::uint64_t NowNs() {
  return static_cast<std::uint64_t>(
      std::chrono::duration_cast<std::chrono::nanoseconds>(
          std::chrono::steady_clock::now().time_since_epoch())
          .count());
}

// Workers are immortal, so an append-only intrusive list lets any thread read
// the oldest pending write without taking a mutex on Bycorf workers.
struct WorkerNode {
  PendingDeviceWrites pending_;
  WorkerNode* next_ = nullptr;
};

std::atomic<WorkerNode*>& AllWorkersHead() {
  static std::atomic<WorkerNode*> head{nullptr};
  return head;
}

}  // namespace

PendingDeviceWrites& PendingDeviceWrites::Local() {
  thread_local PendingDeviceWrites* local = [] {
    auto* node = new WorkerNode;
    auto& head = AllWorkersHead();
    WorkerNode* next = head.load(std::memory_order_relaxed);
    do {
      node->next_ = next;
    } while (!head.compare_exchange_weak(next, node, std::memory_order_release,
                                         std::memory_order_relaxed));
    return &node->pending_;
  }();
  return *local;
}

PendingDeviceWrites::Scope::Scope(PendingDeviceWrites& pending) noexcept
    : pending_(pending), start_ns_(NowNs()), previous_(pending.tail_) {
  (previous_ != nullptr ? previous_->next_ : pending_.head_) = this;
  pending_.tail_ = this;
  if (previous_ == nullptr) {
    pending_.oldest_start_ns_.store(start_ns_, std::memory_order_relaxed);
  }
}

PendingDeviceWrites::Scope::~Scope() {
  (next_ != nullptr ? next_->previous_ : pending_.tail_) = previous_;
  if (previous_ != nullptr) {
    previous_->next_ = next_;
    return;
  }
  pending_.head_ = next_;
  pending_.oldest_start_ns_.store(next_ == nullptr ? 0 : next_->start_ns_,
                                  std::memory_order_relaxed);
}

std::uint64_t OldestDeviceWriteMs() {
  std::uint64_t oldest = 0;
  for (const WorkerNode* node =
           AllWorkersHead().load(std::memory_order_acquire);
       node != nullptr; node = node->next_) {
    const std::uint64_t start = node->pending_.oldest_start_ns();
    if (start != 0) oldest = oldest == 0 ? start : std::min(oldest, start);
  }
  const std::uint64_t now = NowNs();
  return oldest == 0 || now <= oldest ? 0 : (now - oldest) / 1'000'000;
}

}  // namespace lavik::storage
