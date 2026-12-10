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
#include <mutex>
#include <string>

#include "bycorf/runtime/sync.h"

namespace bycorf {
class Server;
}

namespace lavik {
class RecoveryMemoryBudget;
class ReplicationManager;
namespace storage {
class StorageEngine;
}

// Command and transaction bindings are process-wide. Both public hosts take
// this lease before configuring them and release it after worker teardown.
class DataRuntimeLease {
 public:
  DataRuntimeLease() = default;
  DataRuntimeLease(const DataRuntimeLease&) = delete;
  DataRuntimeLease& operator=(const DataRuntimeLease&) = delete;
  ~DataRuntimeLease() {
    if (acquired_) in_use_.clear();
  }
  bool acquired() const noexcept { return acquired_; }

 private:
  inline static std::atomic_flag in_use_;
  const bool acquired_ = !in_use_.test_and_set();
};

// One recovery cohort per data runtime. Only storage workers participate;
// an optional Meta control worker must never be counted by these barriers.
class DataWorkerStartup {
 public:
  DataWorkerStartup(storage::StorageEngine& storage,
                    ReplicationManager& replication,
                    RecoveryMemoryBudget& recovery_memory,
                    long online_mimalloc_purge_delay_ms,
                    std::string load_rdb_file);

  // Await once on each data worker before publishing readiness or serving.
  // Fatal recovery errors request a stop across the entire host runtime.
  bycorf::Task<absl::Status> Recover(bycorf::Worker& worker,
                                     bycorf::Server& server);
  bool failed() const noexcept {
    return failed_.load(std::memory_order_acquire);
  }

 private:
  bycorf::Task<absl::Status> ImportRdb();

  storage::StorageEngine& storage_;
  ReplicationManager& replication_;
  RecoveryMemoryBudget& recovery_memory_;
  long online_mimalloc_purge_delay_ms_;
  std::string load_rdb_file_;
  bycorf::CoroutineBarrier recovery_ready_barrier_;
  bycorf::CoroutineBarrier recovery_collect_barrier_;
  bycorf::CoroutineBarrier online_allocator_barrier_;
  bycorf::CoroutineBarrier rdb_import_barrier_;
  std::mutex rdb_import_status_mutex_;
  absl::Status rdb_import_status_;
  std::atomic<bool> failed_{false};
};
}  // namespace lavik
