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

#include "data_worker_startup.h"

#include <mimalloc.h>

#include <chrono>
#include <utility>
#include <vector>

#include "absl/strings/str_cat.h"
#if BYCORF_KERNEL_BYPASS
#include "bycorf/io/dpdk_backend.h"
#endif
#include "bycorf/io/storage.h"
#include "bycorf/net/server.h"
#include "function_catalog.h"
#include "lavik/memory.h"
#include "lavik/metrics.h"
#include "lavik/rdb.h"
#include "lavik/replication.h"
#include "lavik/storage/engine.h"
#include "lavik/tx/tx_shard.h"
#include "lua_eval.h"
#include "spdlog/spdlog.h"

namespace lavik {
using namespace bycorf;

DataWorkerStartup::DataWorkerStartup(storage::StorageEngine& storage,
                                     RecoveryMemoryBudget& recovery_memory,
                                     long online_mimalloc_purge_delay_ms,
                                     std::string load_rdb_file)
    : storage_(storage),
      recovery_memory_(recovery_memory),
      online_mimalloc_purge_delay_ms_(online_mimalloc_purge_delay_ms),
      load_rdb_file_(std::move(load_rdb_file)),
      recovery_ready_barrier_(storage.worker_count()),
      recovery_collect_barrier_(storage.worker_count()),
      online_allocator_barrier_(storage.worker_count()),
      rdb_import_barrier_(storage.worker_count()) {}

Task<absl::Status> DataWorkerStartup::ImportRdb() {
  for (std::uint8_t db_id = 0; db_id < storage::kLogicalDatabaseCount;
       ++db_id) {
    for (unsigned worker = 0; worker < storage_.worker_count(); ++worker) {
      const std::size_t keys = co_await SubmitTo(
          worker, [this, db_id] { return storage_.LocalSize(db_id); });
      if (keys != 0) {
        co_return absl::FailedPreconditionError(
            "load-rdb requires an empty Lavik dataset");
      }
    }
  }

  auto reader = rdb::FileReader::Open(load_rdb_file_);
  if (!reader.ok()) co_return reader.status();

  // Validate every object before mutating storage. The open file is then
  // rewound and decoded a second time through bounded reads during application.
  std::uint64_t entry_count = 0;
  std::uint64_t skipped_count = 0;
  std::vector<std::string> function_libraries;
  while (true) {
    auto entry = reader->NextStreaming();
    if (!entry.ok()) co_return entry.status();
    if (!entry->has_value()) break;
    auto drained = reader->DrainCollection();
    if (!drained.ok()) co_return drained;
    if ((**entry).kind_ == rdb::FileEntryKind::kValue) {
      ++entry_count;
    } else if ((**entry).kind_ == rdb::FileEntryKind::kFunctionLibrary) {
      function_libraries.push_back((**entry).function_code_);
    } else {
      ++skipped_count;
    }
  }
  absl::Status functions_validated =
      co_await ValidateLuaFunctionCatalog(function_libraries);
  if (!functions_validated.ok()) co_return functions_validated;
  reader->Rewind();

  std::uint64_t imported = 0;
  std::uint64_t expired = 0;
  while (true) {
    auto next = reader->NextStreaming();
    if (!next.ok()) co_return next.status();
    if (!next->has_value()) break;
    rdb::FileEntry entry = std::move(**next);
    if (entry.kind_ != rdb::FileEntryKind::kValue) {
      if (entry.kind_ == rdb::FileEntryKind::kFunctionLibrary) {
        continue;
      } else if (entry.kind_ == rdb::FileEntryKind::kSkippedModuleValue) {
        spdlog::warn(
            "skipping unsupported Redis Module value from RDB db={} "
            "key-bytes={}",
            entry.db_id_, entry.key_.size());
      } else if (entry.kind_ == rdb::FileEntryKind::kSkippedModuleAux) {
        spdlog::warn(
            "skipping unsupported Redis Module auxiliary data from "
            "RDB");
      } else if (entry.kind_ == rdb::FileEntryKind::kSkippedEmptyCollection) {
        spdlog::warn("skipping empty collection from RDB db={} key-bytes={}",
                     entry.db_id_, entry.key_.size());
      }
      continue;
    }
    auto result = co_await rdb::RestoreFileEntry(&storage_, &*reader, entry);
    if (!result.ok() || result->busy_) {
      absl::Status failure =
          result.ok() ? absl::AlreadyExistsError("duplicate key in RDB file")
                      : result.status();
      // Advancing all DB epochs makes any records written by this failed
      // attempt unreachable and keeps a retry from recovering half an import.
      absl::Status discarded = co_await storage_.FlushAllDetach();
      if (!discarded.ok()) {
        co_return absl::InternalError(absl::StrCat(
            "RDB import failed: ", failure.message(),
            "; failed to discard partial import: ", discarded.message()));
      }
      co_return failure;
    }
    if (result->changed_) {
      ++imported;
    } else {
      ++expired;
    }
  }

  absl::Status functions_installed =
      co_await ReplaceLuaFunctionCatalog(function_libraries);
  if (!functions_installed.ok()) {
    absl::Status discarded = co_await storage_.FlushAllDetach();
    if (!discarded.ok()) {
      co_return absl::InternalError(absl::StrCat(
          "RDB Function import failed: ", functions_installed.message(),
          "; failed to discard imported keys: ", discarded.message()));
    }
    co_return functions_installed;
  }

  spdlog::info(
      "loaded RDB file '{}' version={} entries={} imported={} expired={} "
      "unsupported-skipped={}",
      load_rdb_file_, reader->version(), entry_count, imported, expired,
      skipped_count);
  // A large String restore can acknowledge its grouped root while the
  // transaction commit remains queued. Wait before recording the imported
  // baseline, or that later commit will appear as a post-import dirty write.
  // No client requests are admitted until startup import finishes.
  while (true) {
    if (storage_.RuntimeFailureLatched()) {
      co_return absl::InternalError("storage failed during RDB import commit");
    }
    const auto durability = co_await storage_.DurabilityStats();
    if (durability.tx_commits_pending_ == 0) break;
    absl::Status slept = co_await bycorf::SleepFor(
        *ThisWorker().self_, std::chrono::milliseconds(1));
    if (!slept.ok()) co_return slept;
  }
  if (storage_.RuntimeFailureLatched()) {
    co_return absl::InternalError("storage failed during RDB import commit");
  }
  // Startup import establishes the persisted baseline; loading the snapshot
  // itself must not make INFO report unsaved changes.
  for (unsigned worker = 0; worker < storage_.worker_count(); ++worker) {
    co_await SubmitTo(worker, [] {
      MarkLocalDatasetChangesSaved(LocalDatasetChangesTotal());
      return true;
    });
  }
  co_return absl::OkStatus();
}

Task<absl::Status> DataWorkerStartup::Recover(Worker& worker, Server& server,
                                              ReplicationManager* replication) {
  BindMemoryAccountingShard(worker.id());
  tx::TxRuntime::Get()->shard(worker.id()).Bind(worker);
  absl::Status status = co_await storage_.InitializeWorker(worker);
  if (!status.ok()) [[unlikely]] {
    failed_.store(true, std::memory_order_release);
    spdlog::error("worker[{}] storage initialization failed: {}", worker.id(),
                  status.message());
    // Teardown joins every runtime worker, including the control worker which
    // does not participate in storage recovery. A local stop strands peers at
    // that barrier after a fatal startup error.
    server.RequestStop();
    co_return status;
  }

  // mi_collect is local to the calling thread's heap. First wait until every
  // recovery coroutine (and its temporary allocations) has been destroyed,
  // then collect on every worker while mimalloc still uses its native purge
  // delay. Switch the process-wide option only after all collectors finish.
  status = co_await recovery_ready_barrier_.Wait(worker);
  if (!status.ok()) [[unlikely]] {
    co_return status;
  }
  mi_collect(true);
  status = co_await recovery_collect_barrier_.Wait(worker);
  if (!status.ok()) [[unlikely]] {
    co_return status;
  }
  if (worker.id() == 0) {
    status = recovery_memory_.Finish();
    if (!status.ok()) {
      failed_.store(true, std::memory_order_release);
      spdlog::error("storage recovery memory transition failed: {}",
                    status.message());
      online_allocator_barrier_.Abort(status);
      server.RequestStop();
      co_return status;
    }
    mi_option_set(mi_option_purge_delay, online_mimalloc_purge_delay_ms_);
    spdlog::info("mimalloc recovery collection complete; online purge_delay={}",
                 mi_option_get(mi_option_purge_delay));
  }
  status = co_await online_allocator_barrier_.Wait(worker);
  if (!status.ok()) [[unlikely]] {
    co_return status;
  }

  if (worker.id() == 0) {
    absl::Status imported = co_await GlobalFunctionCatalog().RecoverAtStartup();
    if (imported.ok()) {
      if (replication) {
        imported = co_await replication->RecoverClusterPopulation();
      } else {
        // Consume the previous clean-shutdown proof before admitting local
        // writes. A later managed restart must not trust that stale proof.
        auto record = co_await storage_.ConsumePopulationRecovery();
        imported = record.status();
      }
    }
    if (imported.ok() && !load_rdb_file_.empty()) {
      imported = co_await ImportRdb();
    }
#if BYCORF_KERNEL_BYPASS
    if (imported.ok()) {
      // All storage workers and startup imports have finished allocating.
      // Check the actual shared EAL remainder after SPDK (if selected), before
      // releasing maintenance, listener, replication, or cluster readiness.
      // The existing startup barrier propagates failure to every data worker.
      imported = bycorf::DpdkBackend::CheckMemoryBudget();
    }
#endif
    if (imported.ok()) {
      // Physical reclamation needs all recovered indexes and the complete
      // startup catalog/import. It does not need a serving role or lease;
      // storage retains the gate if recovery found an unfinished FULL.
      imported = co_await storage_.CompleteStorageStartup();
    }
    std::lock_guard lock(rdb_import_status_mutex_);
    rdb_import_status_ = std::move(imported);
  }
  status = co_await rdb_import_barrier_.Wait(worker);
  if (!status.ok()) [[unlikely]] {
    co_return status;
  }
  {
    std::lock_guard lock(rdb_import_status_mutex_);
    status = rdb_import_status_;
  }
  if (!status.ok()) [[unlikely]] {
    failed_.store(true, std::memory_order_release);
    if (worker.id() == 0) {
      spdlog::error("storage startup failed: {}", status.message());
    }
    server.RequestStop();
    co_return status;
  }

  co_return absl::OkStatus();
}

}  // namespace lavik
