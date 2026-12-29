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

#include <fcntl.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <iostream>
#include <memory>
#include <stdexcept>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <utility>

#include "../src/redis/list_command.h"
#include "../src/redis/set_command.h"
#include "../src/redis/sort_command.h"
#include "../src/redis/string_command.h"
#include "../src/redis/zset_command.h"
#include "../src/storage/engine/impl.h"
#include "bycorf/net/server.h"
#include "lavik/command.h"
#include "lavik/command_table.h"
#include "lavik/memory.h"
#include "lavik/metrics.h"
#include "lavik/rdb.h"
#include "lavik/replication_command.h"
#include "lavik/replication_history.h"
#include "lavik/resp.h"
#include "lavik/session.h"
#include "lavik/storage/detail/collection_limits.h"
#include "lavik/storage/engine.h"
#include "lavik/storage/format.h"
#include "lavik/storage/scan_hash_map.h"
#include "lavik/tx/tx_shard.h"
#include "support/test_data_path.h"

namespace lavik::storage {

// Isolate the soon-to-be-deleted versions so defrag can retire them while
// the replication cursor or the queued after-image is still outstanding.
class TombRaiderTestPeer {
 public:
  static void SealRecords(StorageEngine& storage) {
    auto& store = storage.impl_->CurrentStore();
    storage.impl_->SealAppendStream(store, store.active_block_);
  }

  static bool Indexed(StorageEngine& storage, std::uint8_t db,
                      std::string_view key) {
    auto& impl = *storage.impl_;
    auto& partition = impl.PartitionForKey(impl.CurrentStore(), key);
    return partition.indexes_[db].Find(ComputeDigest(key), key) != nullptr;
  }
};

}  // namespace lavik::storage

namespace {

using lavik::ReplicatedCommand;
using lavik::storage::PartitionFullSyncBatch;
using lavik::storage::PartitionReplicationStart;
using lavik::storage::ReplicationEventKind;
using lavik::storage::ReplicationLogAppend;
using lavik::storage::ReplicationLogCursor;
using lavik::storage::ReplicationLogPayloadSource;
using lavik::storage::ReplicationLogState;
using lavik::storage::ScanHashMapEntryArena;
using lavik::storage::StorageEngine;
using lavik::storage::StorageEngineOptions;
using lavik::storage::TombRaiderTestPeer;

constexpr std::size_t kMiB = 1024 * 1024;

void Check(bool condition, std::string_view message) {
  if (!condition) {
    throw std::runtime_error(std::string(message));
  }
}

struct MutationPreconditionProbe {
  bool allow_ = false;
  mutable unsigned calls_ = 0;
};

absl::Status ValidateMutationPreconditionProbe(const void* opaque) {
  const auto* probe = static_cast<const MutationPreconditionProbe*>(opaque);
  ++probe->calls_;
  return probe->allow_
             ? absl::OkStatus()
             : absl::FailedPreconditionError("test mutation rejected");
}

std::vector<std::string> ReplicatedEffectAt(const ReplicatedCommand& command,
                                            std::size_t wanted,
                                            std::uint8_t* db_id = nullptr) {
  if (command.args_.empty() ||
      command.args_.front() != lavik::kReplicatedExecCommand) {
    Check(wanted == 0, "replication effect index is out of range");
    if (db_id != nullptr) *db_id = command.db_id_;
    return command.args_;
  }
  Check(command.args_.size() >= 2, "replicated EXEC header is truncated");
  const std::size_t count = std::stoull(command.args_[1]);
  Check(wanted < count, "replication effect index is out of range");
  std::size_t offset = 2;
  for (std::size_t index = 0; index < count; ++index) {
    Check(offset + 2 <= command.args_.size(),
          "replicated EXEC command header is truncated");
    const auto effect_db =
        static_cast<std::uint8_t>(std::stoull(command.args_[offset++]));
    const std::size_t argc = std::stoull(command.args_[offset++]);
    Check(argc != 0 && argc <= command.args_.size() - offset,
          "replicated EXEC command is truncated");
    if (index == wanted) {
      if (db_id != nullptr) *db_id = effect_db;
      return std::vector<std::string>(command.args_.begin() + offset,
                                      command.args_.begin() + offset + argc);
    }
    offset += argc;
  }
  throw std::runtime_error("replication effect was not found");
}

ReplicatedCommand ReplicationTransactionBody(ReplicatedCommand command) {
  if (command.args_.empty() ||
      !lavik::IsReplicationTransactionEnvelope(command.args_.front())) {
    return command;
  }
  auto envelope =
      lavik::DecodeReplicationTransactionEnvelope(command.args_.front());
  Check(envelope.ok(), "replication transaction envelope is malformed");
  Check(command.args_.size() > 1,
        "replication transaction command body is missing");
  command.args_.erase(command.args_.begin());
  return command;
}

void CheckReplicationTransactionEnvelopeCodec() {
  auto encoded = lavik::EncodeReplicationTransactionEnvelope(
      lavik::ReplicationTransactionEnvelope{
          .id_ = 0x8877665544332211ULL,
          .payload_flow_ = 3,
          .participants_ = {7, 0, 3},
      });
  Check(encoded.ok() && encoded->size() == 17 &&
            lavik::IsReplicationTransactionEnvelope(*encoded),
        "transaction envelope was not encoded as compact V1 metadata");
  auto decoded = lavik::DecodeReplicationTransactionEnvelope(*encoded);
  Check(decoded.ok() && decoded->id_ == 0x8877665544332211ULL &&
            decoded->payload_flow_ == 3 &&
            decoded->participants_ == std::vector<unsigned>({0, 3, 7}),
        "transaction envelope V1 metadata did not round trip");

  std::string noncanonical = *encoded;
  noncanonical.push_back('\0');
  noncanonical[14] = 2;
  Check(!lavik::DecodeReplicationTransactionEnvelope(noncanonical).ok(),
        "transaction envelope accepted a trailing zero bitmap byte");
  Check(!lavik::EncodeReplicationTransactionEnvelope(
             lavik::ReplicationTransactionEnvelope{
                 .id_ = 1, .payload_flow_ = 0, .participants_ = {0, 0}})
             .ok(),
        "transaction envelope accepted a duplicate participant");
}

std::string EncodeTestTransactionEnvelope(
    std::uint64_t id, unsigned payload_flow,
    const std::vector<unsigned>& participants) {
  auto encoded = lavik::EncodeReplicationTransactionEnvelope(
      lavik::ReplicationTransactionEnvelope{
          .id_ = id,
          .payload_flow_ = payload_flow,
          .participants_ = participants,
      });
  Check(encoded.ok(), "test transaction envelope encoding failed");
  return std::move(*encoded);
}

void CreateDataFile(const std::string& path) {
  const int fd =
      ::open(path.c_str(), O_RDWR | O_CREAT | O_EXCL | O_CLOEXEC, 0600);
  Check(fd >= 0, "failed to create replication-log test file");
  const int allocated = ::posix_fallocate(fd, 0, 256 * kMiB);
  const int closed = ::close(fd);
  Check(allocated == 0 && closed == 0,
        "failed to allocate replication-log test file");
}

class RepeatedByteSource final : public ReplicationLogPayloadSource {
 public:
  RepeatedByteSource(std::size_t size, char byte) : size_(size), byte_(byte) {}

  std::uint64_t size() const noexcept override { return size_; }

  bycorf::Task<absl::Status> Read(std::uint64_t offset,
                                  std::span<std::byte> output) override {
    read_ = true;
    if (offset > size_ || output.size() > size_ - offset) {
      co_return absl::Status(absl::StatusCode::kOutOfRange,
                             "test payload source read is out of range");
    }
    std::fill(output.begin(), output.end(), static_cast<std::byte>(byte_));
    co_return absl::OkStatus();
  }

  bool read_ = false;

 private:
  std::size_t size_ = 0;
  char byte_ = 0;
};

class PausedFragmentSource final : public ReplicationLogPayloadSource {
 public:
  explicit PausedFragmentSource(bycorf::Worker& worker) : worker_(worker) {}

  std::uint64_t size() const noexcept override { return 17 * kMiB; }

  bycorf::Task<absl::Status> Read(std::uint64_t offset,
                                  std::span<std::byte> output) override {
    if (offset > size() || output.size() > size() - offset) {
      co_return absl::OutOfRangeError("paused fragment source read overflow");
    }
    // At the second Read the first fragment is already committed and sealed,
    // while AppendReplicationLog still owns the current event's block views.
    if (offset != 0 && !second_read_started_) {
      second_read_started_ = true;
      const auto deadline =
          std::chrono::steady_clock::now() + std::chrono::seconds(5);
      while (!released_) {
        if (std::chrono::steady_clock::now() >= deadline) {
          co_return absl::DeadlineExceededError(
              "fragment source was not released");
        }
        co_await bycorf::Yield(worker_);
      }
    }
    std::fill(output.begin(), output.end(), std::byte{'F'});
    co_return absl::OkStatus();
  }

  bool second_read_started_ = false;
  bool released_ = false;

 private:
  bycorf::Worker& worker_;
};

class ReplicationLogService final : public bycorf::Service {
 public:
  ReplicationLogService(StorageEngine* storage, bool exercise)
      : storage_(storage), exercise_(exercise) {}

  void Prepare(unsigned thread_count) override {
    Check(thread_count == 1, "replication log test requires one worker");
  }

  bycorf::Task<absl::Status> Run(bycorf::Worker& worker,
                                 bycorf::ServiceContext) override {
    worker_ = &worker;
    lavik::BindMemoryAccountingShard(worker.id());
    lavik::tx::TxRuntime::Get()->shard(worker.id()).Bind(worker);
    result_ = co_await storage_->InitializeWorker(worker);
    if (result_.ok()) result_ = co_await storage_->CompleteStorageStartup();
    if (result_.ok() && exercise_) {
      result_ = co_await Exercise();
      if (!result_.ok()) {
        (void)co_await ReportStorageFailure(current_stage_, 0, {});
      }
    }
    worker.RequestStop();
    co_return result_;
  }

  void Stop() noexcept override {}

  // Snapshot views retain owner-local index pages even on an early test
  // failure. Match the production service's worker-affine teardown.
  void FinalizeWorker(bycorf::Worker& worker) noexcept override {
    storage_->FinalizeWorker(worker);
  }

  const absl::Status& result() const noexcept { return result_; }

 private:
  template <typename Predicate>
  bycorf::Task<bool> WaitForCondition(Predicate ready) {
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (!ready()) {
      if (std::chrono::steady_clock::now() >= deadline) co_return false;
      const auto slept =
          co_await bycorf::SleepFor(*worker_, std::chrono::milliseconds(1));
      if (!slept.ok()) co_return false;
    }
    co_return true;
  }

  bycorf::Task<absl::Status> ExerciseScannedKeyStorageChangeOrder() {
    constexpr std::uint8_t kDb = 0;
    for (bool acknowledge_baseline : {false, true}) {
      const std::uint64_t session_id = acknowledge_baseline ? 852 : 851;
      const std::string key = acknowledge_baseline
                                  ? "scanned-expiry{acknowledged}"
                                  : "scanned-expiry{inflight}";
      const auto partition_id = lavik::storage::RedisSlot(key);
      std::vector<std::string> initial{"HSET", key, "baseline", "value"};
      auto status =
          co_await ExecuteClientCommand(kDb, std::move(initial), ":1\r\n");
      if (!status.ok()) co_return status;
      status = co_await storage_->EnableReplicationLog(session_id, 8 * kMiB);
      if (!status.ok()) co_return status;
      auto session = storage_->BeginFullSyncSession(session_id);
      if (!session.ok()) co_return session.status();
      auto start =
          storage_->BeginPartitionReplication(session_id, partition_id, 1);
      if (!start.ok()) co_return start.status();
      status =
          storage_->BeginPartitionDbReplication(session_id, partition_id, kDb);
      if (!status.ok()) co_return status;
      auto baseline = co_await storage_->SnapshotPartition(
          session_id, partition_id, kDb, 0, 16, 2);
      if (!baseline.ok()) co_return baseline.status();
      Check(baseline->records_.size() == 1,
            "scanned-key baseline is incomplete");
      if (acknowledge_baseline)
        storage_->AcknowledgePartitionSnapshotRecords(session_id, partition_id,
                                                      baseline->records_);

      // This DB is still SCANNING, but this key already has an ordered base.
      // A storage-origin deletion must not move it back to replacement capture:
      // doing so can put the later List after-image ahead of its queued HSET.
      std::vector<std::string> mutation{"HSET", key, "pending", "value"};
      status =
          co_await ExecuteClientCommand(kDb, std::move(mutation), ":1\r\n");
      if (!status.ok()) co_return status;
      auto removed = co_await storage_->Delete(kDb, key);
      if (!removed.ok()) co_return removed.status();
      std::vector<std::string> replacement{"LPUSH", key, "new-type"};
      status =
          co_await ExecuteClientCommand(kDb, std::move(replacement), ":1\r\n");
      if (!status.ok()) co_return status;
      auto pending = storage_->PeekFullSyncPublishItems(session_id, 8);
      if (!pending.ok()) co_return pending.status();
      using RecordKind = lavik::storage::SnapshotRecord::Kind;
      if (acknowledge_baseline) {
        Check(pending->size() == 3 && (*pending)[1].record_.has_value() &&
                  (*pending)[1].record_->kind_ == RecordKind::kDelete,
              "scanned-key deletion left the FIFO and reordered a type change");
        Check((*pending)[0].command_ != nullptr &&
                  (*pending)[2].command_ != nullptr,
              "a key with an acknowledged first copy lost its commands");
        const auto& hash_effect = (*pending)[0].command_->args_;
        Check(hash_effect == std::vector<std::string>(
                                 {std::string(lavik::kReplicatedExecCommand),
                                  "2", "0", "4", "HSET", key, "pending",
                                  "value", "0", "2", "PERSIST", key}),
              "FULL capture lost the hash persistence companion");
      } else {
        // The FIFO may be sent before the first copy. A command would then run
        // on a missing key, and the target would skip the first copy.
        // All three effects share one after-image.
        Check(pending->size() == 1 && pending->front().command_ == nullptr &&
                  pending->front().record_.has_value() &&
                  pending->front().record_->kind_ == RecordKind::kValue,
              "a command overtook the first copy of its key");
        auto latest = co_await storage_->MaterializeFullSyncPublishRecord(
            session_id, partition_id, *pending->front().record_);
        if (!latest.ok()) co_return latest.status();
        Check(latest->value_type_ == lavik::storage::ValueType::kList &&
                  latest->logical_size_ == 1 &&
                  latest->mutation_sequence_ >
                      baseline->records_[0].mutation_sequence_,
              "the after-image is not newer than the first copy");
        storage_->ReleaseFullSyncValue(session_id, partition_id,
                                       latest->source_id_);
        // Once the target has the first copy, commands are safe again.
        storage_->AcknowledgePartitionSnapshotRecords(session_id, partition_id,
                                                      baseline->records_);
        std::vector<std::string> next{"LPUSH", key, "second"};
        status = co_await ExecuteClientCommand(kDb, std::move(next), ":2\r\n");
        if (!status.ok()) co_return status;
        pending = storage_->PeekFullSyncPublishItems(session_id, 8);
        if (!pending.ok()) co_return pending.status();
        Check(pending->size() == 2 && pending->back().command_ != nullptr,
              "an acknowledged first copy did not enable commands");
      }
      auto overrides = co_await storage_->ReadPartitionFullSyncOverrides(
          session_id, partition_id, 8);
      if (!overrides.ok()) co_return overrides.status();
      Check(overrides->records_.empty(),
            "a covered key returned to unordered replacement capture");
      for (const auto& item : *pending)
        storage_->AcknowledgeFullSyncPublishItem(session_id, item.id_);
      storage_->EndPartitionReplication(session_id, partition_id);
      storage_->EndFullSyncSession(session_id);
      status = co_await storage_->DisableReplicationLog();
      if (!status.ok()) co_return status;
    }
    co_return absl::OkStatus();
  }

  bycorf::Task<absl::Status> ExerciseTailingMutationDuringNextPartitionScan() {
    constexpr std::uint64_t kSession = 850;
    constexpr std::uint8_t kDb = 0;
    const std::string first_key = "tailing-credit{completed-partition}";
    const std::string second_key = "tailing-credit{scanning-partition}";
    const auto first_partition = lavik::storage::RedisSlot(first_key);
    const auto second_partition = lavik::storage::RedisSlot(second_key);
    Check(first_partition != second_partition, "fixture partitions overlap");
    auto written = co_await storage_->Set(kDb, first_key, "first", {});
    if (!written.ok()) co_return written.status();
    auto second_written = co_await storage_->Set(kDb, second_key, "second", {});
    if (!second_written.ok()) co_return second_written.status();
    auto enabled = co_await storage_->EnableReplicationLog(kSession, 8 * kMiB);
    if (!enabled.ok()) co_return enabled;
    const auto reserved_before =
        lavik::GetMemoryStats().fullsync_reserved_bytes_;
    auto session = storage_->BeginFullSyncSession(kSession);
    if (!session.ok()) co_return session.status();
    auto first =
        storage_->BeginPartitionReplication(kSession, first_partition, 1);
    if (!first.ok()) co_return first.status();
    auto status =
        storage_->BeginPartitionDbReplication(kSession, first_partition, kDb);
    if (!status.ok()) co_return status;
    auto baseline = co_await storage_->SnapshotPartition(
        kSession, first_partition, kDb, 0, 16, 2);
    if (!baseline.ok()) co_return baseline.status();
    Check(baseline->cursor_ == 0 && baseline->records_.size() == 1,
          "first partition baseline is incomplete");
    storage_->AcknowledgePartitionSnapshotRecords(kSession, first_partition,
                                                  baseline->records_);
    status = storage_->CompletePartitionDbReplication(kSession, first_partition,
                                                      kDb);
    if (!status.ok()) co_return status;
    status = storage_->CompletePartitionReplication(kSession, first_partition);
    if (!status.ok()) co_return status;

    auto second =
        storage_->BeginPartitionReplication(kSession, second_partition, 1);
    if (!second.ok()) co_return second.status();
    status =
        storage_->BeginPartitionDbReplication(kSession, second_partition, kDb);
    if (!status.ok()) co_return status;
    auto scanning = co_await storage_->SnapshotPartition(
        kSession, second_partition, kDb, 0, 16, 2);
    if (!scanning.ok()) co_return scanning.status();
    const auto reserved_scanning =
        lavik::GetMemoryStats().fullsync_reserved_bytes_;
    Check(reserved_scanning >= reserved_before &&
              reserved_scanning - reserved_before <
                  ScanHashMapEntryArena::kSmallSpanAdmissionBytes,
          "second partition did not occupy the reusable scan arena credit");

    // Storage-origin changes such as active expiry have no client command.
    // The completed partition must use its admitted FIFO credit while the
    // next partition owns the session's single reusable scan-arena reserve.
    auto removed = co_await storage_->Delete(kDb, first_key);
    if (!removed.ok()) co_return removed.status();
    Check(
        storage_->FullSyncSessionValid(kSession),
        "tailing mutation invalidated full sync while another partition scans");
    std::vector<std::string> after_args{"SET", first_key, "after"};
    status =
        co_await ExecuteClientCommand(kDb, std::move(after_args), "+OK\r\n");
    if (!status.ok()) co_return status;
    auto queued = storage_->PeekFullSyncPublishItems(kSession, 2);
    if (!queued.ok()) co_return queued.status();
    Check(queued->size() == 2 && (*queued)[0].record_.has_value() &&
              (*queued)[0].record_->key_ == first_key &&
              (*queued)[0].record_->kind_ ==
                  lavik::storage::SnapshotRecord::Kind::kDelete &&
              (*queued)[1].command_ != nullptr &&
              (*queued)[1].id_ == (*queued)[0].id_ + 1,
          "tailing after-image did not precede the later client command");
    Check(lavik::GetMemoryStats().fullsync_reserved_bytes_ == reserved_scanning,
          "tailing mutation consumed another scan-arena reservation");
    for (const auto& item : *queued)
      storage_->AcknowledgeFullSyncPublishItem(kSession, item.id_);
    storage_->AcknowledgePartitionSnapshotRecords(kSession, second_partition,
                                                  scanning->records_);
    storage_->EndPartitionReplication(kSession, first_partition);
    storage_->EndPartitionReplication(kSession, second_partition);
    storage_->EndFullSyncSession(kSession);
    Check(lavik::GetMemoryStats().fullsync_reserved_bytes_ == reserved_before,
          "tailing mutation fixture leaked coverage credit");
    co_return co_await storage_->DisableReplicationLog();
  }

  // Other tests share this engine. A global reaped count can include
  // unrelated keys before defrag has even retired our source block.
  bycorf::Task<absl::Status> WaitForReaping(std::uint8_t db,
                                            std::string_view key) {
    using Action = lavik::storage::TombRaiderConfigAction;
    for (const lavik::storage::TombRaiderConfigUpdate update :
         {lavik::storage::TombRaiderConfigUpdate{.action_ = Action::kBlockSleep,
                                                 .value_ = 0},
          {.action_ = Action::kInterval, .value_ = 10},
          {.action_ = Action::kOn}}) {
      absl::Status status = co_await storage_->ConfigureTombRaider(update);
      if (!status.ok()) co_return status;
    }
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(30);
    while (TombRaiderTestPeer::Indexed(*storage_, db, key)) {
      Check(std::chrono::steady_clock::now() < deadline,
            "the tomb raider did not remove the deleted key");
      auto status =
          co_await bycorf::SleepFor(*worker_, std::chrono::milliseconds(10));
      if (!status.ok()) co_return status;
    }
    auto status =
        co_await storage_->ConfigureTombRaider({.action_ = Action::kOff});
    if (!status.ok()) co_return status;
    while (storage_->TombRaiderStats().running_) {
      status =
          co_await bycorf::SleepFor(*worker_, std::chrono::milliseconds(1));
      if (!status.ok()) co_return status;
    }
    co_return absl::OkStatus();
  }

  bycorf::Task<absl::Status> ExerciseQueuedAfterImageCoalescing() {
    using lavik::storage::SnapshotRecord;
    constexpr std::uint64_t kSession = 853;
    constexpr std::uint8_t kDb = 0;
    const std::string hot = "queued-hot{coalesce}";
    const std::string other = "queued-other{coalesce}";
    const auto partition_id = lavik::storage::RedisSlot(hot);
    auto enabled = co_await storage_->EnableReplicationLog(kSession, 8 * kMiB);
    if (!enabled.ok()) co_return enabled;
    auto session = storage_->BeginFullSyncSession(kSession);
    if (!session.ok()) co_return session.status();
    auto start = storage_->BeginPartitionReplication(kSession, partition_id, 1);
    if (!start.ok()) co_return start.status();
    auto skipped = storage_->TrySkipEmptyPartitionDbReplication(
        kSession, partition_id, kDb);
    if (!skipped.ok()) co_return skipped.status();
    Check(*skipped, "coalescing fixture partition is not empty");
    auto status =
        storage_->CompletePartitionReplication(kSession, partition_id);
    if (!status.ok()) co_return status;

    // Direct storage writes stand for all effects without a command, such as
    // grouped collection writes and transactions.
    TombRaiderTestPeer::SealRecords(*storage_);
    const auto expire_at =
        std::chrono::system_clock::now() + std::chrono::hours(1);
    lavik::storage::SetOptions expiring;
    expiring.expire_at_ms_ =
        std::chrono::duration_cast<std::chrono::milliseconds>(
            expire_at.time_since_epoch())
            .count();
    for (const char* value : {"1", "2", "3"}) {
      auto written = co_await storage_->Set(kDb, hot, value, expiring);
      if (!written.ok()) co_return written.status();
    }
    auto written = co_await storage_->Set(kDb, other, "1", {});
    if (!written.ok()) co_return written.status();
    std::vector<std::string> command{"SET", hot, "4", "PXAT",
                                     std::to_string(expiring.expire_at_ms_)};
    status = co_await ExecuteClientCommand(kDb, std::move(command), "+OK\r\n");
    if (!status.ok()) co_return status;
    const auto queued_bytes =
        storage_->LocalReplicationLogInfo().fullsync_publish_queue_bytes_;
    TombRaiderTestPeer::SealRecords(*storage_);
    auto removed = co_await storage_->Delete(kDb, hot);
    if (!removed.ok()) co_return removed.status();
    auto queued = storage_->PeekFullSyncPublishItems(kSession, 16);
    if (!queued.ok()) co_return queued.status();
    Check(queued->size() == 3 && (*queued)[0].record_.has_value() &&
              (*queued)[0].record_->key_ == hot &&
              (*queued)[1].record_.has_value() &&
              (*queued)[1].record_->key_ == other &&
              (*queued)[2].command_ != nullptr,
          "a key was queued once per write while its after-image waited");
    Check(storage_->LocalReplicationLogInfo().fullsync_publish_queue_bytes_ ==
              queued_bytes,
          "a coalesced after-image was charged again");

    // The item is older than the queued SET but stands for the deletion after
    // it. Its tombstone must cover that SET, or the target would revive the
    // key. The sequence cannot come from the index, which forgets the key here.
    Check(TombRaiderTestPeer::Indexed(*storage_, kDb, hot),
          "missing tombstone before reaping");
    status = co_await WaitForReaping(kDb, hot);
    if (!status.ok()) co_return status;
    auto read = co_await storage_->MaterializeFullSyncPublishRecord(
        kSession, partition_id, *(*queued)[0].record_);
    if (!read.ok()) co_return read.status();
    Check(read->kind_ == SnapshotRecord::Kind::kDelete &&
              read->mutation_sequence_ >
                  (*queued)[2].command_->partition_sequence_,
          "a coalesced deletion did not cover the command queued before it");

    // The value has been read, so the next effect needs a new item, and the
    // ACK of the old item must not release the new one.
    for (const char* value : {"5", "6"}) {
      written = co_await storage_->Set(kDb, hot, value, {});
      if (!written.ok()) co_return written.status();
    }
    const auto item_id = queued->front().id_;
    queued = storage_->PeekFullSyncPublishItems(kSession, 16);
    if (!queued.ok()) co_return queued.status();
    Check(queued->size() == 4 && (*queued)[3].record_.has_value() &&
              (*queued)[3].record_->key_ == hot,
          "an effect after the read was lost in the item that had been read");
    storage_->AcknowledgeFullSyncPublishItem(kSession, item_id);
    written = co_await storage_->Set(kDb, hot, "7", {});
    if (!written.ok()) co_return written.status();
    queued = storage_->PeekFullSyncPublishItems(kSession, 16);
    if (!queued.ok()) co_return queued.status();
    Check(queued->size() == 3 && (*queued)[2].record_.has_value() &&
              (*queued)[2].record_->key_ == hot,
          "an effect after the read did not queue exactly one new item");
    read = co_await storage_->MaterializeFullSyncPublishRecord(
        kSession, partition_id, *(*queued)[2].record_);
    if (!read.ok()) co_return read.status();
    Check(read->value_ == "7", "the new item does not hold the newest value");

    // An item that is dropped without a read must not absorb later effects.
    for (const auto& item : *queued)
      storage_->AcknowledgeFullSyncPublishItem(kSession, item.id_);
    Check(
        storage_->LocalReplicationLogInfo().fullsync_publish_queue_bytes_ == 0,
        "coalesced after-images leaked queue credit");
    written = co_await storage_->Set(kDb, other, "2", {});
    if (!written.ok()) co_return written.status();
    queued = storage_->PeekFullSyncPublishItems(kSession, 16);
    if (!queued.ok()) co_return queued.status();
    Check(queued->size() == 1 && queued->front().record_.has_value() &&
              queued->front().record_->key_ == other,
          "an effect was lost behind an item that had left the queue");
    storage_->AcknowledgeFullSyncPublishItem(kSession, queued->front().id_);
    storage_->EndPartitionReplication(kSession, partition_id);
    storage_->EndFullSyncSession(kSession);
    co_return co_await storage_->DisableReplicationLog();
  }

  // Everything that a queue stands for at the cut must survive later writes.
  bycorf::Task<absl::Status> ExerciseSealedPublishQueue() {
    using lavik::storage::SnapshotRecord;
    constexpr std::uint64_t kSession = 854;
    constexpr std::uint8_t kDb = 0;
    const std::string small = "sealed-small{cut}";
    const std::string large = "sealed-large{cut}";
    const std::string gone = "sealed-gone{cut}";
    const std::string command_key = "sealed-command{cut}";
    const auto partition_id = lavik::storage::RedisSlot(small);
    auto status = co_await storage_->EnableReplicationLog(kSession, 32 * kMiB);
    if (!status.ok()) co_return status;
    auto session = storage_->BeginFullSyncSession(kSession);
    if (!session.ok()) co_return session.status();
    auto start = storage_->BeginPartitionReplication(kSession, partition_id, 1);
    if (!start.ok()) co_return start.status();
    auto skipped = storage_->TrySkipEmptyPartitionDbReplication(
        kSession, partition_id, kDb);
    if (!skipped.ok()) co_return skipped.status();
    Check(*skipped, "sealed queue fixture partition is not empty");
    status = storage_->CompletePartitionReplication(kSession, partition_id);
    if (!status.ok()) co_return status;

    // Two records in memory, one that has to be pinned, and one command.
    const std::string large_value(3 * kMiB, 'c');
    for (const auto& [key, value] :
         {std::pair{small, std::string("cut")}, std::pair{large, large_value},
          std::pair{gone, std::string("cut")}}) {
      auto written = co_await storage_->Set(kDb, key, value, {});
      if (!written.ok()) co_return written.status();
    }
    auto removed = co_await storage_->Delete(kDb, gone);
    if (!removed.ok()) co_return removed.status();
    std::vector<std::string> command{"SET", command_key, "cut"};
    status = co_await ExecuteClientCommand(kDb, std::move(command), "+OK\r\n");
    if (!status.ok()) co_return status;
    auto info = storage_->GetFullSyncPublishQueueInfo(kSession);
    if (!info.ok()) co_return info.status();
    Check(info->queued_items_ == 4 && info->queued_records_ == 3,
          "queue information does not tell records from commands");

    auto fence = co_await storage_->FenceReplicationLog({}, kSession);
    if (!fence.ok()) co_return fence.status();
    status = co_await storage_->ReadSealedFullSyncRecords(kSession);
    if (!status.ok()) co_return status;
    for (const std::string& key : {small, large, gone}) {
      auto written = co_await storage_->Set(kDb, key, "after", {});
      if (!written.ok()) co_return written.status();
    }
    std::vector<std::string> later{"SET", command_key, "after"};
    status = co_await ExecuteClientCommand(kDb, std::move(later), "+OK\r\n");
    if (!status.ok()) co_return status;
    // A captured transaction needs a companion that states the expiration time.
    // Without a capture, the backlog gets the plain command.
    const std::vector<std::string> append{"APPEND", command_key, "+"};
    std::vector<std::string> script{
        "EVAL", "return redis.call('APPEND', KEYS[1], ARGV[1])", "1",
        command_key, "+"};
    lavik::ConnectionContext connection;
    connection.selected_db_ = kDb;
    status =
        co_await DispatchClientCommand(connection, std::move(script), ":6\r\n");
    if (!status.ok()) co_return status;
    auto log_end = co_await storage_->FenceReplicationLog();
    if (!log_end.ok()) co_return log_end.status();
    ReplicationLogCursor last;
    last.lsn_ = *log_end - 1;
    auto logged = co_await storage_->ReadReplicationLog(last, kMiB, 1);
    if (!logged.ok()) co_return logged.status();
    Check(logged->frames_.size() == 1, "the last write is not in the backlog");
    auto last_write =
        lavik::DecodeReplicationCommand(logged->frames_.front().payload_);
    if (!last_write.ok()) co_return last_write.status();
    const auto last_body = ReplicationTransactionBody(std::move(*last_write));
    Check(ReplicatedEffectAt(last_body, 0) == append &&
              (last_body.args_.front() != lavik::kReplicatedExecCommand ||
               last_body.args_.at(1) == "1"),
          "a transaction was still prepared for a sealed queue");

    auto priority = lavik::storage::NextReplicationPublisherPriority();
    if (!priority.ok()) co_return priority.status();
    lavik::storage::ReplicationPublisherWaiter waiter{.priority_ = *priority};
    auto admission =
        storage_->TryAcquireReplicationPublisherAdmission(waiter, 1);
    if (!admission.ok()) co_return admission.status();
    Check(admission->has_value() && (*admission)->fullsync_session_ids_.empty(),
          "a publisher waits for room in a sealed queue");
    storage_->ReleaseReplicationPublisherAdmission(**admission, 1);
    storage_->FinishReplicationPublisherAdmission(waiter);

    auto queued = storage_->PeekFullSyncPublishItems(kSession, 16);
    if (!queued.ok()) co_return queued.status();
    Check(queued->size() == 4 && (*queued)[0].record_.has_value() &&
              (*queued)[1].record_.has_value() &&
              (*queued)[2].record_.has_value() &&
              (*queued)[3].command_ != nullptr &&
              (*queued)[3].command_->args_[2] == "cut",
          "a write after the cut changed the sealed queue");
    auto read = co_await storage_->MaterializeFullSyncPublishRecord(
        kSession, partition_id, *(*queued)[0].record_);
    if (!read.ok()) co_return read.status();
    Check(read->key_ == small && read->value_ == "cut",
          "a sealed record does not hold the value of the cut");
    storage_->AcknowledgeFullSyncPublishItem(kSession, (*queued)[0].id_);

    read = co_await storage_->MaterializeFullSyncPublishRecord(
        kSession, partition_id, *(*queued)[1].record_);
    if (!read.ok()) co_return read.status();
    Check(read->key_ == large && read->source_id_ != 0,
          "a large sealed record was copied instead of pinned");
    auto measured = co_await storage_->MeasureFullSyncValue(
        kSession, partition_id, read->source_id_);
    if (!measured.ok()) co_return measured.status();
    Check(*measured == large_value.size(),
          "a pinned value has the wrong wire length");
    std::string streamed;
    while (streamed.size() < *measured) {
      auto chunk = co_await storage_->ReadFullSyncValueChunk(
          kSession, partition_id, read->source_id_, streamed.size(), 2 * kMiB);
      if (!chunk.ok()) co_return chunk.status();
      streamed += *chunk;
    }
    Check(streamed == large_value,
          "a pinned value changed with a write after the cut");
    storage_->ReleaseFullSyncValue(kSession, partition_id, read->source_id_);
    storage_->AcknowledgeFullSyncPublishItem(kSession, (*queued)[1].id_);

    read = co_await storage_->MaterializeFullSyncPublishRecord(
        kSession, partition_id, *(*queued)[2].record_);
    if (!read.ok()) co_return read.status();
    Check(read->key_ == gone && read->kind_ == SnapshotRecord::Kind::kDelete,
          "a key that was deleted before the cut came back");
    storage_->AcknowledgeFullSyncPublishItem(kSession, (*queued)[2].id_);
    storage_->EndPartitionReplication(kSession, partition_id);
    storage_->EndFullSyncSession(kSession);
    for (const std::string& key : {small, large, gone, command_key}) {
      removed = co_await storage_->Delete(kDb, key);
      if (!removed.ok()) co_return removed.status();
    }
    co_return co_await storage_->DisableReplicationLog();
  }

  // The records that are read at the cut stay beside the queue until they are
  // sent, so they need a charge of their own, however short the values are.
  bycorf::Task<absl::Status> ExerciseSealedRecordCharge() {
    constexpr std::uint64_t kSession = 856;
    constexpr std::uint8_t kDb = 0;
    constexpr std::size_t kKeys = 1000;
    std::vector<std::string> keys;
    for (std::size_t i = 0; i < kKeys; ++i)
      keys.push_back("charged-" + std::to_string(i) + "{cut}");
    const auto partition_id = lavik::storage::RedisSlot(keys.front());
    auto status = co_await storage_->EnableReplicationLog(kSession, 32 * kMiB);
    if (!status.ok()) co_return status;
    auto session = storage_->BeginFullSyncSession(kSession);
    if (!session.ok()) co_return session.status();
    auto start = storage_->BeginPartitionReplication(kSession, partition_id, 1);
    if (!start.ok()) co_return start.status();
    auto skipped = storage_->TrySkipEmptyPartitionDbReplication(
        kSession, partition_id, kDb);
    if (!skipped.ok()) co_return skipped.status();
    Check(*skipped, "sealed charge fixture partition is not empty");
    status = storage_->CompletePartitionReplication(kSession, partition_id);
    if (!status.ok()) co_return status;
    for (const std::string& key : keys) {
      auto written = co_await storage_->Set(kDb, key, "cut", {});
      if (!written.ok()) co_return written.status();
    }

    storage_->SealFullSyncSession(kSession);
    lavik::RefreshMemoryStats();
    const auto before = lavik::GetMemoryStats().used_bytes_;
    status = co_await storage_->ReadSealedFullSyncRecords(kSession);
    if (!status.ok()) co_return status;
    lavik::RefreshMemoryStats();
    Check(lavik::GetMemoryStats().used_bytes_ >=
              before + kKeys * sizeof(lavik::storage::SnapshotRecord),
          "the records of a sealed queue are not charged");

    storage_->EndPartitionReplication(kSession, partition_id);
    storage_->EndFullSyncSession(kSession);
    for (const std::string& key : keys) {
      auto removed = co_await storage_->Delete(kDb, key);
      if (!removed.ok()) co_return removed.status();
    }
    co_return co_await storage_->DisableReplicationLog();
  }

  // All clients wait while the queue is read at the cut. A session that ends
  // during that time must not read the rest.
  bycorf::Task<absl::Status> ExerciseCancelledSealedRead() {
    constexpr std::uint64_t kSession = 855;
    constexpr std::uint8_t kDb = 0;
    const std::vector<std::string> keys{"cancelled-1{cut}", "cancelled-2{cut}",
                                        "cancelled-3{cut}"};
    const auto partition_id = lavik::storage::RedisSlot(keys.front());
    auto status = co_await storage_->EnableReplicationLog(kSession, 32 * kMiB);
    if (!status.ok()) co_return status;
    auto session = storage_->BeginFullSyncSession(kSession);
    if (!session.ok()) co_return session.status();
    auto start = storage_->BeginPartitionReplication(kSession, partition_id, 1);
    if (!start.ok()) co_return start.status();
    auto skipped = storage_->TrySkipEmptyPartitionDbReplication(
        kSession, partition_id, kDb);
    if (!skipped.ok()) co_return skipped.status();
    Check(*skipped, "cancelled read fixture partition is not empty");
    status = storage_->CompletePartitionReplication(kSession, partition_id);
    if (!status.ok()) co_return status;
    for (const std::string& key : keys) {
      auto written = co_await storage_->Set(kDb, key, "cut", {});
      if (!written.ok()) co_return written.status();
    }

    storage_->SealFullSyncSession(kSession);
    int checks = 0;
    status = co_await storage_->ReadSealedFullSyncRecords(
        kSession, [&checks] { return ++checks > 1; });
    Check(absl::IsCancelled(status) && checks == 2,
          "a cancelled session went on reading its queue");
    auto info = storage_->GetFullSyncPublishQueueInfo(kSession);
    if (!info.ok()) co_return info.status();
    Check(info->queued_records_ == keys.size() - 1,
          "a cancelled session did not stop after the record it was reading");

    storage_->EndPartitionReplication(kSession, partition_id);
    storage_->EndFullSyncSession(kSession);
    for (const std::string& key : keys) {
      auto removed = co_await storage_->Delete(kDb, key);
      if (!removed.ok()) co_return removed.status();
    }
    co_return co_await storage_->DisableReplicationLog();
  }

  bycorf::Task<absl::Status> ExerciseSharedHistoryQuota() {
    auto history = std::make_shared<lavik::ReplicationHistory>(8 * kMiB);
    auto reset = history->Reset("parent", 2);
    if (!reset.ok()) co_return reset;
    storage_->SetReplicationHistory(0, history);
    auto enabled = co_await storage_->EnableReplicationLog(900, 8 * kMiB);
    if (!enabled.ok()) co_return enabled;
    Check(history->TryRetain("parent", {{0, 10, "payload"}, {1, 20, "marker"}}),
          "secondary effect was not admitted before child publication");
    auto appended = co_await storage_->AppendReplicationLog(
        ReplicationLogAppend{.partition_id_ = 3,
                             .partition_sequence_ = 1,
                             .payload_ = "child",
                             .payload_source_ = nullptr});
    if (!appended.ok()) co_return appended.status();
    Check(
        history->primary_bytes() == 8 * kMiB && history->secondary_bytes() == 0,
        "published child block did not reclaim the shared secondary quota");
    Check(!history->TryRetain("parent", {{0, 11, "tail"}}),
          "secondary retention overspent quota held by a child block");
    auto disabled = co_await storage_->DisableReplicationLog();
    if (!disabled.ok()) co_return disabled;
    Check(history->primary_bytes() == 0,
          "retired child block leaked its history charge");
    storage_->SetReplicationHistory(0, nullptr);
    co_return absl::OkStatus();
  }

  bycorf::Task<absl::Status> ExerciseMutationPrecondition() {
    auto rejected_probe = std::make_shared<MutationPreconditionProbe>();
    const lavik::storage::MutationPrecondition rejected_precondition(
        std::shared_ptr<const void>(rejected_probe),
        &ValidateMutationPreconditionProbe);
    auto rejected_write = co_await storage_->Set(
        15, "mutation-precondition", "blocked", {}, nullptr, nullptr,
        std::nullopt, &rejected_precondition);
    if (rejected_write.ok() ||
        !absl::IsFailedPrecondition(rejected_write.status())) {
      co_return absl::FailedPreconditionError(
          "storage mutation precondition did not reject SET");
    }
    if (rejected_probe->calls_ != 1 ||
        co_await storage_->Exists(15, "mutation-precondition")) {
      co_return absl::FailedPreconditionError(
          "rejected storage mutation changed the keyspace");
    }

    auto accepted_probe = std::make_shared<MutationPreconditionProbe>();
    accepted_probe->allow_ = true;
    const lavik::storage::MutationPrecondition accepted_precondition(
        std::shared_ptr<const void>(accepted_probe),
        &ValidateMutationPreconditionProbe);
    auto accepted_write = co_await storage_->Set(
        15, "mutation-precondition", "accepted", {}, nullptr, nullptr,
        std::nullopt, &accepted_precondition);
    if (!accepted_write.ok() || !accepted_write->applied_ ||
        accepted_probe->calls_ != 1 ||
        !co_await storage_->Exists(15, "mutation-precondition")) {
      co_return absl::FailedPreconditionError(
          "accepted storage mutation precondition did not publish SET");
    }

    auto rejected_ephemeral_probe =
        std::make_shared<MutationPreconditionProbe>();
    const lavik::storage::MutationPrecondition rejected_ephemeral_precondition(
        std::shared_ptr<const void>(rejected_ephemeral_probe),
        &ValidateMutationPreconditionProbe);
    absl::Status status = co_await storage_->EnableReplicationLog(27, 8 * kMiB);
    if (!status.ok()) co_return status;
    const auto before_ephemeral = storage_->LocalReplicationLogInfo();
    status = co_await storage_->PublishEphemeralReplicationCommand(
        0, {"PUBLISH", "mutation-precondition-channel", "blocked"},
        rejected_ephemeral_precondition);
    const auto after_ephemeral = storage_->LocalReplicationLogInfo();
    if (!absl::IsFailedPrecondition(status) ||
        rejected_ephemeral_probe->calls_ != 1 ||
        after_ephemeral.tail_lsn_ != before_ephemeral.tail_lsn_ ||
        after_ephemeral.publish_queue_bytes_ != 0) {
      co_return absl::FailedPreconditionError(
          "rejected ephemeral mutation entered the replication publisher");
    }
    status = co_await storage_->DisableReplicationLog();
    if (!status.ok()) co_return status;
    co_return absl::OkStatus();
  }

  bycorf::Task<absl::Status> ExecuteClientCommand(
      std::uint8_t db_id, std::vector<std::string> args,
      std::string_view expected_reply) {
    auto request = lavik::BuildCommandRequest(
        lavik::RespCommand{.args_ = lavik::CommandArgsHandle(
                               std::make_move_iterator(args.begin()),
                               std::make_move_iterator(args.end()))},
        db_id);
    if (!request.ok()) co_return request.status();
    lavik::ReplyBuilder reply_builder;
    lavik::CommandReply reply =
        co_await lavik::ExecuteCommand(*request, reply_builder);
    std::string actual(reply.encoded_);
    if (reply.disk_value_.valid()) {
      actual.clear();
      reply.disk_value_.AppendNetworkBytes(actual);
    }
    if (reply.continuation_ || actual != expected_reply) {
      (void)co_await ReportStorageFailure("client command", db_id,
                                          request->args_);
      co_return absl::Status(absl::StatusCode::kFailedPrecondition,
                             "client replication command returned '" +
                                 actual.substr(0, 256) + "' instead of '" +
                                 std::string(expected_reply.substr(0, 256)) +
                                 "'");
    }
    co_return absl::OkStatus();
  }

  absl::Status LimitRetainedHeadroom(std::uint64_t admission_headroom = 128 *
                                                                        1024) {
    lavik::RefreshMemoryStats();
    const std::uint64_t used = lavik::GetMemoryStats().used_bytes_;
    if (used > std::numeric_limits<std::uint64_t>::max() - admission_headroom) {
      return absl::ResourceExhaustedError(
          "cannot construct transaction-guard admission test limit");
    }
    const std::uint64_t steady_target = used + admission_headroom;
    const std::uint64_t steady_allowance = steady_target / 9 + 1;
    if (steady_target >
        std::numeric_limits<std::uint64_t>::max() - steady_allowance) {
      return absl::ResourceExhaustedError(
          "transaction-guard admission test limit overflows");
    }
    // Retained allocations use ninety percent of the configured limit. Choose
    // a limit whose retained portion leaves a small positive margin, then
    // bypass top-level dispatch so this specifically exercises each handler's
    // guard check rather than an earlier scratch-allocation admission.
    return lavik::InitMemoryLimit(steady_target + steady_allowance, 1);
  }

  bycorf::Task<absl::Status> DispatchClientCommand(
      lavik::ConnectionContext& connection, std::vector<std::string> args,
      std::string_view expected_reply) {
    auto request = lavik::BuildCommandRequest(
        lavik::RespCommand{.args_ = lavik::CommandArgsHandle(
                               std::make_move_iterator(args.begin()),
                               std::make_move_iterator(args.end()))},
        connection.selected_db_);
    if (!request.ok()) co_return request.status();
    connection.reply_builder_.Reset();
    auto reply = co_await lavik::DispatchCommand(connection, *request);
    std::string actual(reply.encoded_);
    if (reply.disk_value_.valid()) {
      actual.clear();
      reply.disk_value_.AppendNetworkBytes(actual);
    }
    if (reply.continuation_) {
      for (const auto& fragment : reply.continuation_->fragments_)
        actual.append(fragment);
      if (reply.continuation_->source_) {
        for (;;) {
          auto next = co_await reply.continuation_->source_();
          if (!next.ok()) co_return next.status();
          if (next->empty()) break;
          actual.append(*next);
          if (actual.size() > expected_reply.size()) break;
        }
      }
    }
    if (reply.close_connection_ || connection.closing_ ||
        actual != expected_reply) {
      (void)co_await ReportStorageFailure(
          "client dispatch", connection.selected_db_, request->args_);
      co_return absl::FailedPreconditionError(
          "replication capture dispatch returned '" + actual.substr(0, 256) +
          "' or requested connection closure");
    }
    co_return absl::OkStatus();
  }

  bycorf::Task<absl::Status> ReportStorageFailure(std::string_view context,
                                                  std::uint8_t db_id,
                                                  lavik::CommandArgsView args) {
    // Capture owner-local counters before collecting asynchronous snapshots.
    // Only failures take this path; bounded argument prefixes identify the
    // command/key without dumping its multi-megabyte value or binary body.
    const auto cleaner = storage_->TxCleanerStats();
    const auto commits = storage_->TxCommitBatchStats();
    const auto defrag = storage_->DefragStats();
    std::cerr << "replication failure context=" << context
              << " db=" << static_cast<unsigned>(db_id)
              << " argc=" << args.size();
    for (std::size_t i = 0; i < std::min<std::size_t>(args.size(), 6); ++i) {
      std::string prefix(args[i].substr(0, 48));
      for (char& c : prefix) {
        if (static_cast<unsigned char>(c) < 32 ||
            static_cast<unsigned char>(c) > 126)
          c = '.';
      }
      std::cerr << " arg" << i << "_bytes=" << args[i].size() << " arg" << i
                << "='" << prefix << "'";
    }
    std::cerr << " tx_backlog_bytes=" << cleaner.tx_backlog_bytes_total_
              << " cleaner_running=" << cleaner.running_
              << " cleaner_rounds=" << cleaner.rounds_
              << " cleaner_failures=" << cleaner.failures_
              << " cleaner_retired_blocks=" << cleaner.retired_blocks_
              << " cleaner_cooldown_ms=" << cleaner.cooldown_ms_
              << " commit_queue_depth=" << commits.queue_depth_
              << " committed_transactions=" << commits.transactions_
              << " defrag_active=" << defrag.active_
              << " defrag_pending=" << defrag.pending_
              << " defrag_paused=" << defrag.paused_ << '\n';
    for (std::size_t i = 0; i < commits.worker_queue_peaks_.size(); ++i)
      std::cerr << "replication failure worker=" << i
                << " commit_queue_peak=" << commits.worker_queue_peaks_[i]
                << '\n';
    const auto durability = co_await storage_->DurabilityStats();
    std::cerr << "replication failure durability dirty_staging_bytes="
              << durability.dirty_staging_bytes_
              << " flushes_pending=" << durability.flushes_pending_
              << " tx_commits_pending=" << durability.tx_commits_pending_
              << '\n';
    const auto metrics = co_await storage_->CollectMetrics();
    for (const auto& device : metrics.devices_) {
      std::cerr << "replication failure device=" << device.device_id_
                << " capacity_blocks="
                << device.capacity_bytes_ / lavik::storage::kStorageBlockBytes
                << " foreground_available_blocks="
                << device.available_bytes_ / lavik::storage::kStorageBlockBytes
                << '\n';
    }
    co_return absl::OkStatus();
  }

  bycorf::Task<absl::StatusOr<ReplicatedCommand>> ReadSinglePublishedCommand(
      unsigned expected_fragments) {
    auto status = co_await WaitForReplicationTail(1);
    if (!status.ok()) co_return status;
    ReplicationLogCursor cursor;
    std::string encoded;
    unsigned fragments = 0;
    do {
      auto batch = co_await storage_->ReadReplicationLog(cursor, kMiB, 1);
      if (!batch.ok()) co_return batch.status();
      if (batch->frames_.size() != 1 || batch->frames_[0].header_.lsn_ != 1 ||
          batch->frames_[0].header_.fragment_index_ != fragments) {
        co_return absl::FailedPreconditionError(
            "captured transaction lost its complete ordered event");
      }
      encoded.append(batch->frames_[0].payload_);
      ++fragments;
      cursor = batch->next_;
    } while (cursor.lsn_ == 1);
    if (fragments != expected_fragments)
      co_return absl::FailedPreconditionError(
          "captured transaction used an unexpected fragment count");
    auto decoded = lavik::DecodeReplicationCommand(encoded);
    if (!decoded.ok()) co_return decoded.status();
    co_return ReplicationTransactionBody(std::move(*decoded));
  }

  struct PinnedPublication {
    ReplicatedCommand command_;
    lavik::storage::ReplicationLogInfo history_;
  };

  bycorf::Task<absl::StatusOr<PinnedPublication>> DispatchPinnedCommand(
      lavik::ConnectionContext& connection, std::vector<std::string> args,
      std::string expected_reply, unsigned expected_fragments) {
    constexpr std::uint64_t kConsumer = 919;
    auto status = storage_->RetainReplicationLog(kConsumer, 1);
    if (!status.ok()) co_return status;
    bool finished = false;
    absl::Status command_status = absl::UnknownError("command did not run");
    auto run = [&]() -> bycorf::Task<absl::Status> {
      command_status = co_await DispatchClientCommand(
          connection, std::move(args), expected_reply);
      finished = true;
      co_return absl::OkStatus();
    };
    worker_->Spawn(run());
    // Retain the complete event while checking the reply. An admitted write
    // must finish even while the consumer still pins its excess blocks.
    auto body = co_await ReadSinglePublishedCommand(expected_fragments);
    const auto history = storage_->LocalReplicationLogInfo();
    Check(co_await WaitForCondition([&] { return finished; }),
          "completed write waited for its consumer to release retention");
    storage_->ReleaseReplicationLogRetention(kConsumer);
    if (!command_status.ok()) co_return command_status;
    if (!body.ok()) co_return body.status();
    co_return PinnedPublication{std::move(*body), history};
  }

  bycorf::Task<absl::Status> ExerciseEvalCaptureContinuation() {
    constexpr std::uint8_t kDb = 10;
    constexpr std::uint64_t kEpoch = 40;
    const std::string first = "capture-prefix";
    const std::string second = "capture-continuation";
    const std::string script =
        "if ARGV[1] == 'warm' then return 1 end; "
        "redis.call('SET', KEYS[1], 'kept'); "
        "redis.call('SET', KEYS[2], string.rep('x', 9*1024*1024)); "
        "return {redis.call('GET', KEYS[1]), redis.call('STRLEN', KEYS[2])}";
    lavik::ConnectionContext connection;
    connection.selected_db_ = kDb;
    // GCC 13 can ICE when a co_await argument uses an initializer list with
    // nonliteral strings. Build the vectors before entering the await
    // expression.
    std::vector<std::string> seed_args{"MSET", first, "old", second, "old"};
    auto status = co_await DispatchClientCommand(
        connection, std::move(seed_args), "+OK\r\n");
    if (!status.ok()) co_return status;
    // Warm the Lua VM/bytecode while memory is unrestricted. Primary String
    // segment preparation remains subject to ordinary memory admission; leave
    // it enough scratch while the dynamically produced replication event must
    // still exceed this history's one-block reconnect quota.
    std::vector<std::string> warm_args{"EVAL", script, "2",
                                       first,  second, "warm"};
    status = co_await DispatchClientCommand(connection, std::move(warm_args),
                                            ":1\r\n");
    if (!status.ok()) co_return status;
    status = co_await storage_->EnableReplicationLog(kEpoch, 8 * kMiB);
    if (!status.ok()) co_return status;
    status = LimitRetainedHeadroom(24 * kMiB);
    if (!status.ok()) co_return status;
    std::vector<std::string> run_args{"EVAL", script, "2",
                                      first,  second, "run"};
    auto publication = co_await DispatchPinnedCommand(
        connection, std::move(run_args), "*2\r\n$4\r\nkept\r\n:9437184\r\n", 2);
    const auto restored = lavik::InitMemoryLimit(1024 * kMiB, 1);
    if (!restored.ok()) co_return restored;
    if (!publication.ok()) co_return publication.status();
    status = co_await DispatchClientCommand(connection, {"PING"}, "+PONG\r\n");
    if (!status.ok()) co_return status;
    auto& body = publication->command_;
    const auto& history = publication->history_;
    Check(history.state_ == ReplicationLogState::kActive &&
              history.log_epoch_ == kEpoch && history.tail_lsn_ == 1,
          "continuation allocation invalidated the admitted script history");
    Check(body.args_.size() >= 2 && body.args_[1] == "2" &&
              ReplicatedEffectAt(body, 0) ==
                  std::vector<std::string>({"SET", first, "kept"}) &&
              ReplicatedEffectAt(body, 1) ==
                  std::vector<std::string>(
                      {"SET", second, std::string(9 * kMiB, 'x')}),
          "admitted Lua script lost its prefix or dynamically grown effect");
    status = co_await storage_->DisableReplicationLog();
    if (!status.ok()) co_return status;
    std::vector<std::string> restore_args{"SET", first, "before-replay"};
    status = co_await DispatchClientCommand(connection, std::move(restore_args),
                                            "+OK\r\n");
    if (!status.ok()) co_return status;
    status = co_await lavik::ApplyReplicatedCommand(body, lavik::kReplayTimeMs);
    if (!status.ok()) co_return status;
    std::vector<std::string> get_args{"GET", first};
    status = co_await DispatchClientCommand(connection, std::move(get_args),
                                            "$4\r\nkept\r\n");
    if (!status.ok()) co_return status;
    std::vector<std::string> length_args{"STRLEN", second};
    status = co_await DispatchClientCommand(connection, std::move(length_args),
                                            ":9437184\r\n");
    if (!status.ok()) co_return status;
    std::cout << "EVAL continuation exceeds backlog quota and replays PASS\n";
    co_return absl::OkStatus();
  }

  bycorf::Task<absl::Status> ExerciseExecCaptureContinuation() {
    constexpr std::uint8_t kDb = 10;
    constexpr std::uint64_t kEpoch = 42;
    const std::string hash = "capture-fallback-hash";
    const std::string source = "capture-large-pop";
    const std::string after = "capture-after-growth";
    lavik::ConnectionContext connection;
    connection.selected_db_ = kDb;
    std::vector<std::string> hash_args{"HSET", hash, "f", "old"};
    auto status = co_await DispatchClientCommand(
        connection, std::move(hash_args), ":1\r\n");
    if (!status.ok()) co_return status;
    std::vector<std::string> set_args{"SADD", source,
                                      std::string(9 * kMiB, 'S')};
    status = co_await DispatchClientCommand(connection, std::move(set_args),
                                            ":1\r\n");
    if (!status.ok()) co_return status;
    std::vector<std::string> after_args{"SET", after, "old"};
    status = co_await DispatchClientCommand(connection, std::move(after_args),
                                            "+OK\r\n");
    if (!status.ok()) co_return status;
    status = co_await storage_->EnableReplicationLog(kEpoch, 8 * kMiB);
    if (!status.ok()) co_return status;
    status = co_await DispatchClientCommand(connection, {"MULTI"}, "+OK\r\n");
    if (!status.ok()) co_return status;
    for (auto args :
         std::vector<std::vector<std::string>>{{"HSET", hash, "f", "kept"},
                                               {"SPOP", source},
                                               {"SET", after, "kept"}}) {
      status = co_await DispatchClientCommand(connection, std::move(args),
                                              "+QUEUED\r\n");
      if (!status.ok()) co_return status;
    }
    // Removing a large grouped Set member reserves several decoded-page
    // copies. Keep that primary-data scratch admissible; replication still
    // has to finish its two-block event against a one-block backlog quota.
    status = LimitRetainedHeadroom(96 * kMiB);
    if (!status.ok()) co_return status;
    const auto expected = "*3\r\n:0\r\n$" + std::to_string(9 * kMiB) + "\r\n" +
                          std::string(9 * kMiB, 'S') + "\r\n+OK\r\n";
    auto publication =
        co_await DispatchPinnedCommand(connection, {"EXEC"}, expected, 2);
    const auto restored = lavik::InitMemoryLimit(1024 * kMiB, 1);
    if (!restored.ok()) co_return restored;
    if (!publication.ok()) co_return publication.status();
    status = co_await DispatchClientCommand(connection, {"PING"}, "+PONG\r\n");
    if (!status.ok()) co_return status;
    const auto& body = publication->command_;
    const auto& history = publication->history_;
    Check(history.state_ == ReplicationLogState::kActive &&
              history.log_epoch_ == kEpoch && history.tail_lsn_ == 1 &&
              ReplicatedEffectAt(body, 0) ==
                  std::vector<std::string>({"HSET", hash, "f", "kept"}) &&
              ReplicatedEffectAt(body, 1) ==
                  std::vector<std::string>(
                      {"SREM", source, std::string(9 * kMiB, 'S')}) &&
              ReplicatedEffectAt(body, 2) ==
                  std::vector<std::string>({"SET", after, "kept"}),
          "EXEC lost an earlier or later effect around continuation growth");
    std::vector<std::string> cardinality_args{"SCARD", source};
    status = co_await DispatchClientCommand(
        connection, std::move(cardinality_args), ":0\r\n");
    if (!status.ok()) co_return status;
    std::vector<std::string> hash_read_args{"HGET", hash, "f"};
    status = co_await DispatchClientCommand(
        connection, std::move(hash_read_args), "$4\r\nkept\r\n");
    if (!status.ok()) co_return status;
    std::vector<std::string> get_args{"GET", after};
    status = co_await DispatchClientCommand(connection, std::move(get_args),
                                            "$4\r\nkept\r\n");
    if (!status.ok()) co_return status;
    std::cout << "EXEC continuation preserves fallback and later write PASS\n";
    co_return co_await storage_->DisableReplicationLog();
  }

  bycorf::Task<absl::Status> ExerciseTransactionGuardAdmission() {
    auto request = lavik::BuildCommandRequest(
        lavik::RespCommand{
            .args_ = {"MSET", "guard-key", std::string(kMiB, 'T')}},
        0);
    if (!request.ok()) co_return request.status();

    absl::Status status = LimitRetainedHeadroom();
    if (!status.ok()) co_return status;

    lavik::RefreshMemoryStats();
    const auto before = lavik::GetMemoryStats().used_bytes_;
    {
      // Publisher admission already accepted this transaction. Materializing
      // its canonical copy must account the allocation without a second soft
      // memory gate. Final TTL collection must obey the same rule.
      lavik::ReplicationTransactionGuard guard(*request, {worker_->id()});
      Check(guard.status().ok() && guard.active(),
            "transaction continuation rejected its canonical payload");
      lavik::RefreshMemoryStats();
      Check(lavik::GetMemoryStats().used_bytes_ >= before + kMiB &&
                !lavik::TryReserveMemory(1).has_value(),
            "transaction continuation did not charge its overbudget payload");
      const auto before_ttl = lavik::GetMemoryStats().used_bytes_;
      std::array<lavik::storage::TxShardWrites, 1> writes;
      writes[0].expiration_effects_.push_back(
          {.key_ = "guard-key",
           .expire_at_ms_ = 4000000000000ULL,
           .db_id_ = 0,
           .exists_ = true});
      guard.SetFinalExpirations(writes);
      lavik::RefreshMemoryStats();
      Check(
          guard.Commit() && lavik::GetMemoryStats().used_bytes_ > before_ttl,
          "overbudget TTL collection failed or omitted its allocation charge");
    }
    lavik::RefreshMemoryStats();
    Check(lavik::GetMemoryStats().used_bytes_ == before,
          "destroyed transaction retained its canonical payload charge");
    const absl::Status restored = lavik::InitMemoryLimit(1024 * kMiB, 1);
    if (!restored.ok()) co_return restored;
    co_return absl::OkStatus();
  }

  bycorf::Task<absl::Status> ExerciseBitOpPayloadAdmission() {
    std::vector<std::string> source_args{"SET", "bitop-admission-source",
                                         std::string(kMiB, 'B')};
    absl::Status status =
        co_await ExecuteClientCommand(0, std::move(source_args), "+OK\r\n");
    if (!status.ok()) co_return status;
    status = co_await ExecuteClientCommand(
        0, {"SET", "bitop-admission-destination", "old"}, "+OK\r\n");
    if (!status.ok()) co_return status;
    // Do not tighten maxmemory while either setup event still owns a pending
    // publisher reservation; the test targets canonical payload growth, not
    // backlog materialization.
    status = co_await WaitForReplicationTail(2);
    if (!status.ok()) co_return status;

    auto request = lavik::BuildCommandRequest(
        lavik::RespCommand{.args_ = {"BITOP", "OR",
                                     "bitop-admission-destination",
                                     "bitop-admission-source"}},
        0);
    if (!request.ok()) co_return request.status();
    status = LimitRetainedHeadroom();
    if (!status.ok()) co_return status;
    {
      auto probe = lavik::TryReserveMemory(kMiB);
      if (probe.has_value()) {
        co_return absl::FailedPreconditionError(
            "transaction admission test left at least one MiB of headroom");
      }
    }

    lavik::ReplyBuilder builder;
    lavik::CommandReply reply =
        co_await lavik::ExecuteBitOpCommand(*request, builder);
    const absl::Status restored = lavik::InitMemoryLimit(1024 * kMiB, 1);
    if (!restored.ok()) co_return restored;
    // Grouped input materialization has its own admitted scratch, so it can
    // reject before the output payload reservation. Both must report OOM and
    // leave the destination untouched; the diagnostic text is not the API.
    if (!reply.encoded_.starts_with("-OOM ") ||
        !reply.encoded_.ends_with("\r\n")) {
      co_return absl::FailedPreconditionError(
          "BITOP payload admission returned '" + std::string(reply.encoded_) +
          "' instead of a Redis OOM error");
    }
    co_return co_await ExecuteClientCommand(
        0, {"GET", "bitop-admission-destination"}, "$3\r\nold\r\n");
  }

  bycorf::Task<absl::Status> WaitForReplicationTail(
      std::uint64_t expected_tail) {
    for (unsigned attempt = 0; attempt < 5'000; ++attempt) {
      const auto info = storage_->LocalReplicationLogInfo();
      if (info.state_ != ReplicationLogState::kActive) {
        co_return absl::Status(absl::StatusCode::kFailedPrecondition,
                               "replication publisher invalidated the log");
      }
      if (info.tail_lsn_ >= expected_tail) co_return absl::OkStatus();
      absl::Status slept =
          co_await bycorf::SleepFor(*worker_, std::chrono::milliseconds(1));
      if (!slept.ok()) co_return slept;
    }
    co_return absl::Status(absl::StatusCode::kDeadlineExceeded,
                           "replication publisher did not reach the tail");
  }

  bycorf::Task<absl::Status> ExerciseCanonicalTransactionGrowth() {
    // A transaction can canonicalize to an after-image larger than both its
    // request and the queue waterline. Keep another command behind it: the
    // single publisher must process the admitted head even though the byte
    // metric is temporarily above the waterline, rather than waiting for its
    // own tail to disappear.
    absl::Status status =
        co_await storage_->EnableReplicationLog(18, 4 * 8 * kMiB);
    if (!status.ok()) co_return status;
    status = co_await storage_->SetReplicationPublishQueueCapacity(kMiB);
    if (!status.ok()) co_return status;
    auto head_admission =
        co_await storage_->AcquireReplicationPublisherAdmission(128);
    if (!head_admission.ok()) co_return head_admission.status();
    auto transaction =
        std::make_shared<lavik::storage::ReplicationTransaction>();
    transaction->id_ = 9001;
    transaction->db_id_ = 0;
    transaction->participants_ = {worker_->id()};
    transaction->payload_flow_ = worker_->id();
    transaction->envelope_metadata_ = EncodeTestTransactionEnvelope(
        transaction->id_, transaction->payload_flow_,
        transaction->participants_);
    transaction->command_args_ = {"SET", "canonical-head", "small"};
    auto transaction_bytes =
        lavik::storage::ReplicationTransactionAllocationBytes(
            transaction->participants_.capacity(),
            std::span<const std::string>(&transaction->envelope_metadata_, 1),
            transaction->command_args_);
    Check(transaction_bytes.has_value(),
          "transaction retained size was not representable");
    transaction->retained_charge_.Account(lavik::CurrentMemoryAccountingShard(),
                                          *transaction_bytes);
    Check(storage_->TryEnqueueReplicationTransaction(transaction),
          "canonical head transaction was not enqueued");

    auto tail_admission =
        co_await storage_->AcquireReplicationPublisherAdmission(128);
    if (!tail_admission.ok()) co_return tail_admission.status();
    Check(storage_->TryEnqueueReplicationCommand(
              lavik::storage::ReplicationCommandAppend{
                  .kind_ = ReplicationEventKind::kMutation,
                  .db_id_ = 0,
                  .partition_id_ = 0,
                  .partition_sequence_ = 9002,
                  .args_ = {"SET", "canonical-tail", "value"},
              }),
          "canonical tail command was not enqueued");

    // The unresolved head holds the ordered publisher fence. Cancelling an
    // observer must return without resolving that transaction or releasing a
    // different consumer's history pin.
    status = storage_->RetainReplicationLog(80, 1);
    if (!status.ok()) co_return status;
    bool cancel_fence = false, fence_done = false;
    absl::Status fence_status;
    auto fence = [&]() -> bycorf::Task<absl::Status> {
      auto result =
          co_await storage_->FenceReplicationLog([&] { return cancel_fence; });
      fence_status = result.status();
      fence_done = true;
      co_return absl::OkStatus();
    };
    worker_->Spawn(fence());
    co_await bycorf::Yield(*worker_);
    Check(!fence_done, "publisher fence bypassed unresolved transaction");
    cancel_fence = true;
    while (!fence_done) co_await bycorf::Yield(*worker_);
    Check(absl::IsCancelled(fence_status) &&
              storage_->LocalReplicationLogInfo().retained_cursor_count_ == 1,
          "cancelled fence changed another consumer's retention");
    storage_->ReleaseReplicationLogRetention(80);

    std::vector<std::string> final_command{"SET", "canonical-head",
                                           std::string(2 * kMiB, 'c')};
    const auto final_bytes =
        lavik::storage::ReplicationTransactionAllocationBytes(
            transaction->participants_.capacity(),
            std::span<const std::string>(&transaction->envelope_metadata_, 1),
            final_command);
    Check(final_bytes.has_value() && *final_bytes >= *transaction_bytes,
          "canonical transaction growth was not representable");
    auto canonical_growth = lavik::TryReserveMemory(
        *final_bytes - transaction->retained_charge_.bytes());
    if (!canonical_growth.has_value()) {
      co_return absl::ResourceExhaustedError(
          "canonical transaction test growth was not admitted");
    }
    transaction->command_args_.swap(final_command);
    transaction->retained_charge_.Resize(*final_bytes);
    canonical_growth->Release();
    transaction->resolution_.store(
        lavik::storage::ReplicationTransactionResolution::kPublish,
        std::memory_order_release);
    storage_->ReleaseReplicationPublisherAdmission(*tail_admission, 128);
    storage_->ReleaseReplicationPublisherAdmission(*head_admission, 128);
    status = co_await WaitForReplicationTail(2);
    if (!status.ok()) co_return status;
    co_return co_await storage_->DisableReplicationLog();
  }

  bycorf::Task<absl::Status> PrepareSourceAfterImagesPartOne() {
    constexpr std::uint8_t kDb = 7;
    absl::Status status = co_await ExecuteClientCommand(
        kDb, {"RPUSH", "late-list-source", "left", "moved"}, ":2\r\n");
    if (!status.ok()) co_return status;
    status = co_await ExecuteClientCommand(
        kDb, {"SADD", "late-smove-source", "kept", "moved"}, ":2\r\n");
    if (!status.ok()) co_return status;
    std::vector<std::string> bit_a{"SET", "late-bit-a", std::string(1, '\x0f')};
    status = co_await ExecuteClientCommand(kDb, std::move(bit_a), "+OK\r\n");
    if (!status.ok()) co_return status;
    std::vector<std::string> bit_b{"SET", "late-bit-b", std::string(1, '\xf0')};
    status = co_await ExecuteClientCommand(kDb, std::move(bit_b), "+OK\r\n");
    if (!status.ok()) co_return status;
    co_return absl::OkStatus();
  }

  bycorf::Task<absl::Status> PrepareSourceAfterImagesPartTwo() {
    constexpr std::uint8_t kDb = 7;
    absl::Status status = co_await ExecuteClientCommand(
        kDb, {"SADD", "late-set-a", "a", "b"}, ":2\r\n");
    if (!status.ok()) co_return status;
    status = co_await ExecuteClientCommand(
        kDb, {"SADD", "late-set-b", "b", "c"}, ":2\r\n");
    if (!status.ok()) co_return status;
    status = co_await ExecuteClientCommand(
        kDb, {"ZADD", "late-zset-a", "1", "a"}, ":1\r\n");
    if (!status.ok()) co_return status;
    co_return co_await ExecuteClientCommand(
        kDb, {"ZADD", "late-zset-b", "2", "a", "4", "b"}, ":2\r\n");
  }

  bycorf::Task<absl::Status> PrepareMultiPopAfterImages() {
    constexpr std::uint8_t kDb = 7;
    absl::Status status = co_await ExecuteClientCommand(
        kDb, {"RPUSH", "late-pop-first", "a", "b"}, ":2\r\n");
    if (!status.ok()) co_return status;
    status = co_await ExecuteClientCommand(
        kDb, {"RPUSH", "late-pop-second", "x"}, ":1\r\n");
    if (!status.ok()) co_return status;
    status = co_await ExecuteClientCommand(
        kDb, {"ZADD", "late-zpop-first", "1", "a", "2", "b"}, ":2\r\n");
    if (!status.ok()) co_return status;
    co_return co_await ExecuteClientCommand(
        kDb, {"ZADD", "late-zpop-second", "1", "x"}, ":1\r\n");
  }

  static constexpr std::array<std::string_view, 10> kExpiringSources{
      "late-list-source", "late-smove-source", "late-bit-a",  "late-bit-b",
      "late-set-a",       "late-set-b",        "late-zset-a", "late-zset-b",
      "late-pop-first",   "late-zpop-first"};

  bycorf::Task<absl::Status> ExpireSourceAfterImages() {
    constexpr std::uint8_t kDb = 7;
    absl::Status status;
    for (std::string_view key : kExpiringSources) {
      std::vector<std::string> expiry{"PEXPIRE", std::string(key), "2000"};
      status = co_await ExecuteClientCommand(kDb, std::move(expiry), ":1\r\n");
      if (!status.ok()) co_return status;
    }
    co_return absl::OkStatus();
  }

  bycorf::Task<absl::Status> PrepareSourceAfterImages() {
    absl::Status status = co_await PrepareSourceAfterImagesPartOne();
    if (!status.ok()) co_return status;
    status = co_await PrepareSourceAfterImagesPartTwo();
    if (!status.ok()) co_return status;
    status = co_await PrepareMultiPopAfterImages();
    if (!status.ok()) co_return status;
    co_return co_await ExpireSourceAfterImages();
  }

  bycorf::Task<absl::StatusOr<std::vector<ReplicatedCommand>>>
  JournalSourceAfterImages() {
    constexpr std::uint8_t kDb = 7;
    absl::Status status = co_await storage_->EnableReplicationLog(25, 8 * kMiB);
    if (!status.ok()) co_return status;
    status = co_await ExecuteClientCommand(
        kDb,
        {"LMOVE", "late-list-source", "late-list-destination", "RIGHT", "LEFT"},
        "$5\r\nmoved\r\n");
    if (!status.ok()) co_return status;
    status = co_await ExecuteClientCommand(
        kDb, {"SMOVE", "late-smove-source", "late-smove-destination", "moved"},
        ":1\r\n");
    if (!status.ok()) co_return status;
    status = co_await ExecuteClientCommand(
        kDb,
        {"BITOP", "OR", "late-bit-destination", "late-bit-a", "late-bit-b"},
        ":1\r\n");
    if (!status.ok()) co_return status;
    status = co_await ExecuteClientCommand(
        kDb,
        {"SUNIONSTORE", "late-set-destination", "late-set-a", "late-set-b"},
        ":3\r\n");
    if (!status.ok()) co_return status;
    status =
        co_await ExecuteClientCommand(kDb,
                                      {"ZUNIONSTORE", "late-zset-destination",
                                       "2", "late-zset-a", "late-zset-b"},
                                      ":2\r\n");
    if (!status.ok()) co_return status;
    status = co_await ExecuteClientCommand(
        kDb,
        {"LMPOP", "2", "late-pop-first", "late-pop-second", "LEFT", "COUNT",
         "1"},
        "*2\r\n$14\r\nlate-pop-first\r\n*1\r\n$1\r\na\r\n");
    if (!status.ok()) co_return status;
    status = co_await ExecuteClientCommand(
        kDb,
        {"ZMPOP", "2", "late-zpop-first", "late-zpop-second", "MIN", "COUNT",
         "1"},
        "*2\r\n$15\r\nlate-zpop-first\r\n*1\r\n*2\r\n$1\r\na\r\n$1\r\n1\r\n");
    if (!status.ok()) co_return status;
    auto fence = co_await storage_->FenceReplicationLog();
    if (!fence.ok()) co_return fence.status();
    Check(*fence == 8,
          "source-dependent writes did not publish seven commands");

    std::vector<ReplicatedCommand> commands;
    ReplicationLogCursor cursor;
    while (cursor.lsn_ <= 7) {
      const std::uint64_t lsn = cursor.lsn_;
      std::string encoded;
      do {
        auto batch = co_await storage_->ReadReplicationLog(cursor, kMiB, 1);
        if (!batch.ok()) co_return batch.status();
        Check(batch->frames_.size() == 1 &&
                  batch->frames_.front().header_.lsn_ == lsn,
              "after-image command crossed an LSN boundary");
        encoded.append(batch->frames_.front().payload_);
        cursor = batch->next_;
      } while (cursor.lsn_ == lsn);
      auto decoded = lavik::DecodeReplicationCommand(encoded);
      if (!decoded.ok()) co_return decoded.status();
      commands.push_back(ReplicationTransactionBody(std::move(*decoded)));
    }

    // Both destinations are created, so a DEL comes first.
    Check(ReplicatedEffectAt(commands[0], 0) ==
              std::vector<std::string>({"DEL", "late-list-destination"}),
          "LMOVE did not delete an expired destination");
    Check(ReplicatedEffectAt(commands[0], 1) ==
              std::vector<std::string>({"RPOP", "late-list-source"}),
          "LMOVE source effect was not deterministic");
    Check(ReplicatedEffectAt(commands[0], 2) ==
              std::vector<std::string>(
                  {"LPUSH", "late-list-destination", "moved"}),
          "LMOVE destination effect omitted the moved value");
    Check(ReplicatedEffectAt(commands[1], 0) ==
              std::vector<std::string>({"DEL", "late-smove-destination"}),
          "SMOVE did not delete an expired destination");
    Check(ReplicatedEffectAt(commands[1], 1) ==
              std::vector<std::string>({"SREM", "late-smove-source", "moved"}),
          "SMOVE source effect was not deterministic");
    Check(ReplicatedEffectAt(commands[1], 2) ==
              std::vector<std::string>(
                  {"SADD", "late-smove-destination", "moved"}),
          "SMOVE destination effect omitted the moved member");
    Check(ReplicatedEffectAt(commands[2], 0) ==
              std::vector<std::string>(
                  {"SET", "late-bit-destination", std::string(1, '\xff')}),
          "BITOP did not publish its destination after-image");
    Check(ReplicatedEffectAt(commands[3], 0) ==
                  std::vector<std::string>({"DEL", "late-set-destination"}) &&
              ReplicatedEffectAt(commands[3], 1).front() == "SADD",
          "Set STORE did not publish its destination after-image");
    Check(ReplicatedEffectAt(commands[4], 0) ==
                  std::vector<std::string>({"DEL", "late-zset-destination"}) &&
              ReplicatedEffectAt(commands[4], 1).front() == "ZADD",
          "Sorted Set STORE did not publish its destination after-image");
    Check(ReplicatedEffectAt(commands[5], 0) ==
              std::vector<std::string>({"LPOP", "late-pop-first", "1"}),
          "LMPOP retained the original key-selection command");
    Check(ReplicatedEffectAt(commands[6], 0) ==
              std::vector<std::string>({"ZPOPMIN", "late-zpop-first", "1"}),
          "ZMPOP retained the original key-selection command");
    co_return commands;
  }

  bycorf::Task<absl::Status> ReplaySourceAfterImages(
      std::vector<ReplicatedCommand> commands) {
    constexpr std::uint8_t kDb = 7;
    absl::Status status = co_await storage_->DisableReplicationLog();
    if (!status.ok()) co_return status;
    constexpr std::array<std::string_view, 5> kDestinations{
        "late-list-destination", "late-smove-destination",
        "late-bit-destination", "late-set-destination",
        "late-zset-destination"};
    for (std::string_view key : kDestinations) {
      auto removed = co_await storage_->Delete(kDb, key);
      if (!removed.ok()) co_return removed.status();
    }
    status =
        co_await bycorf::SleepFor(*worker_, std::chrono::milliseconds(2100));
    if (!status.ok()) co_return status;
    for (const ReplicatedCommand& command : commands) {
      status =
          co_await lavik::ApplyReplicatedCommand(command, lavik::kReplayTimeMs);
      if (!status.ok()) co_return status;
    }
    status = co_await ExecuteClientCommand(
        kDb, {"LINDEX", "late-list-destination", "0"}, "$5\r\nmoved\r\n");
    if (!status.ok()) co_return status;
    status = co_await ExecuteClientCommand(
        kDb, {"SISMEMBER", "late-smove-destination", "moved"}, ":1\r\n");
    if (!status.ok()) co_return status;
    std::string expected_bit = "$1\r\n";
    expected_bit.push_back(static_cast<char>(0xff));
    expected_bit.append("\r\n");
    status = co_await ExecuteClientCommand(kDb, {"GET", "late-bit-destination"},
                                           expected_bit);
    if (!status.ok()) co_return status;
    status = co_await ExecuteClientCommand(
        kDb, {"SCARD", "late-set-destination"}, ":3\r\n");
    if (!status.ok()) co_return status;
    status = co_await ExecuteClientCommand(
        kDb, {"ZSCORE", "late-zset-destination", "a"}, "$1\r\n3\r\n");
    if (!status.ok()) co_return status;
    status = co_await ExecuteClientCommand(
        kDb, {"LINDEX", "late-pop-second", "0"}, "$1\r\nx\r\n");
    if (!status.ok()) co_return status;
    co_return co_await ExecuteClientCommand(
        kDb, {"ZSCORE", "late-zpop-second", "x"}, "$1\r\n1\r\n");
  }

  bycorf::Task<absl::Status> ExerciseSourceAfterImages() {
    // Source-dependent writes publish deterministic destination after-images.
    // Replay after every source deadline has passed must still reproduce the
    // committed destination instead of silently becoming a replica no-op.
    absl::Status status = co_await PrepareSourceAfterImages();
    if (!status.ok()) co_return status;
    auto commands = co_await JournalSourceAfterImages();
    if (!commands.ok()) co_return commands.status();
    status = co_await ReplaySourceAfterImages(std::move(*commands));
    if (!status.ok()) co_return status;
    // Active expiration needs up to ten seconds for a whole pass. Its DEL for
    // one of these keys would be an extra command in the log of a later stage.
    for (std::string_view key : kExpiringSources) {
      auto removed = co_await storage_->Delete(7, key);
      if (!removed.ok()) co_return removed.status();
    }
    co_return absl::OkStatus();
  }

  bycorf::Task<absl::Status> ExerciseFullSyncOverrides() {
    constexpr std::uint64_t kFirstSession = 101;
    constexpr std::uint64_t kSecondSession = 202;
    constexpr std::uint8_t kDb = 3;
    const std::string key = "fullsync-override{coalesce}";
    const std::string uncovered_key = "fullsync-uncovered{coalesce}";
    const std::string sequence_bump = "fullsync-sequence{coalesce}";
    const std::uint16_t partition_id = lavik::storage::RedisSlot(key);
    const std::uint64_t reserved_before =
        lavik::GetMemoryStats().fullsync_reserved_bytes_;

    auto old_record = co_await storage_->Set(kDb, key, "before-fence", {});
    if (!old_record.ok()) co_return old_record.status();
    auto bumped = co_await storage_->Set(kDb, sequence_bump, "bump", {});
    if (!bumped.ok()) co_return bumped.status();

    // A session must obtain its fixed publisher staging budget before it can
    // expose any coverage state. Prove a deliberately tight worker limit
    // rejects the session without leaving partial ownership behind.
    absl::Status tight_limit = lavik::InitMemoryLimit(
        ScanHashMapEntryArena::kSmallSpanAdmissionBytes - 1, 1);
    if (!tight_limit.ok()) co_return tight_limit;
    auto under_reserved = storage_->BeginFullSyncSession(100);
    Check(!under_reserved.ok(),
          "full-sync session bypassed first-span admission");
    absl::Status restored_limit = lavik::InitMemoryLimit(1024 * kMiB, 1);
    if (!restored_limit.ok()) co_return restored_limit;

    lavik::RefreshMemoryStats();
    const std::uint64_t retained_before_staging =
        lavik::GetMemoryStats().used_bytes_;
    auto first_session = storage_->BeginFullSyncSession(kFirstSession);
    if (!first_session.ok()) co_return first_session.status();
    auto second_session = storage_->BeginFullSyncSession(kSecondSession);
    if (!second_session.ok()) co_return second_session.status();
    lavik::RefreshMemoryStats();
    const std::uint64_t staging_capacity =
        storage_->LocalReplicationLogInfo().publish_queue_capacity_bytes_;
    Check(lavik::GetMemoryStats().used_bytes_ >=
              retained_before_staging + 2 * staging_capacity,
          "full-sync sessions did not hold fixed publisher staging budgets");
    const std::uint64_t reserved_after =
        lavik::GetMemoryStats().fullsync_reserved_bytes_;
    Check(reserved_after >=
              reserved_before +
                  2 * ScanHashMapEntryArena::kSmallSpanAdmissionBytes,
          "full-sync sessions did not reserve their first arena spans");
    auto first_start_result =
        storage_->BeginPartitionReplication(kFirstSession, partition_id);
    if (!first_start_result.ok()) co_return first_start_result.status();
    absl::Status first_db =
        storage_->BeginPartitionDbReplication(kFirstSession, partition_id, kDb);
    if (!first_db.ok()) co_return first_db;
    const PartitionReplicationStart first_start = *first_start_result;
    auto second_start_result =
        storage_->BeginPartitionReplication(kSecondSession, partition_id);
    if (!second_start_result.ok()) co_return second_start_result.status();
    absl::Status second_db = storage_->BeginPartitionDbReplication(
        kSecondSession, partition_id, kDb);
    if (!second_db.ok()) co_return second_db;
    const PartitionReplicationStart second_start = *second_start_result;
    Check(first_start.baseline_version_ == second_start.baseline_version_ &&
              first_start.baseline_version_ >= 2,
          "full-sync sessions did not fence the current runtime version");

    const std::uint64_t reserved_before_snapshot =
        lavik::GetMemoryStats().fullsync_reserved_bytes_;
    bool found_old_record = false;
    std::uint64_t cursor = 0;
    do {
      auto snapshot = co_await storage_->SnapshotPartition(
          kFirstSession, partition_id, kDb, cursor, 16, 2);
      if (!snapshot.ok()) co_return snapshot.status();
      for (const auto& record : snapshot->records_) {
        if (record.key_ != key) continue;
        found_old_record = true;
        Check(record.value_ == "before-fence" &&
                  record.mutation_sequence_ == first_start.baseline_version_,
              "baseline exposed a record's historical mutation sequence");
      }
      cursor = snapshot->cursor_;
    } while (cursor != 0);
    Check(found_old_record, "full-sync baseline did not enumerate the old key");
    Check(lavik::GetMemoryStats().fullsync_reserved_bytes_ <
              reserved_before_snapshot,
          "full-sync coverage allocation did not consume reserved credit");

    // Coalescing applies only before this key has an acknowledged baseline.
    // The earlier snapshot key is already covered and would use the FIFO.
    auto first = co_await storage_->Set(kDb, uncovered_key, "first", {});
    if (!first.ok()) co_return first.status();
    auto stale_result = co_await storage_->ReadPartitionFullSyncOverrides(
        kFirstSession, partition_id, 16);
    if (!stale_result.ok()) co_return stale_result.status();
    PartitionFullSyncBatch stale = std::move(*stale_result);
    Check(
        stale.records_.size() == 1 && stale.records_.front().value_ == "first",
        "full-sync subscriber did not capture the first committed value");

    auto second = co_await storage_->Set(kDb, uncovered_key, "second", {});
    if (!second.ok()) co_return second.status();
    storage_->AcknowledgePartitionFullSyncOverrides(kFirstSession, partition_id,
                                                    stale.records_);

    // The first target now has a baseline of this key. The newer effect must
    // survive the ACK, but in the ordered FIFO: as a replacement it could hold
    // the scan forever when every ACK arrives after the next write.
    auto first_latest_result =
        co_await storage_->ReadPartitionFullSyncOverrides(kFirstSession,
                                                          partition_id, 16);
    if (!first_latest_result.ok()) co_return first_latest_result.status();
    auto first_queued = storage_->PeekFullSyncPublishItems(kFirstSession, 16);
    if (!first_queued.ok()) co_return first_queued.status();
    auto second_latest_result =
        co_await storage_->ReadPartitionFullSyncOverrides(kSecondSession,
                                                          partition_id, 16);
    if (!second_latest_result.ok()) co_return second_latest_result.status();
    PartitionFullSyncBatch second_latest = std::move(*second_latest_result);
    Check(first_latest_result->records_.empty() && first_queued->size() == 1 &&
              first_queued->front().record_.has_value() &&
              first_queued->front().record_->key_ == uncovered_key &&
              first_queued->front().record_->mutation_sequence_ >
                  stale.records_.front().mutation_sequence_,
          "an old full-sync ACK did not hand the newer effect to the FIFO");
    auto first_latest = co_await storage_->MaterializeFullSyncPublishRecord(
        kFirstSession, partition_id, *first_queued->front().record_);
    if (!first_latest.ok()) co_return first_latest.status();
    Check(first_latest->value_ == "second",
          "the superseded replacement lost the newer value");
    Check(second_latest.records_.size() == 1 &&
              second_latest.records_.front().value_ == "second",
          "full-sync sessions did not coalesce independently");

    storage_->AcknowledgeFullSyncPublishItem(kFirstSession,
                                             first_queued->front().id_);
    storage_->AcknowledgePartitionFullSyncOverrides(
        kSecondSession, partition_id, second_latest.records_);
    auto first_empty = co_await storage_->ReadPartitionFullSyncOverrides(
        kFirstSession, partition_id, 16);
    if (!first_empty.ok()) co_return first_empty.status();
    first_queued = storage_->PeekFullSyncPublishItems(kFirstSession, 16);
    if (!first_queued.ok()) co_return first_queued.status();
    Check(first_empty->records_.empty() && first_queued->empty(),
          "full-sync ACK did not release the first session's effect");
    auto second_empty = co_await storage_->ReadPartitionFullSyncOverrides(
        kSecondSession, partition_id, 16);
    if (!second_empty.ok()) co_return second_empty.status();
    Check(second_empty->records_.empty(),
          "full-sync ACK did not release the second session override");

    storage_->EndPartitionReplication(kFirstSession, partition_id);
    auto third = co_await storage_->Set(kDb, uncovered_key, "third", {});
    if (!third.ok()) co_return third.status();
    auto ended = co_await storage_->ReadPartitionFullSyncOverrides(
        kFirstSession, partition_id, 16);
    Check(!ended.ok(), "ended full-sync session remained subscribed");
    // The acknowledged override is now the ordered baseline. Later storage
    // effects must stay in this subscriber's FIFO, just like client commands.
    auto remaining_result =
        storage_->PeekFullSyncPublishItems(kSecondSession, 16);
    if (!remaining_result.ok()) co_return remaining_result.status();
    Check(remaining_result->size() == 1 &&
              remaining_result->front().record_.has_value() &&
              remaining_result->front().record_->key_ == uncovered_key,
          "ending one full-sync session affected another subscriber");
    auto remaining_record = co_await storage_->MaterializeFullSyncPublishRecord(
        kSecondSession, partition_id, *remaining_result->front().record_);
    if (!remaining_record.ok()) co_return remaining_record.status();
    Check(remaining_record->value_ == "third",
          "the covered-key FIFO lost the committed after-image");
    storage_->AcknowledgeFullSyncPublishItem(kSecondSession,
                                             remaining_result->front().id_);
    storage_->EndPartitionReplication(kSecondSession, partition_id);
    storage_->EndFullSyncSession(kFirstSession);
    storage_->EndFullSyncSession(kSecondSession);
    Check(lavik::GetMemoryStats().fullsync_reserved_bytes_ == reserved_before,
          "full-sync coverage reservation was not released");

    // A post-fence identity can be larger than the pre-scanned map budget.
    // The primary write remains durable, while the lower-priority attempt is
    // invalidated before its override maps allocate beyond that credit.
    constexpr std::uint64_t kBudgetSession = 225;
    const std::uint64_t budget_before =
        lavik::GetMemoryStats().fullsync_reserved_bytes_;
    auto budget_session = storage_->BeginFullSyncSession(kBudgetSession);
    if (!budget_session.ok()) co_return budget_session.status();
    const std::uint64_t budget_after =
        lavik::GetMemoryStats().fullsync_reserved_bytes_;
    const std::uint64_t budget_bytes = budget_after - budget_before;
    if (budget_bytes / 2 + 1 > lavik::storage::MaxKeyBytes()) {
      co_return absl::ResourceExhaustedError(
          "full-sync test reservation cannot form a valid oversized key");
    }
    std::string budget_key(static_cast<std::size_t>(budget_bytes / 2 + 1), 'B');
    const std::uint16_t budget_partition =
        lavik::storage::RedisSlot(budget_key);
    auto budget_start =
        storage_->BeginPartitionReplication(kBudgetSession, budget_partition);
    if (!budget_start.ok()) co_return budget_start.status();
    absl::Status budget_db = storage_->BeginPartitionDbReplication(
        kBudgetSession, budget_partition, kDb);
    if (!budget_db.ok()) co_return budget_db;
    auto budget_write = co_await storage_->Set(kDb, budget_key, "kept", {});
    if (!budget_write.ok()) co_return budget_write.status();
    Check(!storage_->FullSyncSessionValid(kBudgetSession),
          "coverage exhaustion did not invalidate full sync");
    Check(co_await storage_->Exists(kDb, budget_key),
          "coverage exhaustion rolled back the foreground write");
    storage_->EndPartitionReplication(kBudgetSession, budget_partition);
    storage_->EndFullSyncSession(kBudgetSession);
    auto budget_removed = co_await storage_->Delete(kDb, budget_key);
    if (!budget_removed.ok()) co_return budget_removed.status();

    constexpr std::uint64_t kTxSession = 250;
    const std::string tx_key = "fullsync-tx{coalesce}";
    const auto tx_digest = lavik::storage::ComputeDigest(tx_key);
    const std::uint16_t tx_partition = lavik::storage::RedisSlot(tx_key);
    auto tx_session = storage_->BeginFullSyncSession(kTxSession);
    if (!tx_session.ok()) co_return tx_session.status();
    auto tx_start =
        storage_->BeginPartitionReplication(kTxSession, tx_partition);
    if (!tx_start.ok()) co_return tx_start.status();
    absl::Status tx_db =
        storage_->BeginPartitionDbReplication(kTxSession, tx_partition, kDb);
    if (!tx_db.ok()) co_return tx_db;
    lavik::storage::TxShardWrites committed_tx;
    const std::uint64_t committed_txid = StorageEngine::AllocateWriteTxid();
    storage_->InitializeTxWrites(committed_txid, std::span(&committed_tx, 1));
    committed_tx.collect_undo_ = true;
    {
      auto key_lock = co_await lavik::tx::CurrentTxShard().AcquireKey(
          kDb, lavik::tx::FingerprintOf(tx_digest),
          lavik::tx::LockMode::kExclusive);
      auto staged = co_await storage_->SetLocked(
          kDb, tx_key, tx_digest, "committed", {}, &committed_tx);
      if (!staged.ok()) co_return staged.status();
      auto before_commit = co_await storage_->ReadPartitionFullSyncOverrides(
          kTxSession, tx_partition, 16);
      if (!before_commit.ok()) co_return before_commit.status();
      Check(before_commit->records_.empty(),
            "transaction participant leaked before the commit decision");
      auto finished = co_await storage_->FinishTxLocal(committed_tx);
      if (!finished.ok()) co_return finished;
      key_lock.Reset();
    }
    auto committed_effect_result =
        co_await storage_->ReadPartitionFullSyncOverrides(kTxSession,
                                                          tx_partition, 16);
    if (!committed_effect_result.ok())
      co_return committed_effect_result.status();
    PartitionFullSyncBatch committed_effect =
        std::move(*committed_effect_result);
    Check(committed_effect.records_.size() == 1 &&
              committed_effect.records_.front().value_ == "committed",
          "committed transaction effect was not published");
    storage_->AcknowledgePartitionFullSyncOverrides(kTxSession, tx_partition,
                                                    committed_effect.records_);
    // A mismatched coordinator ID must not commit these staged writes or
    // prevent their actual transaction from making its durability decision.
    std::vector<lavik::storage::TxShardWrites*> mismatched_shards{
        &committed_tx};
    absl::Status mismatched = co_await storage_->CommitTxWrites(
        StorageEngine::AllocateWriteTxid(), std::move(mismatched_shards));
    Check(absl::IsInvalidArgument(mismatched),
          "commit accepted a receipt from a different transaction");
    std::vector<lavik::storage::TxShardWrites*> committed_shards{&committed_tx};
    absl::Status durable = co_await storage_->CommitTxWrites(
        committed_tx.txid_, std::move(committed_shards));
    if (!durable.ok()) co_return durable;

    const std::string rollback_key = "fullsync-rollback{coalesce}";
    const auto rollback_digest = lavik::storage::ComputeDigest(rollback_key);
    lavik::storage::TxShardWrites rolled_back_tx;
    const std::uint64_t rolled_back_txid = StorageEngine::AllocateWriteTxid();
    storage_->InitializeTxWrites(rolled_back_txid,
                                 std::span(&rolled_back_tx, 1));
    rolled_back_tx.collect_undo_ = true;
    {
      auto key_lock = co_await lavik::tx::CurrentTxShard().AcquireKey(
          kDb, lavik::tx::FingerprintOf(rollback_digest),
          lavik::tx::LockMode::kExclusive);
      auto staged = co_await storage_->SetLocked(
          kDb, rollback_key, rollback_digest, "aborted", {}, &rolled_back_tx);
      if (!staged.ok()) co_return staged.status();
      absl::Status rolled =
          co_await storage_->FinishTxLocal(rolled_back_tx, /*rollback=*/true);
      if (!rolled.ok()) co_return rolled;
      key_lock.Reset();
    }
    auto after_rollback = co_await storage_->ReadPartitionFullSyncOverrides(
        kTxSession, tx_partition, 16);
    if (!after_rollback.ok()) co_return after_rollback.status();
    Check(after_rollback->records_.empty(),
          "rolled-back transaction emitted a full-sync effect");
    storage_->EndPartitionReplication(kTxSession, tx_partition);
    storage_->EndFullSyncSession(kTxSession);

    constexpr std::uint64_t kDiskBackedOverrideSession = 303;
    auto disk_backed_session =
        storage_->BeginFullSyncSession(kDiskBackedOverrideSession);
    if (!disk_backed_session.ok()) co_return disk_backed_session.status();
    auto disk_backed_start = storage_->BeginPartitionReplication(
        kDiskBackedOverrideSession, partition_id);
    if (!disk_backed_start.ok()) co_return disk_backed_start.status();
    absl::Status disk_backed_db = storage_->BeginPartitionDbReplication(
        kDiskBackedOverrideSession, partition_id, kDb);
    if (!disk_backed_db.ok()) co_return disk_backed_db;
    auto oversized =
        co_await storage_->Set(kDb, key, std::string(2048, 'x'), {});
    if (!oversized.ok()) co_return oversized.status();
    auto oversized_override = co_await storage_->ReadPartitionFullSyncOverrides(
        kDiskBackedOverrideSession, partition_id, 16);
    if (!oversized_override.ok()) co_return oversized_override.status();
    Check(oversized_override->records_.size() == 1 &&
              oversized_override->records_.front().value_.size() == 2048,
          "full-sync override did not materialize the current disk value");
    auto oversized_length = co_await storage_->StringLength(kDb, key);
    if (!oversized_length.ok()) co_return oversized_length.status();
    Check(*oversized_length == 2048,
          "disk-backed full-sync override changed the primary value");
    auto external =
        co_await storage_->Set(kDb, key, std::string(10 * kMiB, 'z'), {});
    if (!external.ok()) co_return external.status();
    auto streamed_override = co_await storage_->ReadPartitionFullSyncOverrides(
        kDiskBackedOverrideSession, partition_id, 16,
        lavik::storage::kReplicationTransferBytes);
    if (!streamed_override.ok()) co_return streamed_override.status();
    Check(streamed_override->records_.size() == 1 &&
              streamed_override->records_.front().value_.empty() &&
              streamed_override->records_.front().source_id_ != 0 &&
              streamed_override->records_.front().source_value_bytes_ ==
                  10 * kMiB,
          "large full-sync override was copied into the batch vector");
    const auto& streamed_record = streamed_override->records_.front();
    // Grouped sources are bounded sequential encoders, not seekable extents.
    // Read every byte, including a short final chunk, just like native FULL.
    constexpr std::size_t kChunkBytes = 3 * kMiB;
    for (std::uint64_t offset = 0; offset < 10 * kMiB;) {
      auto chunk = co_await storage_->ReadFullSyncValueChunk(
          kDiskBackedOverrideSession, partition_id, streamed_record.source_id_,
          offset, kChunkBytes);
      if (!chunk.ok()) co_return chunk.status();
      Check(chunk->size() ==
                    std::min<std::uint64_t>(kChunkBytes, 10 * kMiB - offset) &&
                chunk->find_first_not_of('z') == std::string::npos,
            "large full-sync override did not stream bounded chunks");
      offset += chunk->size();
    }
    storage_->AcknowledgePartitionFullSyncOverrides(
        kDiskBackedOverrideSession, partition_id, streamed_override->records_);
    storage_->EndPartitionReplication(kDiskBackedOverrideSession, partition_id);
    storage_->EndFullSyncSession(kDiskBackedOverrideSession);

    constexpr std::uint64_t kReplacementRaceSession = 305;
    const std::string race_first = "fullsync-race-a{materialize-race}";
    const std::string race_second = "fullsync-race-b{materialize-race}";
    const std::uint16_t race_partition = lavik::storage::RedisSlot(race_first);
    Check(lavik::storage::RedisSlot(race_second) == race_partition,
          "replacement race keys do not share a partition");
    auto race_session = storage_->BeginFullSyncSession(kReplacementRaceSession);
    if (!race_session.ok()) co_return race_session.status();
    auto race_start = storage_->BeginPartitionReplication(
        kReplacementRaceSession, race_partition);
    if (!race_start.ok()) co_return race_start.status();
    absl::Status race_db = storage_->BeginPartitionDbReplication(
        kReplacementRaceSession, race_partition, kDb);
    if (!race_db.ok()) co_return race_db;
    auto race_first_small = co_await storage_->Set(kDb, race_first, "a", {});
    if (!race_first_small.ok()) co_return race_first_small.status();
    auto race_second_small = co_await storage_->Set(kDb, race_second, "b", {});
    if (!race_second_small.ok()) co_return race_second_small.status();

    auto race_lock = co_await lavik::tx::CurrentTxShard().AcquireKey(
        kDb,
        lavik::tx::FingerprintOf(lavik::storage::ComputeDigest(race_first)),
        lavik::tx::LockMode::kExclusive);
    bool race_read_finished = false;
    absl::Status race_read_status = absl::UnknownError("not started");
    std::optional<PartitionFullSyncBatch> race_batch;
    auto read_racing_batch = [&]() -> bycorf::Task<absl::Status> {
      auto read = co_await storage_->ReadPartitionFullSyncOverrides(
          kReplacementRaceSession, race_partition, 16,
          lavik::storage::kReplicationTransferBytes);
      if (read.ok()) race_batch.emplace(std::move(*read));
      race_read_status = read.status();
      race_read_finished = true;
      co_return absl::OkStatus();
    };
    worker_->Spawn(read_racing_batch());
    for (unsigned spin = 0; spin < 32; ++spin) {
      co_await bycorf::Yield(*worker_);
    }
    Check(!race_read_finished,
          "replacement race reader did not wait on the first key");
    auto race_second_large = co_await storage_->Set(
        kDb, race_second, std::string(10 * kMiB, 'r'), {});
    if (!race_second_large.ok()) co_return race_second_large.status();
    race_lock.Reset();
    while (!race_read_finished) co_await bycorf::Yield(*worker_);
    if (!race_read_status.ok()) co_return race_read_status;
    Check(race_batch.has_value() && race_batch->records_.size() == 1 &&
              race_batch->records_.front().key_ == race_first &&
              race_batch->records_.front().source_id_ == 0,
          "replacement materialization retained a raced large-value pin in a "
          "non-exclusive batch");
    storage_->AcknowledgePartitionFullSyncOverrides(
        kReplacementRaceSession, race_partition, race_batch->records_);
    auto raced_large = co_await storage_->ReadPartitionFullSyncOverrides(
        kReplacementRaceSession, race_partition, 16,
        lavik::storage::kReplicationTransferBytes);
    if (!raced_large.ok()) co_return raced_large.status();
    Check(raced_large->records_.size() == 1 &&
              raced_large->records_.front().key_ == race_second &&
              raced_large->records_.front().source_id_ != 0 &&
              raced_large->records_.front().source_value_bytes_ == 10 * kMiB,
          "raced large replacement was not deferred to an exclusive batch");
    storage_->AcknowledgePartitionFullSyncOverrides(
        kReplacementRaceSession, race_partition, raced_large->records_);
    storage_->EndPartitionReplication(kReplacementRaceSession, race_partition);
    storage_->EndFullSyncSession(kReplacementRaceSession);

    constexpr std::uint64_t kEpochSession = 304;
    auto epoch_session = storage_->BeginFullSyncSession(kEpochSession);
    if (!epoch_session.ok()) co_return epoch_session.status();
    auto epoch_start =
        storage_->BeginPartitionReplication(kEpochSession, partition_id);
    if (!epoch_start.ok()) co_return epoch_start.status();
    absl::Status epoch_db =
        storage_->BeginPartitionDbReplication(kEpochSession, partition_id, kDb);
    if (!epoch_db.ok()) co_return epoch_db;
    absl::Status flushed = co_await storage_->FlushDbDetach(kDb);
    if (!flushed.ok()) co_return flushed;
    auto invalidated = co_await storage_->ReadPartitionFullSyncOverrides(
        kEpochSession, partition_id, 16);
    Check(!invalidated.ok(),
          "database epoch advance did not invalidate full sync");
    auto invalid_partition =
        storage_->BeginPartitionReplication(kEpochSession, partition_id);
    Check(!invalid_partition.ok() && invalid_partition.status().code() ==
                                         absl::StatusCode::kFailedPrecondition,
          "invalidated full sync accepted another partition");
    storage_->EndFullSyncSession(kEpochSession);
    co_return absl::OkStatus();
  }

  bycorf::Task<absl::Status> ExerciseEmptyFullSyncDbs() {
    constexpr std::uint64_t kSession = 901;
    absl::Status enabled =
        co_await storage_->EnableReplicationLog(kSession, 8 * kMiB);
    if (!enabled.ok()) co_return enabled;
    const std::string key = "empty-fullsync{skip-db}";
    const auto partition = lavik::storage::RedisSlot(key);
    auto session = storage_->BeginFullSyncSession(kSession);
    if (!session.ok()) co_return session.status();
    auto start = storage_->BeginPartitionReplication(kSession, partition, 1);
    if (!start.ok()) co_return start.status();
    Check(!storage_->CompletePartitionReplication(kSession, partition).ok(),
          "DB0 was completed before its empty check");
    auto skipped =
        storage_->TrySkipEmptyPartitionDbReplication(kSession, partition, 0);
    if (!skipped.ok()) co_return skipped.status();
    Check(*skipped, "empty DB required a baseline scan");
    // A write arriving after the synchronous skip must be delivered through
    // the publisher even though no snapshot or DB scan was ever opened.
    std::vector<std::string> after_skip_args{"SET", key, "after-skip"};
    absl::Status written =
        co_await ExecuteClientCommand(0, std::move(after_skip_args), "+OK\r\n");
    if (!written.ok()) co_return written;
    auto queued = storage_->PeekFullSyncPublishItems(kSession, 1);
    if (!queued.ok()) co_return queued.status();
    Check(queued->size() == 1 && queued->front().command_ != nullptr &&
              queued->front().command_->partition_id_ == partition,
          "write after empty DB skip escaped full-sync publication");
    storage_->AcknowledgeFullSyncPublishItem(kSession, queued->front().id_);
    absl::Status completed =
        storage_->CompletePartitionReplication(kSession, partition);
    if (!completed.ok()) co_return completed;
    storage_->EndFullSyncSession(kSession);

    // An admitted UNSTARTED write may not have a live key yet. It must hold
    // the empty fast path closed until a baseline scan can observe its result.
    constexpr std::uint64_t kAdmittedSession = 902;
    const std::string admitted_key = "empty-fullsync{admitted-db}";
    const auto admitted_partition = lavik::storage::RedisSlot(admitted_key);
    Check(admitted_partition != partition, "test partitions must differ");
    session = storage_->BeginFullSyncSession(kAdmittedSession);
    if (!session.ok()) co_return session.status();
    auto admission = co_await storage_->AcquireReplicationPublisherAdmission(
        128, lavik::storage::ReplicationPublisherTarget{
                 .partition_id_ = admitted_partition, .db_id_ = 0});
    if (!admission.ok()) co_return admission.status();
    start = storage_->BeginPartitionReplication(kAdmittedSession,
                                                admitted_partition, 1);
    if (!start.ok()) co_return start.status();
    skipped = storage_->TrySkipEmptyPartitionDbReplication(
        kAdmittedSession, admitted_partition, 0);
    if (!skipped.ok()) co_return skipped.status();
    Check(!*skipped, "empty fast path ignored an admitted write");
    Check(absl::IsUnavailable(storage_->BeginPartitionDbReplication(
              kAdmittedSession, admitted_partition, 0)),
          "baseline scan passed an outstanding admission");
    auto value = co_await storage_->Set(0, admitted_key, "before-scan", {});
    if (!value.ok()) co_return value.status();
    storage_->ReleaseReplicationPublisherAdmission(*admission, 128);
    absl::Status started = storage_->BeginPartitionDbReplication(
        kAdmittedSession, admitted_partition, 0);
    if (!started.ok()) co_return started;
    auto batch = co_await storage_->SnapshotPartition(
        kAdmittedSession, admitted_partition, 0, 0, 16);
    if (!batch.ok()) co_return batch.status();
    Check(batch->records_.size() == 1 &&
              batch->records_.front().key_ == admitted_key &&
              batch->records_.front().value_ == "before-scan",
          "baseline missed a write admitted before the empty check");
    storage_->AcknowledgePartitionSnapshotRecords(
        kAdmittedSession, admitted_partition, batch->records_);
    completed = storage_->CompletePartitionDbReplication(kAdmittedSession,
                                                         admitted_partition, 0);
    if (!completed.ok()) co_return completed;
    completed = storage_->CompletePartitionReplication(kAdmittedSession,
                                                       admitted_partition);
    if (!completed.ok()) co_return completed;
    storage_->EndFullSyncSession(kAdmittedSession);
    co_return co_await storage_->DisableReplicationLog();
  }

  bycorf::Task<absl::Status> ExercisePartitionHandoff() {
    constexpr std::uint64_t kSession = 404;
    constexpr std::uint8_t kDb = 4;
    // This case measures retained command payload/backpressure. Queue-pressure
    // writes keep values compact so their command bytes remain in the FIFO.
    const std::string key =
        std::string(8193, 'k') + "fullsync-handoff{ordered}";
    const std::uint16_t partition_id = lavik::storage::RedisSlot(key);

    auto fullsync_session = storage_->BeginFullSyncSession(kSession);
    if (!fullsync_session.ok()) co_return fullsync_session.status();
    auto start_result =
        storage_->BeginPartitionReplication(kSession, partition_id);
    if (!start_result.ok()) co_return start_result.status();
    absl::Status started_db =
        storage_->BeginPartitionDbReplication(kSession, partition_id, kDb);
    if (!started_db.ok()) co_return started_db;
    const PartitionReplicationStart start = *start_result;
    std::vector<std::string> before_args{"SET", key, "before-handoff"};
    absl::Status written =
        co_await ExecuteClientCommand(kDb, std::move(before_args), "+OK\r\n");
    if (!written.ok()) co_return written;
    auto replacement_result = co_await storage_->ReadPartitionFullSyncOverrides(
        kSession, partition_id, 16);
    if (!replacement_result.ok()) co_return replacement_result.status();
    PartitionFullSyncBatch replacement = std::move(*replacement_result);
    Check(replacement.records_.size() == 1 &&
              replacement.records_.front().mutation_sequence_ >
                  start.baseline_version_,
          "pre-handoff mutation was not captured as a replacement");
    const std::size_t replacement_credit =
        lavik::storage::kFullSyncReplacementMetadataBytes + key.size() * 2;
    Check(storage_->LocalReplicationLogInfo().fullsync_publish_queue_bytes_ >=
              replacement_credit,
          "pending replacement did not retain bounded queue credit");

    PartitionFullSyncBatch frozen = std::move(replacement);
    storage_->AcknowledgePartitionFullSyncOverrides(kSession, partition_id,
                                                    frozen.records_);
    Check(
        storage_->LocalReplicationLogInfo().fullsync_publish_queue_bytes_ == 0,
        "replacement ACK did not release queue credit");

    std::vector<std::string> after_args{"SET", key, "after-handoff"};
    written =
        co_await ExecuteClientCommand(kDb, std::move(after_args), "+OK\r\n");
    if (!written.ok()) co_return written;
    auto queued = storage_->PeekFullSyncPublishItems(kSession, 1);
    if (!queued.ok()) co_return queued.status();
    Check(queued->size() == 1 && queued->front().command_ != nullptr &&
              queued->front().command_->partition_id_ == partition_id,
          "covered key did not enter the full-sync publish queue");
    std::vector<std::string> batched_args{"SET", key, "batched-handoff"};
    written =
        co_await ExecuteClientCommand(kDb, std::move(batched_args), "+OK\r\n");
    if (!written.ok()) co_return written;
    auto batched = storage_->PeekFullSyncPublishItems(kSession, 2);
    if (!batched.ok()) co_return batched.status();
    Check(batched->size() == 2 && (*batched)[0].id_ == queued->front().id_ &&
              (*batched)[1].id_ == (*batched)[0].id_ + 1,
          "full-sync publish batch did not preserve FIFO item order");
    const auto first_id = (*batched)[0].id_;
    const auto second_id = (*batched)[1].id_;
    queued->clear();
    batched->clear();
    // Drain publisher ownership before measuring the memory held by FULL.
    // Client replies themselves need neither this fence nor a replica ACK.
    auto published = co_await storage_->FenceReplicationLog();
    if (!published.ok()) co_return published.status();
    storage_->AcknowledgeFullSyncPublishItem(kSession, first_id);
    auto batch_tail = storage_->PeekFullSyncPublishItems(kSession, 2);
    if (!batch_tail.ok()) co_return batch_tail.status();
    Check(batch_tail->size() == 1 && batch_tail->front().id_ == second_id,
          "full-sync publish ACK did not release exactly one FIFO item");
    batch_tail->clear();
    lavik::RefreshMemoryStats();
    const auto before_fullsync_ack = lavik::GetMemoryStats().used_bytes_;
    storage_->AcknowledgeFullSyncPublishItem(kSession, second_id);
    lavik::RefreshMemoryStats();
    Check(
        lavik::GetMemoryStats().used_bytes_ < before_fullsync_ack &&
            storage_->LocalReplicationLogInfo().fullsync_publish_queue_bytes_ ==
                0,
        "FULL ACK did not immediately release its payload memory");

    absl::Status queue_capacity =
        co_await storage_->SetReplicationPublishQueueCapacity(kMiB);
    if (!queue_capacity.ok()) co_return queue_capacity;
    constexpr std::size_t kCompactValueBytes =
        lavik::storage::kCollectionPromotionBytes - 1;
    for (unsigned i = 0; i < 32; ++i) {
      std::vector<std::string> args{"SET", key,
                                    std::string(kCompactValueBytes, 'q')};
      written = co_await ExecuteClientCommand(kDb, std::move(args), "+OK\r\n");
      if (!written.ok()) co_return written;
    }
    auto large_queued = storage_->PeekFullSyncPublishItems(kSession, 32);
    if (!large_queued.ok()) co_return large_queued.status();
    Check(large_queued->size() == 32,
          "compact commands did not enter full-sync queue");
    const auto queued_info = storage_->LocalReplicationLogInfo();
    Check(
        queued_info.fullsync_session_count_ == 1 &&
            queued_info.fullsync_publish_queue_bytes_ >=
                32 * kCompactValueBytes &&
            queued_info.fullsync_publish_queue_bytes_ <= kMiB &&
            queued_info.fullsync_publish_queue_capacity_bytes_ == kMiB,
        "full-sync queue occupancy metrics do not describe the active "
        "session: sessions=" +
            std::to_string(queued_info.fullsync_session_count_) + " bytes=" +
            std::to_string(queued_info.fullsync_publish_queue_bytes_) +
            " capacity=" +
            std::to_string(queued_info.fullsync_publish_queue_capacity_bytes_));
    // Exceed the remaining credit without depending on allocator rounding or
    // the number of retained copies of each compact command's payload.
    const std::size_t blocked_bytes =
        kMiB - queued_info.fullsync_publish_queue_bytes_ + 1;
    std::uint16_t unstarted_partition =
        static_cast<std::uint16_t>((partition_id + storage_->worker_count()) %
                                   lavik::storage::kLogicalStorageShards);
    if (unstarted_partition == partition_id) {
      unstarted_partition = static_cast<std::uint16_t>(
          (partition_id + 1) % lavik::storage::kLogicalStorageShards);
    }
    auto unrelated = co_await storage_->AcquireReplicationPublisherAdmission(
        blocked_bytes,
        lavik::storage::ReplicationPublisherTarget{
            .partition_id_ = unstarted_partition, .db_id_ = kDb});
    if (!unrelated.ok()) co_return unrelated.status();
    Check(unrelated->fullsync_session_ids_.empty() &&
              unrelated->fullsync_unstarted_guards_.size() == 1,
          "UNSTARTED partition reserved queue credit or lost its phase guard");
    storage_->ReleaseReplicationPublisherAdmission(*unrelated, blocked_bytes);

    bool admission_finished = false;
    absl::Status admission_status =
        absl::UnknownError("full-sync admission waiter did not run");
    auto wait_for_fullsync_admission = [&]() -> bycorf::Task<absl::Status> {
      auto admission = co_await storage_->AcquireReplicationPublisherAdmission(
          blocked_bytes, lavik::storage::ReplicationPublisherTarget{
                             .partition_id_ = partition_id, .db_id_ = kDb});
      if (!admission.ok()) {
        admission_status = admission.status();
      } else {
        storage_->ReleaseReplicationPublisherAdmission(*admission,
                                                       blocked_bytes);
        admission_status = absl::OkStatus();
      }
      admission_finished = true;
      co_return absl::OkStatus();
    };
    worker_->Spawn(wait_for_fullsync_admission());
    for (unsigned spin = 0; spin < 32; ++spin) {
      co_await bycorf::Yield(*worker_);
    }
    Check(!admission_finished,
          "full-sync queue capacity did not backpressure the next writer");
    for (const auto& item : *large_queued)
      storage_->AcknowledgeFullSyncPublishItem(kSession, item.id_);
    while (!admission_finished) co_await bycorf::Yield(*worker_);
    if (!admission_status.ok()) co_return admission_status;
    Check(storage_->LocalReplicationLogInfo().fullsync_backpressure_waits_ > 0,
          "full-sync queue backpressure wait was not observed");

    // Once an oversized request reaches the head of admission it must exclude
    // later small requests. Otherwise sustained small writes can keep the
    // queue nonempty and starve a large key forever.
    for (unsigned i = 0; i < 32; ++i) {
      std::vector<std::string> args{"SET", key,
                                    std::string(kCompactValueBytes, 'r')};
      written = co_await ExecuteClientCommand(kDb, std::move(args), "+OK\r\n");
      if (!written.ok()) co_return written;
    }
    auto refill = storage_->PeekFullSyncPublishItems(kSession, 32);
    if (!refill.ok()) co_return refill.status();
    Check(refill->size() == 32, "failed to refill full-sync publish queue");

    bool oversized_finished = false;
    bool small_finished = false;
    std::optional<lavik::storage::ReplicationPublisherAdmission>
        oversized_admission;
    std::optional<lavik::storage::ReplicationPublisherAdmission>
        small_admission;
    absl::Status oversized_status = absl::UnknownError("not started");
    absl::Status small_status = absl::UnknownError("not started");
    auto wait_oversized = [&]() -> bycorf::Task<absl::Status> {
      auto result = co_await storage_->AcquireReplicationPublisherAdmission(
          2 * kMiB, lavik::storage::ReplicationPublisherTarget{
                        .partition_id_ = partition_id, .db_id_ = kDb});
      if (result.ok()) oversized_admission = std::move(*result);
      oversized_status = result.status();
      oversized_finished = true;
      co_return absl::OkStatus();
    };
    auto wait_small = [&]() -> bycorf::Task<absl::Status> {
      auto result = co_await storage_->AcquireReplicationPublisherAdmission(
          1, lavik::storage::ReplicationPublisherTarget{
                 .partition_id_ = partition_id, .db_id_ = kDb});
      if (result.ok()) small_admission = std::move(*result);
      small_status = result.status();
      small_finished = true;
      co_return absl::OkStatus();
    };
    worker_->Spawn(wait_oversized());
    worker_->Spawn(wait_small());
    for (unsigned spin = 0; spin < 32; ++spin) {
      co_await bycorf::Yield(*worker_);
    }
    Check(!oversized_finished && !small_finished,
          "publisher waiters bypassed occupied queue capacity");
    for (const auto& item : *refill)
      storage_->AcknowledgeFullSyncPublishItem(kSession, item.id_);
    while (!oversized_finished) co_await bycorf::Yield(*worker_);
    if (!oversized_status.ok()) co_return oversized_status;
    Check(!small_finished,
          "small publisher admission bypassed an earlier oversized waiter");
    storage_->ReleaseReplicationPublisherAdmission(*oversized_admission,
                                                   2 * kMiB);
    while (!small_finished) co_await bycorf::Yield(*worker_);
    if (!small_status.ok()) co_return small_status;
    storage_->ReleaseReplicationPublisherAdmission(*small_admission, 1);

    absl::Status completed_db =
        storage_->CompletePartitionDbReplication(kSession, partition_id, kDb);
    if (!completed_db.ok()) co_return completed_db;

    // Active expiration has no client command admission. Fill the full-sync
    // queue after installing an expiring TAILING key: expiration must leave
    // its candidate pending instead of creating an uncredited replacement.
    const std::string expiring_key = "fullsync-expire{ordered}";
    std::vector<std::string> expiring_args{"SET", expiring_key, "alive", "PX",
                                           "100"};
    written =
        co_await ExecuteClientCommand(kDb, std::move(expiring_args), "+OK\r\n");
    if (!written.ok()) co_return written;
    auto expiring_command = storage_->PeekFullSyncPublishItems(kSession, 1);
    if (!expiring_command.ok()) co_return expiring_command.status();
    Check(expiring_command->size() == 1 &&
              expiring_command->front().command_ != nullptr,
          "expiring TAILING key did not enter the command FIFO");
    storage_->AcknowledgeFullSyncPublishItem(kSession,
                                             expiring_command->front().id_);

    for (unsigned i = 0; i < 32; ++i) {
      std::vector<std::string> args{"SET", key,
                                    std::string(kCompactValueBytes, 'e')};
      written = co_await ExecuteClientCommand(kDb, std::move(args), "+OK\r\n");
      if (!written.ok()) co_return written;
    }
    auto expiry_filler = storage_->PeekFullSyncPublishItems(kSession, 32);
    if (!expiry_filler.ok()) co_return expiry_filler.status();
    Check(expiry_filler->size() == 32,
          "failed to fill the full-sync queue for active expiration");
    const std::size_t full_queue_bytes =
        storage_->LocalReplicationLogInfo().fullsync_publish_queue_bytes_;
    Check(full_queue_bytes != 0,
          "active-expiration test did not occupy full-sync queue credit");
    queue_capacity =
        co_await storage_->SetReplicationPublishQueueCapacity(full_queue_bytes);
    if (!queue_capacity.ok()) co_return queue_capacity;

    absl::Status slept =
        co_await bycorf::SleepFor(*worker_, std::chrono::milliseconds(150));
    if (!slept.ok()) co_return slept;
    Check(!co_await storage_->Exists(kDb, expiring_key),
          "active-expiration test key did not become logically expired");
    slept = co_await bycorf::SleepFor(*worker_, std::chrono::milliseconds(50));
    if (!slept.ok()) co_return slept;
    absl::Status quiesced = co_await storage_->QuiesceExpiration();
    if (!quiesced.ok()) co_return quiesced;
    auto blocked_expiration = co_await storage_->ReadPartitionFullSyncOverrides(
        kSession, partition_id, 16);
    if (!blocked_expiration.ok()) co_return blocked_expiration.status();
    Check(
        blocked_expiration->records_.empty() &&
            storage_->LocalReplicationLogInfo().fullsync_publish_queue_bytes_ ==
                full_queue_bytes,
        "active expiration bypassed full-sync replacement admission");

    for (const auto& item : *expiry_filler)
      storage_->AcknowledgeFullSyncPublishItem(kSession, item.id_);
    storage_->ResumeExpiration();
    std::optional<lavik::storage::FullSyncPublishItem> expired_replacement;
    for (unsigned attempt = 0; attempt < 200; ++attempt) {
      auto batch = storage_->PeekFullSyncPublishItems(kSession, 1);
      if (!batch.ok()) co_return batch.status();
      if (!batch->empty()) {
        expired_replacement.emplace(batch->front());
        break;
      }
      slept =
          co_await bycorf::SleepFor(*worker_, std::chrono::milliseconds(10));
      if (!slept.ok()) co_return slept;
    }
    Check(expired_replacement.has_value() &&
              expired_replacement->record_.has_value() &&
              expired_replacement->record_->key_ == expiring_key &&
              expired_replacement->record_->kind_ ==
                  lavik::storage::SnapshotRecord::Kind::kDelete,
          "active expiration did not resume after full-sync credit was freed");
    storage_->AcknowledgeFullSyncPublishItem(kSession,
                                             expired_replacement->id_);
    queue_capacity =
        co_await storage_->SetReplicationPublishQueueCapacity(kMiB);
    if (!queue_capacity.ok()) co_return queue_capacity;
    // The later tests count log entries. A DEL for an expired key of an earlier
    // test must not appear among them.
    quiesced = co_await storage_->QuiesceExpiration();
    if (!quiesced.ok()) co_return quiesced;

    storage_->EndPartitionReplication(kSession, partition_id);
    storage_->EndFullSyncSession(kSession);

    constexpr std::uint64_t kPendingTxSession = 405;
    const std::string pending_key = "fullsync-handoff-tx{ordered}";
    const auto pending_digest = lavik::storage::ComputeDigest(pending_key);
    auto pending_session = storage_->BeginFullSyncSession(kPendingTxSession);
    if (!pending_session.ok()) co_return pending_session.status();
    auto pending_start =
        storage_->BeginPartitionReplication(kPendingTxSession, partition_id);
    if (!pending_start.ok()) co_return pending_start.status();
    absl::Status pending_db = storage_->BeginPartitionDbReplication(
        kPendingTxSession, partition_id, kDb);
    if (!pending_db.ok()) co_return pending_db;
    lavik::storage::TxShardWrites pending_tx;
    const std::uint64_t pending_txid = StorageEngine::AllocateWriteTxid();
    storage_->InitializeTxWrites(pending_txid, std::span(&pending_tx, 1));
    pending_tx.collect_undo_ = true;
    {
      auto key_lock = co_await lavik::tx::CurrentTxShard().AcquireKey(
          kDb, lavik::tx::FingerprintOf(pending_digest),
          lavik::tx::LockMode::kExclusive);
      auto staged = co_await storage_->SetLocked(
          kDb, pending_key, pending_digest, "10", {}, &pending_tx);
      if (!staged.ok()) co_return staged.status();
      key_lock.Reset();
    }
    absl::Status pending_completed = storage_->CompletePartitionDbReplication(
        kPendingTxSession, partition_id, kDb);
    if (!pending_completed.ok()) co_return pending_completed;
    {
      auto key_lock = co_await lavik::tx::CurrentTxShard().AcquireKey(
          kDb, lavik::tx::FingerprintOf(pending_digest),
          lavik::tx::LockMode::kExclusive);
      auto finished = co_await storage_->FinishTxLocal(pending_tx);
      if (!finished.ok()) co_return finished;
    }
    auto late_commit_result = co_await storage_->ReadPartitionFullSyncOverrides(
        kPendingTxSession, partition_id, 16);
    if (!late_commit_result.ok()) co_return late_commit_result.status();
    Check(late_commit_result->records_.empty(),
          "TAILING transaction escaped the ordered publish FIFO");
    std::vector<std::string> increment_args{"INCR", pending_key};
    written = co_await ExecuteClientCommand(kDb, std::move(increment_args),
                                            ":11\r\n");
    if (!written.ok()) co_return written;
    auto ordered = storage_->PeekFullSyncPublishItems(kPendingTxSession, 2);
    if (!ordered.ok()) co_return ordered.status();
    Check(ordered->size() == 2 && (*ordered)[0].record_.has_value() &&
              (*ordered)[0].command_ == nullptr &&
              (*ordered)[1].command_ != nullptr &&
              (*ordered)[0].id_ + 1 == (*ordered)[1].id_,
          "transaction after-image was overtaken by a later command");
    auto after_image = co_await storage_->MaterializeFullSyncPublishRecord(
        kPendingTxSession, partition_id, *(*ordered)[0].record_);
    if (!after_image.ok()) co_return after_image.status();
    Check(after_image->value_ == "11" &&
              after_image->mutation_sequence_ ==
                  (*ordered)[1].command_->partition_sequence_,
          "ordered transaction after-image did not materialize latest state");
    storage_->AcknowledgeFullSyncPublishItem(kPendingTxSession,
                                             (*ordered)[0].id_);
    storage_->AcknowledgeFullSyncPublishItem(kPendingTxSession,
                                             (*ordered)[1].id_);
    storage_->EndPartitionReplication(kPendingTxSession, partition_id);
    storage_->EndFullSyncSession(kPendingTxSession);
    absl::Status pending_discarded =
        co_await storage_->DiscardTxUndoLocal(pending_tx.txid_);
    if (!pending_discarded.ok()) co_return pending_discarded;
    std::vector<lavik::storage::TxShardWrites*> pending_shards{&pending_tx};
    absl::Status pending_durable = co_await storage_->CommitTxWrites(
        pending_tx.txid_, std::move(pending_shards));
    if (!pending_durable.ok()) co_return pending_durable;
    co_return absl::OkStatus();
  }

  bycorf::Task<absl::Status> ExerciseHardBacklogCap() {
    // With backpressure explicitly disabled, the backlog is a hard reconnect
    // window. Filling it revokes lagging coverage and evicts only complete
    // events; the sender then observes a floor gap and forces whole-group full
    // sync.
    absl::Status status =
        co_await storage_->SetReplicationBacklogBackpressure(false);
    if (!status.ok()) co_return status;
    status = co_await storage_->EnableReplicationLog(17, 8 * kMiB);
    if (!status.ok()) co_return status;
    status = storage_->RetainReplicationLog(77, 1);
    if (!status.ok()) co_return status;
    RepeatedByteSource pinned_payload(7 * kMiB, 'P');
    auto pinned_first =
        co_await storage_->AppendReplicationLog(ReplicationLogAppend{
            .kind_ = ReplicationEventKind::kMutation,
            .partition_id_ = 9,
            .partition_sequence_ = 1,
            .payload_ = {},
            .payload_source_ = &pinned_payload,
        });
    if (!pinned_first.ok()) co_return pinned_first.status();
    auto pinned_second =
        co_await storage_->AppendReplicationLog(ReplicationLogAppend{
            .kind_ = ReplicationEventKind::kMutation,
            .partition_id_ = 9,
            .partition_sequence_ = 2,
            .payload_ = {},
            .payload_source_ = &pinned_payload,
        });
    if (!pinned_second.ok()) co_return pinned_second.status();
    const auto pinned_info = storage_->LocalReplicationLogInfo();
    Check(pinned_info.retained_cursor_count_ == 0 &&
              pinned_info.coverage_revocations_ == 1,
          "hard-cap eviction did not revoke the lagging coverage claim");
    Check(pinned_info.floor_lsn_ == 2,
          "hard-cap eviction did not retain a complete newest event");
    auto disconnected_append =
        co_await storage_->AppendReplicationLog(ReplicationLogAppend{
            .kind_ = ReplicationEventKind::kMutation,
            .partition_id_ = 9,
            .partition_sequence_ = 3,
            .payload_ = {},
            .payload_source_ = &pinned_payload,
        });
    if (!disconnected_append.ok()) co_return disconnected_append.status();
    status = co_await storage_->DisableReplicationLog();
    if (!status.ok()) co_return status;

    // A larger reconnect window follows the same rule: the first publication
    // that needs the ninth block revokes the stale claim and retains the
    // newest eight complete events.
    status = co_await storage_->EnableReplicationLog(20, 8 * 8 * kMiB);
    if (!status.ok()) co_return status;
    status = storage_->RetainReplicationLog(79, 1);
    if (!status.ok()) co_return status;
    for (std::uint64_t lsn = 1; lsn <= 8; ++lsn) {
      auto appended =
          co_await storage_->AppendReplicationLog(ReplicationLogAppend{
              .kind_ = ReplicationEventKind::kMutation,
              .partition_id_ = 9,
              .partition_sequence_ = lsn,
              .payload_ = {},
              .payload_source_ = &pinned_payload,
          });
      if (!appended.ok()) co_return appended.status();
    }
    auto reconnect_append =
        co_await storage_->AppendReplicationLog(ReplicationLogAppend{
            .kind_ = ReplicationEventKind::kMutation,
            .partition_id_ = 9,
            .partition_sequence_ = 9,
            .payload_ = {},
            .payload_source_ = &pinned_payload,
        });
    if (!reconnect_append.ok()) co_return reconnect_append.status();
    const auto reconnect_info = storage_->LocalReplicationLogInfo();
    Check(reconnect_info.floor_lsn_ == 2 &&
              reconnect_info.retained_cursor_count_ == 0,
          "hard-cap eviction did not revoke the large-window claim");
    auto reconnect_cursor = co_await storage_->ReadReplicationLog(
        ReplicationLogCursor{.lsn_ = 2}, kMiB, 1);
    if (!reconnect_cursor.ok()) co_return reconnect_cursor.status();
    status = co_await storage_->DisableReplicationLog();
    if (!status.ok()) co_return status;

    // Runtime growth preserves the retained reconnect suffix after hard-cap
    // eviction; it never resurrects the revoked coverage claim.
    status = co_await storage_->EnableReplicationLog(18, 8 * kMiB);
    if (!status.ok()) co_return status;
    status = storage_->RetainReplicationLog(78, 1);
    if (!status.ok()) co_return status;
    for (std::uint64_t sequence = 1; sequence <= 2; ++sequence) {
      auto appended =
          co_await storage_->AppendReplicationLog(ReplicationLogAppend{
              .kind_ = ReplicationEventKind::kMutation,
              .partition_id_ = 9,
              .partition_sequence_ = sequence,
              .payload_ = {},
              .payload_source_ = &pinned_payload,
          });
      if (!appended.ok()) co_return appended.status();
    }
    status = co_await storage_->SetReplicationLogCapacity(2 * 8 * kMiB);
    if (!status.ok()) co_return status;
    Check(storage_->LocalReplicationLogInfo().floor_lsn_ == 2 &&
              storage_->LocalReplicationLogInfo().retained_cursor_count_ == 0,
          "backlog growth resurrected evicted coverage");
    status = co_await storage_->DisableReplicationLog();
    if (!status.ok()) co_return status;
    co_return co_await storage_->SetReplicationBacklogBackpressure(true);
  }

  bycorf::Task<absl::Status> ExerciseBacklogBackpressurePolicy() {
    absl::Status status = co_await storage_->EnableReplicationLog(21, 8 * kMiB);
    if (!status.ok()) co_return status;
    status = storage_->RetainReplicationLog(80, 1);
    if (!status.ok()) co_return status;

    RepeatedByteSource payload(7 * kMiB, 'B');
    auto first = co_await storage_->AppendReplicationLog(ReplicationLogAppend{
        .kind_ = ReplicationEventKind::kMutation,
        .partition_id_ = 9,
        .partition_sequence_ = 1,
        .payload_ = {},
        .payload_source_ = &payload,
    });
    if (!first.ok()) co_return first.status();

    bool append_finished = false;
    absl::Status append_status =
        absl::UnknownError("backpressured append did not run");
    auto append = [&](std::uint64_t sequence) -> bycorf::Task<absl::Status> {
      auto result =
          co_await storage_->AppendReplicationLog(ReplicationLogAppend{
              .kind_ = ReplicationEventKind::kMutation,
              .partition_id_ = 9,
              .partition_sequence_ = sequence,
              .payload_ = {},
              .payload_source_ = &payload,
          });
      append_status = result.ok() ? absl::OkStatus() : result.status();
      append_finished = true;
      co_return absl::OkStatus();
    };

    status = storage_->RetainReplicationLog(81, 2);
    if (!status.ok()) co_return status;
    worker_->Spawn(append(2));
    co_await bycorf::Yield(*worker_);
    Check(!append_finished &&
              storage_->LocalReplicationLogInfo().capacity_backpressured_,
          "default backlog policy did not wait for replica ACK");
    Check(storage_->ReplicationRetentionBlocksPublication(80) &&
              !storage_->ReplicationRetentionBlocksPublication(81),
          "capacity pressure was attributed to a caught-up consumer");
    auto readable =
        co_await storage_->ReadReplicationLog({.lsn_ = 1}, 8 * kMiB, 1);
    Check(readable.ok() && !readable->frames_.empty(),
          "consumer could not read committed history behind blocked publisher");
    storage_->ReleaseReplicationLogRetention(81);
    status = storage_->RetainReplicationLog(80, 2);
    if (!status.ok()) co_return status;
    while (!append_finished) co_await bycorf::Yield(*worker_);
    if (!append_status.ok()) co_return append_status;

    append_finished = false;
    append_status = absl::UnknownError("policy-change append did not run");
    worker_->Spawn(append(3));
    co_await bycorf::Yield(*worker_);
    Check(!append_finished &&
              storage_->LocalReplicationLogInfo().capacity_backpressured_,
          "second append did not enter backlog backpressure");
    status = co_await storage_->SetReplicationBacklogBackpressure(false);
    if (!status.ok()) co_return status;
    while (!append_finished) co_await bycorf::Yield(*worker_);
    if (!append_status.ok()) co_return append_status;

    const auto info = storage_->LocalReplicationLogInfo();
    Check(info.backpressure_waits_ >= 2 && info.coverage_revocations_ == 1 &&
              info.retained_cursor_count_ == 0,
          "runtime policy change did not wake and revoke lagging coverage");
    status = co_await storage_->DisableReplicationLog();
    if (!status.ok()) co_return status;
    co_return co_await storage_->SetReplicationBacklogBackpressure(true);
  }

  bycorf::Task<absl::Status> ExerciseInFlightBacklogShrink() {
    constexpr std::uint64_t kEpoch = 902;
    absl::Status status =
        co_await storage_->EnableReplicationLog(kEpoch, 3 * 8 * kMiB);
    if (!status.ok()) co_return status;
    status = storage_->RetainReplicationLog(kEpoch, 1);
    if (!status.ok()) co_return status;
    PausedFragmentSource source(*worker_);
    bool append_done = false;
    absl::StatusOr<std::uint64_t> append_result =
        absl::UnknownError("in-flight shrink append did not run");
    auto append = [&]() -> bycorf::Task<absl::Status> {
      append_result = co_await storage_->AppendReplicationLog(
          ReplicationLogAppend{.partition_id_ = 9,
                               .partition_sequence_ = 1,
                               .payload_ = {},
                               .payload_source_ = &source});
      append_done = true;
      co_return absl::OkStatus();
    };
    worker_->Spawn(append());
    Check(co_await WaitForCondition(
              [&] { return source.second_read_started_ || append_done; }),
          "fragmented append did not reach its second source read");
    Check(source.second_read_started_ && !append_done &&
              storage_->LocalReplicationLogInfo().block_count_ == 2,
          "in-flight shrink fixture did not hold an emitted first fragment");
    status = co_await storage_->SetReplicationLogCapacity(8 * kMiB);
    Check(status.ok(), "backlog shrink could not run during source read");
    const auto shrunk = storage_->LocalReplicationLogInfo();
    Check(shrunk.state_ == ReplicationLogState::kActive &&
              shrunk.log_epoch_ == kEpoch && shrunk.tail_lsn_ == 0 &&
              shrunk.capacity_bytes_ == 8 * kMiB && shrunk.block_count_ == 2,
          "runtime shrink trimmed the current event's first fragment");
    source.released_ = true;
    Check(co_await WaitForCondition([&] { return append_done; }),
          "in-flight event waited for backlog growth after shrink");
    Check(append_result.ok() && *append_result == 1,
          "in-flight shrink failed a previously fitting append");
    const auto complete = storage_->LocalReplicationLogInfo();
    Check(complete.state_ == ReplicationLogState::kActive &&
              complete.log_epoch_ == kEpoch && complete.tail_lsn_ == 1 &&
              complete.capacity_bytes_ == 8 * kMiB &&
              complete.block_count_ == 3,
          "in-flight event did not retain all three fragments after shrink");
    ReplicationLogCursor cursor;
    std::uint64_t bytes = 0;
    unsigned fragments = 0;
    do {
      auto batch = co_await storage_->ReadReplicationLog(cursor, kMiB, 1);
      if (!batch.ok()) co_return batch.status();
      Check(batch->frames_.size() == 1,
            "in-flight shrink lost a retained fragment");
      const auto& frame = batch->frames_.front();
      Check(frame.header_.lsn_ == 1 &&
                frame.header_.fragment_index_ == fragments &&
                std::all_of(frame.payload_.begin(), frame.payload_.end(),
                            [](char byte) { return byte == 'F'; }),
            "in-flight shrink corrupted fragment order or payload");
      bytes += frame.payload_.size();
      ++fragments;
      cursor = batch->next_;
    } while (cursor.lsn_ == 1);
    Check(fragments == 3 && bytes == source.size(),
          "in-flight shrink truncated the complete event");
    status = storage_->RetainReplicationLog(kEpoch, 2);
    if (!status.ok()) co_return status;
    Check(storage_->LocalReplicationLogInfo().block_count_ <= 1 &&
              storage_->LocalReplicationLogInfo().floor_lsn_ == 2,
          "ACK retained the oversized in-flight event after shrink");
    auto next = co_await storage_->AppendReplicationLog(ReplicationLogAppend{
        .partition_id_ = 9,
        .partition_sequence_ = 2,
        .payload_ = "next",
        .payload_source_ = nullptr,
    });
    if (!next.ok()) co_return next.status();
    const auto reclaimed = storage_->LocalReplicationLogInfo();
    Check(*next == 2 && reclaimed.state_ == ReplicationLogState::kActive &&
              reclaimed.log_epoch_ == kEpoch && reclaimed.block_count_ == 1 &&
              reclaimed.floor_lsn_ == 2,
          "in-flight event allowance survived into a subsequent append");
    storage_->ReleaseReplicationLogRetention(kEpoch);
    co_return co_await storage_->DisableReplicationLog();
  }

  bycorf::Task<absl::Status> ExerciseBackpressuredPublisherReplacement() {
    constexpr std::uint64_t kOldEpoch = 903;
    constexpr std::uint64_t kNewEpoch = 904;
    constexpr std::uint64_t kPin = 90;
    absl::Status status =
        co_await storage_->EnableReplicationLog(kOldEpoch, 8 * kMiB);
    if (!status.ok()) co_return status;
    status = storage_->RetainReplicationLog(kPin, 1);
    if (!status.ok()) co_return status;
    std::vector<std::string> set_args{"SET", "replacement-old",
                                      std::string(9 * kMiB, 'O')};
    status = co_await ExecuteClientCommand(0, std::move(set_args), "+OK\r\n");
    if (!status.ok()) co_return status;
    status = co_await WaitForReplicationTail(1);
    if (!status.ok()) co_return status;
    Check(storage_->LocalReplicationLogInfo().capacity_backpressured_,
          "replacement fixture did not retain the oversized old event");
    status = co_await storage_->DisableReplicationLog();
    Check(status.ok(), "could not disable the backpressured publisher");

    // Replacing a history with pinned excess blocks must release its state
    // without invalidating or consuming the new history's publications.
    status = co_await storage_->EnableReplicationLog(kNewEpoch, 8 * kMiB);
    Check(status.ok(), "could not enable replacement replication history");
    auto admission =
        co_await storage_->AcquireReplicationPublisherAdmission(128);
    Check(admission.ok(), "replacement publisher admission failed");
    Check(storage_->TryEnqueueReplicationCommand(
              lavik::storage::ReplicationCommandAppend{
                  .partition_id_ = 9,
                  .partition_sequence_ = 1,
                  .args_ = {"SET", "replacement-new", "value"},
              }),
          "replacement command was not enqueued");
    storage_->ReleaseReplicationPublisherAdmission(*admission, 128);
    const auto queued = storage_->LocalReplicationLogInfo();
    Check(queued.log_epoch_ == kNewEpoch && queued.tail_lsn_ == 0 &&
              queued.publish_queue_bytes_ != 0,
          "replacement fixture resumed the publisher before enqueue");
    auto decoded = co_await ReadSinglePublishedCommand(1);
    const auto published = storage_->LocalReplicationLogInfo();
    Check(published.state_ == ReplicationLogState::kActive &&
              published.log_epoch_ == kNewEpoch && published.tail_lsn_ == 1,
          "old publisher resumed into or invalidated replacement history");
    Check(decoded.ok() &&
              decoded->args_ ==
                  std::vector<std::string>({"SET", "replacement-new", "value"}),
          "replacement history published the old event or lost the new one");
    co_return co_await storage_->DisableReplicationLog();
  }

  bycorf::Task<absl::Status> ExercisePendingTransactionReplacement() {
    auto status = co_await storage_->EnableReplicationLog(906, 8 * kMiB);
    if (!status.ok()) co_return status;
    auto admission =
        co_await storage_->AcquireReplicationPublisherAdmission(128);
    if (!admission.ok()) co_return admission.status();
    auto transaction =
        std::make_shared<lavik::storage::ReplicationTransaction>();
    transaction->id_ = 906;
    transaction->participants_ = {worker_->id()};
    transaction->payload_flow_ = worker_->id();
    transaction->envelope_metadata_ = EncodeTestTransactionEnvelope(
        transaction->id_, transaction->payload_flow_,
        transaction->participants_);
    transaction->command_args_ = {"SET", "replacement-pending", "old"};
    const auto transaction_bytes =
        lavik::storage::ReplicationTransactionAllocationBytes(
            transaction->participants_.capacity(),
            std::span<const std::string>(&transaction->envelope_metadata_, 1),
            transaction->command_args_);
    Check(transaction_bytes.has_value(),
          "pending replacement transaction size overflowed");
    transaction->retained_charge_.Account(lavik::CurrentMemoryAccountingShard(),
                                          *transaction_bytes);
    Check(storage_->TryEnqueueReplicationTransaction(transaction),
          "pending replacement transaction was not enqueued");
    storage_->ReleaseReplicationPublisherAdmission(*admission, 128);
    co_await bycorf::Yield(*worker_);
    Check(storage_->LocalReplicationLogInfo().tail_lsn_ == 0,
          "unresolved transaction unexpectedly published");

    // The publisher has popped the transaction and is awaiting resolution.
    // Replacing its epoch must release this wait even if the old foreground
    // operation never resolves, then ignore a later invalidation resolution.
    status = co_await storage_->DisableReplicationLog();
    if (!status.ok()) co_return status;
    status = co_await storage_->EnableReplicationLog(907, 8 * kMiB);
    if (!status.ok()) co_return status;
    admission = co_await storage_->AcquireReplicationPublisherAdmission(128);
    if (!admission.ok()) co_return admission.status();
    Check(storage_->TryEnqueueReplicationCommand(
              lavik::storage::ReplicationCommandAppend{
                  .partition_id_ = 9,
                  .partition_sequence_ = 1,
                  .args_ = {"SET", "replacement-resolved", "new"},
              }),
          "new epoch command was not enqueued after pending transaction");
    storage_->ReleaseReplicationPublisherAdmission(*admission, 128);
    status = co_await WaitForReplicationTail(1);
    if (!status.ok()) co_return status;
    transaction->resolution_.store(
        lavik::storage::ReplicationTransactionResolution::kInvalidate,
        std::memory_order_release);
    co_await bycorf::Yield(*worker_);
    const auto info = storage_->LocalReplicationLogInfo();
    Check(info.state_ == ReplicationLogState::kActive &&
              info.log_epoch_ == 907 && info.tail_lsn_ == 1 &&
              info.publish_queue_bytes_ == 0,
          "old transaction invalidated or consumed the replacement history");
    co_return co_await storage_->DisableReplicationLog();
  }

  bycorf::Task<absl::Status> ExerciseFlushControlBarriers() {
    auto flush_victim = co_await storage_->Set(2, "flush-victim", "gone", {});
    auto flush_survivor =
        co_await storage_->Set(3, "flush-survivor", "kept", {});
    if (!flush_victim.ok()) co_return flush_victim.status();
    if (!flush_survivor.ok()) co_return flush_survivor.status();
    absl::Status status = co_await storage_->EnableReplicationLog(21, 8 * kMiB);
    if (!status.ok()) co_return status;
    std::vector<std::string> flush_args{"FLUSHDB"};
    status = co_await ExecuteClientCommand(2, std::move(flush_args), "+OK\r\n");
    if (!status.ok()) co_return status;
    status = co_await WaitForReplicationTail(1);
    if (!status.ok()) co_return status;
    Check(!co_await storage_->Exists(2, "flush-victim") &&
              co_await storage_->Exists(3, "flush-survivor"),
          "source FLUSHDB affected the wrong database");
    auto flush_batch = co_await storage_->ReadReplicationLog({}, kMiB, 1);
    if (!flush_batch.ok()) co_return flush_batch.status();
    Check(flush_batch->frames_.size() == 1 && flush_batch->at_tail_ &&
              flush_batch->frames_.front().header_.kind_ ==
                  ReplicationEventKind::kControl,
          "FLUSHDB did not produce one control frame");
    auto flush_command =
        lavik::DecodeReplicationCommand(flush_batch->frames_.front().payload_);
    if (!flush_command.ok()) co_return flush_command.status();
    Check(flush_command->db_id_ == 2 && flush_command->args_.size() == 3 &&
              flush_command->args_[0] == "FLUSHDB" &&
              flush_command->args_[1] != "0" &&
              flush_command->args_[2] == std::to_string(storage_->DbEpoch(2)),
          "FLUSHDB barrier did not carry its installed database epoch");
    status = co_await storage_->DisableReplicationLog();
    if (!status.ok()) co_return status;

    auto replica_victim =
        co_await storage_->Set(2, "replica-flush-victim", "gone", {});
    if (!replica_victim.ok()) co_return replica_victim.status();
    flush_command->args_[2] = std::to_string(storage_->DbEpoch(2) + 1);
    status = co_await lavik::ApplyReplicatedCommand(*flush_command,
                                                    lavik::kReplayTimeMs);
    if (!status.ok()) co_return status;
    Check(!co_await storage_->Exists(2, "replica-flush-victim") &&
              co_await storage_->Exists(3, "flush-survivor"),
          "replica FLUSHDB barrier affected the wrong database");

    for (const std::uint8_t db_id :
         {std::uint8_t{0}, std::uint8_t{3}, std::uint8_t{15}}) {
      auto seeded = co_await storage_->Set(
          db_id, "flushall-victim-" + std::to_string(db_id), "gone", {});
      if (!seeded.ok()) co_return seeded.status();
    }
    status = co_await storage_->EnableReplicationLog(26, 8 * kMiB);
    if (!status.ok()) co_return status;
    status = co_await ExecuteClientCommand(0, {"FLUSHALL"}, "+OK\r\n");
    if (!status.ok()) co_return status;
    status = co_await WaitForReplicationTail(1);
    if (!status.ok()) co_return status;
    auto flushall_batch = co_await storage_->ReadReplicationLog({}, kMiB, 1);
    if (!flushall_batch.ok()) co_return flushall_batch.status();
    Check(flushall_batch->frames_.size() == 1 && flushall_batch->at_tail_ &&
              flushall_batch->frames_.front().header_.kind_ ==
                  ReplicationEventKind::kControl,
          "FLUSHALL did not produce one control frame");
    auto flushall_command = lavik::DecodeReplicationCommand(
        flushall_batch->frames_.front().payload_);
    if (!flushall_command.ok()) co_return flushall_command.status();
    Check(flushall_command->db_id_ == 0 &&
              flushall_command->args_.size() ==
                  2 + lavik::storage::kLogicalDatabaseCount &&
              flushall_command->args_[0] == "FLUSHALL" &&
              flushall_command->args_[1] != "0",
          "FLUSHALL barrier did not carry one complete epoch vector");
    for (std::uint8_t db_id = 0; db_id < lavik::storage::kLogicalDatabaseCount;
         ++db_id) {
      Check(flushall_command->args_[2 + db_id] ==
                std::to_string(storage_->DbEpoch(db_id)),
            "FLUSHALL barrier epoch vector changed");
    }
    status = co_await storage_->DisableReplicationLog();
    if (!status.ok()) co_return status;

    for (const std::uint8_t db_id :
         {std::uint8_t{0}, std::uint8_t{3}, std::uint8_t{15}}) {
      auto seeded = co_await storage_->Set(
          db_id, "replica-flushall-victim-" + std::to_string(db_id), "gone",
          {});
      if (!seeded.ok()) co_return seeded.status();
    }
    for (std::uint8_t db_id = 0; db_id < lavik::storage::kLogicalDatabaseCount;
         ++db_id) {
      flushall_command->args_[2 + db_id] =
          std::to_string(storage_->DbEpoch(db_id) + 1);
    }
    status = co_await lavik::ApplyReplicatedCommand(*flushall_command,
                                                    lavik::kReplayTimeMs);
    if (!status.ok()) co_return status;
    for (const std::uint8_t db_id :
         {std::uint8_t{0}, std::uint8_t{3}, std::uint8_t{15}}) {
      Check(!co_await storage_->Exists(
                db_id, "replica-flushall-victim-" + std::to_string(db_id)),
            "replica FLUSHALL left one database visible");
    }
    co_return absl::OkStatus();
  }

  void CheckOrderingAdmission() {
    // Snapshot handoff closes every worker's transaction admission word while
    // retaining the count that was already admitted on that worker.
    Check(lavik::TryBeginSnapshotTransaction(),
          "open snapshot transaction gate rejected an operation");
    Check(lavik::SnapshotTransactionsActive(),
          "snapshot transaction gate lost its local active count");
    Check(lavik::CloseSnapshotTransactionGate(),
          "snapshot transaction gate did not close");
    Check(!lavik::TryBeginSnapshotTransaction(),
          "closed snapshot transaction gate admitted an operation");
    Check(!lavik::CloseSnapshotTransactionGate(),
          "snapshot transaction gate allowed two cut owners");
    lavik::EndSnapshotTransaction();
    Check(!lavik::SnapshotTransactionsActive(),
          "snapshot transaction gate did not drain");
    lavik::OpenSnapshotTransactionGate();
    Check(lavik::TryBeginSnapshotTransaction(),
          "reopened snapshot transaction gate rejected an operation");
    lavik::EndSnapshotTransaction();
    Check(lavik::TryBeginReplicationTransactionOrder(),
          "replication transaction order did not admit first owner");
    Check(!lavik::TryBeginReplicationTransactionOrder(),
          "replication transaction order admitted two owners");
    lavik::EndReplicationTransactionOrder();
    Check(lavik::TryBeginReplicationTransactionOrder(),
          "replication transaction order did not reopen");
    lavik::EndReplicationTransactionOrder();

    // Dynamic gate admission: with one worker every key view resolves to a
    // single shard, so flagged kinds skip the gate while unknown, malformed,
    // and view-incomplete kinds stay conservative. Multi-shard outcomes are
    // covered by CommandTableTest.RequestSpansMultipleShardsDecision and the
    // multikey e2e gate regression.
    auto admission_request = [](lavik::CommandArgs args) {
      lavik::CommandRequest built;
      built.spec_ = lavik::FindCommand(args.front());
      built.kind_ = built.spec_ != nullptr ? built.spec_->kind_
                                           : lavik::CommandKind::kUnknown;
      built.args_ = std::move(args);
      return built;
    };
    Check(lavik::RequestSpansMultipleShards(admission_request({"nope"})),
          "unknown command skipped the replication order gate");
    Check(lavik::RequestSpansMultipleShards(admission_request({"del"})),
          "malformed DEL skipped the replication order gate");
    Check(lavik::RequestSpansMultipleShards(
              admission_request({"sort", "a", "store", "b"})),
          "SORT STORE skipped the replication order gate");
    Check(lavik::RequestSpansMultipleShards(
              admission_request({"zunionstore", "out", "2", "a", "b"})),
          "ZUNIONSTORE skipped the replication order gate");
    Check(lavik::RequestSpansMultipleShards(
              admission_request({"function", "flush"})),
          "FUNCTION skipped the replication order gate");
    Check(!lavik::RequestSpansMultipleShards(
              admission_request({"del", "a", "b"})),
          "single-shard DEL still took the replication order gate");
    Check(!lavik::RequestSpansMultipleShards(
              admission_request({"mset", "a", "1", "b", "2"})),
          "single-shard MSET still took the replication order gate");
  }

  bycorf::Task<absl::Status> ExercisePublisherTransactionAdmission() {
    absl::Status status;
    lavik::RefreshMemoryStats();
    const std::uint64_t retained_before_publisher =
        lavik::GetMemoryStats().used_bytes_;
    status = co_await storage_->EnableReplicationLog(3, 8 * kMiB);
    if (!status.ok()) co_return status;
    lavik::RefreshMemoryStats();
    const std::uint64_t publisher_capacity =
        storage_->LocalReplicationLogInfo().publish_queue_capacity_bytes_;
    Check(lavik::GetMemoryStats().used_bytes_ >=
              retained_before_publisher + publisher_capacity + 8 * kMiB,
          "replication log did not hold publisher staging plus one standby "
          "backlog block");

    status = co_await ExerciseTransactionGuardAdmission();
    if (!status.ok()) co_return status;
    status = co_await ExerciseBitOpPayloadAdmission();
    if (!status.ok()) co_return status;
    co_return absl::OkStatus();
  }

  bycorf::Task<absl::Status> ExerciseNewWriteMemoryAdmission() {
    absl::Status status;
    // Continuation may exceed the soft budget only after a write has entered.
    // An already exhausted steady-state budget still rejects a new SET before
    // it changes either primary data or replication history.
    std::vector<std::string> admission_args{"SET", "new-write-oom",
                                            std::string(kMiB, 'M')};
    lavik::RefreshMemoryStats();
    const std::uint64_t used = lavik::GetMemoryStats().used_bytes_;
    if (used > std::numeric_limits<std::uint64_t>::max() - 128 * 1024) {
      co_return absl::ResourceExhaustedError(
          "cannot construct initial-write admission test limit");
    }
    status = lavik::InitMemoryLimit(used + 128 * 1024, 1);
    if (!status.ok()) co_return status;
    status = co_await ExecuteClientCommand(
        0, std::move(admission_args),
        "-OOM command not allowed when used memory > 'maxmemory'.\r\n");
    if (!status.ok()) co_return status;
    Check(!co_await storage_->Exists(0, "new-write-oom"),
          "rejected new write still mutated storage");
    status = lavik::InitMemoryLimit(1024 * kMiB, 1);
    if (!status.ok()) co_return status;
    co_return absl::OkStatus();
  }

  bycorf::Task<absl::Status> ExerciseAdmissionAndOrdering() {
    absl::Status status = co_await ExerciseFullSyncOverrides();
    if (!status.ok()) co_return status;

    status = co_await ExerciseOrderedPublisherIntents();
    if (!status.ok()) co_return status;

    CheckOrderingAdmission();
    status = co_await ExercisePublisherTransactionAdmission();
    if (!status.ok()) co_return status;
    status = co_await ExerciseNewWriteMemoryAdmission();
    if (!status.ok()) co_return status;

    status = co_await ExercisePartitionHandoff();
    if (!status.ok()) co_return status;
    co_return absl::OkStatus();
  }

  bycorf::Task<absl::Status> ExerciseOrderedPublisherIntents() {
    using lavik::storage::ReplicationPublisherWaiter;
    auto status = co_await storage_->EnableReplicationLog(908, 8 * kMiB);
    if (!status.ok()) co_return status;
    status = co_await storage_->SetReplicationPublishQueueCapacity(kMiB);
    if (!status.ok()) co_return status;
    auto older_id = lavik::storage::NextReplicationPublisherPriority();
    auto younger_id = lavik::storage::NextReplicationPublisherPriority();
    if (!older_id.ok()) co_return older_id.status();
    if (!younger_id.ok()) co_return younger_id.status();
    ReplicationPublisherWaiter older{.priority_ = *older_id};
    ReplicationPublisherWaiter younger{.priority_ = *younger_id};

    // Delivery order can differ between workers. The younger request arrives
    // here first and must relinquish its tentative grant after another worker
    // refuses it; its persistent intent must still rank behind the older ID.
    auto younger_grant =
        storage_->TryAcquireReplicationPublisherAdmission(younger, kMiB);
    Check(younger_grant.ok() && younger_grant->has_value(),
          "uncontended younger intent did not receive capacity");
    auto older_grant =
        storage_->TryAcquireReplicationPublisherAdmission(older, kMiB);
    Check(older_grant.ok() && !older_grant->has_value(),
          "older intent bypassed an outstanding tentative grant");
    storage_->ReleaseReplicationPublisherAdmission(**younger_grant, kMiB);
    younger_grant =
        storage_->TryAcquireReplicationPublisherAdmission(younger, kMiB);
    Check(younger_grant.ok() && !younger_grant->has_value(),
          "retrying younger intent barged ahead of the stable older ID");
    older_grant =
        storage_->TryAcquireReplicationPublisherAdmission(older, kMiB);
    Check(older_grant.ok() && older_grant->has_value(),
          "older intent could not proceed after partial grant rollback");
    storage_->FinishReplicationPublisherAdmission(older);

    bool ready = false;
    absl::Status ready_status = absl::UnknownError("intent wait did not run");
    auto wait_younger = [&]() -> bycorf::Task<absl::Status> {
      ready_status =
          co_await storage_->WaitReplicationPublisherAdmission(younger, kMiB);
      ready = true;
      co_return absl::OkStatus();
    };
    worker_->Spawn(wait_younger());
    co_await bycorf::Yield(*worker_);
    Check(!ready, "younger intent ignored an admitted command's capacity");
    storage_->ReleaseReplicationPublisherAdmission(**older_grant, kMiB);
    Check(co_await WaitForCondition([&] { return ready; }),
          "returned capacity did not wake the next intent without a write");
    if (!ready_status.ok()) co_return ready_status;
    younger_grant =
        storage_->TryAcquireReplicationPublisherAdmission(younger, kMiB);
    Check(younger_grant.ok() && younger_grant->has_value(),
          "awakened intent lost its place across a retry");
    storage_->FinishReplicationPublisherAdmission(younger);

    auto cancelled_id = lavik::storage::NextReplicationPublisherPriority();
    if (!cancelled_id.ok()) co_return cancelled_id.status();
    ReplicationPublisherWaiter cancelled{.priority_ = *cancelled_id};
    auto blocked =
        storage_->TryAcquireReplicationPublisherAdmission(cancelled, kMiB);
    Check(blocked.ok() && !blocked->has_value(),
          "cancellation fixture did not fill publisher capacity");
    ready = false;
    auto wait_cancelled = [&]() -> bycorf::Task<absl::Status> {
      ready_status =
          co_await storage_->WaitReplicationPublisherAdmission(cancelled, kMiB);
      ready = true;
      co_return absl::OkStatus();
    };
    worker_->Spawn(wait_cancelled());
    co_await bycorf::Yield(*worker_);
    Check(!ready, "cancelled fixture never waited on capacity");
    storage_->FinishReplicationPublisherAdmission(cancelled);
    Check(co_await WaitForCondition([&] { return ready; }) &&
              absl::IsCancelled(ready_status),
          "removed intent remained asleep on an unchanged capacity signal");
    storage_->ReleaseReplicationPublisherAdmission(**younger_grant, kMiB);

    auto invalid = storage_->TryAcquireReplicationPublisherAdmission(
        cancelled, 1,
        lavik::storage::ReplicationPublisherTarget{.partition_id_ = 0,
                                                   .db_id_ = 255});
    Check(!invalid.ok() && absl::IsInvalidArgument(invalid.status()) &&
              !cancelled.queued_,
          "failed publisher request stranded an ordered intent");

    // No FULL session is present. Hold the entire live publisher budget
    // across the deadline so only the live-log gate can delay retirement.
    constexpr std::uint8_t kDb = 2;
    const std::string key = "live-admission-expiry";
    const auto before = storage_->LocalSize(kDb);
    status = co_await storage_->QuiesceExpiration();
    if (!status.ok()) co_return status;
    std::vector<std::string> args{"SET", key, "v", "PX", "20"};
    status = co_await ExecuteClientCommand(kDb, std::move(args), "+OK\r\n");
    if (!status.ok()) co_return status;
    auto held = co_await storage_->AcquireReplicationPublisherAdmission(kMiB);
    if (!held.ok()) co_return held.status();
    status = co_await bycorf::SleepFor(*worker_, std::chrono::milliseconds(50));
    if (!status.ok()) co_return status;
    storage_->ResumeExpiration();
    // EXISTS queues this key immediately. Give maintenance several cycles
    // to try admission without relying on the partition scan cursor.
    Check(!co_await storage_->Exists(kDb, key),
          "live admission test key did not expire");
    status =
        co_await bycorf::SleepFor(*worker_, std::chrono::milliseconds(100));
    if (!status.ok()) co_return status;
    Check(storage_->LocalSize(kDb) == before + 1 &&
              storage_->LocalReplicationLogInfo().tail_lsn_ == 1,
          "expiration bypassed live publisher admission");
    storage_->ReleaseReplicationPublisherAdmission(*held, kMiB);
    status = co_await WaitForReplicationTail(2);
    if (!status.ok()) co_return status;
    auto batch = co_await storage_->ReadReplicationLog({.lsn_ = 2}, kMiB, 1);
    if (!batch.ok()) co_return batch.status();
    Check(storage_->LocalSize(kDb) == before && batch->frames_.size() == 1 &&
              batch->at_tail_,
          "expiration failed to retire exactly once after admission resumed");
    auto del = lavik::DecodeReplicationCommand(batch->frames_.front().payload_);
    if (!del.ok()) co_return del.status();
    Check(del->db_id_ == kDb &&
              del->args_ == std::vector<std::string>({"DEL", key}),
          "expiration published the wrong deletion");
    status = co_await storage_->DisableReplicationLog();
    if (!status.ok()) co_return status;
    status = co_await storage_->SetReplicationPublishQueueCapacity(16 * kMiB);
    if (!status.ok()) co_return status;
    std::cout << "Publisher stable priority, rollback, wakeup and cancellation "
                 "PASS\n";
    co_return absl::OkStatus();
  }

  bycorf::Task<absl::Status> ExerciseReplicationContinuationDebt() {
    struct RestoreMemoryLimit {
      ~RestoreMemoryLimit() { (void)lavik::InitMemoryLimit(1024 * kMiB, 1); }
    } restore;
    for (bool cancel_consumer : {false, true}) {
      const std::uint64_t epoch = cancel_consumer ? 905 : 904;
      // Repayment is required even when the borrowed event is below the
      // configured reconnect window. The quota is a ceiling, not a reason to
      // retain memory borrowed from other workloads indefinitely.
      const std::size_t quota_blocks = cancel_consumer ? 1 : 8;
      auto status = co_await storage_->EnableReplicationLog(
          epoch, (cancel_consumer ? 3 : quota_blocks) * 8 * kMiB);
      if (!status.ok()) co_return status;
      lavik::RefreshMemoryStats();
      const auto before_admission = lavik::GetMemoryStats().used_bytes_;
      auto admission =
          co_await storage_->AcquireReplicationPublisherAdmission(128);
      if (!admission.ok()) co_return admission.status();
      lavik::RefreshMemoryStats();
      Check(lavik::GetMemoryStats().used_bytes_ < before_admission + kMiB,
            "publisher admission preallocated a complete large event");
      if (cancel_consumer) {
        // A quota reduction after admission cannot strand the complete event.
        status = co_await storage_->SetReplicationLogCapacity(8 * kMiB);
        if (!status.ok()) co_return status;
      }
      status = storage_->RetainReplicationLog(epoch, 1);
      if (!status.ok()) co_return status;
      status = LimitRetainedHeadroom();
      if (!status.ok()) co_return status;
      lavik::RefreshMemoryStats();
      const auto before_publication = lavik::GetMemoryStats().used_bytes_;
      std::vector<std::string> args{"SET", "continued-event",
                                    std::string(17 * kMiB, 'G')};
      auto owner = std::make_shared<lavik::RetainedMemoryCharge>();
      owner->Account(lavik::CurrentMemoryAccountingShard(),
                     *lavik::storage::ReplicationCommandStagingBytes(args));
      Check(storage_->TryEnqueueReplicationCommand({
                .partition_id_ = 9,
                .partition_sequence_ = 1,
                .retained_owner_ = std::move(owner),
                .args_ = std::move(args),
            }),
            "admitted continuation could not enqueue its canonical payload");
      storage_->ReleaseReplicationPublisherAdmission(*admission, 128);
      status = co_await WaitForReplicationTail(1);
      if (!status.ok()) co_return status;
      lavik::RefreshMemoryStats();
      const auto pinned_bytes = lavik::GetMemoryStats().used_bytes_;
      const auto pinned = storage_->LocalReplicationLogInfo();
      // Between the two measurements, background work can free the list of the
      // old records of a replaced collection, which has more than 512 KiB here.
      Check(pinned.state_ == ReplicationLogState::kActive &&
                pinned.log_epoch_ == epoch && pinned.block_count_ == 3 &&
                pinned_bytes >= before_publication + 15 * kMiB &&
                !lavik::TryReserveMemory(1).has_value(),
            "continuation failed to publish or account its borrowed blocks");
      auto body = co_await ReadSinglePublishedCommand(3);
      if (!body.ok()) co_return body.status();
      Check(body->args_ ==
                std::vector<std::string>(
                    {"SET", "continued-event", std::string(17 * kMiB, 'G')}),
            "borrowed blocks lost part of the complete canonical event");

      bool next_admitted = false;
      absl::Status next_status = absl::UnknownError("next writer did not run");
      auto next_writer = [&]() -> bycorf::Task<absl::Status> {
        auto next = co_await storage_->AcquireReplicationPublisherAdmission(1);
        next_status = next.status();
        if (next.ok()) storage_->ReleaseReplicationPublisherAdmission(*next, 1);
        next_admitted = true;
        co_return absl::OkStatus();
      };
      worker_->Spawn(next_writer());
      co_await bycorf::Yield(*worker_);
      Check(!next_admitted,
            "borrowed memory allowed another publisher admission");
      if (cancel_consumer) {
        storage_->ReleaseReplicationLogRetention(epoch);
      } else {
        status = storage_->RetainReplicationLog(epoch, 2);
        if (!status.ok()) co_return status;
      }
      lavik::RefreshMemoryStats();
      const auto reclaimed = storage_->LocalReplicationLogInfo();
      Check(
          reclaimed.state_ == ReplicationLogState::kActive &&
              reclaimed.log_epoch_ == epoch && reclaimed.tail_lsn_ == 1 &&
              reclaimed.block_count_ <= quota_blocks &&
              lavik::GetMemoryStats().used_bytes_ + 16 * kMiB <= pinned_bytes,
          "safe continuation blocks retained physical memory or reset history");
      Check(
          co_await WaitForCondition([&] { return next_admitted; }),
          "ACK/cancellation failed to reopen admission without another write");
      if (!next_status.ok()) co_return next_status;
      storage_->ReleaseReplicationLogRetention(epoch);
      status = co_await storage_->DisableReplicationLog();
      if (!status.ok()) co_return status;
      status = lavik::InitMemoryLimit(1024 * kMiB, 1);
      if (!status.ok()) co_return status;
    }
    std::cout
        << "Replication continuation debt repaid by ACK/cancellation PASS\n";
    co_return absl::OkStatus();
  }

  bycorf::Task<absl::Status> ExerciseBacklogStorage() {
    // The raw API still admits its physical pool. Large representable events
    // must reach that budget check, without allocating a GiB in this test.
    auto status = LimitRetainedHeadroom();
    if (!status.ok()) co_return status;
    lavik::RefreshMemoryStats();
    const auto before_large = lavik::GetMemoryStats().used_bytes_;
    const auto original_history = storage_->LocalReplicationLogInfo();
    constexpr std::size_t max_fragmented_bytes =
        (std::uint64_t{std::numeric_limits<std::uint32_t>::max()} + 1) *
        (lavik::storage::kStorageBlockBytes -
         sizeof(lavik::storage::ReplicationFrameHeader));
    for (auto [size, expected] :
         {std::pair{1024 * kMiB + 1, absl::StatusCode::kResourceExhausted},
          std::pair{max_fragmented_bytes, absl::StatusCode::kResourceExhausted},
          std::pair{max_fragmented_bytes + 1, absl::StatusCode::kOutOfRange}}) {
      RepeatedByteSource source(size, 'L');
      auto appended =
          co_await storage_->AppendReplicationLog({.partition_id_ = 3,
                                                   .partition_sequence_ = 1,
                                                   .payload_ = {},
                                                   .payload_source_ = &source});
      lavik::RefreshMemoryStats();
      const auto history = storage_->LocalReplicationLogInfo();
      Check(
          !appended.ok() && appended.status().code() == expected &&
              !source.read_ && history.state_ == ReplicationLogState::kActive &&
              history.log_epoch_ == original_history.log_epoch_ &&
              history.tail_lsn_ == original_history.tail_lsn_ &&
              lavik::GetMemoryStats().used_bytes_ == before_large,
          "large raw append bypassed admission or changed history/accounting");
    }
    status = lavik::InitMemoryLimit(1024 * kMiB, 1);
    if (!status.ok()) co_return status;
    const auto before_oversized = storage_->LocalReplicationLogInfo();
    RepeatedByteSource too_large(9 * kMiB, 'x');
    auto oversized =
        co_await storage_->AppendReplicationLog(ReplicationLogAppend{
            .partition_id_ = 3,
            .partition_sequence_ = 1,
            .payload_ = {},
            .payload_source_ = &too_large,
        });
    Check(oversized.ok() &&
              storage_->LocalReplicationLogInfo().state_ ==
                  ReplicationLogState::kActive &&
              storage_->LocalReplicationLogInfo().tail_lsn_ ==
                  before_oversized.tail_lsn_ + 1,
          "soft backlog target rejected an event with admitted memory");
    auto after_oversized =
        co_await storage_->AppendReplicationLog(ReplicationLogAppend{
            .partition_id_ = 3,
            .partition_sequence_ = 2,
            .payload_ = "next",
            .payload_source_ = nullptr,
        });
    if (!after_oversized.ok()) co_return after_oversized.status();
    Check(*after_oversized == before_oversized.tail_lsn_ + 2,
          "a large event changed subsequent event LSN ordering");
    status = co_await storage_->SetReplicationLogCapacity(2 * 8 * kMiB);
    if (!status.ok()) co_return status;
    Check(
        storage_->LocalReplicationLogInfo().state_ ==
                ReplicationLogState::kActive &&
            storage_->LocalReplicationLogInfo().capacity_bytes_ == 2 * 8 * kMiB,
        "runtime backlog growth changed history state or lost capacity");
    auto primary_write =
        co_await storage_->Set(0, "primary-survives", "ok", {});
    if (!primary_write.ok()) co_return primary_write.status();
    auto primary_length =
        co_await storage_->StringLength(0, "primary-survives");
    if (!primary_length.ok()) co_return primary_length.status();
    Check(*primary_length == 2,
          "replication backlog failure affected primary storage");
    status = co_await storage_->DisableReplicationLog();
    if (!status.ok()) co_return status;

    status = co_await storage_->EnableReplicationLog(4, 3 * 8 * kMiB);
    if (!status.ok()) co_return status;
    std::vector<std::string> overflow_args;
    overflow_args.emplace_back("SET");
    overflow_args.emplace_back("publisher-overflow");
    overflow_args.emplace_back(17 * kMiB, 'Q');
    status =
        co_await ExecuteClientCommand(0, std::move(overflow_args), "+OK\r\n");
    if (!status.ok()) co_return status;
    status = co_await WaitForReplicationTail(1);
    if (!status.ok()) co_return status;
    Check(storage_->LocalReplicationLogInfo().state_ ==
              ReplicationLogState::kActive,
          "oversized publisher staging invalidated the replication flow");
    auto overflow_length =
        co_await storage_->StringLength(0, "publisher-overflow");
    if (!overflow_length.ok()) co_return overflow_length.status();
    Check(*overflow_length == 17 * kMiB,
          "oversized publisher staging lost the primary write");
    status = co_await storage_->DisableReplicationLog();
    if (!status.ok()) co_return status;

    status = co_await storage_->EnableReplicationLog(15, 3 * 8 * kMiB);
    if (!status.ok()) co_return status;
    RepeatedByteSource resize_large(9 * kMiB, 'M');
    auto resize_large_lsn =
        co_await storage_->AppendReplicationLog(ReplicationLogAppend{
            .kind_ = ReplicationEventKind::kMutation,
            .partition_id_ = 5,
            .partition_sequence_ = 1,
            .payload_ = {},
            .payload_source_ = &resize_large,
        });
    if (!resize_large_lsn.ok()) co_return resize_large_lsn.status();
    auto resize_survivor =
        co_await storage_->AppendReplicationLog(ReplicationLogAppend{
            .kind_ = ReplicationEventKind::kMutation,
            .partition_id_ = 5,
            .partition_sequence_ = 2,
            .payload_ = "survivor",
            .payload_source_ = nullptr,
        });
    if (!resize_survivor.ok()) co_return resize_survivor.status();
    Check(storage_->LocalReplicationLogInfo().block_count_ == 3,
          "fragmented resize fixture did not span three blocks");
    status = co_await storage_->SetReplicationLogCapacity(8 * kMiB);
    if (!status.ok()) co_return status;
    const auto fragmented_shrink = storage_->LocalReplicationLogInfo();
    Check(fragmented_shrink.block_count_ == 1 &&
              fragmented_shrink.floor_lsn_ == *resize_survivor,
          "runtime shrink retained a trailing fragmented-event block");
    auto fragmented_evicted = co_await storage_->ReadReplicationLog(
        ReplicationLogCursor{.lsn_ = *resize_large_lsn}, kMiB, 1);
    Check(!fragmented_evicted.ok() && fragmented_evicted.status().code() ==
                                          absl::StatusCode::kOutOfRange,
          "fragmented event remained partially resumable after shrink");
    auto surviving_batch = co_await storage_->ReadReplicationLog(
        ReplicationLogCursor{.lsn_ = *resize_survivor}, kMiB, 1);
    Check(surviving_batch.ok() && surviving_batch->frames_.size() == 1 &&
              surviving_batch->frames_.front().payload_ == "survivor",
          "runtime shrink removed the event after a fragmented eviction");
    status = co_await storage_->DisableReplicationLog();
    if (!status.ok()) co_return status;

    status = co_await storage_->EnableReplicationLog(16, 3 * 8 * kMiB);
    if (!status.ok()) co_return status;
    std::string resize_payload(kMiB, 'r');
    for (std::uint64_t sequence = 1; sequence <= 18; ++sequence) {
      auto appended =
          co_await storage_->AppendReplicationLog(ReplicationLogAppend{
              .kind_ = ReplicationEventKind::kMutation,
              .partition_id_ = 6,
              .partition_sequence_ = sequence,
              .payload_ = resize_payload,
              .payload_source_ = nullptr,
          });
      if (!appended.ok()) co_return appended.status();
    }
    const auto before_resize = storage_->LocalReplicationLogInfo();
    Check(before_resize.capacity_bytes_ == 3 * 8 * kMiB &&
              before_resize.block_count_ == 3,
          "replication backlog did not fill the configured blocks");
    status = co_await storage_->SetReplicationLogCapacity(8 * kMiB);
    if (!status.ok()) co_return status;
    const auto after_shrink = storage_->LocalReplicationLogInfo();
    Check(after_shrink.capacity_bytes_ == 8 * kMiB &&
              after_shrink.block_count_ == 1 &&
              after_shrink.floor_lsn_ > before_resize.floor_lsn_,
          "runtime backlog shrink did not evict sealed history");
    auto evicted_cursor = co_await storage_->ReadReplicationLog(
        ReplicationLogCursor{.lsn_ = before_resize.floor_lsn_}, kMiB, 1);
    Check(!evicted_cursor.ok() &&
              evicted_cursor.status().code() == absl::StatusCode::kOutOfRange,
          "runtime backlog shrink left an evicted cursor resumable");
    status = co_await storage_->SetReplicationLogCapacity(3 * 8 * kMiB);
    if (!status.ok()) co_return status;
    const auto after_growth = storage_->LocalReplicationLogInfo();
    Check(after_growth.capacity_bytes_ == 3 * 8 * kMiB &&
              after_growth.block_count_ == after_shrink.block_count_ &&
              after_growth.floor_lsn_ == after_shrink.floor_lsn_,
          "runtime backlog growth allocated blocks or rewrote history");
    status = co_await storage_->SetReplicationLogCapacity(kMiB);
    Check(!status.ok() && storage_->LocalReplicationLogInfo().capacity_bytes_ ==
                              3 * 8 * kMiB,
          "invalid runtime backlog size changed the active capacity");
    status = co_await storage_->DisableReplicationLog();
    if (!status.ok()) co_return status;

    status = co_await storage_->EnableReplicationLog(17, 3 * 8 * kMiB);
    if (!status.ok()) co_return status;
    std::string payload(kMiB, 'a');
    for (std::uint64_t sequence = 1; sequence <= 12; ++sequence) {
      std::fill(payload.begin(), payload.end(),
                static_cast<char>('a' + sequence - 1));
      auto appended =
          co_await storage_->AppendReplicationLog(ReplicationLogAppend{
              .kind_ = ReplicationEventKind::kMutation,
              .partition_id_ = 7,
              .partition_sequence_ = sequence,
              .payload_ = payload,
              .payload_source_ = nullptr,
          });
      if (!appended.ok()) co_return appended.status();
      Check(*appended == sequence, "unexpected replication LSN");
    }

    ReplicationLogCursor cursor{};
    std::uint64_t expected_lsn = 1;
    while (true) {
      auto batch = co_await storage_->ReadReplicationLog(cursor, 600 * 1024, 2);
      if (!batch.ok()) co_return batch.status();
      for (const auto& frame : batch->frames_) {
        Check(frame.header_.lsn_ == expected_lsn,
              "replication read returned an unexpected LSN");
        Check(frame.header_.fragment_index_ == 0,
              "small event was unexpectedly fragmented");
        Check(frame.payload_.size() == kMiB,
              "replication payload length changed");
        Check(
            frame.payload_.front() == static_cast<char>('a' + expected_lsn - 1),
            "replication payload content changed");
        ++expected_lsn;
      }
      cursor = batch->next_;
      if (batch->at_tail_) break;
    }
    Check(expected_lsn == 13, "replication read did not reach the tail");

    status = co_await storage_->TrimReplicationLog(8);
    if (!status.ok()) co_return status;
    const auto after_trim = storage_->LocalReplicationLogInfo();
    Check(after_trim.floor_lsn_ == 8,
          "trim did not advance the replication floor");
    auto below_floor = co_await storage_->ReadReplicationLog(
        ReplicationLogCursor{.lsn_ = 1}, kMiB, 1);
    Check(!below_floor.ok() &&
              below_floor.status().code() == absl::StatusCode::kOutOfRange,
          "cursor below floor did not require a full synchronization");

    RepeatedByteSource large(9 * kMiB, 'L');
    auto large_lsn =
        co_await storage_->AppendReplicationLog(ReplicationLogAppend{
            .kind_ = ReplicationEventKind::kMutation,
            .partition_id_ = 9,
            .partition_sequence_ = 13,
            .payload_ = {},
            .payload_source_ = &large,
        });
    if (!large_lsn.ok()) co_return large_lsn.status();
    Check(*large_lsn == 13, "large event received an unexpected LSN");

    cursor = {.lsn_ = 13};
    std::size_t large_bytes = 0;
    std::uint32_t expected_fragment = 0;
    while (true) {
      auto batch = co_await storage_->ReadReplicationLog(cursor, kMiB, 1);
      if (!batch.ok()) co_return batch.status();
      Check(batch->frames_.size() == 1,
            "bounded large-event read returned the wrong frame count");
      const auto& frame = batch->frames_.front();
      Check(frame.header_.lsn_ == 13 &&
                frame.header_.fragment_index_ == expected_fragment,
            "large event fragment cursor is discontinuous");
      Check(!frame.payload_.empty() && frame.payload_.front() == 'L' &&
                frame.payload_.back() == 'L',
            "large event fragment payload changed");
      large_bytes += frame.payload_.size();
      ++expected_fragment;
      cursor = batch->next_;
      if (batch->at_tail_) break;
    }
    Check(large_bytes == large.size() && expected_fragment == 2,
          "large event was not reconstructed from two fragments");
    auto bad_cursor = co_await storage_->ReadReplicationLog(
        ReplicationLogCursor{.lsn_ = 13, .fragment_index_ = 99}, kMiB, 1);
    Check(
        !bad_cursor.ok() &&
            bad_cursor.status().code() == absl::StatusCode::kInvalidArgument &&
            storage_->LocalReplicationLogInfo().state_ ==
                ReplicationLogState::kActive,
        "one invalid replica cursor poisoned the shared backlog");

    auto next = co_await storage_->AppendReplicationLog(ReplicationLogAppend{
        .kind_ = ReplicationEventKind::kControl,
        .partition_id_ = 9,
        .partition_sequence_ = 14,
        .payload_ = "control",
        .payload_source_ = nullptr,
    });
    if (!next.ok()) co_return next.status();
    Check(*next == 14, "capacity eviction changed the next LSN");
    status = co_await storage_->TrimReplicationLog(14);
    if (!status.ok()) co_return status;
    Check(storage_->LocalReplicationLogInfo().floor_lsn_ == 14,
          "fragmented-event trim left a partial logical event");

    status = co_await storage_->DisableReplicationLog();
    if (!status.ok()) co_return status;
    Check(storage_->LocalReplicationLogInfo().state_ ==
                  ReplicationLogState::kDisabled &&
              storage_->LocalReplicationLogInfo().block_count_ == 0,
          "disable did not reclaim the replication log");

    status = co_await ExerciseBacklogBackpressurePolicy();
    if (!status.ok()) co_return status;

    status = co_await ExerciseHardBacklogCap();
    if (!status.ok()) co_return status;

    status = co_await ExerciseCanonicalTransactionGrowth();
    if (!status.ok()) co_return status;
    status = co_await ExerciseEvalCaptureContinuation();
    if (!status.ok()) co_return status;
    status = co_await ExerciseExecCaptureContinuation();
    if (!status.ok()) co_return status;
    status = co_await ExerciseInFlightBacklogShrink();
    if (!status.ok()) co_return status;
    std::cout << "In-flight backlog shrink PASS\n";
    status = co_await ExerciseBackpressuredPublisherReplacement();
    if (!status.ok()) co_return status;
    std::cout << "Backpressured publisher replacement PASS\n";
    status = co_await ExercisePendingTransactionReplacement();
    if (!status.ok()) co_return status;
    status = co_await ExerciseReplicationContinuationDebt();
    if (!status.ok()) co_return status;
    co_return absl::OkStatus();
  }

  // Rotating a List with one element changes nothing. A pop and a push would
  // remove the key on the replica, and its TTL with it.
  bycorf::Task<absl::Status> ExerciseRotationOfSingleElement() {
    constexpr std::uint8_t kDb = 4;
    const std::string key = "journal-rotation";
    const std::string script =
        "return redis.call('LMOVE', KEYS[1], KEYS[1], 'RIGHT', 'LEFT')";
    std::vector<std::vector<std::string>> rotations;
    rotations.push_back({"LMOVE", key, key, "RIGHT", "LEFT"});
    rotations.push_back({"RPOPLPUSH", key, key});
    rotations.push_back({"EVAL", script, "1", key});

    std::vector<std::string> push{"RPUSH", key, "x"};
    auto status = co_await ExecuteClientCommand(kDb, std::move(push), ":1\r\n");
    if (!status.ok()) co_return status;
    std::vector<std::string> expire{"PEXPIRE", key, "600000"};
    status = co_await ExecuteClientCommand(kDb, std::move(expire), ":1\r\n");
    if (!status.ok()) co_return status;
    status = co_await storage_->EnableReplicationLog(39, 8 * kMiB);
    if (!status.ok()) co_return status;
    for (auto& rotation : rotations) {
      status = co_await ExecuteClientCommand(kDb, std::move(rotation),
                                             "$1\r\nx\r\n");
      if (!status.ok()) co_return status;
    }
    std::vector<std::string> next{"PERSIST", key};
    status = co_await ExecuteClientCommand(kDb, next, ":1\r\n");
    if (!status.ok()) co_return status;
    auto command = co_await ReadSinglePublishedCommand(1);
    if (!command.ok()) co_return command.status();
    Check(command->args_ == next, "rotation of one element was published");
    co_return co_await storage_->DisableReplicationLog();
  }

  bycorf::Task<absl::Status> ExerciseCanonicalArgumentsWithoutCapture() {
    auto status = co_await storage_->DisableReplicationLog();
    if (!status.ok()) co_return status;
    constexpr std::uint64_t kExpireAt = 4'102'444'800'000ULL;
    const std::string deadline = std::to_string(kExpireAt);
    for (const bool journal : {false, true}) {
      const std::string key = journal ? "canonical-on" : "canonical-off";
      const std::string stream = key + "-stream";
      // GCC 13 cannot reliably lower nonliteral initializer-list arguments
      // inside co_await. Keep each argument vector alive in this frame.
      std::vector<std::string> set_args{"SET", key, "value"};
      status = co_await ExecuteClientCommand(0, std::move(set_args), "+OK\r\n");
      if (!status.ok()) co_return status;
      if (journal) {
        status = co_await storage_->EnableReplicationLog(37, 4 * 8 * kMiB);
        if (!status.ok()) co_return status;
      }

      // These standalone requests have no EXEC/Lua capture. Their canonical
      // arguments must still reach an active journal, while the same writes
      // must also work when neither journal nor capture consumes arguments.
      std::vector<std::string> getex_args{"GETEX", key, "PXAT", deadline};
      status = co_await ExecuteClientCommand(0, std::move(getex_args),
                                             "$5\r\nvalue\r\n");
      if (!status.ok()) co_return status;
      std::vector<std::string> expire_args{"PEXPIRETIME", key};
      status = co_await ExecuteClientCommand(0, std::move(expire_args),
                                             ":" + deadline + "\r\n");
      if (!status.ok()) co_return status;
      std::vector<std::string> xadd_args{"XADD", stream, "1-*", "field",
                                         "value"};
      status = co_await ExecuteClientCommand(0, std::move(xadd_args),
                                             "$3\r\n1-0\r\n");
      if (!status.ok()) co_return status;
      std::vector<std::string> xlen_args{"XLEN", stream};
      status = co_await ExecuteClientCommand(0, std::move(xlen_args), ":1\r\n");
      if (!status.ok()) co_return status;
      if (journal) {
        status = co_await WaitForReplicationTail(2);
        if (!status.ok()) co_return status;
        const std::vector<std::vector<std::string>> expected{
            {"PEXPIREAT", key, deadline},
            {"XADD", stream, "1-0", "field", "value"}};
        ReplicationLogCursor cursor;
        for (std::size_t i = 0; i < expected.size(); ++i) {
          auto batch = co_await storage_->ReadReplicationLog(cursor, kMiB, 1);
          if (!batch.ok()) co_return batch.status();
          Check(batch->frames_.size() == 1,
                "standalone canonical command was not published");
          auto decoded =
              lavik::DecodeReplicationCommand(batch->frames_.front().payload_);
          if (!decoded.ok()) co_return decoded.status();
          const auto body = ReplicationTransactionBody(std::move(*decoded));
          // XADD creates its key, so a DEL precedes it.
          Check(ReplicatedEffectAt(body, i) == expected[i] &&
                    (i == 0 || ReplicatedEffectAt(body, 0) ==
                                   std::vector<std::string>({"DEL", stream})),
                "standalone journal lost canonical arguments without capture");
          cursor = batch->next_;
        }
      }
    }
    co_return co_await storage_->DisableReplicationLog();
  }

  bycorf::Task<absl::Status> ExercisePublishedStringCommands() {
    // Earlier independent cases leave large values and transaction versions
    // on the same 256 MiB device, and their intentional OOMs can delay GC.
    // Reclaim that fixture before creating and replaying another large value;
    // this case verifies replication, not capacity shared with prior cases.
    absl::Status status =
        co_await ExecuteClientCommand(0, {"FLUSHALL", "SYNC"}, "+OK\r\n");
    if (!status.ok()) co_return status;
    // Client command dispatch transfers committed writes to the asynchronous
    // publisher. Large arguments may span replication frames, but decode and
    // apply still see one command and one LSN.
    status = co_await storage_->EnableReplicationLog(19, 4 * 8 * kMiB);
    if (!status.ok()) co_return status;
    status = co_await storage_->SetReplicationPublishQueueCapacity(kMiB);
    if (!status.ok()) co_return status;
    Check(storage_->LocalReplicationLogInfo().publish_queue_capacity_bytes_ ==
              kMiB,
          "dynamic publisher shrink was not installed");

    // The configured publisher high-water mark admits one larger command only
    // as an exclusive staging item. A following writer must remain suspended
    // until that admission is released, then wake without invalidating the
    // replication history.
    auto exclusive_admission =
        co_await storage_->AcquireReplicationPublisherAdmission(17 * kMiB);
    if (!exclusive_admission.ok()) co_return exclusive_admission.status();
    Check(exclusive_admission->log_epoch_ != 0,
          "oversized publisher admission did not bind to the active history");
    bool waiter_finished = false;
    absl::Status waiter_status =
        absl::UnknownError("publisher admission waiter did not run");
    auto wait_for_publisher_admission = [&]() -> bycorf::Task<absl::Status> {
      auto admitted =
          co_await storage_->AcquireReplicationPublisherAdmission(1);
      if (!admitted.ok()) {
        waiter_status = admitted.status();
      } else {
        storage_->ReleaseReplicationPublisherAdmission(*admitted, 1);
        waiter_status = absl::OkStatus();
      }
      waiter_finished = true;
      co_return absl::OkStatus();
    };
    worker_->Spawn(wait_for_publisher_admission());
    co_await bycorf::Yield(*worker_);
    Check(!waiter_finished,
          "publisher admission did not apply backpressure at the high-water "
          "mark");
    // The holder can wait for a database that stays closed until a fence is
    // complete, so the fence must not wait for the reservation. The callback
    // only ends the wait of a fence that does.
    unsigned fence_checks = 0;
    auto fenced = co_await storage_->FenceReplicationLog(
        [&fence_checks] { return ++fence_checks > 1000; });
    if (!fenced.ok()) co_return fenced.status();
    Check(!waiter_finished, "publisher fence released another reservation");
    storage_->ReleaseReplicationPublisherAdmission(*exclusive_admission,
                                                   17 * kMiB);
    while (!waiter_finished) co_await bycorf::Yield(*worker_);
    if (!waiter_status.ok()) co_return waiter_status;

    status = co_await storage_->SetReplicationPublishQueueCapacity(32 * kMiB);
    if (!status.ok()) co_return status;
    auto grown_first =
        co_await storage_->AcquireReplicationPublisherAdmission(17 * kMiB);
    if (!grown_first.ok()) co_return grown_first.status();
    auto grown_second =
        co_await storage_->AcquireReplicationPublisherAdmission(kMiB);
    if (!grown_second.ok()) co_return grown_second.status();
    storage_->ReleaseReplicationPublisherAdmission(*grown_second, kMiB);
    storage_->ReleaseReplicationPublisherAdmission(*grown_first, 17 * kMiB);

    constexpr std::uint64_t kExpireAt = 4'102'444'800'000ULL;
    std::vector<std::string> set_args{"SET", "replication-set", "value", "PXAT",
                                      std::to_string(kExpireAt)};
    status = co_await ExecuteClientCommand(2, std::move(set_args), "+OK\r\n");
    if (!status.ok()) co_return status;
    status = co_await WaitForReplicationTail(1);
    if (!status.ok()) co_return status;
    std::vector<std::string> skipped_args{"SET", "replication-set", "ignored",
                                          "NX"};
    status =
        co_await ExecuteClientCommand(2, std::move(skipped_args), "$-1\r\n");
    if (!status.ok()) co_return status;
    co_await bycorf::Yield(*worker_);
    Check(storage_->LocalReplicationLogInfo().tail_lsn_ == 1,
          "conditional SET no-op published a replication command");

    // This value is larger than the publisher queue's normal 16 MiB bound.
    // It must still be forwarded as one logical command via exclusive heap
    // staging and fragmented only by the memory backlog frame format.
    std::string large_value(17 * kMiB, 'V');
    std::vector<std::string> large_args;
    large_args.emplace_back("SET");
    large_args.emplace_back("replication-large");
    large_args.emplace_back(std::move(large_value));
    status = co_await ExecuteClientCommand(2, std::move(large_args), "+OK\r\n");
    if (!status.ok()) co_return status;
    status = co_await WaitForReplicationTail(2);
    if (!status.ok()) co_return status;

    std::vector<ReplicatedCommand> commands;
    ReplicationLogCursor cursor{};
    while (cursor.lsn_ <= 2) {
      const std::uint64_t command_lsn = cursor.lsn_;
      std::string encoded;
      std::uint32_t fragments = 0;
      do {
        auto batch = co_await storage_->ReadReplicationLog(cursor, kMiB, 1);
        if (!batch.ok()) co_return batch.status();
        Check(batch->frames_.size() == 1 &&
                  batch->frames_.front().header_.lsn_ == command_lsn,
              "command frame crossed an LSN boundary");
        encoded.append(batch->frames_.front().payload_);
        ++fragments;
        cursor = batch->next_;
      } while (cursor.lsn_ == command_lsn);
      auto decoded = lavik::DecodeReplicationCommand(encoded);
      if (!decoded.ok()) co_return decoded.status();
      Check(encoded.size() > 1 &&
                !lavik::DecodeReplicationCommand(
                     std::string_view(encoded).substr(0, encoded.size() - 1))
                     .ok(),
            "truncated replication command was accepted");
      if (command_lsn == 1) {
        std::uint8_t effect_db = 0;
        const auto set_effect = ReplicatedEffectAt(*decoded, 0, &effect_db);
        Check(fragments == 1 && decoded->db_id_ == 2 && effect_db == 2 &&
                  set_effect == std::vector<std::string>(
                                    {"SET", "replication-set", "value", "PXAT",
                                     std::to_string(kExpireAt)}),
              "SET did not carry its final absolute expiry directly");
      } else {
        const auto set_effect = ReplicatedEffectAt(*decoded, 0);
        Check(fragments > 1 && decoded->db_id_ == 2 && set_effect.size() == 3 &&
                  set_effect[0] == "SET" &&
                  set_effect[1] == "replication-large" &&
                  set_effect[2].size() == 17 * kMiB &&
                  set_effect[2].front() == 'V' && set_effect[2].back() == 'V',
              "large SET was not reconstructed as one logical command");
      }
      commands.push_back(std::move(*decoded));
    }

    status = co_await storage_->DisableReplicationLog();
    if (!status.ok()) co_return status;
    auto db_zero_sentinel =
        co_await storage_->Set(0, "replication-set", "db-zero-sentinel", {});
    if (!db_zero_sentinel.ok()) co_return db_zero_sentinel.status();
    auto removed_set = co_await storage_->Delete(2, "replication-set");
    auto removed_large = co_await storage_->Delete(2, "replication-large");
    if (!removed_set.ok()) co_return removed_set.status();
    if (!removed_large.ok()) co_return removed_large.status();
    for (const ReplicatedCommand& command : commands) {
      status =
          co_await lavik::ApplyReplicatedCommand(command, lavik::kReplayTimeMs);
      if (!status.ok()) {
        (void)co_await ReportStorageFailure("published String replay",
                                            command.db_id_, command.args_);
        co_return status;
      }
    }
    auto restored_length =
        co_await storage_->StringLength(2, "replication-set");
    auto restored_large_length =
        co_await storage_->StringLength(2, "replication-large");
    auto db_zero_sentinel_length =
        co_await storage_->StringLength(0, "replication-set");
    if (!restored_length.ok()) co_return restored_length.status();
    if (!restored_large_length.ok()) co_return restored_large_length.status();
    if (!db_zero_sentinel_length.ok()) {
      co_return db_zero_sentinel_length.status();
    }
    const auto restored_expiry =
        co_await storage_->GetExpiration(2, "replication-set");
    Check(*restored_length == 5 && *restored_large_length == 17 * kMiB &&
              *db_zero_sentinel_length == 16 && restored_expiry.exists_ &&
              restored_expiry.expire_at_ms_ == kExpireAt,
          "replica SET did not preserve its logical database");

    status = co_await storage_->EnableReplicationLog(20, 8 * kMiB);
    if (!status.ok()) co_return status;
    std::vector<std::string> delete_args{"DEL", "replication-set"};
    status = co_await ExecuteClientCommand(2, std::move(delete_args), ":1\r\n");
    if (!status.ok()) co_return status;
    status = co_await WaitForReplicationTail(1);
    if (!status.ok()) co_return status;
    std::vector<std::string> missing_args{"DEL", "replication-missing"};
    status =
        co_await ExecuteClientCommand(2, std::move(missing_args), ":0\r\n");
    if (!status.ok()) co_return status;
    co_await bycorf::Yield(*worker_);
    Check(storage_->LocalReplicationLogInfo().tail_lsn_ == 1,
          "DEL publication did not follow its logical result");
    auto del_batch = co_await storage_->ReadReplicationLog({}, kMiB, 1);
    if (!del_batch.ok()) co_return del_batch.status();
    Check(del_batch->frames_.size() == 1 && del_batch->at_tail_,
          "single-key DEL did not produce one frame");
    auto del_command =
        lavik::DecodeReplicationCommand(del_batch->frames_.front().payload_);
    if (!del_command.ok()) co_return del_command.status();
    Check(del_command->db_id_ == 2 &&
              del_command->args_ ==
                  std::vector<std::string>({"DEL", "replication-set"}),
          "DEL command payload changed");
    status = co_await storage_->DisableReplicationLog();
    if (!status.ok()) co_return status;
    auto recreated = co_await storage_->Set(2, "replication-set", "again", {});
    if (!recreated.ok()) co_return recreated.status();
    status = co_await lavik::ApplyReplicatedCommand(*del_command,
                                                    lavik::kReplayTimeMs);
    if (!status.ok()) co_return status;
    Check(!co_await storage_->Exists(2, "replication-set"),
          "replica DEL did not remove the key");
    co_return absl::OkStatus();
  }

  bycorf::Task<absl::Status> ExercisePublishedCollectionCommands() {
    absl::Status status;
    // Single-key writes from every value family are journaled at the storage
    // mutation ordering point and replay through the normal command path.
    status = co_await storage_->EnableReplicationLog(22, 8 * kMiB);
    if (!status.ok()) co_return status;
    status = co_await ExecuteClientCommand(
        4, {"LPUSH", "journal-list", "a", "b"}, ":2\r\n");
    if (!status.ok()) co_return status;
    status = co_await ExecuteClientCommand(
        4, {"HSET", "journal-hash", "field", "value"}, ":1\r\n");
    if (!status.ok()) co_return status;
    status = co_await ExecuteClientCommand(
        4, {"SADD", "journal-set", "one", "two"}, ":2\r\n");
    if (!status.ok()) co_return status;
    status = co_await ExecuteClientCommand(
        4, {"ZADD", "journal-zset", "1", "member"}, ":1\r\n");
    if (!status.ok()) co_return status;
    status =
        co_await ExecuteClientCommand(4, {"INCR", "journal-counter"}, ":1\r\n");
    if (!status.ok()) co_return status;
    status = co_await ExecuteClientCommand(
        4, {"PEXPIRE", "journal-counter", "600000"}, ":1\r\n");
    if (!status.ok()) co_return status;
    status = co_await ExecuteClientCommand(
        4, {"HSET", "journal-hash", "old", "extra"}, ":1\r\n");
    if (!status.ok()) co_return status;
    status = co_await ExecuteClientCommand(
        4, {"LAVIK.HREPLACE", "journal-hash", "field", "replaced"}, "+OK\r\n");
    if (!status.ok()) co_return status;
    status = co_await ExecuteClientCommand(
        4, {"HMSET", "journal-hash", "temporary", "seed"}, "+OK\r\n");
    if (!status.ok()) co_return status;
    status = co_await ExecuteClientCommand(
        4, {"HSETNX", "journal-hash", "number", "2"}, ":1\r\n");
    if (!status.ok()) co_return status;
    status = co_await ExecuteClientCommand(
        4, {"HSETNX", "journal-hash", "number", "99"}, ":0\r\n");
    if (!status.ok()) co_return status;
    status = co_await ExecuteClientCommand(
        4, {"HINCRBY", "journal-hash", "number", "3"}, ":5\r\n");
    if (!status.ok()) co_return status;
    status = co_await ExecuteClientCommand(
        4, {"HINCRBYFLOAT", "journal-hash", "number", "0.5"}, "$3\r\n5.5\r\n");
    if (!status.ok()) co_return status;
    status = co_await ExecuteClientCommand(
        4, {"HDEL", "journal-hash", "number", "temporary"}, ":2\r\n");
    if (!status.ok()) co_return status;
    status = co_await ExecuteClientCommand(
        4, {"PEXPIRE", "journal-hash", "600000"}, ":1\r\n");
    if (!status.ok()) co_return status;
    status = co_await ExecuteClientCommand(
        4, {"HSET", "journal-hash", "field", "value"}, ":0\r\n");
    if (!status.ok()) co_return status;
    const auto hash_expiry =
        co_await storage_->GetExpiration(4, "journal-hash");
    auto family_fence = co_await storage_->FenceReplicationLog();
    if (!family_fence.ok()) co_return family_fence.status();
    Check(*family_fence == 16 &&
              storage_->LocalReplicationLogInfo().tail_lsn_ == 15,
          "publisher fence did not separate prior and future commands");

    std::vector<ReplicatedCommand> family_commands;
    ReplicationLogCursor cursor{};
    while (cursor.lsn_ < *family_fence) {
      const std::uint64_t lsn = cursor.lsn_;
      std::string encoded;
      do {
        auto batch = co_await storage_->ReadReplicationLog(cursor, kMiB, 1);
        if (!batch.ok()) co_return batch.status();
        Check(batch->frames_.size() == 1 &&
                  batch->frames_.front().header_.lsn_ == lsn,
              "single-key command crossed an LSN boundary");
        encoded.append(batch->frames_.front().payload_);
        cursor = batch->next_;
      } while (cursor.lsn_ == lsn);
      auto decoded = lavik::DecodeReplicationCommand(encoded);
      if (!decoded.ok()) co_return decoded.status();
      family_commands.push_back(std::move(*decoded));
    }
    const std::vector<std::string> expected_names{
        "LPUSH",     "HSET", "SADD",           "ZADD",      "SET",
        "PEXPIREAT", "HSET", "LAVIK.HREPLACE", "HMSET",     "HSETNX",
        "HSET",      "HSET", "HDEL",           "PEXPIREAT", "HSET"};
    Check(family_commands.size() == expected_names.size(),
          "single-key command journal count changed");
    for (std::size_t i = 0; i < expected_names.size(); ++i) {
      // The first four create their key. The replica can still hold an expired
      // one, so a DEL comes first.
      const std::size_t position = i < 4 ? 1 : 0;
      const auto effect = ReplicatedEffectAt(family_commands[i], position);
      Check(family_commands[i].db_id_ == 4 && effect.size() > 1 &&
                effect.front() == expected_names[i],
            "single-key command journal order changed");
      Check(position == 0 || ReplicatedEffectAt(family_commands[i], 0) ==
                                 std::vector<std::string>({"DEL", effect[1]}),
            "collection creation did not delete an expired predecessor");
    }
    const std::vector<std::vector<std::string>> persistent_updates{
        {"HSET", "journal-hash", "old", "extra"},
        {"LAVIK.HREPLACE", "journal-hash", "field", "replaced"},
        {"HMSET", "journal-hash", "temporary", "seed"},
        {"HSETNX", "journal-hash", "number", "2"},
        {"HSET", "journal-hash", "number", "5"},
        {"HSET", "journal-hash", "number", "5.5"},
        {"HDEL", "journal-hash", "number", "temporary"}};
    for (std::size_t i = 0; i < persistent_updates.size(); ++i) {
      Check(family_commands[6 + i].args_ == persistent_updates[i],
            "persistent hash update did not publish its single field mutation");
    }
    Check(ReplicatedEffectAt(family_commands.back(), 1) ==
              std::vector<std::string>(
                  {"PEXPIREAT", "journal-hash",
                   std::to_string(hash_expiry.expire_at_ms_)}),
          "expiring hash update lost its absolute deadline");
    const auto expiry_effect = ReplicatedEffectAt(family_commands[5], 0);
    Check(expiry_effect.size() == 3 && expiry_effect[1] == "journal-counter",
          "relative expiry was not normalized to PEXPIREAT");

    status = co_await storage_->DisableReplicationLog();
    if (!status.ok()) co_return status;
    for (std::string_view key : {"journal-list", "journal-hash", "journal-set",
                                 "journal-zset", "journal-counter"}) {
      auto removed = co_await storage_->Delete(4, key);
      if (!removed.ok()) co_return removed.status();
    }
    for (const ReplicatedCommand& command : family_commands) {
      status =
          co_await lavik::ApplyReplicatedCommand(command, lavik::kReplayTimeMs);
      if (!status.ok()) co_return status;
    }
    status =
        co_await ExecuteClientCommand(4, {"LLEN", "journal-list"}, ":2\r\n");
    if (!status.ok()) co_return status;
    status = co_await ExecuteClientCommand(4, {"HGET", "journal-hash", "field"},
                                           "$5\r\nvalue\r\n");
    if (!status.ok()) co_return status;
    status =
        co_await ExecuteClientCommand(4, {"HLEN", "journal-hash"}, ":1\r\n");
    if (!status.ok()) co_return status;
    const auto replayed_expiry =
        co_await storage_->GetExpiration(4, "journal-hash");
    Check(replayed_expiry.expire_at_ms_ == hash_expiry.expire_at_ms_,
          "hash replay changed the source deadline");
    status =
        co_await ExecuteClientCommand(4, {"SCARD", "journal-set"}, ":2\r\n");
    if (!status.ok()) co_return status;
    status = co_await ExecuteClientCommand(
        4, {"ZSCORE", "journal-zset", "member"}, "$1\r\n1\r\n");
    if (!status.ok()) co_return status;
    status = co_await ExecuteClientCommand(4, {"GET", "journal-counter"},
                                           "$1\r\n1\r\n");
    if (!status.ok()) co_return status;
    const auto journal_expiry =
        co_await storage_->GetExpiration(4, "journal-counter");
    Check(journal_expiry.exists_ && journal_expiry.expire_at_ms_ != 0,
          "replayed PEXPIREAT did not preserve the expiration");

    // A collection mutation keeps the source key's absolute deadline in its
    // replication effect. If replay happens after that deadline, the command
    // may transiently recreate the key but the trailing PEXPIREAT must remove
    // it instead of leaving a permanent value behind.
    status = co_await storage_->EnableReplicationLog(24, 8 * kMiB);
    if (!status.ok()) co_return status;
    status =
        co_await ExecuteClientCommand(5, {"LPUSH", "late-ttl", "a"}, ":1\r\n");
    if (!status.ok()) co_return status;
    status = co_await ExecuteClientCommand(5, {"PEXPIRE", "late-ttl", "200"},
                                           ":1\r\n");
    if (!status.ok()) co_return status;
    status =
        co_await ExecuteClientCommand(5, {"LPUSH", "late-ttl", "b"}, ":2\r\n");
    if (!status.ok()) co_return status;
    auto late_fence = co_await storage_->FenceReplicationLog();
    if (!late_fence.ok()) co_return late_fence.status();
    Check(*late_fence == 4, "late TTL journal did not publish three commands");
    ReplicatedCommand late_command;
    cursor = {};
    for (unsigned index = 0; index < 3; ++index) {
      auto batch = co_await storage_->ReadReplicationLog(cursor, kMiB, 1);
      if (!batch.ok()) co_return batch.status();
      Check(batch->frames_.size() == 1,
            "late TTL journal command was not readable");
      auto decoded =
          lavik::DecodeReplicationCommand(batch->frames_.front().payload_);
      if (!decoded.ok()) co_return decoded.status();
      if (index == 2) late_command = std::move(*decoded);
      cursor = batch->next_;
    }
    const auto late_ttl_effect = ReplicatedEffectAt(late_command, 1);
    Check(late_ttl_effect.size() == 3 && late_ttl_effect[0] == "PEXPIREAT" &&
              late_ttl_effect[1] == "late-ttl",
          "collection mutation omitted its final absolute expiration");
    status = co_await storage_->DisableReplicationLog();
    if (!status.ok()) co_return status;
    status =
        co_await bycorf::SleepFor(*worker_, std::chrono::milliseconds(250));
    if (!status.ok()) co_return status;
    status = co_await lavik::ApplyReplicatedCommand(late_command,
                                                    lavik::kReplayTimeMs);
    if (!status.ok()) co_return status;
    Check(!co_await storage_->Exists(5, "late-ttl"),
          "delayed collection replay resurrected an expired key");

    status = co_await ExerciseSourceAfterImages();
    if (!status.ok()) co_return status;

    // Replica replay is strict: an error in any EXEC child fails the apply
    // instead of returning a successful RESP array that the flow would ACK.
    auto wrong_type =
        co_await storage_->Set(6, "strict-wrongtype", "string", {});
    if (!wrong_type.ok()) co_return wrong_type.status();
    ReplicatedCommand strict_exec{
        .db_id_ = 6,
        .args_ = {std::string(lavik::kReplicatedExecCommand), "2", "6", "2",
                  "INCR", "strict-counter", "6", "4", "HSET",
                  "strict-wrongtype", "field", "value"},
    };
    status = co_await lavik::ApplyReplicatedCommand(strict_exec,
                                                    lavik::kReplayTimeMs);
    Check(!status.ok(), "replicated EXEC acknowledged a child command error");
    status = co_await ExecuteClientCommand(6, {"GET", "strict-counter"},
                                           "$1\r\n1\r\n");
    if (!status.ok()) co_return status;
    co_return absl::OkStatus();
  }

  bycorf::Task<absl::Status> ExerciseCanonicalExpirationEffects() {
    constexpr std::uint8_t db = 4;
    const std::string key = "ttl-effects-key";
    const std::string other = "ttl-effects-other";
    const std::string deadline = "4000000000000";
    auto dump = lavik::rdb::EncodeDump(
        {.encoded_ = "v",
         .logical_size_ = 1,
         .value_type_ = lavik::storage::ValueType::kString});
    if (!dump.ok()) co_return dump.status();
    using Args = std::vector<std::string>;
    struct Case {
      Args write;
      std::string reply;
      Args expected;
    };
    auto move = lavik::EncodeReplicationCommandEffects(
        {{db, {"RPOP", key}}, {db, {"LPUSH", other, "b"}}});
    std::vector<Case> cases{
        {{"MSETNX", key, "v", other, "v"},
         ":1\r\n",
         {"MSET", key, "v", other, "v"}},
        {{"MSET", key, "v"}, "+OK\r\n", {"MSET", key, "v"}},
        {{"MSET", key, "v", other, "v"},
         "+OK\r\n",
         {"MSET", key, "v", other, "v"}},
        {{"PEXPIREAT", key, deadline}, ":1\r\n", {"PEXPIREAT", key, deadline}},
        {{"GETEX", key, "PERSIST"}, "$1\r\nv\r\n", {"PERSIST", key}},
        {{"GETEX", key, "PXAT", deadline},
         "$1\r\nv\r\n",
         {"PEXPIREAT", key, deadline}},
        {{"PERSIST", key}, ":1\r\n", {"PERSIST", key}},
        {{"RESTORE", key, "0", *dump, "REPLACE"},
         "+OK\r\n",
         {"RESTORE", key, "0", *dump, "REPLACE"}},
        {{"RESTORE", key, deadline, *dump, "REPLACE", "ABSTTL"},
         "+OK\r\n",
         {"RESTORE", key, deadline, *dump, "REPLACE", "ABSTTL"}},
    };
    lavik::ConnectionContext connection;
    connection.selected_db_ = db;
    std::uint64_t epoch = 1300;
    auto check = [&](const Case& c) -> bycorf::Task<absl::Status> {
      auto status = co_await storage_->EnableReplicationLog(++epoch, 8 * kMiB);
      if (!status.ok()) co_return status;
      status = co_await DispatchClientCommand(connection, c.write, c.reply);
      if (!status.ok()) co_return status;
      auto command = co_await ReadSinglePublishedCommand(1);
      if (!command.ok()) co_return command.status();
      Check(command->args_ == c.expected,
            "unexpected TTL effects for " + c.write.front());
      co_return co_await storage_->DisableReplicationLog();
    };
    for (const auto& c : cases) {
      auto status = co_await check(c);
      if (!status.ok()) co_return status;
    }
    Args del{"DEL", key, other};
    auto status = co_await ExecuteClientCommand(db, del, ":2\r\n");
    if (!status.ok()) co_return status;
    Args source{"RPUSH", key, "a", "b"}, destination{"RPUSH", other, "c"};
    status = co_await ExecuteClientCommand(db, source, ":2\r\n");
    if (!status.ok()) co_return status;
    status = co_await ExecuteClientCommand(db, destination, ":1\r\n");
    if (!status.ok()) co_return status;
    Case lmove{{"LMOVE", key, other, "RIGHT", "LEFT"}, "$1\r\nb\r\n", move};
    status = co_await check(lmove);
    if (!status.ok()) co_return status;
    const std::string hash = "ttl-effects-hash";
    const std::string script =
        "redis.call('HSET', KEYS[1], 'a', '1'); "
        "return redis.call('HSET', KEYS[1], 'b', '2')";
    Case create{{"EVAL", script, "1", hash},
                ":1\r\n",
                lavik::EncodeReplicationCommandEffects(
                    {{db, {"DEL", hash}},
                     {db, {"HSET", hash, "a", "1"}},
                     {db, {"HSET", hash, "b", "2"}}})};
    co_return co_await check(create);
  }

  bycorf::Task<absl::Status> ExerciseInPlaceExpirationEffects() {
    constexpr std::uint8_t kDb = 4;
    const std::string key = "in-place-expiration";
    struct Case {
      std::vector<std::string> seed;
      std::string seed_reply;
      std::vector<std::string> write;
      std::string write_reply;
    };
    std::uint64_t epoch = 1000;
    for (std::size_t size : {16, 16 * 1024}) {
      const std::string payload(size, 'x');
      const std::vector<Case> cases{
          {{"SET", key, payload},
           "+OK\r\n",
           {"APPEND", key, "!"},
           ":" + std::to_string(size + 1) + "\r\n"},
          {{"SET", key, payload},
           "+OK\r\n",
           {"BITFIELD", key, "SET", "u8", "0", "1"},
           "*1\r\n:120\r\n"},
          {{"RPUSH", key, payload}, ":1\r\n", {"LPUSH", key, "head"}, ":2\r\n"},
          {{"SADD", key, payload}, ":1\r\n", {"SADD", key, "member"}, ":1\r\n"},
          {{"ZADD", key, "1", payload},
           ":1\r\n",
           {"ZADD", key, "2", "member"},
           ":1\r\n"},
          {{"XADD", key, "1-0", "field", payload},
           "$3\r\n1-0\r\n",
           {"XADD", key, "2-*", "field", "value"},
           "$3\r\n2-0\r\n"}};
      for (const auto& c : cases) {
        for (bool expiring : {false, true}) {
          auto status =
              co_await ExecuteClientCommand(kDb, c.seed, c.seed_reply);
          if (!status.ok()) co_return status;
          if (expiring) {
            std::vector<std::string> expire{"PEXPIRE", key, "600000"};
            status =
                co_await ExecuteClientCommand(kDb, std::move(expire), ":1\r\n");
            if (!status.ok()) co_return status;
          }
          const auto prior = co_await storage_->GetExpiration(kDb, key);
          status = co_await storage_->EnableReplicationLog(++epoch, 8 * kMiB);
          if (!status.ok()) co_return status;
          status = co_await ExecuteClientCommand(kDb, c.write, c.write_reply);
          if (!status.ok()) co_return status;
          auto command = co_await ReadSinglePublishedCommand(1);
          if (!command.ok()) co_return command.status();
          auto expected = c.write;
          if (expected.front() == "XADD") expected[2] = "2-0";
          if (expiring) {
            Check(ReplicatedEffectAt(*command, 0) == expected &&
                      ReplicatedEffectAt(*command, 1) ==
                          std::vector<std::string>(
                              {"PEXPIREAT", key,
                               std::to_string(prior.expire_at_ms_)}),
                  "in-place update lost the absolute source deadline");
          } else {
            Check(command->args_ == expected,
                  "persistent update should publish only " + expected.front());
          }
          status = co_await storage_->DisableReplicationLog();
          if (!status.ok()) co_return status;
          auto deleted = co_await storage_->Delete(kDb, key);
          if (!deleted.ok()) co_return deleted.status();
        }
      }
    }
    co_return absl::OkStatus();
  }

  bycorf::Task<absl::Status> ExercisePublishedWideArgumentCommand() {
    constexpr std::uint8_t kDb = 4;
    constexpr std::size_t kArgumentCount = 65'536;
    const std::string key = "journal-wide-set";
    absl::Status status = co_await storage_->EnableReplicationLog(28, 8 * kMiB);
    if (!status.ok()) co_return status;
    const auto initial = storage_->LocalReplicationLogInfo();

    // Cross the legacy u16 argc boundary through a real committed mutation.
    // Repeated members keep the dataset small; the distinct final member also
    // exposes truncation of the command tail during publication or replay.
    std::vector<std::string> args(kArgumentCount, "x");
    args[0] = "SADD";
    args[1] = key;
    args.back() = "y";
    status = co_await ExecuteClientCommand(kDb, args, ":2\r\n");
    if (!status.ok()) co_return status;
    std::vector<std::string> cardinality_args{"SCARD", key};
    status = co_await ExecuteClientCommand(kDb, std::move(cardinality_args),
                                           ":2\r\n");
    if (!status.ok()) co_return status;

    auto fence = co_await storage_->FenceReplicationLog();
    if (!fence.ok()) co_return fence.status();
    const auto published = storage_->LocalReplicationLogInfo();
    Check(*fence == 2 && published.state_ == ReplicationLogState::kActive &&
              published.log_epoch_ == initial.log_epoch_ &&
              published.tail_lsn_ == 1,
          "wide-argument SADD invalidated history after committing its data");

    ReplicationLogCursor cursor;
    std::string encoded;
    do {
      auto batch = co_await storage_->ReadReplicationLog(cursor, kMiB, 1);
      if (!batch.ok()) co_return batch.status();
      Check(batch->frames_.size() == 1 &&
                batch->frames_.front().header_.lsn_ == 1,
            "wide-argument SADD did not retain one complete logical event");
      encoded.append(batch->frames_.front().payload_);
      cursor = batch->next_;
    } while (cursor.lsn_ == 1);
    auto command = lavik::DecodeReplicationCommand(encoded);
    if (!command.ok()) co_return command.status();
    // Effect 0 is the DEL that precedes the creation of a key.
    Check(command->db_id_ == kDb && ReplicatedEffectAt(*command, 1) == args,
          "wide-argument SADD lost arguments in the replication log");

    status = co_await storage_->DisableReplicationLog();
    if (!status.ok()) co_return status;
    auto removed = co_await storage_->Delete(kDb, key);
    if (!removed.ok()) co_return removed.status();
    Check(*removed, "wide-argument SADD did not create its source key");
    status =
        co_await lavik::ApplyReplicatedCommand(*command, lavik::kReplayTimeMs);
    if (!status.ok()) co_return status;
    std::vector<std::string> replayed_cardinality_args{"SCARD", key};
    status = co_await ExecuteClientCommand(
        kDb, std::move(replayed_cardinality_args), ":2\r\n");
    if (!status.ok()) co_return status;
    std::vector<std::string> membership_args{"SMISMEMBER", key, "x", "y"};
    co_return co_await ExecuteClientCommand(kDb, std::move(membership_args),
                                            "*2\r\n:1\r\n:1\r\n");
  }

  bycorf::Task<absl::Status> ExerciseFullSyncDuringTombstoneReaping() {
    constexpr std::uint8_t kDb = 9;
    constexpr std::uint64_t kSession = 0x534852494e4b;
    constexpr std::size_t kKeys = 256;
    constexpr std::size_t kPermanent = 16;
    // Keep partially expired blocks in place until all TTL entries have
    // tombstones, so none can be relocated into the active append tail.
    using Defrag = lavik::storage::DefragConfigAction;
    auto paused =
        co_await storage_->ConfigureDefrag({.action_ = Defrag::kPause});
    if (!paused.ok()) co_return paused;
    const auto live_before = storage_->LocalSize(kDb);
    TombRaiderTestPeer::SealRecords(*storage_);
    storage_->ResumeExpiration();
    std::vector<std::string> keys;
    const auto expire_at =
        std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::system_clock::now().time_since_epoch())
            .count() +
        1000;
    for (std::size_t i = 0; i < kKeys; ++i) {
      keys.push_back("fullsync-shrink{ttl-reap}-" + std::to_string(i));
      lavik::storage::SetOptions options;
      if (i >= kPermanent) options.expire_at_ms_ = expire_at;
      auto written =
          co_await storage_->Set(kDb, keys.back(), "baseline", options);
      if (!written.ok()) co_return written.status();
    }
    TombRaiderTestPeer::SealRecords(*storage_);
    const auto partition_id = lavik::storage::StorageShardForKey(keys[0]);
    auto session = storage_->BeginFullSyncSession(kSession);
    if (!session.ok()) co_return session.status();
    auto start = storage_->BeginPartitionReplication(kSession, partition_id);
    if (!start.ok()) co_return start.status();
    absl::Status status =
        storage_->BeginPartitionDbReplication(kSession, partition_id, kDb);
    if (!status.ok()) co_return status;
    // Pause a real full-sync cursor after its first bucket. Reaping most of
    // this same-slot population will cross several shrink thresholds before
    // the next snapshot call, with a concurrent write using override capture.
    auto first =
        co_await storage_->SnapshotPartition(kSession, partition_id, kDb, 0, 1);
    if (!first.ok()) co_return first.status();
    Check(first->cursor_ != 0, "shrink fixture did not pause a full-sync scan");
    std::unordered_map<std::string, unsigned> seen;
    for (const auto& record : first->records_) ++seen[record.key_];
    storage_->AcknowledgePartitionSnapshotRecords(kSession, partition_id,
                                                  first->records_);
    std::size_t rewritten_index = 0;
    while (rewritten_index < kPermanent &&
           seen.contains(keys[rewritten_index])) {
      ++rewritten_index;
    }
    Check(rewritten_index < kPermanent,
          "fixture needs an uncovered stable key");
    auto rewritten =
        co_await storage_->Set(kDb, keys[rewritten_index], "rewritten", {});
    if (!rewritten.ok()) co_return rewritten.status();

    const auto reaped_before = storage_->TombRaiderStats().reaped_;
    status = co_await storage_->ConfigureTombRaider(
        {.action_ = lavik::storage::TombRaiderConfigAction::kBlockSleep,
         .value_ = 0});
    if (!status.ok()) co_return status;
    status = co_await storage_->ConfigureTombRaider(
        {.action_ = lavik::storage::TombRaiderConfigAction::kInterval,
         .value_ = 10});
    if (!status.ok()) co_return status;
    status = co_await storage_->ConfigureTombRaider(
        {.action_ = lavik::storage::TombRaiderConfigAction::kOn});
    if (!status.ok()) co_return status;
    status =
        co_await bycorf::SleepFor(*worker_, std::chrono::milliseconds(1100));
    if (!status.ok()) co_return status;
    for (std::size_t i = kPermanent; i < keys.size(); ++i) {
      auto expired = co_await storage_->Get(kDb, keys[i]);
      Check(absl::IsNotFound(expired.status()), "TTL fixture remained visible");
    }
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(30);
    while (storage_->LocalSize(kDb) > live_before + kPermanent) {
      Check(std::chrono::steady_clock::now() < deadline,
            "TTL entries did not expire during full sync");
      status =
          co_await bycorf::SleepFor(*worker_, std::chrono::milliseconds(10));
      if (!status.ok()) co_return status;
    }
    status = co_await storage_->ConfigureDefrag({.action_ = Defrag::kResume});
    if (!status.ok()) co_return status;
    while (storage_->TombRaiderStats().reaped_ <
           reaped_before + kKeys - kPermanent) {
      Check(std::chrono::steady_clock::now() < deadline,
            "TTL tombstones were not erased during full sync");
      status =
          co_await bycorf::SleepFor(*worker_, std::chrono::milliseconds(10));
      if (!status.ok()) co_return status;
    }
    std::uint64_t cursor = first->cursor_;
    unsigned batches = 0;
    do {
      auto batch = co_await storage_->SnapshotPartition(kSession, partition_id,
                                                        kDb, cursor, 1);
      if (!batch.ok()) co_return batch.status();
      for (const auto& record : batch->records_) ++seen[record.key_];
      storage_->AcknowledgePartitionSnapshotRecords(kSession, partition_id,
                                                    batch->records_);
      cursor = batch->cursor_;
      Check(++batches <= kKeys,
            "full-sync cursor failed to terminate after shrink");
    } while (cursor != 0);
    for (std::size_t i = 0; i < kPermanent; ++i) {
      if (i == rewritten_index) continue;
      Check(seen[keys[i]] == 1,
            "full sync missed or duplicated a stable key during shrink");
    }
    auto overrides = co_await storage_->ReadPartitionFullSyncOverrides(
        kSession, partition_id, kKeys + 1);
    if (!overrides.ok()) co_return overrides.status();
    bool saw_rewrite = false;
    for (const auto& record : overrides->records_) {
      if (record.key_ == keys[rewritten_index] && record.value_ == "rewritten")
        saw_rewrite = true;
    }
    Check(saw_rewrite, "full sync lost the concurrent overwrite during shrink");
    storage_->EndPartitionReplication(kSession, partition_id);
    storage_->EndFullSyncSession(kSession);
    status = co_await storage_->ConfigureTombRaider(
        {.action_ = lavik::storage::TombRaiderConfigAction::kOff});
    if (!status.ok()) co_return status;
    // This source-side fixture only needs to stop subsequent rounds. Target
    // FULL replacement owns its separate population drain at admission.
    while (storage_->TombRaiderStats().running_) {
      status =
          co_await bycorf::SleepFor(*worker_, std::chrono::milliseconds(1));
      if (!status.ok()) co_return status;
    }
    co_return absl::OkStatus();
  }

  bycorf::Task<absl::Status> ApplyFullCommandForTest(
      std::uint64_t sequence, std::uint8_t database,
      std::vector<std::string> args) {
    constexpr std::uint64_t session = 153;
    const auto partition = lavik::storage::RedisSlot("{full-command}list");
    auto begun = co_await storage_->BeginReplicaTailCommand(session, partition,
                                                            sequence);
    if (!begun.ok()) co_return begun;
    ReplicatedCommand command{.db_id_ = database, .args_ = std::move(args)};
    auto applied = co_await lavik::ApplyFullSyncCommand(
        command, session, partition, sequence, lavik::kReplayTimeMs);
    auto ended =
        co_await storage_->EndReplicaTailCommand(session, partition, sequence);
    co_return applied.ok() ? ended : applied;
  }

  bycorf::Task<absl::Status> ExerciseFullCommandCoverage() {
    constexpr std::uint64_t session = 153;
    constexpr std::uint8_t db = 0;
    const std::string list = "{full-command}list";
    const std::string counter = "{full-command}counter";
    const auto partition = lavik::storage::RedisSlot(list);
    auto status = co_await storage_->DisableReplicationLog();
    if (!status.ok()) co_return status;
    // No expiration/reaping task may remove the physical coverage records
    // while a target population is being rebuilt.
    storage_->SetExpirationAuthority(false);
    lavik::storage::ReplicaPartitionReset reset{.partition_id_ = partition};
    for (unsigned index = 0; index < reset.db_epochs_.size(); ++index) {
      reset.db_epochs_[index] = storage_->DbEpoch(index);
    }
    // A FULL replacement resets index/sequence identity. An RDB reader from
    // the preceding population must fail instead of scanning the new root.
    constexpr std::uint64_t rdb_session = 154;
    status = storage_->BeginRdbSnapshot(rdb_session, 1);
    if (!status.ok()) co_return status;
    auto epochs = co_await storage_->ResetReplicaPartitions(
        session, std::span(&reset, 1));
    if (!epochs.ok()) co_return epochs.status();
    auto old_snapshot =
        co_await storage_->ReadRdbSnapshotBatch(rdb_session, {}, 1, 4096);
    Check(absl::IsFailedPrecondition(old_snapshot.status()),
          "FULL replacement must invalidate the preceding RDB population");
    status = co_await storage_->EndRdbSnapshot(rdb_session);
    if (!status.ok()) co_return status;
    status = co_await storage_->HandoffReplicaPartition(
        session, partition, epochs->front().replication_epoch_);
    if (!status.ok()) co_return status;

    auto check = [&](std::uint8_t database, std::string key,
                     std::uint64_t sequence,
                     bool expected) -> bycorf::Task<absl::Status> {
      auto begun = co_await storage_->BeginReplicaTailCommand(
          session, partition, sequence);
      if (!begun.ok()) co_return begun;
      auto needed = co_await storage_->ReplicaCommandNeedsApply(
          session, partition, sequence, database, key);
      auto ended = co_await storage_->EndReplicaTailCommand(session, partition,
                                                            sequence);
      if (!needed.ok()) co_return needed.status();
      Check(*needed == expected, "FULL physical coverage decision differs");
      co_return ended;
    };

    std::vector<std::string> command_args;
    // Reproduce the live mismatch exactly: physical List 961, HSET 955.
    // The later list must survive both older HSET and equal-version RPUSH.
    command_args = {"RPUSH", list, "latest"};
    status = co_await ApplyFullCommandForTest(961, db, std::move(command_args));
    if (!status.ok()) co_return status;
    command_args = {std::string(lavik::kReplicatedExecCommand),
                    "2",
                    "0",
                    "4",
                    "HSET",
                    list,
                    "f",
                    "v",
                    "0",
                    "2",
                    "PERSIST",
                    list};
    status = co_await ApplyFullCommandForTest(955, db, std::move(command_args));
    if (!status.ok()) co_return status;
    command_args = {"RPUSH", list, "latest"};
    status = co_await ApplyFullCommandForTest(961, db, std::move(command_args));
    if (!status.ok()) co_return status;
    command_args = {"LRANGE", list, "0", "-1"};
    status = co_await ExecuteClientCommand(db, std::move(command_args),
                                           "*1\r\n$6\r\nlatest\r\n");
    if (!status.ok()) co_return status;
    std::cout << "FULL older WRONGTYPE and equal RPUSH coverage PASS\n";

    command_args = {"SET", counter, "10"};
    status =
        co_await ApplyFullCommandForTest(1000, db, std::move(command_args));
    if (!status.ok()) co_return status;
    command_args = {"INCR", counter};
    status =
        co_await ApplyFullCommandForTest(1000, db, std::move(command_args));
    if (!status.ok()) co_return status;
    command_args = {"GET", counter};
    status = co_await ExecuteClientCommand(db, std::move(command_args),
                                           "$2\r\n10\r\n");
    if (!status.ok()) co_return status;
    const auto deadline =
        static_cast<std::uint64_t>(
            std::chrono::duration_cast<std::chrono::milliseconds>(
                std::chrono::system_clock::now().time_since_epoch())
                .count()) +
        600000;
    command_args = {std::string(lavik::kReplicatedExecCommand),
                    "2",
                    "0",
                    "2",
                    "INCR",
                    counter,
                    "0",
                    "3",
                    "PEXPIREAT",
                    counter,
                    std::to_string(deadline)};
    status =
        co_await ApplyFullCommandForTest(1001, db, std::move(command_args));
    if (!status.ok()) co_return status;
    auto expiry = co_await storage_->GetExpiration(db, counter);
    Check(
        expiry.exists_ && expiry.expire_at_ms_ == deadline,
        "FULL skipped TTL companion after its mutation installed the sequence");
    command_args = {std::string(lavik::kReplicatedExecCommand),
                    "2",
                    "0",
                    "2",
                    "INCR",
                    counter,
                    "0",
                    "2",
                    "PERSIST",
                    counter};
    status =
        co_await ApplyFullCommandForTest(1002, db, std::move(command_args));
    if (!status.ok()) co_return status;
    expiry = co_await storage_->GetExpiration(db, counter);
    Check(expiry.exists_ && expiry.expire_at_ms_ == 0,
          "FULL skipped PERSIST companion");
    command_args = {"GET", counter};
    status = co_await ExecuteClientCommand(db, std::move(command_args),
                                           "$2\r\n12\r\n");
    if (!status.ok()) co_return status;
    std::cout << "FULL equal INCR and TTL envelope coverage PASS\n";

    for (const bool deleted : {false, true}) {
      const std::string key =
          deleted ? "{full-command}deleted" : "{full-command}expired";
      lavik::storage::SnapshotRecord record{
          .kind_ = deleted ? lavik::storage::SnapshotRecord::Kind::kDelete
                           : lavik::storage::SnapshotRecord::Kind::kValue,
          .db_id_ = db,
          .db_epoch_ = reset.db_epochs_[db],
          .mutation_sequence_ = 1100,
          .expire_at_ms_ = deleted ? 0UL : 1UL,
          .value_type_ = lavik::storage::ValueType::kString,
          .logical_size_ = deleted ? 0UL : 1UL,
          .key_ = key,
          .value_ = deleted ? "" : "v",
      };
      status = co_await storage_->ApplyReplicaRecords(
          session, partition, epochs->front().replication_epoch_,
          std::span(&record, 1));
      if (!status.ok()) co_return status;
      status = co_await check(db, key, 1100, false);
      if (!status.ok()) co_return status;
      command_args = {"HSET", key, "f", "stale"};
      status =
          co_await ApplyFullCommandForTest(1099, db, std::move(command_args));
      if (!status.ok()) co_return status;
      Check(!co_await storage_->Exists(db, key),
            "FULL resurrected a covered expired/deleted value");
    }
    std::cout << "FULL tombstone and expired physical coverage PASS\n";

    // Coverage is per (DB, key), and independent canonical children can have
    // different coverage. Skipping one must not drop a required sibling.
    command_args = {std::string(lavik::kReplicatedExecCommand),
                    "3",
                    "0",
                    "4",
                    "HSET",
                    list,
                    "f",
                    "stale",
                    "1",
                    "4",
                    "HSET",
                    list,
                    "f",
                    "other-db",
                    "1",
                    "2",
                    "PERSIST",
                    list};
    status = co_await ApplyFullCommandForTest(960, db, std::move(command_args));
    if (!status.ok()) co_return status;
    command_args = {"HGET", list, "f"};
    status = co_await ExecuteClientCommand(1, std::move(command_args),
                                           "$8\r\nother-db\r\n");
    if (!status.ok()) co_return status;
    command_args = {"LLEN", list};
    status =
        co_await ExecuteClientCommand(db, std::move(command_args), ":1\r\n");
    if (!status.ok()) co_return status;
    // Multi-key source writes reach FULL as participant after-images. An
    // unexpected noncanonical child cannot safely combine different covered
    // versions, and must fail before an earlier child has mutated anything.
    const std::string untouched = "{full-command}untouched";
    command_args = {std::string(lavik::kReplicatedExecCommand),
                    "2",
                    "0",
                    "3",
                    "SET",
                    untouched,
                    "bad",
                    "0",
                    "5",
                    "MSET",
                    list,
                    "bad",
                    counter,
                    "bad"};
    status = co_await ApplyFullCommandForTest(980, db, std::move(command_args));
    Check(!status.ok(), "FULL accepted a partially covered multi-key child");
    Check(!co_await storage_->Exists(db, untouched),
          "FULL validation partially applied an invalid envelope");
    command_args = {std::string(lavik::kReplicatedExecCommand),
                    "1",
                    "0",
                    "4",
                    "HSET",
                    list};
    status = co_await ApplyFullCommandForTest(955, db, std::move(command_args));
    Check(!status.ok(), "FULL coverage hid a malformed covered command");
    auto outside = co_await storage_->ReplicaCommandNeedsApply(
        session, partition, 960, db, list);
    Check(!outside.ok(), "FULL coverage escaped its apply context");
    status =
        co_await storage_->BeginReplicaTailCommand(session, partition, 1200);
    if (!status.ok()) co_return status;
    auto stale = co_await storage_->ReplicaCommandNeedsApply(
        session + 1, partition, 1200, db, list);
    Check(!stale.ok(), "FULL coverage accepted a stale session");
    status = co_await storage_->EndReplicaTailCommand(session, partition, 1200);
    if (!status.ok()) co_return status;
    std::cout << "FULL mixed envelope, database and session coverage PASS\n";
    status = co_await storage_->AbortReplicaRoot(session);
    storage_->SetReplicaLoading(false);
    co_return status;
  }

  bycorf::Task<absl::Status> ExerciseBlockingInitialAttemptAdmission() {
    constexpr std::uint8_t db = 6;
    std::vector<std::string> seed{"RPUSH", "blocking-cut-source", "value"};
    auto status = co_await ExecuteClientCommand(db, std::move(seed), ":1\r\n");
    if (!status.ok()) co_return status;
    Check(lavik::CloseAllCommandDbGates(), "could not acquire blocking cut");
    bool started = false;
    bool finished = false;
    absl::Status reply = absl::UnknownError("blocking move did not run");
    auto move = [&]() -> bycorf::Task<absl::Status> {
      started = true;
      std::vector<std::string> args{"BLMOVE",
                                    "blocking-cut-source",
                                    "blocking-cut-destination",
                                    "LEFT",
                                    "RIGHT",
                                    "0.01"};
      reply =
          co_await ExecuteClientCommand(db, std::move(args), "$5\r\nvalue\r\n");
      finished = true;
      co_return absl::OkStatus();
    };
    worker_->Spawn(move());
    // FULL's final cut closes this gate without removing the source value.
    // An initial command must check that value even when admission exceeds
    // its empty-list timeout; timeout does not prove that a list was empty.
    status = co_await bycorf::SleepFor(*worker_, std::chrono::milliseconds(50));
    const bool waited = started && !finished;
    lavik::OpenAllCommandDbGates();
    while (!finished) co_await bycorf::Yield(*worker_);
    if (!status.ok()) co_return status;
    if (!reply.ok()) co_return reply;
    Check(waited, "blocking command timed out before its initial attempt");
    std::cout << "Blocking initial attempt waits for database admission PASS\n";
    co_return absl::OkStatus();
  }

  bycorf::Task<absl::Status> ExerciseTransactionalFullSyncPublication() {
    struct Case {
      std::vector<std::string> seed;
      std::vector<std::string> command;
      std::string reply;
      std::vector<std::string> changed;
    };
    // All mutations use a transaction receipt, but their FULL effects must
    // become visible before the participant key locks are released. The
    // ordinary backlog alone cannot cover an in-progress FULL population.
    std::vector<Case> cases{
        {{"RPUSH", "src", "a", "b"},
         {"LMOVE", "src", "dst", "LEFT", "RIGHT"},
         "$1\r\na\r\n",
         {"src", "dst"}},
        {{"RPUSH", "src", "a", "b"},
         {"LMOVE", "src", "src", "LEFT", "RIGHT"},
         "$1\r\na\r\n",
         {"src"}},
        {{"RPUSH", "src", "a", "b"},
         {"RPOPLPUSH", "src", "dst"},
         "$1\r\nb\r\n",
         {"src", "dst"}},
        {{"RPUSH", "src", "a", "b"},
         {"BLMOVE", "src", "dst", "LEFT", "RIGHT", "0.01"},
         "$1\r\na\r\n",
         {"src", "dst"}},
        {{"RPUSH", "src", "a", "b"},
         {"BRPOPLPUSH", "src", "dst", "0.01"},
         "$1\r\nb\r\n",
         {"src", "dst"}},
        {{"SADD", "src", "a", "b"},
         {"SMOVE", "src", "dst", "a"},
         ":1\r\n",
         {"src", "dst"}},
        {{"SADD", "src", "a", "b"},
         {"SUNIONSTORE", "dst", "src"},
         ":2\r\n",
         {"dst"}},
        {{"ZADD", "src", "1", "a", "2", "b"},
         {"ZUNIONSTORE", "dst", "1", "src"},
         ":2\r\n",
         {"dst"}},
        {{"RPUSH", "src", "2", "1"},
         {"SORT", "src", "STORE", "dst"},
         ":2\r\n",
         {"dst"}},
        {{"RPUSH", "src", "a", "b"}, {"DEL", "src", "dst"}, ":1\r\n", {"src"}},
        {{"RPUSH", "src", "a", "b"},
         {"RENAME", "src", "dst"},
         "+OK\r\n",
         {"src", "dst"}},
        {{"RPUSH", "src", "a", "b"}, {"COPY", "src", "dst"}, ":1\r\n", {"dst"}},
        {{"RPUSH", "src", "a", "b"},
         {"MSET", "src", "x", "dst", "y"},
         "+OK\r\n",
         {"src", "dst"}},
        {{"RPUSH", "src", "a", "b"},
         {"MSETNX", "dst", "x", "extra", "y"},
         ":1\r\n",
         {"dst", "extra"}},
        {{"RPUSH", "src", "a", "b"},
         {"EVAL",
          "return redis.call('LMOVE', KEYS[1], KEYS[2], 'LEFT', 'RIGHT')", "2",
          "src", "dst"},
         "$1\r\na\r\n",
         {"src", "dst"}},
    };
    unsigned failures = 0;
    std::uint64_t session = 1700;
    for (bool tailing : {false, true}) {
      for (auto test : cases) {
        ++session;
        const std::string prefix = "{full-tx-" + std::to_string(session) + "}";
        for (auto* args : {&test.seed, &test.command, &test.changed}) {
          for (auto& arg : *args)
            if (arg == "src" || arg == "dst" || arg == "extra")
              arg = prefix + arg;
        }
        auto status =
            co_await ExecuteClientCommand(0, std::move(test.seed), ":2\r\n");
        if (!status.ok()) co_return status;
        status = co_await storage_->EnableReplicationLog(session, 8 * kMiB);
        if (!status.ok()) co_return status;
        auto begun = storage_->BeginFullSyncSession(session);
        if (!begun.ok()) co_return begun.status();
        const auto partition = lavik::storage::RedisSlot(prefix);
        auto start = storage_->BeginPartitionReplication(session, partition, 1);
        if (!start.ok()) co_return start.status();
        status = storage_->BeginPartitionDbReplication(session, partition, 0);
        if (!status.ok()) co_return status;
        std::uint64_t cursor = 0;
        do {
          auto baseline = co_await storage_->SnapshotPartition(
              session, partition, 0, cursor, 32, 2);
          if (!baseline.ok()) co_return baseline.status();
          storage_->AcknowledgePartitionSnapshotRecords(session, partition,
                                                        baseline->records_);
          cursor = baseline->cursor_;
        } while (cursor != 0);
        if (tailing) {
          status =
              storage_->CompletePartitionDbReplication(session, partition, 0);
          if (!status.ok()) co_return status;
        }
        const auto name = test.command.front();
        status = co_await ExecuteClientCommand(0, std::move(test.command),
                                               test.reply);
        if (!status.ok()) co_return status;
        auto queued = storage_->PeekFullSyncPublishItems(session, 32);
        if (!queued.ok()) co_return queued.status();
        auto overrides = co_await storage_->ReadPartitionFullSyncOverrides(
            session, partition, 32);
        if (!overrides.ok()) co_return overrides.status();
        std::unordered_set<std::string> observed;
        for (const auto& item : *queued) {
          if (item.record_) observed.insert(item.record_->key_);
          storage_->AcknowledgeFullSyncPublishItem(session, item.id_);
        }
        for (const auto& record : overrides->records_)
          observed.insert(record.key_);
        for (const auto& key : test.changed) {
          if (!observed.contains(key)) {
            ++failures;
            std::cerr << "FULL missing " << name << " effect for " << key
                      << " tailing=" << tailing << '\n';
          }
        }
        storage_->EndPartitionReplication(session, partition);
        storage_->EndFullSyncSession(session);
        status = co_await storage_->DisableReplicationLog();
        if (!status.ok()) co_return status;
      }
    }
    Check(failures == 0, "transactional writes lost FULL after-images");
    std::cout << "Transactional FULL publication PASS\n";
    co_return absl::OkStatus();
  }

  bycorf::Task<absl::Status> ExerciseReplicaBackupAdmission() {
    auto seeded = co_await storage_->Set(6, "backup-copy-source", "value", {});
    if (!seeded.ok()) co_return seeded.status();
    for (unsigned kind = 0; kind < 3; ++kind) {
      const std::string counter = "backup-cut-counter-" + std::to_string(kind);
      const std::vector<ReplicatedCommand> redis_commands{
          {.db_id_ = 6, .args_ = {"INCR", counter}},
          {.db_id_ = 7, .args_ = {"INCR", counter}},
      };
      const ReplicatedCommand native_command{
          .db_id_ = 6,
          .args_ = {std::string(lavik::kReplicatedExecCommand), "2", "6", "2",
                    "INCR", counter, "7", "2", "INCR", counter},
      };
      const ReplicatedCommand copy_command{
          .db_id_ = 6,
          .args_ = {"COPY", "backup-copy-source", "backup-copy-target", "DB",
                    "7"},
      };
      Check(lavik::CloseAllCommandDbGates(), "could not acquire backup cut");
      bool started = false;
      bool finished = false;
      absl::Status replay = absl::UnknownError("replica apply did not run");
      auto apply = [&]() -> bycorf::Task<absl::Status> {
        started = true;
        if (kind == 0) {
          replay = co_await lavik::ApplyReplicatedCommand(native_command,
                                                          lavik::kReplayTimeMs);
        } else if (kind == 1) {
          replay =
              co_await lavik::ApplyRedisReplicatedTransaction(redis_commands);
        } else {
          replay = co_await lavik::ApplyReplicatedCommand(copy_command,
                                                          lavik::kReplayTimeMs);
        }
        finished = true;
        co_return absl::OkStatus();
      };
      worker_->Spawn(apply());
      for (unsigned turn = 0; turn < 32; ++turn) {
        co_await bycorf::Yield(*worker_);
      }
      const bool waited = started && !finished;
      const bool cut_drained = !lavik::CommandDbOperationsActive();
      lavik::OpenAllCommandDbGates();
      while (!finished) co_await bycorf::Yield(*worker_);
      Check(waited, "replica replay failed instead of waiting for backup cut");
      Check(cut_drained, "replica waiter retained database admission");
      if (!replay.ok()) co_return replay;
      if (kind < 2) {
        for (std::uint8_t db : {6, 7}) {
          std::vector<std::string> args{"GET", counter};
          auto checked =
              co_await ExecuteClientCommand(db, std::move(args), "$1\r\n1\r\n");
          if (!checked.ok()) co_return checked;
        }
      } else {
        std::vector<std::string> args{"GET", "backup-copy-target"};
        auto checked = co_await ExecuteClientCommand(7, std::move(args),
                                                     "$5\r\nvalue\r\n");
        if (!checked.ok()) co_return checked;
      }
    }
    std::cout << "Replica EXEC/COPY backup admission PASS\n";
    co_return absl::OkStatus();
  }

  bycorf::Task<absl::Status> Exercise() {
    current_stage_ = "transactional FULL publication";
    absl::Status status = co_await ExerciseTransactionalFullSyncPublication();
    if (!status.ok()) co_return status;
    current_stage_ = "blocking initial-attempt admission";
    status = co_await ExerciseBlockingInitialAttemptAdmission();
    if (!status.ok()) co_return status;
    current_stage_ = "replica backup admission";
    status = co_await ExerciseReplicaBackupAdmission();
    if (!status.ok()) co_return status;
    current_stage_ = "scanned-key storage change order";
    status = co_await ExerciseScannedKeyStorageChangeOrder();
    if (!status.ok()) co_return status;
    current_stage_ = "tailing mutation during partition scan";
    status = co_await ExerciseTailingMutationDuringNextPartitionScan();
    if (!status.ok()) co_return status;
    current_stage_ = "empty FULL databases";
    status = co_await ExerciseQueuedAfterImageCoalescing();
    if (!status.ok()) co_return status;
    status = co_await ExerciseSealedPublishQueue();
    if (!status.ok()) co_return status;
    status = co_await ExerciseSealedRecordCharge();
    if (!status.ok()) co_return status;
    status = co_await ExerciseCancelledSealedRead();
    if (!status.ok()) co_return status;
    status = co_await ExerciseEmptyFullSyncDbs();
    if (!status.ok()) co_return status;
    current_stage_ = "shared-history quota";
    status = co_await ExerciseSharedHistoryQuota();
    if (!status.ok()) co_return status;
    current_stage_ = "mutation precondition";
    status = co_await ExerciseMutationPrecondition();
    if (!status.ok()) co_return status;

    current_stage_ = "admission and ordering";
    status = co_await ExerciseAdmissionAndOrdering();
    if (!status.ok()) co_return status;

    current_stage_ = "backlog storage";
    status = co_await ExerciseBacklogStorage();
    if (!status.ok()) co_return status;

    current_stage_ = "canonical arguments without capture";
    status = co_await ExerciseCanonicalArgumentsWithoutCapture();
    if (!status.ok()) co_return status;

    current_stage_ = "rotation of a single List element";
    status = co_await ExerciseRotationOfSingleElement();
    if (!status.ok()) co_return status;

    current_stage_ = "published String commands";
    status = co_await ExercisePublishedStringCommands();
    if (!status.ok()) co_return status;

    current_stage_ = "published collection commands";
    status = co_await ExercisePublishedCollectionCommands();
    if (!status.ok()) co_return status;

    current_stage_ = "canonical expiration effects";
    status = co_await ExerciseCanonicalExpirationEffects();
    if (!status.ok()) co_return status;
    current_stage_ = "in-place expiration effects";
    status = co_await ExerciseInPlaceExpirationEffects();
    if (!status.ok()) co_return status;

    current_stage_ = "published wide-argument command";
    status = co_await ExercisePublishedWideArgumentCommand();
    if (!status.ok()) co_return status;

    current_stage_ = "FLUSH control barriers";
    status = co_await ExerciseFlushControlBarriers();
    if (!status.ok()) co_return status;

    current_stage_ = "FULL sync during tombstone reaping";
    status = co_await ExerciseFullSyncDuringTombstoneReaping();
    if (!status.ok()) co_return status;

    current_stage_ = "FULL command coverage";
    status = co_await ExerciseFullCommandCoverage();
    if (!status.ok()) co_return status;

    // The backlog is process memory only. Restart recovers primary records and
    // establishes a fresh replication history without any backlog cleanup.
    co_return absl::OkStatus();
  }

  StorageEngine* storage_ = nullptr;
  bycorf::Worker* worker_ = nullptr;
  bool exercise_ = false;
  std::string_view current_stage_ = "exercise startup";
  absl::Status result_ = absl::UnknownError("test service did not run");
};

int RunOnce(const std::string& path, bool exercise) {
  StorageEngineOptions options;
  options.data_files_ = {path};
  options.buffers_.registered_bytes_ = 64 * kMiB;
  options.replication_publish_queue_bytes_ = 16 * kMiB;
  StorageEngine storage(std::move(options));
  lavik::InitWorkerMetrics(1);
  const absl::Status memory = lavik::InitMemoryLimit(1024 * kMiB, 1);
  if (!memory.ok()) {
    std::cerr << memory << '\n';
    return 1;
  }
  lavik::InitStorage(&storage, nullptr);
  const absl::Status prepared = storage.Prepare(1);
  if (!prepared.ok()) {
    std::cerr << prepared << '\n';
    return 1;
  }
  lavik::tx::TxRuntime::Create(1);
  ReplicationLogService service(&storage, exercise);
  bycorf::Server server;
  server.AddService(&service);
  bycorf::ServerOptions runtime;
  runtime.thread_count_ = 1;
  runtime.pin_workers_ = false;
  runtime.recv_buffer_count_ = 0;
  const absl::Status started = server.Start(runtime);
  if (!started.ok()) {
    std::cerr << started << '\n';
    return 1;
  }
  server.WaitUntilStopped();
  if (!service.result().ok()) {
    std::cerr << service.result() << '\n';
    return 1;
  }
  return 0;
}

}  // namespace

int main(int argc, char** argv) {
  try {
    CheckReplicationTransactionEnvelopeCodec();
    if (argc == 3 && std::string_view(argv[1]) == "--recover") {
      return RunOnce(argv[2], false);
    }
    Check(argc == 1, "unexpected replication-log test arguments");
    const std::string path = lavik::test::TestDataPath(
        "lavik-replication-log-" + std::to_string(::getpid()) + ".data");
    CreateDataFile(path);
    const int writer = RunOnce(path, true);
    if (writer != 0) {
      (void)::unlink(path.c_str());
      return writer;
    }
    const pid_t child = ::fork();
    Check(child >= 0, "failed to fork recovery verifier");
    if (child == 0) {
      ::execl(argv[0], argv[0], "--recover", path.c_str(), nullptr);
      _exit(127);
    }
    int status = 0;
    Check(::waitpid(child, &status, 0) == child,
          "failed to wait for recovery verifier");
    (void)::unlink(path.c_str());
    Check(WIFEXITED(status) && WEXITSTATUS(status) == 0,
          "recovery verifier rejected primary data after memory-backlog use");
    return 0;
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
  }
}
