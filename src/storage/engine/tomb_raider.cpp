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

#include <algorithm>
#include <ctime>
#include <numeric>
#include <optional>
#include <vector>

#include "absl/cleanup/cleanup.h"
#include "impl.h"
#include "lavik/metrics.h"

namespace lavik::storage {

namespace {

// Limit the in-flight sweep read, not just the average rate between blocks.
// A full-block submission can crowd out foreground reads even at low scan
// rates.
constexpr std::size_t kSweepReadChunkBytes = 256 * 1024;
static_assert(kStorageBlockBytes % kSweepReadChunkBytes == 0);
static_assert(kSweepReadChunkBytes % kDirectIoAlignment == 0);

// A device under heavy load refuses single reads (EAGAIN). A sweep reads the
// whole device, so without another try it might never reach the end.
constexpr unsigned kRefusedReadTries = 100;
constexpr auto kRefusedReadPause = std::chrono::milliseconds(10);

// Candidates copy their keys and are not charged to max-memory, so the reap
// must not hold all of them at once: a full server can have millions.
constexpr std::size_t kReapBatchCandidates = 4096;

// A worker that is short of memory asks for a round when it has one tombstone
// for this many bytes of its share. An index entry takes at least 64 bytes, so
// the round can free about 1/64 of the share or more.
constexpr std::uint64_t kMemoryBytesPerTombstone = 4096;
// The scheduler then rests for nine times the duration of that round, so these
// rounds use at most a tenth of the time whatever the size of the data. If the
// tombstones are still needed afterwards, the next rounds wait longer.
constexpr auto kMinMemoryRoundPause = std::chrono::seconds(10);
constexpr auto kMaxMemoryRoundPause = std::chrono::hours(1);
constexpr unsigned kMemoryRoundPauseFactor = 9;
// Above this share of live bytes, freeing one block means rewriting more than
// seven.
constexpr std::uint64_t kMemoryRoundMaxLivePermille = 875;
// On a full device, a round starts when the tombstones hold this part of the
// space that defrag and deletions keep free.
constexpr std::uint64_t kFullDeviceTombstoneShare = 4;
// The share of garbage from which such a round compacts a block. Small values
// free little more than their tombstones need, so the space that deletions may
// use can run out when only one key in a hundred is deleted. At that point all
// blocks are almost full, and there is no cheaper way to make room.
constexpr std::uint64_t kFullDeviceMinGarbagePermille = 5;

constexpr auto kMaxScheduleSleep = std::chrono::seconds(1);
// Long operator-configured pacing sleeps stay cheap while replica transition
// latency remains independent of that setting.
constexpr auto kMaxForfeitCheckpointSleep = std::chrono::milliseconds(100);

template <typename Duration>
std::chrono::milliseconds ScheduleSleep(Duration remaining) {
  auto result =
      std::chrono::duration_cast<std::chrono::milliseconds>(remaining);
  if (result <= std::chrono::milliseconds::zero()) {
    return std::chrono::milliseconds(1);
  }
  return std::min(result, std::chrono::duration_cast<std::chrono::milliseconds>(
                              kMaxScheduleSleep));
}

std::optional<std::chrono::system_clock::time_point> NextDailyTime(
    std::uint32_t daily_second) {
  const auto now = std::chrono::system_clock::now();
  const std::time_t now_time = std::chrono::system_clock::to_time_t(now);
  std::tm local{};
  if (::localtime_r(&now_time, &local) == nullptr) {
    return std::nullopt;
  }
  local.tm_hour = static_cast<int>(daily_second / 3600);
  local.tm_min = static_cast<int>((daily_second % 3600) / 60);
  local.tm_sec = static_cast<int>(daily_second % 60);
  local.tm_isdst = -1;
  std::time_t scheduled = std::mktime(&local);
  if (scheduled == static_cast<std::time_t>(-1)) {
    return std::nullopt;
  }
  auto due = std::chrono::system_clock::from_time_t(scheduled);
  if (due <= now) {
    ++local.tm_mday;
    local.tm_isdst = -1;
    scheduled = std::mktime(&local);
    if (scheduled == static_cast<std::time_t>(-1)) {
      return std::nullopt;
    }
    due = std::chrono::system_clock::from_time_t(scheduled);
  }
  return due;
}

}  // namespace

// A tombstone (and the index entry pinning it) is dead weight once no older
// record of its key survives on disk: recovery would conclude "absent" with
// or without it. The raider proves that by scanning every allocated records
// block once — the only authority on what actually survives — in three
// phases: mark every candidate entry unclaimed, sweep all blocks clearing
// the bit for entries a surviving dangerous record still needs, then reap
// what stayed unclaimed. Everything is memory-state; a crash mid-round just
// forfeits the round, and recovery rebuilds both tombstone entries and
// shielding bits exactly from the surviving records.

Task<absl::Status> StorageEngine::Impl::CompleteStorageStartup() {
  co_return co_await bycorf::SubmitTo(0, [this] {
    // Startup completion is a local recovery fact, not serving readiness.
    // Do not reset population completeness on a repeated notification.
    tomb_raider_startup_complete_.store(true, std::memory_order_release);
    return absl::OkStatus();
  });
}

Task<absl::Status> StorageEngine::Impl::ConfigureTombRaider(
    TombRaiderConfigUpdate update) {
  co_return co_await bycorf::SubmitTo(
      0, [this, update] { return ApplyTombRaiderConfig(update); });
}

Task<absl::StatusOr<StorageEngine::Impl::PopulationChangeToken>>
StorageEngine::Impl::BeginPopulationChange(std::uint64_t session_id) {
  if (session_id == 0)
    co_return absl::InvalidArgumentError("invalid population change session");
  if (bycorf::ThisWorker().id_ != 0) {
    co_return co_await bycorf::SubmitTaskTo(
        0, [this, session_id] { return BeginPopulationChange(session_id); });
  }
  auto [it, inserted] =
      tomb_raider_population_changes_.try_emplace(session_id, 0);
  if (inserted) {
    it->second = tomb_raider_population_generation_.fetch_add(
                     1, std::memory_order_acq_rel) +
                 1;
    tomb_raider_population_holds_.store(tomb_raider_population_changes_.size(),
                                        std::memory_order_release);
  }
  const auto generation = it->second;
  while (tomb_raider_running_.load(std::memory_order_acquire)) {
    co_await tomb_raider_round_finished_.Wait();
  }
  // Cancellation/supersession can run while the round drains. Never revive
  // a removed hold or authorize the old caller to start a destructive reset.
  it = tomb_raider_population_changes_.find(session_id);
  if (it == tomb_raider_population_changes_.end() || it->second != generation) {
    co_return absl::CancelledError("population change was superseded");
  }
  co_return PopulationChangeToken{session_id, generation};
}

Task<absl::Status> StorageEngine::Impl::CompletePopulationChange(
    PopulationChangeToken token) {
  co_return co_await bycorf::SubmitTo(0, [this, token] {
    auto it = tomb_raider_population_changes_.find(token.session_id_);
    if (it == tomb_raider_population_changes_.end() ||
        it->second != token.generation_)
      return absl::FailedPreconditionError("population change is not active");
    const bool current = it->second == tomb_raider_population_generation_.load(
                                           std::memory_order_acquire);
    if (current && (ReplicaRecoveryFenced() || RuntimeFailureLatched())) {
      return absl::FailedPreconditionError("population is still incomplete");
    }
    tomb_raider_population_changes_.erase(it);
    if (current)
      tomb_raider_population_complete_.store(true, std::memory_order_release);
    tomb_raider_population_holds_.store(tomb_raider_population_changes_.size(),
                                        std::memory_order_release);
    return current
               ? absl::OkStatus()
               : absl::FailedPreconditionError("stale population completion");
  });
}

Task<absl::Status> StorageEngine::Impl::CancelPopulationChange(
    PopulationChangeToken token) {
  co_return co_await bycorf::SubmitTo(0, [this, token] {
    auto it = tomb_raider_population_changes_.find(token.session_id_);
    if (it != tomb_raider_population_changes_.end() &&
        it->second == token.generation_)
      tomb_raider_population_changes_.erase(it);
    tomb_raider_population_holds_.store(tomb_raider_population_changes_.size(),
                                        std::memory_order_release);
    return absl::OkStatus();
  });
}

std::string_view StorageEngine::Impl::TombRaiderBlockedReason() const noexcept {
  if (shutdown_flush_requested_.load(std::memory_order_acquire))
    return "shutdown";
  if (RuntimeFailureLatched()) return "storage_failure";
  if (!tomb_raider_startup_complete_.load(std::memory_order_acquire))
    return "startup";
  if (tomb_raider_population_holds_.load(std::memory_order_acquire) != 0)
    return "population_change";
  if (!tomb_raider_population_complete_.load(std::memory_order_acquire) ||
      ReplicaRecoveryFenced())
    return "incomplete_population";
  return "none";
}

bool StorageEngine::Impl::TombRaiderRoundValid(
    TombRaiderRound& round, const WorkerStore* store) const noexcept {
  bool valid =
      !round.cancelled_.load(std::memory_order_acquire) &&
      !TombRaiderShouldForfeit() &&
      round.population_generation_ ==
          tomb_raider_population_generation_.load(std::memory_order_acquire) &&
      round.index_generation_ ==
          tomb_raider_index_generation_.load(std::memory_order_acquire);
  for (std::uint8_t db = 0; valid && db < options_.database_count_; ++db) {
    valid = round.db_epochs_[db] == DbEpoch(db) &&
            (store == nullptr || round.indexes_[store->worker_->id()][db] ==
                                     store->index_generations_[db]);
  }
  if (!valid) round.cancelled_.store(true, std::memory_order_release);
  return valid;
}

absl::Status StorageEngine::Impl::ApplyTombRaiderConfig(
    TombRaiderConfigUpdate update) {
  TombRaiderMode mode =
      tomb_raider_config_.mode_.load(std::memory_order_relaxed);
  bool reschedule = false;
  auto begin_reschedule = [this] {
    tomb_raider_config_.generation_.fetch_add(1, std::memory_order_acq_rel);
  };
  switch (update.action_) {
    case TombRaiderConfigAction::kOff:
      if (mode == TombRaiderMode::kOff) {
        return absl::OkStatus();
      }
      begin_reschedule();
      tomb_raider_config_.last_mode_.store(mode, std::memory_order_relaxed);
      mode = TombRaiderMode::kOff;
      reschedule = true;
      break;
    case TombRaiderConfigAction::kOn:
      if (mode != TombRaiderMode::kOff) {
        return absl::OkStatus();
      }
      mode = tomb_raider_config_.last_mode_.load(std::memory_order_relaxed);
      if (mode == TombRaiderMode::kInterval &&
          tomb_raider_config_.interval_ms_.load(std::memory_order_relaxed) ==
              0) {
        return absl::Status(absl::StatusCode::kFailedPrecondition,
                            "no previous tomb raider schedule");
      }
      begin_reschedule();
      reschedule = true;
      break;
    case TombRaiderConfigAction::kInterval:
      if (update.value_ == 0 ||
          update.value_ > static_cast<std::uint64_t>(
                              std::chrono::milliseconds::max().count())) {
        return absl::Status(absl::StatusCode::kInvalidArgument,
                            "invalid tomb raider interval");
      }
      begin_reschedule();
      tomb_raider_config_.interval_ms_.store(update.value_,
                                             std::memory_order_relaxed);
      mode = TombRaiderMode::kInterval;
      tomb_raider_config_.last_mode_.store(mode, std::memory_order_relaxed);
      reschedule = true;
      break;
    case TombRaiderConfigAction::kBlockSleep:
      if (update.value_ > std::numeric_limits<std::uint32_t>::max()) {
        return absl::Status(absl::StatusCode::kInvalidArgument,
                            "invalid tomb raider block sleep");
      }
      tomb_raider_config_.block_sleep_ms_.store(
          static_cast<std::uint32_t>(update.value_), std::memory_order_release);
      return absl::OkStatus();
    case TombRaiderConfigAction::kDaily:
      if (update.value_ >= 24 * 60 * 60) {
        return absl::Status(absl::StatusCode::kInvalidArgument,
                            "invalid tomb raider daily time");
      }
      begin_reschedule();
      tomb_raider_config_.daily_second_.store(
          static_cast<std::uint32_t>(update.value_), std::memory_order_relaxed);
      mode = TombRaiderMode::kDaily;
      tomb_raider_config_.last_mode_.store(mode, std::memory_order_relaxed);
      reschedule = true;
      break;
  }

  if (!reschedule) {
    return absl::OkStatus();
  }
  tomb_raider_config_.mode_.store(mode, std::memory_order_relaxed);
  tomb_raider_config_.generation_.fetch_add(1, std::memory_order_release);
  return absl::OkStatus();
}

Task<StorageEngine::Impl::TombstoneTotals>
StorageEngine::Impl::CountTombstonesLocal(WorkerStore& store) {
  TombstoneTotals totals;
  std::size_t steps = 0;
  for (auto& partition : store.partitions_) {
    for (std::uint8_t db = 0; db < options_.database_count_; ++db) {
      const auto* index = partition.indexes_.Get(db);
      if (index == nullptr) continue;
      const std::size_t tombstones =
          index->size() - partition.live_key_count_[db];
      if (tombstones == 0) continue;
      totals.count_ += tombstones;
      // Nothing keeps the sizes of the tombstones, but the full-sync estimate
      // gives the average size of the keys.
      const std::size_t key_bytes = AverageKeyBytes(partition, db);
      totals.disk_bytes_ +=
          tombstones *
          RecordHeaderBytes(key_bytes, key_bytes > kInlineKeyMaxBytes);
    }
    if (++steps % 256 == 0) co_await bycorf::Yield(*store.worker_);
  }
  co_return totals;
}

Task<std::size_t> StorageEngine::Impl::TombstonesUnderMemoryPressure() {
  std::size_t total = 0;
  for (unsigned target = 0; target < worker_count_; ++target) {
    // Sample the published counters before sending work to another worker.
    // A stale low reading only postpones the check until the next poll. The
    // owner confirms pressure before walking its partition indexes.
    const auto stats = GetWorkerMemoryStats(target);
    const auto limit = stats.retained_limit_bytes_;
    const auto threshold = limit - limit / 20;
    if (stats.retained_bytes_ <= threshold &&
        stats.admission_pending_bytes_ <= threshold - stats.retained_bytes_ &&
        stats.fullsync_reserved_bytes_ <=
            threshold - stats.retained_bytes_ - stats.admission_pending_bytes_)
      continue;
    total += co_await bycorf::SubmitTaskTo(
        target, [this, target, limit]() -> Task<std::size_t> {
          if (!WouldExceedMemoryLimit(limit / 20)) co_return 0;
          const std::size_t tombstones =
              (co_await CountTombstonesLocal(*stores_[target])).count_;
          co_return tombstones >= limit / kMemoryBytesPerTombstone ? tombstones
                                                                   : 0;
        });
  }
  co_return total;
}

Task<std::size_t> StorageEngine::Impl::TombstonesOnFullDevice() {
  std::vector<std::size_t> free(devices_.size());
  for (std::size_t device = 0; device < devices_.size(); ++device) {
    free[device] = co_await bycorf::SubmitTo(
        device_allocators_[device]->owner_,
        [this, device] { return FreeBlocks(device); });
  }
  const auto refuses = [&](std::size_t device, AllocationPurpose purpose) {
    return free[device] <= ReservedBlocks(device, purpose);
  };
  std::vector<std::size_t> all_devices(devices_.size());
  std::iota(all_devices.begin(), all_devices.end(), std::size_t{0});
  std::vector<bool> counted(devices_.size());
  std::uint64_t reserve = 0;
  bool refuses_deletions = false;
  TombstoneTotals total;
  for (unsigned target = 0; target < worker_count_; ++target) {
    // Writers try every device, so one with free blocks is enough for them. On
    // SPDK they can use only the home devices of their worker, and startup has
    // fixed these.
    const std::vector<std::size_t>& usable =
        bycorf::SpdkStorageEnabled() ? stores_[target]->home_devices_
                                     : all_devices;
    const auto all_refuse = [&](AllocationPurpose purpose) {
      return std::ranges::all_of(
          usable, [&](std::size_t device) { return refuses(device, purpose); });
    };
    if (!all_refuse(AllocationPurpose::kForeground)) continue;
    refuses_deletions |= all_refuse(AllocationPurpose::kDelete);
    for (const std::size_t device : usable) {
      if (!counted[device]) reserve += DefragReserveForDevice(device);
      counted[device] = true;
    }
    const auto local = co_await bycorf::SubmitTaskTo(
        target, [this, target]() -> Task<TombstoneTotals> {
          co_return co_await CountTombstonesLocal(*stores_[target]);
        });
    total.count_ += local.count_;
    total.disk_bytes_ += local.disk_bytes_;
  }
  // The estimate uses the average size of all keys, and the deleted ones can be
  // much longer. If even deletions find no block any more, it is enough that
  // the tombstones could have used that space.
  const std::uint64_t most_bytes =
      refuses_deletions ? total.count_ * RecordHeaderBytes(kInlineKeyMaxBytes)
                        : total.disk_bytes_;
  const bool enough = std::max(total.disk_bytes_, most_bytes) >=
                      reserve * kStorageBlockBytes / kFullDeviceTombstoneShare;
  co_return enough ? total.count_ : 0;
}

void StorageEngine::Impl::NoteTombRaiderResult(WorkerStore& store,
                                               const absl::Status& result) {
  if (result.ok()) return;
  spdlog::error("tomb raider round failed: {}", result.message());
  // Memory pressure is retryable, and so is a read that a busy device refused
  // (EAGAIN). Data/IO faults must not silently turn a failed sweep into
  // permission to reap or repeatedly scan bad media.
  if (!absl::IsResourceExhausted(result) && !absl::IsUnavailable(result) &&
      !absl::IsCancelled(result))
    LatchRuntimeFailure(store);
}

Task<bool> StorageEngine::Impl::MakeRoomOnFullDevice(
    WorkerStore& store, FullDeviceSchedule& schedule) {
  using std::chrono::steady_clock;
  if (steady_clock::now() < schedule.next_ || TombRaiderShouldForfeit() ||
      refused_writes_.load(std::memory_order_relaxed) ==
          schedule.refused_writes_)
    co_return false;
  // The caller has checked the mode, but it can change at every wait below. A
  // round that already runs goes on, and no other one may follow.
  const auto configured =
      tomb_raider_config_.generation_.load(std::memory_order_acquire);
  const auto switched_off = [&] {
    return tomb_raider_config_.generation_.load(std::memory_order_acquire) !=
               configured &&
           tomb_raider_config_.mode_.load(std::memory_order_relaxed) ==
               TombRaiderMode::kOff;
  };
  const std::size_t tombstones = co_await TombstonesOnFullDevice();
  if (tombstones == 0 || switched_off() || TombRaiderShouldForfeit()) {
    schedule.next_ = steady_clock::now() + kMaxScheduleSleep;
    co_return false;
  }
  const auto started = steady_clock::now();
  const auto reaped =
      [this, before = tomb_raider_reaped_.load(std::memory_order_relaxed)] {
        return tomb_raider_reaped_.load(std::memory_order_relaxed) - before;
      };
  tomb_raider_space_rounds_.fetch_add(1, std::memory_order_relaxed);
  auto result = co_await RunTombRaider();
  // Deletions at random leave some garbage in every block, too little for
  // defrag, and this garbage keeps the tombstones needed. Compaction costs more
  // than a round, so it only follows one that left most of them.
  const bool compact = result.ok() && reaped() < tombstones / 2 &&
                       !switched_off() && !TombRaiderShouldForfeit() &&
                       !defrag_config_.paused_.load(std::memory_order_acquire);
  if (compact) {
    tomb_raider_space_rounds_.fetch_add(1, std::memory_order_relaxed);
    result = co_await RunTombRaider(/*compact=*/true);
  }
  // Clients start these rounds, so a block that the device cannot read must not
  // stop the server. The round removes no tombstone that such a block may need.
  if (absl::IsUnknown(result)) {
    spdlog::warn("tomb raider: giving up a round for a full device: {}",
                 result.message());
  } else {
    NoteTombRaiderResult(store, result);
  }
  const auto ended = steady_clock::now();
  const auto duration = ended - started;
  spdlog::info(
      "tomb raider: device is full, {} of {} tombstones removed {}in {} ms",
      reaped(), tombstones, compact ? "with compaction " : "",
      std::chrono::duration_cast<std::chrono::milliseconds>(duration).count());
  // As long as the rounds help, they may use half of the time, because the
  // clients cannot write without them.
  const bool helped = result.ok() && reaped() >= tombstones / 8;
  schedule.next_ =
      ended + std::max<steady_clock::duration>(
                  kMinMemoryRoundPause,
                  helped ? duration : kMemoryRoundPauseFactor * duration);
  schedule.refused_writes_ = refused_writes_.load(std::memory_order_relaxed);
  co_return true;
}

Task<absl::Status> StorageEngine::Impl::TombRaiderLoop(WorkerStore* store) {
  std::uint64_t generation = 0;
  auto memory_check = std::chrono::steady_clock::now();
  FullDeviceSchedule full_device;
  std::chrono::steady_clock::duration memory_pause = kMinMemoryRoundPause;
  std::chrono::steady_clock::duration memory_rounds_time{0};
  bool repeat_round = false;
  auto interval_due = std::chrono::steady_clock::now();
  std::optional<std::chrono::system_clock::time_point> daily_due;
  while (!store->worker_->stop_requested() &&
         !shutdown_flush_requested_.load(std::memory_order_acquire)) {
    const auto configured =
        tomb_raider_config_.generation_.load(std::memory_order_acquire);
    const auto mode = tomb_raider_config_.mode_.load(std::memory_order_relaxed);
    if (configured != generation) {
      generation = configured;
      repeat_round = false;
      memory_rounds_time = {};
      interval_due =
          std::chrono::steady_clock::now() +
          std::chrono::milliseconds(
              tomb_raider_config_.interval_ms_.load(std::memory_order_relaxed));
      daily_due = mode == TombRaiderMode::kDaily
                      ? NextDailyTime(tomb_raider_config_.daily_second_.load(
                            std::memory_order_relaxed))
                      : std::nullopt;
    }
    bool due = mode == TombRaiderMode::kInterval &&
               std::chrono::steady_clock::now() >= interval_due;
    if (mode == TombRaiderMode::kDaily && daily_due &&
        std::chrono::system_clock::now() >= *daily_due) {
      due = true;
      // A blocked daily occurrence is skipped, never queued for catch-up.
      daily_due = NextDailyTime(
          tomb_raider_config_.daily_second_.load(std::memory_order_relaxed));
    }
    const auto restart_schedule = [&] {
      interval_due =
          std::chrono::steady_clock::now() +
          std::chrono::milliseconds(
              tomb_raider_config_.interval_ms_.load(std::memory_order_relaxed));
      if (mode == TombRaiderMode::kDaily)
        daily_due = NextDailyTime(
            tomb_raider_config_.daily_second_.load(std::memory_order_relaxed));
    };
    // These rounds go first, because they also give back memory.
    if (!due && mode != TombRaiderMode::kOff &&
        co_await MakeRoomOnFullDevice(*store, full_device)) {
      restart_schedule();
      continue;
    }
    // Without this, a server that is full of small keys refuses writes until
    // the next scheduled round, however many keys its clients delete.
    std::size_t for_memory = 0;
    if (!due && mode != TombRaiderMode::kOff && !TombRaiderShouldForfeit() &&
        (std::chrono::steady_clock::now() >= memory_check ||
         (repeat_round &&
          active_defrags_.load(std::memory_order_acquire) == 0 &&
          PendingDefrags() == 0))) {
      for_memory = co_await TombstonesUnderMemoryPressure();
#if LAVIK_FAULTS_ENABLED
      if (tomb_raider_test_hook_) {
        const auto hooked = co_await tomb_raider_test_hook_(
            TombRaiderTestPoint::kAfterMemoryCheck);
        if (!hooked.ok()) for_memory = 1;
      }
#endif
      // The count takes time. A schedule that has changed meanwhile applies
      // first: OFF must not be followed by another round.
      if (tomb_raider_config_.generation_.load(std::memory_order_acquire) !=
          generation)
        continue;
      if (for_memory == 0) {
        // If a repetition is no longer needed, the pause that the first round
        // caused still applies.
        if (!std::exchange(repeat_round, false))
          memory_check = std::chrono::steady_clock::now() + kMaxScheduleSleep;
        memory_rounds_time = {};
      }
    }
    if ((due || for_memory != 0) && !TombRaiderShouldForfeit()) {
      if (for_memory != 0)
        tomb_raider_memory_rounds_.fetch_add(1, std::memory_order_relaxed);
      const auto started = std::chrono::steady_clock::now();
      const auto result = co_await RunTombRaider();
      NoteTombRaiderResult(*store, result);
      if (for_memory != 0) {
        const auto ended = std::chrono::steady_clock::now();
        memory_rounds_time += ended - started;
        memory_check = ended + std::max(memory_pause, kMemoryRoundPauseFactor *
                                                          memory_rounds_time);
        const bool repeated = std::exchange(repeat_round, false);
        const bool helped = co_await TombstonesUnderMemoryPressure() <=
                            for_memory - for_memory / 8;
        if (helped) {
          memory_pause = kMinMemoryRoundPause;
        } else if (!repeated && result.ok() && !TombRaiderShouldForfeit() &&
                   tomb_raider_config_.generation_.load(
                       std::memory_order_acquire) == generation &&
                   !defrag_config_.paused_.load(std::memory_order_acquire)) {
          // Either the keys were deleted while the round ran, or most
          // tombstones guard an older value in a block that is too full for the
          // usual compaction. Compact such blocks and repeat the round once as
          // soon as that is done. The next pause covers both rounds.
          (void)co_await QueueDefragUpTo(kMemoryRoundMaxLivePermille);
          repeat_round = true;
        }
        if (!helped && !repeat_round) {
          memory_pause = std::min<std::chrono::steady_clock::duration>(
              memory_pause * 2, kMaxMemoryRoundPause);
        }
        if (!repeat_round) memory_rounds_time = {};
      }
      restart_schedule();
      // A configuration update while the round ran restarts its new schedule
      // at this completion on the next iteration.
      continue;
    }
    auto delay = std::chrono::duration_cast<std::chrono::milliseconds>(
        kMaxScheduleSleep);
    if (mode == TombRaiderMode::kInterval && !due)
      delay = ScheduleSleep(interval_due - std::chrono::steady_clock::now());
    if (mode == TombRaiderMode::kDaily && daily_due)
      delay = ScheduleSleep(*daily_due - std::chrono::system_clock::now());
    const auto waited = co_await bycorf::SleepFor(*store->worker_, delay);
    if (!waited.ok()) co_return waited;
  }
  co_return absl::OkStatus();
}

Task<absl::Status> StorageEngine::Impl::RunTombRaider(bool compact) {
  if (TombRaiderShouldForfeit()) {
    co_return absl::OkStatus();
  }
  bool expected = false;
  if (!tomb_raider_running_.compare_exchange_strong(
          expected, true, std::memory_order_acq_rel)) {
    co_return absl::OkStatus();
  }
  // The round counts as a settlement: its frames park on cross-worker hops,
  // so the shutdown drain must not finish under it. In exchange, every
  // phase aborts at its next block/batch boundary once shutdown or population
  // replacement requests forfeiture. A later round rebuilds the proof.
  active_settlements_.fetch_add(1, std::memory_order_acq_rel);
  struct RoundGuard {
    std::atomic<bool>* running_;
    std::atomic<std::uint32_t>* settlements_;
    AsyncNotification* finished_;
    Worker* worker_;
    ~RoundGuard() {
      settlements_->fetch_sub(1, std::memory_order_acq_rel);
      running_->store(false, std::memory_order_release);
      finished_->NotifyAll(*worker_);
    }
  } round_guard{&tomb_raider_running_, &active_settlements_,
                &tomb_raider_round_finished_, bycorf::ThisWorker().self_};

  if (TombRaiderShouldForfeit()) {
    co_return absl::OkStatus();
  }

  TombRaiderRound round;
  round.compact_ = compact;
  round.population_generation_ =
      tomb_raider_population_generation_.load(std::memory_order_acquire);
  round.index_generation_ =
      tomb_raider_index_generation_.load(std::memory_order_acquire);
  for (std::uint8_t db = 0; db < options_.database_count_; ++db)
    round.db_epochs_[db] = DbEpoch(db);
  round.indexes_.resize(worker_count_);
  for (unsigned target = 0; target < worker_count_; ++target) {
    co_await bycorf::SubmitTo(target, [this, target, &round] {
      round.indexes_[target] = stores_[target]->index_generations_;
      return true;
    });
    if (!TombRaiderRoundValid(round)) co_return absl::OkStatus();
  }

  // The reap must not start until every worker's sweep has finished: the
  // record that still needs a candidate may sit in the last unswept block.
  for (unsigned target = 0; target < worker_count_; ++target) {
    absl::Status marked = co_await bycorf::SubmitTaskTo(
        target, [this, target, &round]() -> Task<absl::Status> {
          co_return co_await TombMarkLocal(*stores_[target], round);
        });
    if (!marked.ok()) {
      co_return marked;
    }
    if (!TombRaiderRoundValid(round)) {
      co_return absl::OkStatus();
    }
  }
#if LAVIK_FAULTS_ENABLED
  if (tomb_raider_test_hook_) {
    auto hooked =
        co_await tomb_raider_test_hook_(TombRaiderTestPoint::kAfterMark);
    if (!hooked.ok()) co_return hooked;
    if (!TombRaiderRoundValid(round)) co_return absl::OkStatus();
  }
#endif
  for (unsigned target = 0; target < worker_count_; ++target) {
    absl::Status swept = co_await bycorf::SubmitTaskTo(
        target, [this, target, &round]() -> Task<absl::Status> {
          co_return co_await TombSweepLocal(*stores_[target], round);
        });
    if (!swept.ok()) {
      co_return swept;
    }
    if (!TombRaiderRoundValid(round)) {
      co_return absl::OkStatus();
    }
  }
  for (unsigned target = 0; target < worker_count_; ++target) {
    absl::Status reaped = co_await bycorf::SubmitTaskTo(
        target, [this, target, &round]() -> Task<absl::Status> {
          co_return co_await TombReapLocal(*stores_[target], round);
        });
    if (!reaped.ok()) {
      co_return reaped;
    }
    if (!TombRaiderRoundValid(round)) {
      co_return absl::OkStatus();
    }
  }
  tomb_raider_rounds_.fetch_add(1, std::memory_order_relaxed);
  co_return absl::OkStatus();
}

Task<absl::Status> StorageEngine::Impl::TombMarkLocal(WorkerStore& store,
                                                      TombRaiderRound& round) {
  std::size_t steps = 0;
  for (auto& partition : store.partitions_) {
    for (std::uint8_t db_id = 0; db_id < options_.database_count_; ++db_id) {
      if (!partition.indexes_.Get(db_id)) continue;
      auto& index = partition.indexes_[db_id];
      if (index.empty()) {
        continue;
      }
      std::uint64_t cursor = 0;
      do {
        if (!TombRaiderRoundValid(round, &store)) {
          co_return absl::OkStatus();  // forfeit the round
        }
        auto index_write = co_await AwaitAllIndexReaders(index);
        if (!TombRaiderRoundValid(round, &store)) co_return absl::OkStatus();
        cursor = index.Scan(cursor, [](RecordIndex::Entry& entry) {
          if (entry.value_.kind() == RecordKind::kTombstone ||
              (entry.value_.kind() == RecordKind::kValue &&
               entry.value_.shielding())) {
            entry.value_.set_unclaimed(true);
          }
        });
        index_write.Reset();
        if (++steps % 256 == 0) {
          co_await bycorf::Yield(*store.worker_);
        }
      } while (cursor != 0);
    }
  }
  co_return absl::OkStatus();
}

Task<absl::Status> StorageEngine::Impl::TombClaimLocal(
    WorkerStore& store, TombRaiderRound& round, std::vector<TombClaim> claims) {
  std::size_t handled = 0;
  for (const TombClaim& claim : claims) {
    if (!TombRaiderRoundValid(round, &store)) {
      co_return absl::OkStatus();
    }
    auto& partition = PartitionForKey(store, claim.key_);
    if (partition.replication_epoch_ == claim.replication_epoch_) {
      auto index_write = co_await AwaitIndexValueWrite(
          partition.indexes_[claim.db_id_], claim.digest_.value_);
      if (!TombRaiderRoundValid(round, &store)) co_return absl::OkStatus();
      auto resolved = co_await FindVerifiedEntry(
          store, partition.indexes_[claim.db_id_], claim.digest_, claim.key_);
#if LAVIK_FAULTS_ENABLED
      if (resolved.ok() && tomb_raider_test_hook_) {
        const auto hooked = co_await tomb_raider_test_hook_(
            TombRaiderTestPoint::kAfterClaimLookup);
        if (!hooked.ok()) co_return hooked;
        // A fault hook is itself an async boundary. Ordinary writes need not
        // advance a population generation, so never retain its raw result.
        if (!TombRaiderRoundValid(round, &store)) co_return absl::OkStatus();
        resolved = co_await FindVerifiedEntry(
            store, partition.indexes_[claim.db_id_], claim.digest_, claim.key_);
      }
#endif
      if (!resolved.ok()) {
        if (absl::IsAborted(resolved.status())) {
          round.cancelled_.store(true, std::memory_order_release);
          co_return absl::OkStatus();
        }
        // The key of an indexed entry can be stored apart from it. See the
        // sweep for why a transaction block is treated differently.
        if (claim.transaction_ && !absl::IsCancelled(resolved.status())) {
          spdlog::warn(
              "worker[{}] tomb raider cannot look up the key of a value in a "
              "transaction block, giving up this round: {}",
              store.worker_->id(), resolved.status().message());
          round.cancelled_.store(true, std::memory_order_release);
          co_return absl::OkStatus();
        }

        co_return resolved.status();
      }
      if (!TombRaiderRoundValid(round, &store)) co_return absl::OkStatus();
      if (partition.replication_epoch_ != claim.replication_epoch_) {
        round.cancelled_.store(true, std::memory_order_release);
        co_return absl::OkStatus();
      }
      auto* entry = *resolved;
      // A replica in a full sync writes a command and its TTL effect with one
      // sequence, so either a tombstone or a newer expiring value can share it
      // with the older value that it replaced. Exclude only the indexed record
      // itself by comparing its physical coordinates.
      const bool same_record =
          entry != nullptr && claim.block_id_ == entry->value_.block_id() &&
          claim.record_offset_ == entry->value_.record_offset();
      const bool older =
          entry != nullptr &&
          (claim.mutation_sequence_ < entry->value_.mutation_sequence() ||
           (claim.mutation_sequence_ == entry->value_.mutation_sequence() &&
            (entry->value_.kind() == RecordKind::kTombstone || !same_record)));
      if (older && entry->value_.unclaimed()) {
        entry->value_.set_unclaimed(false);
      }
    }
    if (++handled % 256 == 0) {
      co_await bycorf::Yield(*store.worker_);
    }
  }
  co_return absl::OkStatus();
}

Task<absl::Status> StorageEngine::Impl::TombSweepLocal(WorkerStore& store,
                                                       TombRaiderRound& round) {
  const FixedBuffer sweep =
      store.buffers_.maintenance_read_buffer(MaintenanceReadKind::kTombRaider);

  struct BlockSnapshot {
    std::uint64_t block_id_ = 0;
    std::uint64_t allocation_epoch_ = 0;
    std::uint32_t disk_bytes_ = 0;
    std::uint32_t committed_bytes_ = 0;
    bool transaction_ = false;
  };
  // Later appends publish an unclaimed=false index entry, withdrawing that
  // key's candidate. Relocation only moves index-current records and likewise
  // clears the mark; older, obsolete values are dropped rather than moved.
  // Thus neither later blocks nor later tails extend this round's proof.
  // Transaction blocks count too: until the cleaner retires one, recovery
  // still replays the committed values in it.
  // A retiring block can already be absent from this runtime walk while
  // recovery still sees its allocated bitmap bit. Wait for its durable
  // retirement before taking the snapshot, without discarding this round's
  // marks. No worker-local state changes between the final check and the walk.
  while (store.pending_record_block_retirements_ != 0) {
    if (!TombRaiderRoundValid(round, &store)) co_return absl::OkStatus();
#if LAVIK_FAULTS_ENABLED
    if (tomb_raider_test_hook_) {
      auto status = co_await tomb_raider_test_hook_(
          TombRaiderTestPoint::kBeforeRetirementWait);
      if (!status.ok()) co_return status;
    }
#endif
    auto waited =
        co_await bycorf::SleepFor(*store.worker_, std::chrono::milliseconds(1));
    if (!waited.ok()) co_return waited;
  }
  if (!TombRaiderRoundValid(round, &store)) co_return absl::OkStatus();
  const auto holds_values = [](const BlockState& state) {
    return state.kind_ == BlockKind::kRecords ||
           state.kind_ == BlockKind::kTransaction;
  };
  std::vector<BlockSnapshot> blocks;
  std::vector<std::size_t> staged_blocks;
  ForEachOwnedBlock(store, [&](std::uint64_t block_id, BlockState& state) {
    if (holds_values(state) && state.committed_bytes_ > kBlockHeaderBytes) {
      const auto* slot = StagingFor(store, state);
      const auto durable = slot ? slot->durable_bytes_ : state.committed_bytes_;
      if (durable < state.committed_bytes_)
        staged_blocks.push_back(blocks.size());
      blocks.push_back(BlockSnapshot{
          .block_id_ = block_id,
          .allocation_epoch_ = state.allocation_epoch_,
          .disk_bytes_ = durable,
          .committed_bytes_ = state.committed_bytes_,
          .transaction_ = state.kind_ == BlockKind::kTransaction,
      });
    }
  });

  const auto present = [&](const BlockSnapshot& snapshot) {
    const auto* state = FindBlockState(store, snapshot.block_id_);
    return state != nullptr &&
           state->allocation_epoch_ == snapshot.allocation_epoch_ &&
           holds_values(*state) && !state->freeing_;
  };
  // Defrag may retire any snapshot block while we yield. Preserve the scan's
  // progress and wait only for the durability evidence needed to skip it.
  // No source pin or storage/key/allocator lock is held across this wait.
  const auto await_block =
      [&](const BlockSnapshot& snapshot) -> Task<absl::StatusOr<bool>> {
    while (TombRaiderRoundValid(round, &store)) {
      const auto* state = FindBlockState(store, snapshot.block_id_);
      if (state != nullptr) {
        // Reuse is published only after the old bitmap clear is durable.
        if (state->allocation_epoch_ != snapshot.allocation_epoch_)
          co_return false;
        if (!holds_values(*state)) {
          // A kind change without a new allocation cannot prove retirement.
          round.cancelled_.store(true, std::memory_order_release);
          co_return false;
        }
        if (!state->freeing_) co_return true;
        // Freeing can wait for readers before incrementing the retirement
        // counter. A zero counter alone cannot certify this allocation gone.
      } else if (store.pending_record_block_retirements_ == 0) {
        co_return false;
      }
#if LAVIK_FAULTS_ENABLED
      if (tomb_raider_test_hook_) {
        auto status = co_await tomb_raider_test_hook_(
            TombRaiderTestPoint::kBeforeRetirementWait);
        if (!status.ok()) co_return status;
      }
#endif
      auto waited = co_await bycorf::SleepFor(*store.worker_,
                                              std::chrono::milliseconds(1));
      if (!waited.ok()) co_return waited;
    }
    co_return false;
  };

  std::vector<std::vector<TombClaim>> pending(worker_count_);
  auto flush_claims = [&](unsigned owner) -> Task<absl::Status> {
    if (!TombRaiderRoundValid(round, &store)) {
      pending[owner].clear();
      co_return absl::OkStatus();
    }
    std::vector<TombClaim> batch = std::move(pending[owner]);
    pending[owner].clear();
    if (batch.empty()) {
      co_return absl::OkStatus();
    }
    if (owner == store.worker_->id()) {
      co_return co_await TombClaimLocal(store, round, std::move(batch));
    }
    co_return co_await bycorf::SubmitTaskTo(
        owner,
        [this, owner, &round,
         batch = std::move(batch)]() mutable -> Task<absl::Status> {
          co_return co_await TombClaimLocal(*stores_[owner], round,
                                            std::move(batch));
        });
  };

  auto scan_records = [&](const BlockSnapshot& snapshot, const std::byte* data,
                          std::uint32_t begin, std::uint32_t end,
                          bool pinned) -> Task<absl::Status> {
    std::uint32_t record_offset = begin;
    std::size_t decoded = 0;
    while (record_offset < end) {
      if (!TombRaiderRoundValid(round, &store)) co_return absl::OkStatus();
      // A private disk image can outlive its block across a claim/key lookup.
      // A staging scan holds a pin instead: waiting for retirement here would
      // deadlock the freeing task that is itself waiting for that pin.
      if (!pinned && !present(snapshot)) {
        auto available = co_await await_block(snapshot);
        if (!available.ok()) co_return available.status();
        if (!TombRaiderRoundValid(round, &store)) co_return absl::OkStatus();
        // Already issued prefix claims only keep tombstones alive. Retaining
        // them after durable block retirement is conservative; the unscanned
        // suffix is now unreachable by recovery and needs no further claims.
        if (!*available) break;
        continue;  // Re-resolve after the wait before decoding this record.
      }
      const std::optional<std::uint32_t> next =
          NextRecordOffset(data, record_offset, end);
      if (next.has_value() && *next != record_offset) {
        record_offset = *next;
        continue;
      }
      RecordHeader record{};
      std::string_view record_key;
      std::span<const std::byte> record_bytes(data + record_offset,
                                              end - record_offset);
      if (!next.has_value() ||
          !DecodeRecordHeader(record_bytes, &record, &record_key) ||
          record.allocation_epoch_ != snapshot.allocation_epoch_ ||
          record.total_disk_bytes_ == 0 ||
          record_offset + record.total_disk_bytes_ > end) {
        // Both ranges end behind a record or its zero padding, and the check
        // above excludes a retired block. So this image is damaged, and the
        // values behind this point are unknown. The disk can still be intact,
        // and then recovery reads them. Keep all tombstones, as for a
        // transaction block that cannot be read.
        spdlog::warn(
            "worker[{}] tomb raider found a damaged record in block {} at byte "
            "{}, giving up this round",
            store.worker_->id(), snapshot.block_id_, record_offset);
        round.cancelled_.store(true, std::memory_order_release);
        co_return absl::OkStatus();
      }
      const std::uint32_t current_offset = record_offset;
      record_offset += record.total_disk_bytes_;
      // A clock correction can make an expired value visible to recovery
      // again. Protect the marker until the older record is physically
      // retired, even for natural expiry and after a restart. An obsolete
      // database epoch, in contrast, cannot become current again.
      // Skip the pages of a grouped value before loading their key: recovery
      // reads them only through a root, and the root is a record of its own.
      if (record.kind_ == RecordKind::kValue && !record.auxiliary_group_ &&
          record.db_id_ < options_.database_count_ &&
          record.db_epoch_ == round.db_epochs_[record.db_id_]) {
        std::string loaded_key;
        if (record.key_indirect_) [[unlikely]] {
          // Resolve on this physical owner before yielding. The per-block
          // reference owns the handle; looking up its UUID on another worker
          // could race retirement of this already-copied source block.
          const auto refs = store.indirect_key_references_.find(
              {snapshot.block_id_, snapshot.allocation_epoch_});
          if (refs == store.indirect_key_references_.end())
            co_return absl::DataLossError(
                "indirect key block has no references");
          const auto ref =
              refs->second.find(record_offset - record.total_disk_bytes_);
          if (ref == refs->second.end())
            co_return absl::DataLossError("indirect key record has no UUID");
          auto pin = ref->second;
          auto original = co_await LoadIndirectKey(*pin->key_);
          if (!original.ok()) {
            if (absl::IsAborted(original.status())) {
              round.cancelled_.store(true, std::memory_order_release);
              co_return absl::OkStatus();
            }
            if (!snapshot.transaction_ || absl::IsCancelled(original.status()))
              co_return original.status();
            // The transaction cleaner leaves this record in place, and the
            // engine goes on. The value can still need any tombstone, so keep
            // them all, as for an unreadable transaction block below.
            spdlog::warn(
                "worker[{}] tomb raider cannot read the key of a value in "
                "transaction block {}, giving up this round: {}",
                store.worker_->id(), snapshot.block_id_,
                original.status().message());
            round.cancelled_.store(true, std::memory_order_release);
            co_return absl::OkStatus();
          }
          if (!TombRaiderRoundValid(round, &store)) co_return absl::OkStatus();
          loaded_key = std::move(*original);
          if (loaded_key.size() != record.key_bytes_)
            co_return absl::DataLossError("indirect key length mismatch");
          record_key = loaded_key;
        }

        const unsigned key_owner = OwnerForKey(record_key);
        pending[key_owner].push_back(TombClaim{
            .mutation_sequence_ = record.mutation_sequence_,
            .replication_epoch_ = record.replication_epoch_,
            .block_id_ = snapshot.block_id_,
            .record_offset_ = current_offset,
            .digest_ = ComputeDigest(record_key),
            .key_ = std::string(record_key),
            .db_id_ = record.db_id_,
            .transaction_ = snapshot.transaction_,
        });
        if (pending[key_owner].size() >= 512) {
          absl::Status flushed = co_await flush_claims(key_owner);
          if (!flushed.ok()) {
            co_return flushed;
          }
        }
      }
      if (++decoded % 256 == 0) {
        if (!TombRaiderRoundValid(round, &store)) {
          co_return absl::OkStatus();
        }
        co_await bycorf::Yield(*store.worker_);
      }
    }
    co_return absl::OkStatus();
  };

  // Capture both ranges before any scan can yield. A write buffer may already
  // have been rebound, so only [durable, committed) belongs to staging; older
  // pages remain on disk. Pin one buffer at a time across key loads and claim
  // batches, then release it before disk-prefix reads, pacing, or retirement
  // waits.
#if LAVIK_FAULTS_ENABLED
  if (!staged_blocks.empty() && tomb_raider_test_hook_) {
    auto hooked = co_await tomb_raider_test_hook_(
        TombRaiderTestPoint::kAfterSweepSnapshot);
    if (!hooked.ok()) co_return hooked;
  }
#endif
  for (const auto index : staged_blocks) {
    auto& snapshot = blocks[index];
    auto available = co_await await_block(snapshot);
    if (!available.ok()) co_return available.status();
    if (!TombRaiderRoundValid(round, &store)) co_return absl::OkStatus();
    if (!*available) {
      snapshot.disk_bytes_ = 0;
      continue;
    }
    auto* state = FindBlockState(store, snapshot.block_id_);
    auto* slot = StagingFor(store, *state);
    if (slot == nullptr || slot->write_buffer_id_ == 0 ||
        slot->buffer_begin_ > snapshot.disk_bytes_) {
      // This tail was flushed and its slot returned while an earlier scan
      // yielded. Returning a slot requires its whole dirty tail to be durable;
      // scan the captured range on disk, never the replacement buffer's bytes.
      const auto durable =
          slot ? slot->durable_bytes_ : state->committed_bytes_;
      if (durable < snapshot.committed_bytes_)
        co_return absl::InternalError(
            "tomb sweep lost an unflushed staging tail");
      snapshot.disk_bytes_ = snapshot.committed_bytes_;
      continue;
    }
    const auto buffer = StagingBufferFor(store, *state);
    if (!buffer.data_ || buffer.size_ < snapshot.committed_bytes_)
      co_return absl::InternalError("invalid tomb sweep staging buffer");
    state->PinLocal();
    absl::Cleanup unpin = [&] {
      UnpinBlock(store, *state, snapshot.block_id_);
    };
#if LAVIK_FAULTS_ENABLED
    if (tomb_raider_test_hook_) {
      auto hooked = co_await tomb_raider_test_hook_(
          TombRaiderTestPoint::kAfterStagingPin);
      if (!hooked.ok()) co_return hooked;
    }
#endif
    auto scanned =
        co_await scan_records(snapshot, buffer.data_, snapshot.disk_bytes_,
                              snapshot.committed_bytes_, true);
    if (!scanned.ok()) co_return scanned;
  }
  if (!TombRaiderRoundValid(round, &store)) co_return absl::OkStatus();
  for (unsigned owner = 0; owner < worker_count_; ++owner) {
    auto flushed = co_await flush_claims(owner);
    if (!flushed.ok()) co_return flushed;
  }
#if LAVIK_FAULTS_ENABLED
  if (!staged_blocks.empty() && tomb_raider_test_hook_) {
    auto hooked = co_await tomb_raider_test_hook_(
        TombRaiderTestPoint::kAfterStagingSweep);
    if (!hooked.ok()) co_return hooked;
  }
#endif

  // Blocks with less than half of the usual garbage are not worth the writes.
  std::uint64_t min_garbage_permille = kFullDeviceMinGarbagePermille;
  if (round.compact_) {
    std::uint64_t used = 0;
    std::uint64_t garbage = 0;
    for (const BlockSnapshot& snapshot : blocks) {
      if (snapshot.transaction_ || !present(snapshot)) continue;
      const auto* state = FindBlockState(store, snapshot.block_id_);
      const std::uint64_t bytes = state->committed_bytes_ - kBlockHeaderBytes;
      used += bytes;
      garbage += bytes - std::min<std::uint64_t>(state->live_bytes_, bytes);
    }
    if (used != 0)
      min_garbage_permille =
          std::max(min_garbage_permille, garbage * 1000 / used / 2);
  }
  const auto worth_compacting = [&](const BlockSnapshot& snapshot) {
    if (snapshot.transaction_ || !present(snapshot)) return false;
    const auto* state = FindBlockState(store, snapshot.block_id_);
    // Defrag takes the queued ones.
    if (state->defrag_queued_ || state->release_pending_) return false;
    const std::uint64_t used = state->committed_bytes_ - kBlockHeaderBytes;
    return (used - std::min<std::uint64_t>(state->live_bytes_, used)) * 1000 >=
           used * min_garbage_permille;
  };
  bool compact = round.compact_;
  for (const BlockSnapshot& snapshot : blocks) {
    if (!TombRaiderRoundValid(round, &store)) {
      co_return absl::OkStatus();  // forfeit the round
    }
    bool compacted = false;
    if (compact && !defrag_config_.paused_.load(std::memory_order_acquire) &&
        worth_compacting(snapshot)) {
      compacted = true;
      // Once the block is gone, its old values need no tombstones. The records
      // that moved were current, so no tombstone of this round guards them. A
      // block that stays, for example because of a reader, is swept as usual.
      auto cleaned = co_await CleanBlockLocked(
          store, snapshot.block_id_, MaintenanceReadKind::kTombRaider, &round);
      if (cleaned.ok()) {
        RecordDefragMetric(DefragMetricResult::kSuccess);
      } else if (!absl::IsCancelled(cleaned) && !absl::IsUnavailable(cleaned)) {
        spdlog::warn("worker[{}] tomb raider cannot compact block {}: {}",
                     store.worker_->id(), snapshot.block_id_,
                     cleaned.message());
        // Without a free block the next ones would fail as well.
        if (absl::IsResourceExhausted(cleaned)) compact = false;
      }
      if (!TombRaiderRoundValid(round, &store)) co_return absl::OkStatus();
    }
    bool retired = false;
    while (!present(snapshot)) {
      auto available = co_await await_block(snapshot);
      if (!available.ok()) co_return available.status();
      if (!TombRaiderRoundValid(round, &store)) co_return absl::OkStatus();
      if (!*available) {
        retired = true;
        break;
      }
    }
    // The compaction read and rewrote the block, so the pause below still
    // applies.
    if (retired && !compacted) continue;
    const auto committed = snapshot.disk_bytes_;
    if (!retired && committed > kBlockHeaderBytes) {
      const auto [file_id, block_offset] = FileOffset(snapshot.block_id_);
      // Keep only one chunk in flight and assemble the complete block before
      // decoding: records may cross chunk boundaries. Subranges retain the
      // original buffer registration and direct-I/O alignment.
      const auto read_bytes = AlignDirect(committed);
      // Nothing has yielded since the block was found present. The pin keeps it
      // allocated until every read has ended and a device error is remembered;
      // otherwise a block with a bad sector could take new values meanwhile.
      auto* source = FindBlockState(store, snapshot.block_id_);
      source->PinLocal();
      absl::Cleanup unpin = [&] {
        UnpinBlock(store, *source, snapshot.block_id_);
      };
      for (std::size_t read_offset = 0; read_offset < read_bytes;
           read_offset += kSweepReadChunkBytes) {
        auto part = sweep;
        part.data_ += read_offset;
        part.size_ = std::min(kSweepReadChunkBytes, read_bytes - read_offset);
        absl::StatusOr<std::size_t> read = std::size_t{0};
        for (unsigned tries = 1;; ++tries) {
          read = co_await ReadStorageBuffer(
              *store.worker_, store.files_[file_id], part,
              store.buffers_.workspace_registered(part),
              block_offset + read_offset);
#if LAVIK_FAULTS_ENABLED
          if (tomb_raider_test_hook_) {
            const auto injected = co_await tomb_raider_test_hook_(
                snapshot.transaction_
                    ? TombRaiderTestPoint::kTransactionBlockRead
                    : TombRaiderTestPoint::kRecordBlockRead);
            if (!injected.ok()) read = injected;
          }
#endif
          if (!absl::IsUnavailable(read.status()) || tries == kRefusedReadTries)
            break;
          auto waited =
              co_await bycorf::SleepFor(*store.worker_, kRefusedReadPause);
          if (!waited.ok()) co_return waited;
          if (!TombRaiderRoundValid(round, &store)) co_return absl::OkStatus();
        }
        if (!read.ok() || *read != part.size_) {
          // The device has caused both, so both have the code of its errors.
          const absl::Status failed =
              read.ok() ? absl::UnknownError(
                              "short block read during tomb raider sweep")
                        : read.status();
          if (!read.ok()) NoteReadError(snapshot.block_id_, failed);
          if (!snapshot.transaction_ || absl::IsCancelled(failed))
            co_return failed;
          // The transaction cleaner leaves an unreadable block in place and the
          // engine goes on. Values in it can still need any tombstone, so give
          // up the round and keep them all, but do not stop the engine.
          spdlog::warn(
              "worker[{}] tomb raider cannot read transaction block {} (file "
              "{}, offset {}), giving up this round: {}",
              store.worker_->id(), snapshot.block_id_, file_id, block_offset,
              failed.message());
          round.cancelled_.store(true, std::memory_order_release);
          co_return absl::OkStatus();
        }
        if (!TombRaiderRoundValid(round, &store)) co_return absl::OkStatus();
      }
      // The scan can wait for the retirement of this block, which waits for
      // the pin.
      std::move(unpin).Invoke();
#if LAVIK_FAULTS_ENABLED
      if (tomb_raider_test_hook_) {
        const auto hooked = co_await tomb_raider_test_hook_(
            TombRaiderTestPoint::kAfterSweepRead);
        if (!hooked.ok()) co_return hooked;
      }
#endif
      if (!TombRaiderRoundValid(round, &store)) co_return absl::OkStatus();
      // The decode loop below rechecks physical retirement before touching
      // this copied image, just as it does after every asynchronous claim.
      auto scanned = co_await scan_records(snapshot, sweep.data_,
                                           kBlockHeaderBytes, committed, false);
      if (!scanned.ok()) co_return scanned;
    }
    // Preserve the per-block pause, including blocks scanned entirely from
    // staging, without retaining a write buffer during that pause. Chunked
    // reads above independently bound the I/O burst.
    const std::uint32_t block_sleep_ms =
        tomb_raider_config_.block_sleep_ms_.load(std::memory_order_relaxed);
    auto sleep_remaining = std::chrono::milliseconds(block_sleep_ms);
    while (sleep_remaining > std::chrono::milliseconds::zero()) {
      if (!TombRaiderRoundValid(round, &store)) {
        co_return absl::OkStatus();
      }
      const auto sleep_chunk =
          std::min(sleep_remaining, kMaxForfeitCheckpointSleep);
      absl::Status slept =
          co_await bycorf::SleepFor(*store.worker_, sleep_chunk);
      if (!slept.ok()) {
        co_return slept;
      }
      sleep_remaining -= sleep_chunk;
    }
  }
  for (unsigned owner = 0; owner < worker_count_; ++owner) {
    if (!TombRaiderRoundValid(round, &store)) {
      co_return absl::OkStatus();
    }
    absl::Status flushed = co_await flush_claims(owner);
    if (!flushed.ok()) {
      co_return flushed;
    }
  }
  co_return absl::OkStatus();
}

Task<absl::Status> StorageEngine::Impl::TombReapLocal(WorkerStore& store,
                                                      TombRaiderRound& round) {
  struct Candidate {
    Digest digest_{};
    std::string key_;
    RecordLocation location_{};
    std::uint32_t key_bytes_ = 0;
    std::uint8_t db_id_ = 0;
    std::uint64_t replication_epoch_ = 0;
  };
  std::vector<Candidate> tombs;
  std::uint64_t refreshed = 0;
  std::uint64_t reaped = 0;
  struct PublishTotals {
    Impl* impl_;
    const std::uint64_t& refreshed_;
    const std::uint64_t& reaped_;
    ~PublishTotals() {
      impl_->tomb_raider_refreshed_.fetch_add(refreshed_,
                                              std::memory_order_relaxed);
      impl_->tomb_raider_reaped_.fetch_add(reaped_, std::memory_order_relaxed);
    }
  } totals{this, refreshed, reaped};
  const auto reap_batch = [&]() -> Task<absl::Status> {
    for (Candidate& candidate : tombs) {
      if (!TombRaiderRoundValid(round, &store)) {
        break;  // forfeit the rest; totals below still publish
      }
      if (candidate.key_.empty() && candidate.key_bytes_ != 0) [[unlikely]] {
#if LAVIK_FAULTS_ENABLED
        if (tomb_raider_test_hook_) {
          const auto hooked = co_await tomb_raider_test_hook_(
              TombRaiderTestPoint::kBeforeReapKeyLoad);
          if (!hooked.ok()) co_return hooked;
        }
#endif
        if (!TombRaiderRoundValid(round, &store)) co_return absl::OkStatus();
        auto key = co_await LoadOutOfIndexKey(store, candidate.location_,
                                              candidate.key_bytes_);
#if LAVIK_FAULTS_ENABLED
        if (tomb_raider_test_hook_) {
          const auto hooked = co_await tomb_raider_test_hook_(
              TombRaiderTestPoint::kAfterReapKeyLoad);
          if (!hooked.ok()) co_return hooked;
        }
#endif
        if (!key.ok()) {
          if (absl::IsAborted(key.status())) {
            round.cancelled_.store(true, std::memory_order_release);
            co_return absl::OkStatus();
          }

          co_return key.status();
        }
        if (!TombRaiderRoundValid(round, &store)) co_return absl::OkStatus();
        candidate.key_ = std::move(*key);
      }
#if LAVIK_FAULTS_ENABLED
      if (tomb_raider_test_hook_) {
        const auto hooked = co_await tomb_raider_test_hook_(
            TombRaiderTestPoint::kBeforeReapLock);
        if (!hooked.ok()) co_return hooked;
      }
#endif
      if (!TombRaiderRoundValid(round, &store)) co_return absl::OkStatus();
      auto key_lock = co_await tx::CurrentTxShard().AcquireKey(
          candidate.db_id_, tx::FingerprintOf(candidate.digest_),
          tx::LockMode::kExclusive, lavik::storage::RedisSlot(candidate.key_));
      if (!TombRaiderRoundValid(round, &store)) co_return absl::OkStatus();
      co_await store.store_state_mutex_.Lock();
      UnlockGuard unlock(&store.store_state_mutex_, store.worker_);
      if (!TombRaiderRoundValid(round, &store)) co_return absl::OkStatus();
      auto& partition = PartitionForKey(store, candidate.key_);
      auto index_write = co_await AwaitIndexWrite(
          partition.indexes_[candidate.db_id_], candidate.digest_);
      if (!TombRaiderRoundValid(round, &store)) co_return absl::OkStatus();
      auto resolved = co_await FindVerifiedEntry(
          store, partition.indexes_[candidate.db_id_], candidate.digest_,
          candidate.key_);
      if (!resolved.ok()) {
        co_return resolved.status();
      }
      if (!TombRaiderRoundValid(round, &store)) co_return absl::OkStatus();
      if (partition.replication_epoch_ != candidate.replication_epoch_) {
        round.cancelled_.store(true, std::memory_order_release);
        co_return absl::OkStatus();
      }
      auto* entry = *resolved;
      if (entry == nullptr || entry->value_.kind() != RecordKind::kTombstone ||
          !entry->value_.unclaimed() ||
          !MaterializeIndexLocation(*entry).SamePhysicalRecord(
              candidate.location_)) {
        continue;  // rewritten or claimed since collection
      }
      const RecordLocation dropped = MaterializeIndexLocation(*entry);
      const ExtentManifest dropped_dependent_extents = ExtentManifest{};
      // Erasing a tombstone changes nothing a watcher or replica can observe.
      // An outstanding block flush holds no reference to this entry.
      store.external_manifests_.erase(entry);
      const std::size_t logical_key_bytes = entry->logical_key_size();
      const bool erased = partition.indexes_[candidate.db_id_].Erase(entry);
      assert(erased);
      if (erased) {
        RemoveFullSyncCoverageEntry(partition, candidate.db_id_,
                                    logical_key_bytes);
      }
      // Erase transferred retirement ownership to us. Finish this settlement
      // even if FLUSH advances an epoch while the cross-owner hop is pending.
      absl::Status dead = co_await MarkRecordDead(
          RetiredRecordOf(dropped, dropped_dependent_extents));
      if (!dead.ok()) {
        LatchRuntimeFailure(store);
        co_return dead;
      }
      ++reaped;
      co_await bycorf::Yield(*store.worker_);
    }
    tombs.clear();
    co_return absl::OkStatus();
  };

  std::size_t steps = 0;
  for (auto& partition : store.partitions_) {
    for (std::uint8_t db_id = 0; db_id < options_.database_count_; ++db_id) {
      if (!partition.indexes_.Get(db_id)) continue;
      auto& index = partition.indexes_[db_id];
      if (index.empty()) {
        continue;
      }
      std::uint64_t cursor = 0;
      do {
        if (!TombRaiderRoundValid(round, &store)) {
          co_return absl::OkStatus();
        }
        auto index_write = co_await AwaitAllIndexReaders(index);
        if (!TombRaiderRoundValid(round, &store)) co_return absl::OkStatus();
        cursor = index.Scan(cursor, [&](RecordIndex::Entry& entry) {
          if (!entry.value_.unclaimed()) {
            return;
          }
          if (entry.value_.kind() == RecordKind::kValue) {
            // The sweep found nothing this value was shielding: the sticky
            // bit outlived whatever it once protected. Its next expiry can
            // take the in-memory path.
            entry.value_.set_unclaimed(false);
            if (entry.value_.shielding()) {
              entry.value_.set_shielding(false);
              ++refreshed;
            }
          } else if (entry.value_.kind() == RecordKind::kTombstone) {
            RecordIndex::KeyScratch scratch;
            const auto key = entry.key(scratch);
            tombs.push_back(Candidate{
                .digest_ = entry.key_complete() ? ComputeDigest(key)
                                                : entry.external_key_digest(),
                .key_ = entry.key_complete() ? std::string(key) : std::string{},
                .location_ = MaterializeIndexLocation(entry),
                .key_bytes_ = entry.logical_key_size(),
                .db_id_ = db_id,
                .replication_epoch_ = partition.replication_epoch_,
            });
          }
        });
        index_write.Reset();
        if (tombs.size() >= kReapBatchCandidates) {
          // The cursor stays valid across the erasures: a scan can then visit
          // an entry twice, but never miss one that stays.
          auto status = co_await reap_batch();
          if (!status.ok()) co_return status;
        }
        if (++steps % 256 == 0) {
          co_await bycorf::Yield(*store.worker_);
        }
      } while (cursor != 0);
    }
  }
  co_return co_await reap_batch();
}

}  // namespace lavik::storage
