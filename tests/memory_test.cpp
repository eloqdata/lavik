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

#include "lavik/memory.h"

#include <gtest/gtest.h>

#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "../src/storage/engine/recovery/allocator.h"
#include "../src/storage/engine/recovery/budget.h"
#include "lavik/storage/buffer_pool.h"
#include "lavik/storage/detail/grouped/commit.h"
#include "lavik/storage/detail/pinned_string.h"

TEST(MemoryTest, GroupedStringPinPrefixAccountingAndLifetime) {
  using lavik::storage::GroupedCommitDecision;
  using lavik::storage::PinnedString;
  using lavik::storage::ReadResultBuffer;
  ASSERT_TRUE(lavik::InitMemoryLimit(64ULL << 20, 1).ok());
  const auto before = PinnedString::Bytes();
  constexpr auto header =
      sizeof(lavik::RetainedMemoryCharge) + 2 * sizeof(std::uint32_t);
  EXPECT_EQ(sizeof(PinnedString), header);
  for (bool grouped : {false, true}) {
    auto pin = PinnedString::Allocate(8, grouped);
    ASSERT_NE(pin.heap(), nullptr);
    EXPECT_EQ(pin.heap()->grouped(), grouped);
    const auto overhead =
        header + (grouped ? sizeof(std::shared_ptr<GroupedCommitDecision>) : 0);
    const auto bytes = lavik::AllocatorUsableSizeForRequest(overhead + 8);
    EXPECT_EQ(PinnedString::Bytes() - before, bytes);
    EXPECT_EQ(pin.heap()->capacity(), bytes - overhead);
    std::weak_ptr<GroupedCommitDecision> decision;
    if (grouped) {
      EXPECT_FALSE(pin.heap()->decision());
      pin.heap()->decision() = std::make_shared<GroupedCommitDecision>(1);
      decision = pin.heap()->decision();
    }
    pin.heap()->Resize(7);
    EXPECT_EQ(pin.heap()->grouped(), grouped);
    std::memcpy(pin.data(), "payload", 7);
    auto reply = ReadResultBuffer::FromPin(pin.get());
    pin.reset();
    ASSERT_EQ(reply.bytes().size(), 7);
    EXPECT_EQ(std::memcmp(reply.bytes().data(), "payload", 7), 0);
    if (grouped) EXPECT_FALSE(decision.expired());
    std::thread release(
        [reply = std::move(reply)]() mutable { reply.Reset(); });
    release.join();
    EXPECT_TRUE(decision.expired());
    EXPECT_EQ(PinnedString::Bytes(), before);
  }
}

TEST(MemoryTest, StringPinAdmissionAndForeignFinalRelease) {
  using lavik::storage::PinnedString;
  using lavik::storage::ReadResultBuffer;
  ASSERT_TRUE(lavik::InitMemoryLimit(64ULL << 20, 1).ok());
  lavik::BindMemoryAccountingShard(0);
  lavik::RefreshMemoryStats();
  const auto before = lavik::GetMemoryStats().used_bytes_;
  const auto pinned = PinnedString::Bytes();
  auto pin = PinnedString::Allocate(4096);
  ASSERT_TRUE(pin);
  EXPECT_GT(PinnedString::Bytes(), pinned + 4096);
  EXPECT_FALSE(PinnedString::Allocate(64ULL << 20));
  auto first = ReadResultBuffer::FromPin(pin.get());
  auto second = first.CloneOnOwner();
  ASSERT_TRUE(second);
  EXPECT_FALSE(first.retains_read_arena());
  EXPECT_TRUE(first.exclusive_bytes().empty());
  pin.reset();
  first.Reset();
  lavik::RefreshMemoryStats();
  EXPECT_EQ(lavik::GetMemoryStats().used_bytes_ - before,
            PinnedString::Bytes() - pinned);
  std::thread release(
      [result = std::move(*second)]() mutable { result.Reset(); });
  release.join();
  lavik::RefreshMemoryStats();
  EXPECT_EQ(PinnedString::Bytes(), pinned);
  EXPECT_EQ(lavik::GetMemoryStats().used_bytes_, before);
  lavik::BindMemoryAccountingShard(lavik::kMaxMemoryWorkers);
}

TEST(MemoryTest, RetainedAdmissionLeavesTenPercentOutsideRetainedState) {
  constexpr std::uint64_t kInitialLimit = 1024ULL * 1024 * 1024;
  constexpr std::uint64_t kSteadyGrowth = 16ULL * 1024 * 1024;
  ASSERT_TRUE(lavik::InitMemoryLimit(kInitialLimit, 1).ok());
  lavik::BindMemoryAccountingShard(0);
  lavik::RefreshMemoryStats();
  const std::uint64_t used = lavik::GetMemoryStats().used_bytes_;
  const std::uint64_t target_steady = used + kSteadyGrowth;

  // Solve max - floor(max / 10) >= target_steady without exposing the policy
  // calculation as mutable runtime state.
  std::uint64_t maximum = (target_steady * 10 + 8) / 9;
  while (maximum - maximum / 10 < target_steady) ++maximum;
  ASSERT_TRUE(lavik::InitMemoryLimit(maximum, 1).ok());
  const std::uint64_t steady = maximum - maximum / 10;
  const std::size_t steady_remaining = static_cast<std::size_t>(steady - used);

  EXPECT_FALSE(lavik::WouldExceedMemoryLimit(steady_remaining));
  EXPECT_TRUE(lavik::WouldExceedMemoryLimit(steady_remaining + 1));
  auto retained = lavik::TryReserveMemory(steady_remaining);
  ASSERT_TRUE(retained.has_value());
  EXPECT_TRUE(lavik::WouldExceedMemoryLimit(1));
  EXPECT_FALSE(lavik::TryReserveFullSyncMemory(1));

  // Client buffers have an independent abuse-control quota. At its default 5%,
  // a full client quota still leaves 5% outside both admitted classes.
  {
    lavik::ClientBufferReservation client;
    EXPECT_TRUE(client.TryAcquire(1));
  }

  retained.reset();
  lavik::BindMemoryAccountingShard(lavik::kMaxMemoryWorkers);
}

TEST(MemoryTest, ClientBuffersHaveAWorkerLocalFivePercentLimit) {
  constexpr std::uint64_t kMaximum = 1024ULL * 1024 * 1024;
  constexpr std::size_t kClientCapacity = kMaximum / 20;
  ASSERT_TRUE(lavik::InitMemoryLimit(kMaximum, 1).ok());
  lavik::BindMemoryAccountingShard(0);

  {
    lavik::ClientBufferReservation reservation;
    EXPECT_TRUE(reservation.TryAcquire(kClientCapacity));
    EXPECT_FALSE(reservation.TryAcquire(1));
    EXPECT_EQ(reservation.bytes(), kClientCapacity);
    EXPECT_EQ(lavik::GetMemoryStats().client_buffered_bytes_, kClientCapacity);

    reservation.Release(kClientCapacity - 1);
    EXPECT_TRUE(reservation.TryAcquire(kClientCapacity - 1));
  }

  EXPECT_EQ(lavik::GetMemoryStats().client_buffered_bytes_, 0);
  lavik::BindMemoryAccountingShard(lavik::kMaxMemoryWorkers);
}

TEST(MemoryTest, TinyLimitsRetainAProtocolRecoveryAllowance) {
  ASSERT_TRUE(lavik::InitMemoryLimit(1, 1).ok());
  lavik::BindMemoryAccountingShard(0);

  {
    lavik::ClientBufferReservation reservation;
    EXPECT_TRUE(reservation.TryAcquire(128 * 1024));
    EXPECT_FALSE(reservation.TryAcquire(1));
  }

  lavik::BindMemoryAccountingShard(lavik::kMaxMemoryWorkers);
}

TEST(MemoryTest, FullSyncCreditMovesBetweenReservationAndLiveAllocation) {
  constexpr std::uint64_t kMaximum = 1024ULL * 1024 * 1024;
  constexpr std::size_t kReserved = 4 * 1024 * 1024;
  constexpr std::size_t kConsumed = 1024 * 1024;
  ASSERT_TRUE(lavik::InitMemoryLimit(kMaximum, 1).ok());
  lavik::BindMemoryAccountingShard(0);
  const std::uint64_t before = lavik::GetMemoryStats().fullsync_reserved_bytes_;

  ASSERT_TRUE(lavik::TryReserveFullSyncMemory(kReserved));
  EXPECT_EQ(lavik::GetMemoryStats().fullsync_reserved_bytes_,
            before + kReserved);

  lavik::ConsumeFullSyncMemory(kConsumed);
  EXPECT_EQ(lavik::GetMemoryStats().fullsync_reserved_bytes_,
            before + kReserved - kConsumed);

  lavik::RestoreFullSyncMemory(kConsumed);
  EXPECT_EQ(lavik::GetMemoryStats().fullsync_reserved_bytes_,
            before + kReserved);

  lavik::ReleaseFullSyncMemory(kReserved);
  EXPECT_EQ(lavik::GetMemoryStats().fullsync_reserved_bytes_, before);
  lavik::BindMemoryAccountingShard(lavik::kMaxMemoryWorkers);
}

TEST(MemoryTest, ClientBufferLimitAcceptsPercentAbsoluteAndDisabledModes) {
  constexpr std::uint64_t kMaximum = 1024ULL * 1024 * 1024;
  lavik::BindMemoryAccountingShard(lavik::kMaxMemoryWorkers);

  ASSERT_TRUE(lavik::InitMemoryLimit(
                  kMaximum, 1,
                  lavik::ClientBufferLimit{.value_ = 1, .percentage_ = true})
                  .ok());
  lavik::BindMemoryAccountingShard(0);
  {
    lavik::ClientBufferReservation reservation;
    const std::size_t capacity = kMaximum / 100;
    EXPECT_TRUE(reservation.TryAcquire(capacity));
    EXPECT_FALSE(reservation.TryAcquire(1));
    EXPECT_EQ(lavik::GetMemoryStats().client_buffer_limit_bytes_, capacity);
  }

  lavik::BindMemoryAccountingShard(lavik::kMaxMemoryWorkers);
  ASSERT_TRUE(
      lavik::InitMemoryLimit(
          kMaximum, 1,
          lavik::ClientBufferLimit{.value_ = 256 * 1024, .percentage_ = false})
          .ok());
  lavik::BindMemoryAccountingShard(0);
  {
    lavik::ClientBufferReservation reservation;
    EXPECT_TRUE(reservation.TryAcquire(256 * 1024));
    EXPECT_FALSE(reservation.TryAcquire(1));
  }

  lavik::BindMemoryAccountingShard(lavik::kMaxMemoryWorkers);
  ASSERT_TRUE(lavik::InitMemoryLimit(
                  kMaximum, 1,
                  lavik::ClientBufferLimit{.value_ = 0, .percentage_ = false})
                  .ok());
  lavik::BindMemoryAccountingShard(0);
  {
    lavik::ClientBufferReservation reservation;
    EXPECT_TRUE(reservation.TryAcquire(kMaximum));
    EXPECT_EQ(lavik::GetMemoryStats().client_buffer_limit_bytes_, 0);
  }
  lavik::BindMemoryAccountingShard(lavik::kMaxMemoryWorkers);
}

TEST(MemoryTest, CrossWorkerRetainedReleaseReturnsBytesToExplicitOrigin) {
  ASSERT_TRUE(lavik::InitMemoryLimit(1024ULL * 1024 * 1024, 2).ok());

  std::mutex mutex;
  std::condition_variable ready;
  constexpr std::size_t kRetainedBytes = 128;
  bool allocated = false;
  bool released = false;
  std::int64_t owner_before = 0;
  std::int64_t owner_after_allocate = 0;
  std::int64_t owner_after_release = 0;
  std::int64_t releaser_before = 0;
  std::int64_t releaser_after = 0;

  std::thread owner([&] {
    lavik::BindMemoryAccountingShard(0);
    const unsigned owner_shard = lavik::CurrentMemoryAccountingShard();
    owner_before = lavik::WorkerMemoryAccountingBytes(0);
    lavik::AccountRetainedMemory(owner_shard, kRetainedBytes);
    {
      std::lock_guard lock(mutex);
      owner_after_allocate = lavik::WorkerMemoryAccountingBytes(0);
      allocated = true;
    }
    ready.notify_all();
    std::unique_lock lock(mutex);
    ready.wait(lock, [&] { return released; });
    owner_after_release = lavik::WorkerMemoryAccountingBytes(0);
  });

  std::thread releaser([&] {
    lavik::BindMemoryAccountingShard(1);
    {
      std::unique_lock lock(mutex);
      ready.wait(lock, [&] { return allocated; });
    }
    releaser_before = lavik::WorkerMemoryAccountingBytes(1);
    // The retained owner carries worker 0's slot; the freeing thread does not
    // infer ownership from its current worker or the allocation address.
    lavik::ReleaseRetainedMemory(/*owner_shard=*/1, kRetainedBytes);
    releaser_after = lavik::WorkerMemoryAccountingBytes(1);
    {
      std::lock_guard lock(mutex);
      released = true;
    }
    ready.notify_all();
  });

  owner.join();
  releaser.join();
  EXPECT_EQ(owner_after_allocate - owner_before,
            static_cast<std::int64_t>(kRetainedBytes));
  EXPECT_EQ(owner_after_release, owner_before);
  EXPECT_EQ(releaser_after, releaser_before);
}

TEST(MemoryTest, WorkerSnapshotsMatchAdmissionShares) {
  constexpr std::uint64_t kMaximum = 1024ULL * 1024 * 1024;
  ASSERT_TRUE(lavik::InitMemoryLimit(kMaximum, 2).ok());
  ASSERT_EQ(lavik::MemoryAccountingWorkerCount(), 2u);

  const lavik::WorkerMemoryStats before0 = lavik::GetWorkerMemoryStats(0);
  const lavik::WorkerMemoryStats before1 = lavik::GetWorkerMemoryStats(1);
  EXPECT_EQ(before0.retained_limit_bytes_ + before1.retained_limit_bytes_,
            kMaximum - kMaximum / 10);

  // Slot zero is distributed deterministically because it participates in
  // every worker's admission decision even though it has no worker owner.
  constexpr std::size_t kFallbackBytes = 4;
  constexpr std::size_t kOwnedBytes = 5;
  lavik::AccountRetainedMemory(/*owner_shard=*/0, kFallbackBytes);
  lavik::AccountRetainedMemory(/*owner_shard=*/1, kOwnedBytes);
  const lavik::WorkerMemoryStats after0 = lavik::GetWorkerMemoryStats(0);
  const lavik::WorkerMemoryStats after1 = lavik::GetWorkerMemoryStats(1);
  EXPECT_EQ(after0.retained_bytes_ - before0.retained_bytes_, 7u);
  EXPECT_EQ(after1.retained_bytes_ - before1.retained_bytes_, 2u);

  lavik::ReleaseRetainedMemory(/*owner_shard=*/1, kOwnedBytes);
  lavik::ReleaseRetainedMemory(/*owner_shard=*/0, kFallbackBytes);
  EXPECT_EQ(lavik::GetWorkerMemoryStats(0).retained_bytes_,
            before0.retained_bytes_);
  EXPECT_EQ(lavik::GetWorkerMemoryStats(1).retained_bytes_,
            before1.retained_bytes_);
  EXPECT_EQ(lavik::GetWorkerMemoryStats(2).retained_limit_bytes_, 0u);
}

TEST(MemoryTest, RetainedChargeTransfersOwnershipWithoutGlobalNewHooks) {
  ASSERT_TRUE(lavik::InitMemoryLimit(1024ULL * 1024 * 1024, 1).ok());
  lavik::BindMemoryAccountingShard(0);
  const std::int64_t before = lavik::WorkerMemoryAccountingBytes(0);

  {
    // Ordinary temporary C++ allocations are deliberately outside retained
    // accounting even though the final server executable routes them through
    // mimalloc's official global override.
    std::string temporary(1024 * 1024, 'x');
    EXPECT_EQ(lavik::WorkerMemoryAccountingBytes(0), before);

    auto reservation = lavik::TryReserveMemory(4096);
    ASSERT_TRUE(reservation.has_value());
    lavik::RetainedMemoryCharge charge;
    charge.Adopt(&*reservation, 4096);
    EXPECT_EQ(lavik::WorkerMemoryAccountingBytes(0), before + 4096);

    lavik::RetainedMemoryCharge moved(std::move(charge));
    EXPECT_EQ(charge.bytes(), 0);
    EXPECT_EQ(moved.bytes(), 4096);
  }

  EXPECT_EQ(lavik::WorkerMemoryAccountingBytes(0), before);
  lavik::BindMemoryAccountingShard(lavik::kMaxMemoryWorkers);
}

TEST(MemoryTest, SharedReservationIsDischargedBeforeCrossWorkerDestruction) {
  ASSERT_TRUE(lavik::InitMemoryLimit(1024ULL * 1024 * 1024, 2).ok());
  lavik::BindMemoryAccountingShard(0);
  const std::uint64_t before = lavik::GetMemoryStats().admission_pending_bytes_;

  auto reservation = lavik::TryReserveMemory(4096);
  ASSERT_TRUE(reservation.has_value());
  auto shared =
      std::make_shared<lavik::MemoryReservation>(std::move(*reservation));
  EXPECT_EQ(lavik::GetMemoryStats().admission_pending_bytes_, before + 4096);

  // Publisher release executes on the allocation owner. The public fan-out
  // envelope may then carry an inert shared_ptr back to another worker.
  shared->Release();
  EXPECT_EQ(lavik::GetMemoryStats().admission_pending_bytes_, before);
  std::thread coordinator([token = std::move(shared)]() mutable {
    lavik::BindMemoryAccountingShard(1);
    token.reset();
  });
  coordinator.join();

  EXPECT_EQ(lavik::GetMemoryStats().admission_pending_bytes_, before);
  lavik::BindMemoryAccountingShard(lavik::kMaxMemoryWorkers);
}

namespace lavik::storage {
namespace {

TEST(RecoveryMemoryTest, DividesTemporaryBatchTargetAcrossWorkers) {
  EXPECT_EQ(RecoveryWorkerBatchTargetBytes(0),
            kRecoveryProcessBatchTargetBytes);
  EXPECT_EQ(RecoveryWorkerBatchTargetBytes(1),
            kRecoveryProcessBatchTargetBytes);
  EXPECT_EQ(RecoveryWorkerBatchTargetBytes(8),
            kRecoveryProcessBatchTargetBytes / 8);
  EXPECT_EQ(RecoveryWorkerBatchTargetBytes(kMaxMemoryWorkers),
            kRecoveryProcessBatchTargetBytes / kMaxMemoryWorkers);
}

TEST(RecoveryMemoryTest, RoutesWithinRemainingWorkerShare) {
  constexpr std::size_t mib = 1024 * 1024;
  constexpr auto ceiling = RecoveryWorkerBatchTargetBytes(2);
  WorkerMemoryStats stats;
  EXPECT_EQ(RecoveryRoutingTargetBytes(2, stats), ceiling);
  stats.retained_limit_bytes_ = 512 * mib;
  EXPECT_EQ(RecoveryRoutingTargetBytes(2, stats), ceiling);

  // A nearly full winner index leaves little space for live accounting.
  stats.retained_limit_bytes_ = 256 * mib;
  stats.retained_bytes_ = 223 * mib;
  stats.admission_pending_bytes_ = mib;
  stats.fullsync_reserved_bytes_ = 2 * mib;
  EXPECT_EQ(RecoveryRoutingTargetBytes(2, stats), 3 * mib);
  stats.retained_bytes_ = 254 * mib;
  EXPECT_EQ(RecoveryRoutingTargetBytes(2, stats), 0u);
}

}  // namespace
}  // namespace lavik::storage

TEST(MemoryTest, ReclaimMayUseHalfOfTheHeadroom) {
  constexpr std::uint64_t kMaximum = 1024ULL * 1024 * 1024;
  ASSERT_TRUE(lavik::InitMemoryLimit(kMaximum, 1).ok());
  lavik::BindMemoryAccountingShard(0);
  lavik::RefreshMemoryStats();
  const auto baseline = lavik::GetMemoryStats().used_bytes_;
  const auto steady = kMaximum - kMaximum / 10;
  const auto reclaim = kMaximum - kMaximum / 20;
  ASSERT_LT(baseline, steady);
  auto full = lavik::TryReserveMemory(steady - baseline);
  ASSERT_TRUE(full);
  EXPECT_FALSE(lavik::TryReserveMemory(1));
  EXPECT_FALSE(lavik::TryReserveMemory(reclaim - steady + 1,
                                       lavik::MemoryAdmission::kReclaim));
  auto headroom = lavik::TryReserveMemory(reclaim - steady,
                                          lavik::MemoryAdmission::kReclaim);
  ASSERT_TRUE(headroom);
  EXPECT_FALSE(lavik::TryReserveMemory(1, lavik::MemoryAdmission::kReclaim));
  headroom.reset();
  // The reservation of a deletion must not open the headroom for growth.
  EXPECT_FALSE(lavik::TryReserveMemory(1));
  full.reset();
  lavik::BindMemoryAccountingShard(lavik::kMaxMemoryWorkers);
}

TEST(MemoryTest, RecoveryAtFullBudgetLimitsGrowthUntilReclaimed) {
  constexpr std::uint64_t kMaximum = 1024ULL * 1024 * 1024;
  ASSERT_TRUE(lavik::InitMemoryLimit(kMaximum, 1).ok());
  lavik::BindMemoryAccountingShard(0);
  lavik::RefreshMemoryStats();
  const auto baseline = lavik::GetMemoryStats().used_bytes_;
  const auto steady = kMaximum - kMaximum / 10;
  ASSERT_LT(baseline, steady);
  EXPECT_FALSE(lavik::TryReserveMemory(steady - baseline + 1));
  {
    lavik::RecoveryMemoryBudget recovery;
    EXPECT_EQ(lavik::GetWorkerMemoryStats(0).retained_limit_bytes_, kMaximum);
    auto reservation = lavik::TryReserveMemory(kMaximum - baseline);
    ASSERT_TRUE(reservation);
    EXPECT_FALSE(lavik::WouldExceedMemoryLimit(0));
    EXPECT_FALSE(lavik::TryReserveMemory(1));
    // A batch can account scratch after the last reservation. Even one
    // extra byte must fail the transition while the reservation is pending.
    lavik::RetainedMemoryCharge scratch;
    scratch.Account(lavik::CurrentMemoryAccountingShard(), 1);
    EXPECT_TRUE(absl::IsResourceExhausted(recovery.Finish()));
    EXPECT_TRUE(lavik::RecoveryMemoryBudget::Active());
    lavik::RetainedMemoryCharge charge;
    charge.Adopt(&*reservation, kMaximum - baseline);
    EXPECT_TRUE(absl::IsResourceExhausted(recovery.Finish()));
    scratch.Reset();
    ASSERT_TRUE(recovery.Finish().ok());
    EXPECT_FALSE(lavik::RecoveryMemoryBudget::Active());
    EXPECT_EQ(lavik::GetWorkerMemoryStats(0).retained_limit_bytes_, steady);
    EXPECT_TRUE(lavik::WouldExceedMemoryLimit(0));
    EXPECT_FALSE(lavik::TryReserveMemory(1));
    EXPECT_FALSE(lavik::TryReserveFullSyncMemory(1));
    charge.Resize(steady - baseline);
    EXPECT_FALSE(lavik::WouldExceedMemoryLimit(0));
    EXPECT_FALSE(lavik::TryReserveMemory(1));
    charge.Resize(steady - baseline - 1);
    EXPECT_TRUE(lavik::TryReserveMemory(1));
    EXPECT_FALSE(lavik::TryReserveMemory(steady - baseline + 1));
  }
  lavik::BindMemoryAccountingShard(lavik::kMaxMemoryWorkers);
}

TEST(MemoryTest, RecoveryScratchConsumesBudgetAndCreditsItsOriginAfterMove) {
  constexpr std::uint64_t kMaximum = 1024ULL * 1024 * 1024;
  ASSERT_TRUE(lavik::InitMemoryLimit(kMaximum, 2).ok());
  lavik::BindMemoryAccountingShard(0);
  const auto baseline = lavik::GetWorkerMemoryStats(0).retained_bytes_;
  {
    lavik::RecoveryMemoryBudget recovery;
    using Scratch =
        std::vector<std::byte, lavik::storage::RecoveryAllocator<std::byte>>;
    Scratch batch;
    batch.resize(1024 * 1024);
    const auto used = lavik::GetWorkerMemoryStats(0).retained_bytes_;
    EXPECT_GE(used - baseline, batch.capacity());
    auto remaining = lavik::TryReserveMemory(kMaximum / 2 - used);
    ASSERT_TRUE(remaining);
    EXPECT_FALSE(lavik::TryReserveMemory(1));
    remaining.reset();
    std::thread target([batch = std::move(batch)]() mutable {
      lavik::BindMemoryAccountingShard(1);
      // Move assignment propagates the origin's allocator as well as its
      // storage. Destruction on this worker must not debit worker 1.
      Scratch received;
      received = std::move(batch);
    });
    target.join();
    EXPECT_EQ(lavik::GetWorkerMemoryStats(0).retained_bytes_, baseline);
    // The process has ample headroom, but the worker cannot borrow
    // another worker's recovery share.
    auto full_share = lavik::TryReserveMemory(kMaximum / 2 - baseline);
    ASSERT_TRUE(full_share);
    lavik::RetainedMemoryCharge extra;
    extra.Account(lavik::CurrentMemoryAccountingShard(), 1);
    auto transition = recovery.Finish();
    EXPECT_TRUE(absl::IsResourceExhausted(transition));
    EXPECT_NE(transition.message().find("worker=0"), std::string::npos);
    full_share.reset();
    // Abandon startup: the owner's destructor must restore the normal limit.
  }
  EXPECT_EQ(lavik::GetWorkerMemoryStats(0).retained_limit_bytes_,
            (kMaximum - kMaximum / 10) / 2);
  lavik::BindMemoryAccountingShard(lavik::kMaxMemoryWorkers);
}

TEST(MemoryTest, RecoveredWorkerAboveOnlineShareOnlyRestrictsLocalGrowth) {
  constexpr std::uint64_t kMaximum = 1024ULL * 1024 * 1024;
  ASSERT_TRUE(lavik::InitMemoryLimit(kMaximum, 2).ok());
  lavik::BindMemoryAccountingShard(0);
  lavik::RecoveryMemoryBudget recovery;
  const auto stats = lavik::GetWorkerMemoryStats(0);
  ASSERT_LT(stats.retained_bytes_, stats.retained_limit_bytes_);
  lavik::RetainedMemoryCharge charge;
  charge.Account(lavik::CurrentMemoryAccountingShard(),
                 stats.retained_limit_bytes_ - stats.retained_bytes_);
  ASSERT_TRUE(recovery.Finish().ok());
  EXPECT_TRUE(lavik::WouldExceedMemoryLimit(0));
  EXPECT_FALSE(lavik::TryReserveMemory(1));
  lavik::BindMemoryAccountingShard(1);
  EXPECT_FALSE(lavik::WouldExceedMemoryLimit(0));
  EXPECT_TRUE(lavik::TryReserveMemory(1));
  lavik::BindMemoryAccountingShard(lavik::kMaxMemoryWorkers);
}
