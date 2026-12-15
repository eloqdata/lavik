/*
 * Copyright (C) 2026 EloqData Inc.
 * SPDX-License-Identifier: Apache-2.0
 */

#pragma once

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <initializer_list>

#include "lavik/memory.h"

namespace lavik::storage {

// Routing records and live-accounting references are held only until their
// target workers consume a batch. Divide one process-wide target across scan
// workers so recovery concurrency does not multiply temporary memory by the
// configured worker count. A single record may exceed its worker's target.
inline constexpr std::size_t kRecoveryProcessBatchTargetBytes =
    64 * 1024 * 1024;

constexpr std::size_t RecoveryWorkerBatchTargetBytes(
    unsigned worker_count) noexcept {
  return worker_count == 0
             ? kRecoveryProcessBatchTargetBytes
             : std::max<std::size_t>(
                   1, kRecoveryProcessBatchTargetBytes / worker_count);
}

// Keep routing small relative to the worker's remaining share. Index
// construction needs headroom during the scan. During live accounting the
// index is already resident and per-owner vectors can temporarily hold both
// allocations while growing. Both passes finish an indivisible entry before
// draining, even when the worker has no headroom left.
constexpr std::size_t RecoveryRoutingTargetBytes(
    unsigned worker_count, const WorkerMemoryStats& stats) noexcept {
  const auto ceiling = RecoveryWorkerBatchTargetBytes(worker_count);
  if (stats.retained_limit_bytes_ == 0) return ceiling;
  auto available = stats.retained_limit_bytes_;
  for (const auto used : {stats.retained_bytes_, stats.admission_pending_bytes_,
                          stats.fullsync_reserved_bytes_}) {
    available -= std::min(available, used);
  }
  return std::min<std::uint64_t>(ceiling, available / 10);
}

}  // namespace lavik::storage
