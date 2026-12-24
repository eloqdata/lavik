/*
 * Copyright (C) 2026 EloqData Inc.
 * SPDX-License-Identifier: Apache-2.0
 */

#pragma once

#include <cstdint>

namespace lavik::storage {

// Startup values for the pacing of the worker-local expiration and
// index-maintenance coroutine. CONFIG SET changes them at run time. Every value
// must be positive: zero would poll without a pause or starve one phase.
struct ActiveExpirationOptions {
  std::uint32_t interval_ms_ = 10;
  std::uint32_t map_steps_per_cycle_ = 256;
  std::uint32_t deletes_per_cycle_ = 64;
  std::uint32_t index_maintenance_steps_per_cycle_ = 256;
  // Upper bound for the multiple of the scan and deletion budgets that a worker
  // may use while expired keys wait. One keeps the budgets fixed.
  std::uint32_t max_backlog_factor_ = 16;
};

}  // namespace lavik::storage
