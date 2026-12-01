/*
 * Copyright (C) 2026 EloqData Inc.
 * SPDX-License-Identifier: Apache-2.0
 */

#pragma once

#include "lavik/storage/format.h"

namespace lavik::storage {

// All record streams use the same append-and-flush framing. A transaction block
// may contain participant values and commit decisions within the same prefix.
constexpr bool IsRecordFlushKind(BlockKind kind) noexcept {
  return kind == BlockKind::kRecords || kind == BlockKind::kTransaction ||
         kind == BlockKind::kIndirectKeys;
}

// One immutable record flush or complete extent. An extent supplies its exact
// payload length, excluding local direct-I/O padding. Both spans borrow the
// pinned staging buffer until the asynchronous consumer completes. offset_
// starts after A/B.
struct RecordBlockFlush {
  std::uint64_t source_block_id_;
  std::uint32_t offset_;
  std::span<const std::byte, kBlockHeaderSlotBytes> header_;
  std::span<const std::byte> data_;
};

}  // namespace lavik::storage
