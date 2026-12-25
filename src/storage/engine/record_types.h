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

#include <cstddef>
#include <cstdint>
#include <memory>
#include <vector>

#include "lavik/storage/detail/record_location.h"
#include "lavik/storage/format.h"

namespace lavik::storage {

using ExtentManifest = std::shared_ptr<const std::vector<ExtentRef>>;

// Metadata is changed only on the UUID's logical owner. Physical record blocks
// hold shared references until their allocation bits are durably cleared, even
// after DEL/expiry or rollback removes their records from the user index.
struct IndirectKey {
  IndirectKeyId id_{};
  Digest digest_{};
  RecordLocation location_{};
  ExtentManifest extents_;
  std::uint64_t lsn_ = 0;
  std::size_t physical_copies_ = 0;
  bool retired_ = false;
};
using IndirectKeyHandle = std::shared_ptr<IndirectKey>;

// Says how deep an allocation reached into the protected reserve. Writers may
// only fill a block that they could have allocated themselves. Without this,
// growing writes would use up the reserve through the blocks that relocations
// and deletions open.
enum class ReserveTier : std::uint8_t { kForeground, kDelete, kDefrag };

struct ActiveBlock {
  std::uint64_t block_id_ = 0;
  std::uint64_t allocation_epoch_ = 0;
  std::uint32_t committed_bytes_ = kBlockHeaderBytes;
  std::uint32_t record_count_ = 0;
  std::uint64_t max_lsn_ = 0;
  // Zero pauses appends while the buffer drains or waits to be reacquired.
  std::uint16_t write_buffer_id_ = 0;
  BlockKind kind_ = BlockKind::kRecords;
  ReserveTier tier_ = ReserveTier::kForeground;
};

}  // namespace lavik::storage
