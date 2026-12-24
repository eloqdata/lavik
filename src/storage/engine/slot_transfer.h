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

#include "lavik/memory.h"
#include "lavik/storage/slot_transfer.h"

namespace lavik::storage {

struct SlotTransferProgress {
  std::uint64_t number_ = 0;
  std::uint64_t next_ = 0;
  SlotDigest chain_{};
  std::uint16_t snapshot_limit_ = 0;
  bool snapshot_done_ = false;
  bool ended_ = false;
};

struct SlotReceiveFlow : SlotTransferProgress {
  std::string bytes_;
  RetainedMemoryCharge charge_;
  SlotDigest digest_{};
  std::vector<SlotDigest> chunks_;
  std::uint64_t total_ = 0;
  bool busy_ = false;
};

struct SlotTransferState {
  SlotTransferSession session_;
  SlotDigest identity_{};
  std::vector<SlotReceiveFlow> flows_;
  std::uint64_t retained_ = 0;
  std::uint64_t baseline_bytes_ = 0;
  bool failed_ = false;
  bool closing_ = false;
};

SlotDigest SlotHash(std::string_view bytes);
SlotDigest SlotEpochDigest(const std::vector<std::uint64_t>& epochs);
bool ValidSlotSession(const SlotTransferSession& s);
std::string EncodeSlotSeal(const SlotSeal& seal);
absl::StatusOr<SlotSeal> DecodeSlotSeal(std::string_view bytes);

}  // namespace lavik::storage
