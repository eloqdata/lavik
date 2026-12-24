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

#include "lavik/meta/commands.h"

namespace lavik::meta {

// The WAL and the operation journal use exactly the same fixed-size prefix.
// Reserve its snapshot cost at Begin, before either group can be paused.
inline void WriteSlotBarrier(MetaWriter& w, const storage::SlotBarrier& b) {
  w.WriteU64(b.source_storage_);
  w.WriteU64(b.source_stop_index_);
  w.WriteU64(b.target_stop_index_);
  WriteFixedArray(w, b.session_);
  WriteFixedArray(w, b.source_receipt_);
  WriteFixedArray(w, b.target_receipt_);
}

inline absl::Status ReadSlotBarrier(MetaReader& r, storage::SlotBarrier& b) {
  for (auto* value :
       {&b.source_storage_, &b.source_stop_index_, &b.target_stop_index_}) {
    auto n = r.ReadU64();
    if (!n.ok()) return n.status();
    *value = *n;
  }
  for (auto* field : {&b.session_, &b.source_receipt_, &b.target_receipt_}) {
    auto d = ReadFixedArray<32>(r);
    if (!d.ok()) return d.status();
    *field = *d;
  }
  return absl::OkStatus();
}

}  // namespace lavik::meta
