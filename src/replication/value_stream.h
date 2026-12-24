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

#include "lavik/storage/engine.h"

namespace lavik::storage {

// FULL and selected-slot scans pin the same immutable source. Only its
// portable value records go on the wire. A Begin carries the encoded byte
// count in logical_size_ and the Redis cardinality in little-endian form.
inline std::uint64_t ValueChunkCount(std::uint64_t bytes) {
  return bytes ? 1 + (bytes - 1) / kReplicationTransferBytes : 0;
}

inline SnapshotRecord ValueStreamRecord(const SnapshotRecord& source,
                                        SnapshotRecord::Kind kind,
                                        std::uint32_t chunk_index,
                                        std::string data = {}) {
  const auto bytes =
      source.source_id_ ? source.source_value_bytes_ : source.value_.size();
  const bool begin = kind == SnapshotRecord::Kind::kValueBegin;
  if (begin) {
    for (unsigned i = 0; i < 8; ++i)
      data.push_back(static_cast<char>(source.logical_size_ >> (i * 8)));
  }
  return SnapshotRecord{
      .kind_ = kind,
      .db_id_ = source.db_id_,
      .db_epoch_ = source.db_epoch_,
      .mutation_sequence_ = source.mutation_sequence_,
      .expire_at_ms_ = source.expire_at_ms_,
      .value_type_ = source.value_type_,
      .logical_size_ = begin ? bytes : source.logical_size_,
      .chunk_index_ = chunk_index,
      .chunk_count_ = static_cast<std::uint32_t>(ValueChunkCount(bytes)),
      .key_ = source.key_,
      .value_ = std::move(data),
  };
}

}  // namespace lavik::storage
