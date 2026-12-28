/*
 * Copyright (C) 2026 EloqData Inc.
 * SPDX-License-Identifier: Apache-2.0
 */
#pragma once

#include <array>
#include <string>

#include "absl/status/statusor.h"
#include "bycorf/runtime/task.h"
#include "lavik/object_store/generation.h"
#include "lavik/storage/record_block_flush.h"

namespace lavik::object_store {

// A complete, contiguous image downloaded for one ordinary or transaction block
// allocation.
class RecordBlockImage {
 public:
  // Validated immutable image used by offline reconciliation and conversion.
  std::span<const std::byte, storage::kBlockHeaderSlotBytes> encoded_header()
      const {
    return header_;
  }
  std::string_view data() const { return records_; }
  static absl::StatusOr<RecordBlockImage> FromBytes(
      std::span<const std::byte, storage::kBlockHeaderSlotBytes> header,
      std::string data);
  // Writes a caller-selected empty slot on an exclusively owned, freshly
  // formatted data file or block device. Call from a provisioning thread before
  // cold startup. Holds one block in memory and publishes the header last.
  absl::Status Install(const std::string& device,
                       std::uint32_t local_slot) const;

 private:
  template <typename Client>
  friend class RecordBlockObjects;
  std::array<std::byte, storage::kBlockHeaderSlotBytes> header_{};
  std::string records_;
};

// Worker-local writer for one physical block allocation in a generation.
// The owner serializes uploads and keeps the client alive across awaits.
template <typename Client>
class RecordBlockObjects {
 public:
  // A nonzero epoch selects and validates one v2 allocation. Zero reads v1.
  RecordBlockObjects(const Client& client, const GenerationId& generation,
                     std::uint64_t block_id, std::uint64_t epoch = 0);
  RecordBlockObjects(const RecordBlockObjects&) = delete;
  RecordBlockObjects& operator=(const RecordBlockObjects&) = delete;

  // Borrows the immutable header and data until the upload completes.
  // A timed-out PUT gets one retry with identical bytes.
  // The next boundary advances only after a successful service response. A
  // terminal service/transport failure stops this writer to preserve identity
  // when a remotely committed PUT may have lost its acknowledgement.
  bycorf::Task<absl::Status> Upload(storage::RecordBlockFlush flush);

  // Reads from a quiesced namespace, independently of any in-memory writer
  // state. Any missing interior fragment or invalid header fails the download.
  bycorf::Task<absl::StatusOr<RecordBlockImage>> Download() const;

 private:
  const Client& client_;
  std::string prefix_;
  const std::uint64_t source_block_id_;
  const std::uint64_t epoch_;
  storage::BlockHeader last_{};
  absl::Status failure_;
};

class S3Client;
class AzureBlobClient;
extern template class RecordBlockObjects<S3Client>;
extern template class RecordBlockObjects<AzureBlobClient>;
}  // namespace lavik::object_store
