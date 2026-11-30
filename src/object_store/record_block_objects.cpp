/*
 * Copyright (C) 2026 EloqData Inc.
 * SPDX-License-Identifier: Apache-2.0
 */

#include "lavik/object_store/azure_blob_client.h"
#include "lavik/object_store/s3_client.h"
#include "record_block_objects_impl.h"

namespace lavik::object_store {
absl::StatusOr<RecordBlockImage> RecordBlockImage::FromBytes(
    std::span<const std::byte, storage::kBlockHeaderSlotBytes> bytes,
    std::string data) {
  auto header =
      record_block_internal::NextHeader({}, storage::kBlockHeaderBytes, bytes,
                                        std::as_bytes(std::span(data)), true);
  if (!header.ok()) return header.status();
  RecordBlockImage image;
  std::ranges::copy(bytes, image.header_.begin());
  image.records_ = std::move(data);
  return image;
}
template class RecordBlockObjects<S3Client>;
template class RecordBlockObjects<AzureBlobClient>;
}  // namespace lavik::object_store
