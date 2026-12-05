/*
 * Copyright (C) 2026 EloqData Inc.
 * SPDX-License-Identifier: Apache-2.0
 */
#pragma once
#include <variant>

#include "lavik/object_store/archive_options.h"
#include "lavik/object_store/azure_blob_client.h"
#include "lavik/object_store/s3_client.h"

namespace lavik::object_store {

// Immutable provider adapter shared by the offline provisioner and the live
// data workers. DNS resolution and TLS initialization take place in Open().
class ArchiveClient {
 public:
  static absl::StatusOr<ArchiveClient> Open(const ArchiveOptions& options);
  bycorf::Task<absl::StatusOr<std::string>> Put(std::string key,
                                                std::string_view bytes,
                                                std::string etag = {}) const;
  // Uploads first followed by second as one object. Both byte ranges must
  // remain valid and immutable until the task completes.
  [[nodiscard]] bycorf::Task<absl::StatusOr<std::string>> PutParts(
      std::string key, std::string_view first, std::string_view second) const;

  bycorf::Task<absl::StatusOr<std::string>> PutIfAbsent(
      std::string key, std::string_view bytes) const;
  bycorf::Task<absl::StatusOr<std::string>> Get(
      std::string key, std::string* etag = nullptr) const;
  bycorf::Task<absl::Status> Delete(std::string key) const;
  bycorf::Task<absl::StatusOr<S3ListPage>> List(std::string prefix,
                                                std::string token = {},
                                                unsigned limit = 1000) const;
  // Drains a quiescent prefix in bounded batches. A retry resumes removal.
  bycorf::Task<absl::Status> Drain(std::string prefix) const;

 private:
  explicit ArchiveClient(std::variant<S3Client, AzureBlobClient> client)
      : client_(std::move(client)) {}
  std::variant<S3Client, AzureBlobClient> client_;
};
}  // namespace lavik::object_store
