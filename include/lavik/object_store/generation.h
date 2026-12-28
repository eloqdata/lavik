/*
 * Copyright (C) 2026 EloqData Inc.
 * SPDX-License-Identifier: Apache-2.0
 */
#pragma once

#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "absl/status/statusor.h"
#include "bycorf/runtime/task.h"
#include "lavik/object_store/device_layout.h"

namespace lavik::object_store {

// Canonical lowercase UUID. A validated ID can name exactly one generation.
class GenerationId {
 public:
  static absl::StatusOr<GenerationId> Parse(std::string text);
  static absl::StatusOr<GenerationId> Random();
  const std::string& str() const { return text_; }
  std::string BlockPrefix() const;
  // Epoch zero selects the legacy layout. Database writers always pass
  // a nonzero epoch so stale requests cannot touch a reused physical slot.
  std::string FragmentPrefix(std::uint64_t block_id,
                             std::uint64_t epoch = 0) const;
  bool operator==(const GenerationId&) const = default;

 private:
  explicit GenerationId(std::string text) : text_(std::move(text)) {}
  std::string text_;
};

// Offline generation administration for one database in a dedicated bucket
// or container. The caller serializes conversions and collection, stops old
// readers/writers before collection and retains the client across awaits.
template <typename Client>
class GenerationCatalog {
 public:
  explicit GenerationCatalog(const Client& client, unsigned page_size = 1000)
      : client_(client), page_size_(page_size) {}

  // Registers opaque layout metadata before the first block upload.
  bycorf::Task<absl::StatusOr<GenerationId>> Begin(std::string layout) const;
  // Registers device geometry and weighted restore placement.
  bycorf::Task<absl::StatusOr<GenerationId>> Begin(
      const DeviceLayout& layout) const {
    return Begin(layout.Encode());
  }
  // Loads and validates the generation's device mapping before use.
  bycorf::Task<absl::StatusOr<DeviceLayout>> LoadDeviceLayout(
      GenerationId id) const {
    auto bytes = co_await Layout(id);
    if (!bytes.ok()) [[unlikely]] {
      co_return bytes.status();
    }
    co_return DeviceLayout::Decode(*bytes);
  }
  // Retrieves the registered layout bytes for planning offline restoration.
  bycorf::Task<absl::StatusOr<std::string>> Layout(
      const GenerationId& id) const;
  // Reads the generation from either a legacy UUID or a UUID pair. The
  // optional ETag identifies the complete CURRENT, including the writer UUID.
  bycorf::Task<absl::StatusOr<GenerationId>> Current(
      std::string* etag = nullptr) const;
  // Before resuming writes to an existing generation, invalidate delayed
  // publications that used the same ETag. A failed refresh blocks admission.
  bycorf::Task<absl::Status> RefreshCurrent(GenerationId id,
                                            std::string etag) const;
  // After all data is durable, replace CURRENT at its observed ETag or
  // create it if absent (empty ETag). An ambiguous PUT succeeds only if a
  // read confirms this publication's generation, writer and new ETag.
  bycorf::Task<absl::Status> Publish(GenerationId id,
                                     std::string etag = {}) const;
  // Reads every page of metadata; block count does not affect the result size.
  bycorf::Task<absl::StatusOr<std::vector<GenerationId>>> List() const;
  // Fence delayed publications before deleting quiesced generations.
  // If supplied, expected must still be the published generation.
  bycorf::Task<absl::Status> Collect(
      std::optional<GenerationId> expected = std::nullopt) const;

 private:
  const Client& client_;
  unsigned page_size_;
};

class S3Client;
class AzureBlobClient;
extern template class GenerationCatalog<S3Client>;
extern template class GenerationCatalog<AzureBlobClient>;
}  // namespace lavik::object_store
