/*
 * Copyright (C) 2026 EloqData Inc.
 * SPDX-License-Identifier: Apache-2.0
 */
#include "lavik/object_store/generation.h"

#include <openssl/rand.h>

#include <array>

#include "absl/strings/escaping.h"
#include "absl/strings/str_cat.h"
#include "generation_impl.h"
#include "lavik/object_store/azure_blob_client.h"
#include "lavik/object_store/s3_client.h"

namespace lavik::object_store {
absl::StatusOr<GenerationId> GenerationId::Parse(std::string text) {
  if (text.size() != 36) return absl::DataLossError("invalid generation UUID");
  for (size_t i = 0; i < text.size(); ++i) {
    char c = text[i];
    bool dash = i == 8 || i == 13 || i == 18 || i == 23;
    bool hex_digit = (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f');
    if (!(dash ? c == '-' : hex_digit))
      return absl::DataLossError("invalid generation UUID");
  }
  return GenerationId(std::move(text));
}

absl::StatusOr<GenerationId> GenerationId::Random() {
  std::array<unsigned char, 16> bytes;
  if (RAND_bytes(bytes.data(), bytes.size()) != 1)
    return absl::InternalError("could not generate generation UUID");
  bytes[6] = (bytes[6] & 0x0f) | 0x40;
  bytes[8] = (bytes[8] & 0x3f) | 0x80;
  auto hex = absl::BytesToHexString(std::string_view(
      reinterpret_cast<const char*>(bytes.data()), bytes.size()));
  for (auto pos : {8, 13, 18, 23}) hex.insert(pos, 1, '-');
  return GenerationId(std::move(hex));
}

std::string GenerationId::BlockPrefix() const {
  return absl::StrCat("blocks/", text_, "/");
}

std::string GenerationId::FragmentPrefix(std::uint64_t block_id,
                                         std::uint64_t epoch) const {
  auto prefix = absl::StrCat(BlockPrefix(), storage::DeviceIdForBlock(block_id),
                             "/", storage::LocalBlockId(block_id), "/");
  if (epoch) absl::StrAppend(&prefix, epoch, "/");
  return prefix;
}

template class GenerationCatalog<S3Client>;
template class GenerationCatalog<AzureBlobClient>;
}  // namespace lavik::object_store
