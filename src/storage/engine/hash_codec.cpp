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

#include "lavik/storage/detail/hash_codec.h"

#include <cassert>
#include <cstring>
#include <limits>

#include "absl/container/flat_hash_map.h"
#include "absl/container/inlined_vector.h"

namespace lavik::storage {

namespace {

void AppendU32(std::string* output, std::uint32_t value) {
  output->push_back(static_cast<char>(value));
  output->push_back(static_cast<char>(value >> 8));
  output->push_back(static_cast<char>(value >> 16));
  output->push_back(static_cast<char>(value >> 24));
}

bool ReadU32(std::string_view input, std::size_t* offset,
             std::uint32_t* value) {
  if (*offset > input.size() || input.size() - *offset < sizeof(*value)) {
    return false;
  }
  const auto* bytes =
      reinterpret_cast<const unsigned char*>(input.data()) + *offset;
  *value = static_cast<std::uint32_t>(bytes[0]) |
           (static_cast<std::uint32_t>(bytes[1]) << 8) |
           (static_cast<std::uint32_t>(bytes[2]) << 16) |
           (static_cast<std::uint32_t>(bytes[3]) << 24);
  *offset += sizeof(*value);
  return true;
}

void AppendU64(std::string* output, std::uint64_t value) {
  AppendU32(output, static_cast<std::uint32_t>(value));
  AppendU32(output, static_cast<std::uint32_t>(value >> 32));
}

bool ReadU64(std::string_view input, std::size_t* offset,
             std::uint64_t* value) {
  std::uint32_t low = 0;
  std::uint32_t high = 0;
  if (!ReadU32(input, offset, &low) || !ReadU32(input, offset, &high))
    return false;
  *value = low | (static_cast<std::uint64_t>(high) << 32);
  return true;
}

// Share framing checks without constructing a StatusOr for each rejected
// point-lookup candidate. Only the public result/error path builds a status.
// On failure the cursor and destination remain unchanged.
const char* ReadHashEntry(std::string_view payload, std::size_t* cursor,
                          bool last, HashEntryView* entry) {
  std::size_t offset = *cursor;
  std::uint32_t field_bytes = 0;
  std::uint32_t value_bytes = 0;
  if (!ReadU32(payload, &offset, &field_bytes) ||
      !ReadU32(payload, &offset, &value_bytes) || offset > payload.size() ||
      field_bytes > kMaxStringBytes || value_bytes > kMaxStringBytes ||
      field_bytes > payload.size() - offset ||
      value_bytes > payload.size() - offset - field_bytes) {
    return "Hash entry is truncated";
  }
  const auto end = offset + field_bytes + value_bytes;
  if (last && end != payload.size()) {
    return "Hash value has trailing bytes";
  }
  *entry = {.field_ = payload.substr(offset, field_bytes),
            .value_ = payload.substr(offset + field_bytes, value_bytes)};
  *cursor = end;
  return nullptr;
}

}  // namespace

absl::StatusOr<std::size_t> AppendHashEntrySize(std::size_t encoded_bytes,
                                                std::size_t field_bytes,
                                                std::size_t value_bytes,
                                                std::size_t max_bytes) {
  if (max_bytes < 8 || field_bytes > kMaxStringBytes ||
      value_bytes > kMaxStringBytes || encoded_bytes > max_bytes - 8 ||
      field_bytes > max_bytes - encoded_bytes - 8 ||
      value_bytes > max_bytes - encoded_bytes - 8 - field_bytes) {
    return absl::OutOfRangeError("Hash field or value exceeds encoding limits");
  }
  return encoded_bytes + 8 + field_bytes + value_bytes;
}

absl::StatusOr<HashValueHeader> DecodeHashValueHeader(std::string_view payload,
                                                      std::size_t total_bytes) {
  std::size_t offset = 0;
  std::uint64_t magic;
  std::uint32_t count;
  bool seeded = false;
  if (!ReadU64(payload, &offset, &magic))
    return absl::InternalError("Hash value is truncated");
  if (magic != kHashValueMagic) [[unlikely]] {
    // LHVALUE1 is also the logical replication framing. Its 64-bit length
    // can describe a collection much larger than a physical group.
    std::uint32_t version, header_bytes, reserved;
    std::uint64_t bytes;
    if (magic != kLegacyHashValueMagic ||
        !ReadU32(payload, &offset, &version) ||
        !ReadU32(payload, &offset, &header_bytes) ||
        !ReadU32(payload, &offset, &count) ||
        !ReadU32(payload, &offset, &reserved) ||
        !ReadU64(payload, &offset, &bytes) || version != kCommonFormatVersion ||
        header_bytes != kLegacyHashValueHeaderBytes || reserved != 0 ||
        bytes != total_bytes)
      return absl::InternalError("invalid Hash value header");
  } else {
    std::uint32_t size_and_flags;
    if (!ReadU32(payload, &offset, &count) ||
        !ReadU32(payload, &offset, &size_and_flags) ||
        (size_and_flags & kHashValueSizeMask) != total_bytes)
      return absl::InternalError("invalid Hash value header");
    seeded = (size_and_flags & kHashValueHasSeed) != 0;
    if (seeded) offset += sizeof(DigestSeed);
  }
  if (count == 0 || offset > total_bytes || offset > payload.size() ||
      count > (total_bytes - offset) / (2 * sizeof(std::uint32_t)))
    return absl::InternalError("invalid Hash element count");
  return HashValueHeader{count, static_cast<std::uint8_t>(offset), seeded};
}

absl::StatusOr<HashValueReader> HashValueReader::Open(
    std::string_view payload) {
  auto header = DecodeHashValueHeader(payload, payload.size());
  if (!header.ok()) return header.status();
  return HashValueReader(payload, header->count_, header->header_bytes_,
                         header->has_seed_);
}

void AppendHashValueHeader(std::string& output, std::uint32_t count,
                           std::uint32_t bytes, bool has_seed) {
  assert(bytes <= kHashValueSizeMask);
  AppendU64(&output, kHashValueMagic);
  AppendU32(&output, count);
  AppendU32(&output, bytes | (has_seed ? kHashValueHasSeed : 0));
}

void AppendHashWireHeader(std::string& output, std::uint32_t count,
                          std::uint64_t bytes) {
  AppendU64(&output, kLegacyHashValueMagic);
  AppendU32(&output, kCommonFormatVersion);
  AppendU32(&output, kLegacyHashValueHeaderBytes);
  AppendU32(&output, count);
  AppendU32(&output, 0);
  AppendU64(&output, bytes);
}

std::optional<DigestSeed> HashValueReader::seed() const {
  if (!has_seed_) return std::nullopt;
  DigestSeed seed;
  std::memcpy(seed.data(), payload_.data() + kHashValueHeaderBytes,
              seed.size());
  return seed;
}

absl::StatusOr<HashEntryView> HashValueReader::Next() {
  if (remaining_ == 0) {
    return absl::OutOfRangeError("Hash reader is exhausted");
  }
  HashEntryView entry;
  if (const auto* error =
          ReadHashEntry(payload_, &offset_, remaining_ == 1, &entry)) {
    return absl::InternalError(error);
  }
  --remaining_;
  return entry;
}

absl::StatusOr<std::optional<std::string_view>> HashValueReader::Find(
    std::string_view field) {
  // Keep the scan cursor local; only the final result publishes the consumed
  // prefix back to the reader, including when a later entry is malformed.
  auto offset = offset_;
  auto remaining = remaining_;
  const auto payload = payload_;
  while (remaining != 0) {
    HashEntryView entry;
    if (const auto* error =
            ReadHashEntry(payload, &offset, remaining == 1, &entry)) {
      offset_ = offset;
      remaining_ = remaining;
      return absl::InternalError(error);
    }
    --remaining;
    if (entry.field_ == field) {
      offset_ = offset;
      remaining_ = remaining;
      return entry.value_;
    }
  }
  offset_ = offset;
  remaining_ = 0;
  return std::nullopt;
}

absl::StatusOr<HashValue> DecodeHashValue(std::string_view payload) {
  auto reader = HashValueReader::Open(payload);
  if (!reader.ok()) return reader.status();
  HashValue value;
  value.seed_ = reader->seed();
  value.entries_.reserve(reader->size());
  for (std::size_t index = 0; index < reader->size(); ++index) {
    auto view = reader->Next();
    if (!view.ok()) return view.status();
    HashEntry entry;
    entry.field_.assign(view->field_);
    entry.value_.assign(view->value_);
    // Digests use a process-random seed and are therefore reconstructed from
    // the durable field rather than encoded in the value.
    entry.digest_ = ComputeDigest(entry.field_);
    value.entries_.push_back(std::move(entry));
  }
  return value;
}

absl::StatusOr<std::optional<CompactHashEditPlan>> PlanCompactHashEdit(
    std::string_view payload, std::size_t expected_count,
    std::span<const std::string_view> fields,
    std::span<const std::string_view> values, std::size_t max_bytes,
    CompactHashEditKind kind) {
  const bool erase = kind == CompactHashEditKind::kDelete;
  if ((!erase && fields.size() != values.size()) || (erase && !values.empty()))
    return absl::InvalidArgumentError("Hash field/value mismatch");
  auto reader = HashValueReader::Open(payload);
  if (!reader.ok()) return reader.status();
  if (reader->size() != expected_count)
    return absl::InternalError(
        "Hash element count does not match record metadata");

  struct Edit {
    std::string_view field;
    std::string_view value;
    bool varied = false;
    bool found = false;
  };
  struct Splice {
    std::size_t begin;
    std::size_t end;
    std::size_t edit;
  };
  // Single-field HSET keeps its entire plan inline. Batch plans index only
  // operands, never every field in the old value. First-seen order determines
  // the position of new fields; varied preserves A -> B -> A write semantics.
  absl::InlinedVector<Edit, 1> edits;
  absl::InlinedVector<Splice, 1> splices;
  absl::flat_hash_map<std::string_view, std::size_t> positions;
  edits.reserve(fields.size());
  if (fields.size() > 1) positions.reserve(fields.size());
  for (std::size_t i = 0; i < fields.size(); ++i) {
    const auto value = erase ? std::string_view{} : values[i];
    auto size = AppendHashEntrySize(kHashValueHeaderBytes, fields[i].size(),
                                    value.size(), std::string{}.max_size());
    if (!size.ok()) return size.status();
    if (fields.size() > 1) {
      const auto [it, inserted] = positions.emplace(fields[i], edits.size());
      if (!inserted) {
        auto& edit = edits[it->second];
        edit.varied |= edit.value != value;
        edit.value = value;
        continue;
      }
    }
    edits.push_back({fields[i], value});
  }
  CompactHashEditPlan result{.count_ = expected_count, .payload_ = {}};
  // Splices address the input header, but promotion must use the output
  // size. A legacy edit drops 16 bytes even if all entry lengths are equal.
  std::size_t bytes = payload.size() - reader->header_bytes() +
                      (reader->has_seed() ? kSeededHashValueHeaderBytes
                                          : kHashValueHeaderBytes);
  for (std::size_t i = 0; i < reader->size(); ++i) {
    auto entry = reader->Next();
    if (!entry.ok()) return entry.status();
    std::size_t index = 0;
    if (fields.size() <= 1) {
      if (edits.empty() || entry->field_ != edits[0].field) continue;
    } else {
      const auto it = positions.find(entry->field_);
      if (it == positions.end()) continue;
      index = it->second;
    }
    auto& edit = edits[index];
    if (edit.found)
      return absl::DataLossError("duplicate requested Hash field");
    edit.found = true;
    result.changed_ |= erase || edit.varied || edit.value != entry->value_;
    if (!erase && edit.value == entry->value_) continue;
    const auto begin =
        static_cast<std::size_t>(entry->field_.data() - payload.data()) - 8;
    const auto end = begin + 8 + entry->field_.size() + entry->value_.size();
    bytes -= end - begin;
    if (erase) {
      ++result.removed_;
    } else {
      auto size =
          AppendHashEntrySize(bytes, edit.field.size(), edit.value.size(),
                              std::string{}.max_size());
      if (!size.ok()) return size.status();
      bytes = *size;
    }
    splices.push_back({begin, end, index});
  }
  for (const auto& edit : edits) {
    if (erase || edit.found) continue;
    auto size = AppendHashEntrySize(bytes, edit.field.size(), edit.value.size(),
                                    std::string{}.max_size());
    if (!size.ok()) return size.status();
    bytes = *size;
    ++result.added_;
  }
  if (result.added_ > UINT32_MAX - result.count_)
    return absl::OutOfRangeError("Hash element count overflow");
  result.count_ += result.added_;
  result.count_ -= result.removed_;
  result.changed_ |= result.added_ != 0;
  if (bytes > max_bytes || bytes > kHashValueSizeMask) return std::nullopt;
  if (!result.changed_ || result.count_ == 0) return result;

  auto& output = result.payload_;
  output.AppendUnsigned(kHashValueMagic, 8);
  output.AppendUnsigned(result.count_, 4);
  output.AppendUnsigned(bytes | (reader->has_seed() ? kHashValueHasSeed : 0),
                        4);
  if (reader->has_seed())
    output.AppendBytes(
        payload.substr(kHashValueHeaderBytes, sizeof(DigestSeed)));
  auto append = [&](const Edit& edit) {
    output.AppendUnsigned(edit.field.size(), 4);
    output.AppendUnsigned(edit.value.size(), 4);
    output.AppendBytes(edit.field);
    output.AppendBytes(edit.value);
  };
  std::size_t offset = reader->header_bytes();
  for (const auto& splice : splices) {
    output.AppendBytes(payload.substr(offset, splice.begin - offset));
    if (!erase) append(edits[splice.edit]);
    offset = splice.end;
  }
  output.AppendBytes(payload.substr(offset));
  for (const auto& edit : edits)
    if (!erase && !edit.found) append(edit);
  return result;
}

absl::StatusOr<std::optional<CompactHashEdit>> EditCompactHash(
    std::string_view payload, std::size_t expected_count,
    std::span<const std::string_view> fields,
    std::span<const std::string_view> values, std::size_t max_bytes) {
  auto plan =
      PlanCompactHashEdit(payload, expected_count, fields, values, max_bytes);
  if (!plan.ok()) return plan.status();
  if (!*plan) return std::nullopt;
  auto& edit = **plan;
  auto encoded = EncodeInlineRecordPayload(edit.payload_);
  if (!encoded.ok()) return encoded.status();
  return CompactHashEdit{.changed_ = edit.changed_,
                         .added_ = edit.added_,
                         .count_ = edit.count_,
                         .payload_ = std::move(*encoded)};
}

absl::StatusOr<std::string> EncodeHashValue(const HashValue& value) {
  if (value.entries_.empty() ||
      value.entries_.size() > std::numeric_limits<std::uint32_t>::max()) {
    return absl::OutOfRangeError("invalid Hash element count");
  }
  std::string output;
  std::size_t bytes =
      value.seed_ ? kSeededHashValueHeaderBytes : kHashValueHeaderBytes;
  for (const HashEntry& entry : value.entries_) {
    auto next = AppendHashEntrySize(bytes, entry.field_.size(),
                                    entry.value_.size(), output.max_size());
    if (!next.ok()) return next.status();
    bytes = *next;
  }

  if (bytes > kHashValueSizeMask) [[unlikely]] {
    // Only whole logical exports can exceed the physical length field.
    if (value.seed_ ||
        bytes > output.max_size() -
                    (kLegacyHashValueHeaderBytes - kHashValueHeaderBytes))
      return absl::OutOfRangeError("Hash value exceeds encoding limits");
    bytes += kLegacyHashValueHeaderBytes - kHashValueHeaderBytes;
    output.reserve(bytes);
    AppendHashWireHeader(output, value.entries_.size(), bytes);
  } else {
    output.reserve(bytes);
    AppendHashValueHeader(output, value.entries_.size(), bytes,
                          value.seed_.has_value());
    if (value.seed_)
      output.append(reinterpret_cast<const char*>(value.seed_->data()),
                    value.seed_->size());
  }
  for (const HashEntry& entry : value.entries_) {
    AppendU32(&output, static_cast<std::uint32_t>(entry.field_.size()));
    AppendU32(&output, static_cast<std::uint32_t>(entry.value_.size()));
    output.append(entry.field_);
    output.append(entry.value_);
  }
  return output;
}

}  // namespace lavik::storage
