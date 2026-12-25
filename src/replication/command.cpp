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

#include <algorithm>
#include <charconv>
#include <cstring>
#include <iterator>
#include <limits>
#include <map>
#include <new>
#include <optional>

#include "absl/strings/match.h"
#include "lavik/memory.h"
#include "lavik/replication_command.h"
#include "lavik/retained_allocator.h"

namespace lavik {
namespace {

constexpr std::string_view kMagic = "LRC1";
constexpr std::uint8_t kLegacyVersion = 1;
constexpr std::uint8_t kWideArgumentCountVersion = 2;
constexpr std::size_t kLegacyMaxArgumentCount =
    std::numeric_limits<std::uint16_t>::max();
// Match the RESP parser's count range; validate table sizes before allocating.
constexpr std::size_t kMaxArgumentCount =
    std::numeric_limits<std::int32_t>::max();
constexpr std::size_t kMaxArgumentBytes =
    static_cast<std::size_t>(kMaxNativeReplicationArgumentBytes);
constexpr std::string_view kTransactionMagic = "LTX1";
constexpr std::size_t kTransactionFixedBytes = 16;
constexpr std::size_t kMaxTransactionBitmapBytes =
    (static_cast<std::size_t>(std::numeric_limits<std::uint16_t>::max()) + 1) /
    8;

void PutU16(std::string* output, std::uint16_t value) {
  output->push_back(static_cast<char>(value));
  output->push_back(static_cast<char>(value >> 8));
}

void PutU32(std::string* output, std::uint32_t value) {
  for (unsigned shift = 0; shift < 32; shift += 8) {
    output->push_back(static_cast<char>(value >> shift));
  }
}

void PutU64(std::string* output, std::uint64_t value) {
  for (unsigned shift = 0; shift < 64; shift += 8) {
    output->push_back(static_cast<char>(value >> shift));
  }
}

bool ReadU16(std::string_view input, std::size_t* offset,
             std::uint16_t* value) {
  if (*offset > input.size() || input.size() - *offset < 2) return false;
  *value =
      static_cast<std::uint8_t>(input[*offset]) |
      (static_cast<std::uint16_t>(static_cast<std::uint8_t>(input[*offset + 1]))
       << 8);
  *offset += 2;
  return true;
}

bool ReadU32(std::string_view input, std::size_t* offset,
             std::uint32_t* value) {
  if (*offset > input.size() || input.size() - *offset < 4) return false;
  std::uint32_t decoded = 0;
  for (unsigned byte = 0; byte < 4; ++byte) {
    decoded |= static_cast<std::uint32_t>(
                   static_cast<std::uint8_t>(input[*offset + byte]))
               << (byte * 8);
  }
  *offset += 4;
  *value = decoded;
  return true;
}

bool ReadU64(std::string_view input, std::size_t* offset,
             std::uint64_t* value) {
  if (*offset > input.size() || input.size() - *offset < 8) return false;
  std::uint64_t decoded = 0;
  for (unsigned byte = 0; byte < 8; ++byte) {
    decoded |= static_cast<std::uint64_t>(
                   static_cast<std::uint8_t>(input[*offset + byte]))
               << (byte * 8);
  }
  *offset += 8;
  *value = decoded;
  return true;
}

void CopySegment(std::string_view segment, std::uint64_t* offset,
                 std::span<std::byte>* output) {
  if (output->empty()) return;
  if (*offset >= segment.size()) {
    *offset -= segment.size();
    return;
  }
  const std::size_t begin = static_cast<std::size_t>(*offset);
  const std::size_t count = std::min(output->size(), segment.size() - begin);
  std::memcpy(output->data(), segment.data() + begin, count);
  *output = output->subspan(count);
  *offset = 0;
}

absl::Status Malformed(std::string_view message) {
  return absl::Status(absl::StatusCode::kInvalidArgument, message);
}

absl::StatusOr<std::size_t> CommandHeaderBytes(std::size_t argument_count) {
  if (argument_count == 0 || argument_count > kMaxArgumentCount) {
    return Malformed("replication command argument count is out of range");
  }
  const std::size_t fixed_bytes =
      ReplicationCommandFixedHeaderBytes(argument_count);
  // A large transaction can have a length table larger than one argument.
  // Check both allocation products before reserving either table.
  constexpr auto maximum = std::numeric_limits<std::size_t>::max();
  if (argument_count > (maximum - fixed_bytes) / sizeof(std::uint32_t) ||
      argument_count > maximum / sizeof(std::string_view)) {
    return absl::ResourceExhaustedError(
        "replication command header size overflow");
  }
  return fixed_bytes + argument_count * sizeof(std::uint32_t);
}

}  // namespace

absl::StatusOr<std::string> EncodeReplicationTransactionEnvelope(
    const ReplicationTransactionEnvelope& envelope) {
  if (envelope.id_ == 0 || envelope.participants_.empty() ||
      envelope.payload_flow_ > std::numeric_limits<std::uint16_t>::max()) {
    return Malformed("replication transaction identity is out of range");
  }
  unsigned maximum = 0;
  for (unsigned participant : envelope.participants_) {
    if (participant > std::numeric_limits<std::uint16_t>::max()) {
      return Malformed("replication transaction participant is out of range");
    }
    maximum = std::max(maximum, participant);
  }
  const std::size_t bitmap_bytes = static_cast<std::size_t>(maximum) / 8 + 1;
  std::string encoded;
  encoded.reserve(kTransactionFixedBytes + bitmap_bytes);
  encoded.append(kTransactionMagic);
  PutU64(&encoded, envelope.id_);
  PutU16(&encoded, static_cast<std::uint16_t>(envelope.payload_flow_));
  PutU16(&encoded, static_cast<std::uint16_t>(bitmap_bytes));
  encoded.resize(kTransactionFixedBytes + bitmap_bytes, '\0');
  for (unsigned participant : envelope.participants_) {
    char& byte = encoded[kTransactionFixedBytes + participant / 8];
    const auto mask = static_cast<std::uint8_t>(1U << (participant % 8));
    if ((static_cast<std::uint8_t>(byte) & mask) != 0) {
      return Malformed("replication transaction participant is duplicated");
    }
    byte = static_cast<char>(static_cast<std::uint8_t>(byte) | mask);
  }
  const unsigned payload = envelope.payload_flow_;
  if (payload > maximum ||
      (static_cast<std::uint8_t>(
           encoded[kTransactionFixedBytes + payload / 8]) &
       static_cast<std::uint8_t>(1U << (payload % 8))) == 0) {
    return Malformed(
        "replication transaction payload flow is not a participant");
  }
  return encoded;
}

absl::StatusOr<ReplicationTransactionEnvelope>
DecodeReplicationTransactionEnvelope(std::string_view encoded) {
  if (encoded.size() <= kTransactionFixedBytes ||
      encoded.substr(0, kTransactionMagic.size()) != kTransactionMagic) {
    return Malformed("invalid replication transaction envelope magic");
  }
  std::size_t offset = kTransactionMagic.size();
  ReplicationTransactionEnvelope envelope;
  std::uint16_t payload_flow = 0;
  std::uint16_t bitmap_bytes = 0;
  if (!ReadU64(encoded, &offset, &envelope.id_) || envelope.id_ == 0 ||
      !ReadU16(encoded, &offset, &payload_flow) ||
      !ReadU16(encoded, &offset, &bitmap_bytes) || bitmap_bytes == 0 ||
      bitmap_bytes > kMaxTransactionBitmapBytes ||
      encoded.size() != kTransactionFixedBytes + bitmap_bytes ||
      static_cast<std::uint8_t>(encoded.back()) == 0) {
    return Malformed("malformed replication transaction envelope");
  }
  envelope.payload_flow_ = payload_flow;
  if (static_cast<std::size_t>(payload_flow) >=
          static_cast<std::size_t>(bitmap_bytes) * 8 ||
      (static_cast<std::uint8_t>(
           encoded[kTransactionFixedBytes + payload_flow / 8]) &
       static_cast<std::uint8_t>(1U << (payload_flow % 8))) == 0) {
    return Malformed(
        "replication transaction payload flow is not a participant");
  }
  for (std::size_t byte = 0; byte < bitmap_bytes; ++byte) {
    const std::uint8_t bits =
        static_cast<std::uint8_t>(encoded[kTransactionFixedBytes + byte]);
    for (unsigned bit = 0; bit < 8; ++bit) {
      if ((bits & static_cast<std::uint8_t>(1U << bit)) != 0) {
        envelope.participants_.push_back(static_cast<unsigned>(byte * 8 + bit));
      }
    }
  }
  if (envelope.participants_.empty()) {
    return Malformed("replication transaction participant set is empty");
  }
  return envelope;
}

bool IsReplicationTransactionEnvelope(std::string_view encoded) noexcept {
  return encoded.starts_with(kTransactionMagic);
}

std::size_t ReplicationCommandPayloadSource::RetainedMetadataBytes()
    const noexcept {
  std::size_t bytes = args_.capacity() == 0
                          ? 0
                          : AllocatorUsableSizeForRequest(
                                args_.capacity() * sizeof(std::string_view));
  if (header_.capacity() > std::string{}.capacity())
    bytes += AllocatorUsableSizeForRequest(header_.capacity() + 1);
  return bytes;
}

void ReplicationCommandPayloadSource::RefreshMetadataCharge() noexcept {
  const std::size_t bytes = RetainedMetadataBytes();
  if (metadata_charge_.bytes() == 0)
    metadata_charge_.Account(CurrentMemoryAccountingShard(), bytes);
  else
    metadata_charge_.Resize(bytes);
}

void ReplicationCommandPayloadSource::ClearForReuse(
    std::size_t max_retained_bytes) noexcept {
  args_.clear();
  header_.clear();
  size_ = 0;
  if (RetainedMetadataBytes() > max_retained_bytes) {
    std::vector<std::string_view>{}.swap(args_);
    std::string{}.swap(header_);
  }
  // Empty containers still own their capacity. Keep that capacity charged
  // until trimming or destruction actually releases it.
  RefreshMetadataCharge();
}

// Both input representations fill the final table directly. A temporary
// vector<string_view> here would allocate and release a second table per SET.
template <typename Argument>
absl::Status ReplicationCommandPayloadSource::ResetImpl(
    std::uint8_t db_id, std::span<const Argument> args) try {
  ClearForReuse(std::numeric_limits<std::size_t>::max());
  if (db_id >= storage::kLogicalDatabaseCount)
    return Malformed("replication command database is out of range");
  const auto header_bytes = CommandHeaderBytes(args.size());
  if (!header_bytes.ok()) return header_bytes.status();

  std::uint64_t total = *header_bytes;
  for (std::string_view arg : args) {
    if (arg.size() > kMaxArgumentBytes ||
        arg.size() > std::numeric_limits<std::uint32_t>::max())
      return Malformed("replication command argument is too large");
    if (arg.size() > std::numeric_limits<std::uint64_t>::max() - total ||
        arg.size() > std::numeric_limits<std::size_t>::max() - total)
      return absl::ResourceExhaustedError("replication command size overflow");
    total += arg.size();
  }

  header_.reserve(*header_bytes);
  args_.reserve(args.size());
  RefreshMetadataCharge();
  header_.append(kMagic);
  const bool legacy = args.size() <= kLegacyMaxArgumentCount;
  header_.push_back(
      static_cast<char>(legacy ? kLegacyVersion : kWideArgumentCountVersion));
  header_.push_back(static_cast<char>(db_id));
  if (legacy)
    PutU16(&header_, static_cast<std::uint16_t>(args.size()));
  else
    PutU32(&header_, static_cast<std::uint32_t>(args.size()));
  for (std::string_view arg : args) {
    PutU32(&header_, static_cast<std::uint32_t>(arg.size()));
    args_.push_back(arg);
  }
  size_ = total;
  return absl::OkStatus();
} catch (const std::length_error&) {
  ClearForReuse(std::numeric_limits<std::size_t>::max());
  return absl::ResourceExhaustedError("replication command is too large");
}

absl::Status ReplicationCommandPayloadSource::Reset(
    std::uint8_t db_id, std::span<const std::string_view> args) {
  return ResetImpl(db_id, args);
}

absl::Status ReplicationCommandPayloadSource::Reset(
    std::uint8_t db_id, std::span<const std::string> args) {
  return ResetImpl(db_id, args);
}

absl::StatusOr<ReplicationCommandPayloadSource>
ReplicationCommandPayloadSource::Create(
    std::uint8_t db_id, std::span<const std::string_view> args) {
  ReplicationCommandPayloadSource source;
  absl::Status status = source.Reset(db_id, args);
  if (!status.ok()) return status;
  return source;
}

absl::StatusOr<ReplicationCommandPayloadSource>
ReplicationCommandPayloadSource::Create(std::uint8_t db_id,
                                        std::span<const std::string> args) {
  ReplicationCommandPayloadSource source;
  absl::Status status = source.Reset(db_id, args);
  if (!status.ok()) return status;
  return source;
}

bycorf::Task<absl::Status> ReplicationCommandPayloadSource::Read(
    std::uint64_t offset, std::span<std::byte> output) {
  if (offset > size_ || output.size() > size_ - offset) {
    co_return absl::Status(absl::StatusCode::kOutOfRange,
                           "replication command source read is out of range");
  }
  if (output.empty()) co_return absl::OkStatus();
  std::span<std::byte> remaining = output;
  CopySegment(header_, &offset, &remaining);
  for (std::string_view arg : args_) {
    CopySegment(arg, &offset, &remaining);
    if (remaining.empty()) break;
  }
  if (!remaining.empty() || offset != 0) {
    co_return absl::Status(absl::StatusCode::kInternal,
                           "replication command source did not fill output");
  }
  co_return absl::OkStatus();
}

// Argument views point into the disposable frame, so decoding must create all
// owned strings here. Treat the complete decode as one fallible allocation
// boundary instead of checking each argument copy independently.
absl::StatusOr<ReplicatedCommand> DecodeReplicationCommand(
    std::string_view encoded) try {
  if (encoded.size() < 6 || encoded.substr(0, kMagic.size()) != kMagic) {
    return Malformed("invalid replication command magic");
  }
  const auto version = static_cast<std::uint8_t>(encoded[4]);
  if (version != kLegacyVersion && version != kWideArgumentCountVersion) {
    return Malformed("unsupported replication command version");
  }
  ReplicatedCommand command;
  command.db_id_ = static_cast<std::uint8_t>(encoded[5]);
  if (command.db_id_ >= storage::kLogicalDatabaseCount) {
    return Malformed("replication command database is out of range");
  }
  std::size_t offset = 6;
  std::uint32_t argc = 0;
  if (version == kLegacyVersion) {
    std::uint16_t legacy_argc = 0;
    if (!ReadU16(encoded, &offset, &legacy_argc)) {
      return Malformed("truncated replication command argument count");
    }
    argc = legacy_argc;
  } else if (!ReadU32(encoded, &offset, &argc)) {
    return Malformed("truncated replication command argument count");
  }
  if (argc == 0 || argc > kMaxArgumentCount) {
    return Malformed("replication command argument count is out of range");
  }
  if (offset > encoded.size() ||
      static_cast<std::size_t>(argc) >
          (encoded.size() - offset) / sizeof(std::uint32_t)) {
    return Malformed("truncated replication command length table");
  }
  std::vector<std::uint32_t> lengths;
  lengths.reserve(argc);
  std::uint64_t payload_bytes = 0;
  for (std::uint32_t i = 0; i < argc; ++i) {
    std::uint32_t length = 0;
    if (!ReadU32(encoded, &offset, &length) || length > kMaxArgumentBytes ||
        payload_bytes > std::numeric_limits<std::uint64_t>::max() - length) {
      return Malformed("invalid replication command argument length");
    }
    lengths.push_back(length);
    payload_bytes += length;
  }
  if (payload_bytes != encoded.size() - offset) {
    return Malformed(payload_bytes > encoded.size() - offset
                         ? "truncated replication command payload"
                         : "trailing replication command bytes");
  }
  command.args_.reserve(argc);
  for (std::uint32_t length : lengths) {
    command.args_.emplace_back(encoded.data() + offset, length);
    offset += length;
  }
  return command;
} catch (const std::length_error&) {
  return absl::ResourceExhaustedError("replication command is too large");
}

namespace {

bool ParseUnsigned(std::string_view text, std::uint64_t& value) {
  const auto [end, ec] =
      std::from_chars(text.data(), text.data() + text.size(), value);
  return ec == std::errc{} && end == text.data() + text.size();
}

// Borrow arguments in place: a transaction may contain large binary values.
template <typename Visit>
bool VisitCanonicalCommands(std::uint8_t db, std::span<const std::string> args,
                            Visit visit) {
  if (db >= storage::kLogicalDatabaseCount || args.empty()) return false;
  if (args[0] != kReplicatedExecCommand) return visit(db, args);
  std::uint64_t count = 0;
  if (args.size() < 2 || !ParseUnsigned(args[1], count) || count == 0)
    return false;
  args = args.subspan(2);
  for (std::uint64_t i = 0; i < count; ++i) {
    std::uint64_t child_db = 0, argc = 0;
    if (args.size() < 2 || !ParseUnsigned(args[0], child_db) ||
        child_db >= storage::kLogicalDatabaseCount ||
        !ParseUnsigned(args[1], argc) || argc == 0 || argc > args.size() - 2 ||
        !visit(child_db, args.subspan(2, argc)))
      return false;
    args = args.subspan(2 + argc);
  }
  return args.empty();
}

// Canonical effects contain resolved conditions and absolute times. Report the
// keys whose deadlines they set explicitly, including keys repeated by MSET.
template <typename Visit>
bool VisitExplicitExpiration(std::span<const std::string> args, Visit visit) {
  if (args.size() < 2) return false;
  const auto named = [&](std::string_view name) {
    return absl::EqualsIgnoreCase(args[0], name);
  };
  if (named("MSET") && args.size() >= 3 && args.size() % 2 == 1) {
    for (std::size_t i = 1; i < args.size(); i += 2) visit(args[i], 0);
    return true;
  }
  std::uint64_t deadline = 0;
  if (named("SET")) {
    if (args.size() != 3 &&
        !(args.size() == 5 && absl::EqualsIgnoreCase(args[3], "PXAT") &&
          ParseUnsigned(args[4], deadline)))
      return false;
  } else if (named("PERSIST")) {
    if (args.size() != 2) return false;
  } else if (named("PEXPIREAT")) {
    if (args.size() != 3 || !ParseUnsigned(args[2], deadline) || deadline == 0)
      return false;
  } else if (named("RESTORE")) {
    if (args.size() < 5 || !absl::EqualsIgnoreCase(args[4], "REPLACE"))
      return false;
    if (args.size() == 5) {
      if (args[2] != "0") return false;
    } else if (args.size() != 6 || !absl::EqualsIgnoreCase(args[5], "ABSTTL") ||
               !ParseUnsigned(args[2], deadline))
      return false;
  } else {
    return false;
  }
  visit(args[1], deadline);
  return true;
}

// Counts more children, turning a single command into an envelope first.
// Returns false for a malformed envelope.
bool AddEnvelopeChildren(std::vector<std::string>* args,
                         std::uint8_t command_db_id, std::uint64_t children) {
  if ((*args)[0] == kReplicatedExecCommand) {
    if (args->size() < 2) return false;
    std::uint64_t count = 0;
    if (!ParseUnsigned((*args)[1], count)) return false;
    (*args)[1] = std::to_string(count + children);
    return true;
  }
  std::vector<std::string> command = std::move(*args);
  args->clear();
  args->reserve(command.size() + 8);
  args->emplace_back(kReplicatedExecCommand);
  args->push_back(std::to_string(1 + children));
  args->push_back(std::to_string(command_db_id));
  args->push_back(std::to_string(command.size()));
  args->insert(args->end(), std::make_move_iterator(command.begin()),
               std::make_move_iterator(command.end()));
  return true;
}

void AppendDelete(std::vector<std::string>* children, std::uint8_t db_id,
                  std::string_view key) {
  children->push_back(std::to_string(db_id));
  children->emplace_back("2");
  children->emplace_back("DEL");
  children->emplace_back(key);
}

// `deletes` holds children made by AppendDelete().
void PrependDeletes(std::vector<std::string>* args, std::uint8_t command_db_id,
                    std::vector<std::string> deletes) {
  if (deletes.empty() ||
      !AddEnvelopeChildren(args, command_db_id, deletes.size() / 4))
    return;
  args->insert(args->begin() + 2, std::make_move_iterator(deletes.begin()),
               std::make_move_iterator(deletes.end()));
}

void AppendFinalDeadline(std::vector<std::string>* args,
                         std::uint8_t command_db_id, std::uint8_t effect_db_id,
                         std::string_view key, std::uint64_t expire_at_ms) {
  if (!AddEnvelopeChildren(args, command_db_id, 1)) return;
  args->push_back(std::to_string(effect_db_id));
  if (expire_at_ms == 0) {
    args->emplace_back("2");
    args->emplace_back("PERSIST");
    args->emplace_back(key);
  } else {
    args->emplace_back("3");
    args->emplace_back("PEXPIREAT");
    args->emplace_back(key);
    args->push_back(std::to_string(expire_at_ms));
  }
}

// These canonical mutations preserve a live persistent predecessor. A timed
// predecessor can disappear before replay, so its deadline cannot be inferred.
bool PreservesPersistence(std::span<const std::string> args) {
  static constexpr std::string_view names[] = {"APPEND",
                                               "SETBIT",
                                               "SETRANGE",
                                               "BITFIELD",
                                               "INCR",
                                               "INCRBY",
                                               "DECR",
                                               "DECRBY",
                                               "INCRBYFLOAT",
                                               "HSET",
                                               "HMSET",
                                               "LAVIK.HREPLACE",
                                               "HSETNX",
                                               "HDEL",
                                               "HINCRBY",
                                               "HINCRBYFLOAT",
                                               "LPUSH",
                                               "RPUSH",
                                               "LPUSHX",
                                               "RPUSHX",
                                               "LPOP",
                                               "RPOP",
                                               "LSET",
                                               "LINSERT",
                                               "LTRIM",
                                               "LREM",
                                               "SADD",
                                               "SREM",
                                               "ZADD",
                                               "ZINCRBY",
                                               "GEOADD",
                                               "ZREM",
                                               "ZREMRANGEBYRANK",
                                               "ZREMRANGEBYSCORE",
                                               "ZREMRANGEBYLEX",
                                               "ZPOPMIN",
                                               "ZPOPMAX",
                                               "XADD",
                                               "XDEL",
                                               "XTRIM",
                                               "XACK",
                                               "XCLAIM",
                                               "XAUTOCLAIM",
                                               "XSETID",
                                               "XGROUP"};
  return (args.size() == 4 && absl::EqualsIgnoreCase(args[0], "SET") &&
          absl::EqualsIgnoreCase(args[3], "KEEPTTL")) ||
         std::any_of(std::begin(names), std::end(names), [&](auto name) {
           return absl::EqualsIgnoreCase(args[0], name);
         });
}

// COPY source destination [DB index] [REPLACE], in any order of the options.
std::uint8_t CopyDestinationDb(std::uint8_t db,
                               std::span<const std::string> args) {
  std::uint64_t destination = db;
  for (std::size_t i = 3; i < args.size(); ++i) {
    if (!absl::EqualsIgnoreCase(args[i], "DB") || i + 1 >= args.size())
      continue;
    // As in execution, the last index counts.
    if (!ParseUnsigned(args[++i], destination) ||
        destination >= storage::kLogicalDatabaseCount)
      return db;
  }
  return static_cast<std::uint8_t>(destination);
}

}  // namespace

bool IsPublishOnlyReplicationCommand(
    const ReplicatedCommand& command) noexcept {
  return VisitCanonicalCommands(
      command.db_id_, command.args_, [](std::uint8_t, auto child) {
        return child.size() == 3 && absl::EqualsIgnoreCase(child[0], "PUBLISH");
      });
}

bool PrependReplicationDelete(std::vector<std::string>* args,
                              std::uint8_t db_id, std::string_view key) {
  // These replace the key, whatever the replica holds.
  if (absl::EqualsIgnoreCase((*args)[0], "SET") ||
      VisitExplicitExpiration(*args, [](std::string_view, std::uint64_t) {}))
    return false;
  std::vector<std::string> deletes;
  AppendDelete(&deletes, db_id, key);
  PrependDeletes(args, db_id, std::move(deletes));
  return true;
}

void AppendReplicationExpirationEffect(std::vector<std::string>* args,
                                       std::uint8_t command_db_id,
                                       std::uint8_t effect_db_id,
                                       std::string_view key, bool exists,
                                       std::uint64_t expire_at_ms) {
  if (!args || args->empty() || !exists) return;
  bool encoded = false;
  if (command_db_id == effect_db_id) {
    // Numeric after-images use SET KEEPTTL. The committed deadline lets
    // this single SET reproduce persistence or expiration even on late replay.
    if (args->size() == 4 && absl::EqualsIgnoreCase((*args)[0], "SET") &&
        (*args)[1] == key && absl::EqualsIgnoreCase((*args)[3], "KEEPTTL")) {
      if (expire_at_ms == 0) {
        args->pop_back();
      } else {
        args->back() = "PXAT";
        args->push_back(std::to_string(expire_at_ms));
      }
      return;
    }
    VisitExplicitExpiration(
        *args, [&](std::string_view target, std::uint64_t deadline) {
          if (target == key && deadline == expire_at_ms) encoded = true;
        });
  }
  if (!encoded)
    AppendFinalDeadline(args, command_db_id, effect_db_id, key, expire_at_ms);
}

void AppendTransactionExpirationEffects(
    std::vector<std::string>& args, std::uint8_t db_id,
    std::span<const storage::TxShardWrites> shards) {
  if (args.empty()) return;
  using Key = std::pair<std::uint8_t, std::string_view>;
  struct State {
    const storage::TxShardWrites::ExpirationEffect* last = nullptr;
    std::optional<std::uint64_t> replay_deadline;
    std::size_t generation = 0;
    // Whether the first value written for the key follows no live, persistent
    // value and has no deadline itself. An in-place command as the first child
    // then created the key: it would have kept the deadline of a live one.
    std::optional<bool> may_create;
    bool visited = false;
    bool delete_first = false;
  };
  const RetainedAllocationDomain admitted{.externally_admitted_ = true};
  using Entry = std::pair<const Key, State>;
  std::map<Key, State, std::less<>, RetainedAllocator<Entry>> keys{
      std::less<>{}, RetainedAllocator<Entry>(admitted)};
  std::vector<State*, RetainedAllocator<State*>> order{
      RetainedAllocator<State*>(admitted)};
  for (const auto& shard : shards) {
    for (const auto& effect : shard.expiration_effects_) {
      auto [it, first] = keys.try_emplace({effect.db_id_, effect.key_});
      auto& state = it->second;
      if (first) {
        order.push_back(&state);
        if (effect.persistent_predecessor_) state.replay_deadline = 0;
      }
      if (effect.exists_ && !state.may_create.has_value()) {
        state.may_create =
            !effect.persistent_predecessor_ && effect.expire_at_ms_ == 0;
      }
      if (effect.fullsync_capture_) state.replay_deadline.reset();
      state.last = &effect;
    }
  }
  if (keys.empty()) return;
  // An unclassified child may move TTLs between databases or keys. Later
  // explicit effects can establish knowledge again without rescanning all keys.
  std::size_t generation = 0;
  auto observe = [&](std::uint8_t db, std::span<const std::string> child) {
    auto set = [&](std::string_view key, std::uint64_t deadline) {
      auto it = keys.find(Key{db, key});
      if (it != keys.end()) {
        it->second.replay_deadline = deadline;
        it->second.generation = generation;
        it->second.visited = true;
      }
    };
    if (VisitExplicitExpiration(child, set) ||
        absl::EqualsIgnoreCase(child[0], "PUBLISH"))
      return true;
    if (absl::EqualsIgnoreCase(child[0], "DEL")) {
      for (const auto& key : child.subspan(1)) set(key, 0);
      return true;
    }
    if (!PreservesPersistence(child)) {
      ++generation;
      auto visit = [&](std::uint8_t key_db, std::string_view key) {
        auto it = keys.find(Key{key_db, key});
        if (it != keys.end()) it->second.visited = true;
      };
      // Marking a key that the child does not use would lose its DEL.
      if (absl::EqualsIgnoreCase(child[0], "COPY") && child.size() >= 3) {
        visit(db, child[1]);
        visit(CopyDestinationDb(db, child), child[2]);
      } else {
        for (const auto& argument : child.subspan(1)) visit(db, argument);
      }
      return true;
    }
    const unsigned key_index =
        absl::EqualsIgnoreCase(child[0], "XGROUP") ? 2 : 1;
    if (child.size() <= key_index) return false;
    auto it = keys.find(Key{db, child[key_index]});
    if (it == keys.end()) return true;
    State& state = it->second;
    if (state.may_create.value_or(false) && !state.visited) {
      state.delete_first = true;
      state.replay_deadline = 0;
      state.generation = generation;
    } else if (state.replay_deadline != 0) {
      state.replay_deadline.reset();
    }
    state.visited = true;
    return true;
  };
  const bool understood = VisitCanonicalCommands(db_id, args, observe);
  std::vector<std::string> deletes;
  for (const auto* state : order) {
    const auto& effect = *state->last;
    if (state->delete_first) AppendDelete(&deletes, effect.db_id_, effect.key_);
    if (effect.exists_ && (!understood || state->generation != generation ||
                           state->replay_deadline != effect.expire_at_ms_))
      AppendFinalDeadline(&args, db_id, effect.db_id_, effect.key_,
                          effect.expire_at_ms_);
  }
  PrependDeletes(&args, db_id, std::move(deletes));
}

}  // namespace lavik
