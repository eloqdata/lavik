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

#include "hash_command.h"

#include <algorithm>
#include <array>
#include <charconv>
#include <cstdint>
#include <limits>
#include <ranges>
#include <span>

#include "../embedded/reply_builder.h"
#include "absl/container/fixed_array.h"
#include "cluster_gate.h"
#include "lavik/error_detail.h"
#include "lavik/memory.h"
#include "lavik/resp.h"
#include "lavik/storage/detail/hash_codec.h"
#include "lavik/storage/detail/hash_read.h"

namespace lavik {

namespace {

storage::StorageEngine* g_storage = nullptr;

CommandReply BuiltReply(std::string_view encoded) {
  CommandReply reply;
  reply.encoded_ = encoded;
  return reply;
}

template <class Builder>
std::string_view AppendStorageError(Builder& builder,
                                    const absl::Status& status) {
  // Storage-side admission can fail after the command-level preflight. Keep
  // its Redis error class; not every ResourceExhausted status is memory OOM
  // (disk/index namespace exhaustion must retain its ordinary ERR reply).
  if (absl::IsResourceExhausted(status) &&
      status.message().starts_with("OOM ")) {
    return builder.AppendError(CommandErrorReasonForStatus(status),
                               status.message());
  }
  if (status.message().starts_with("WRONGTYPE ")) {
    return builder.AppendError(CommandErrorReasonForStatus(status),
                               status.message());
  }
  return builder.AppendError(CommandErrorReasonForStatus(status),
                             "ERR " + std::string(status.message()));
}

template <typename Integer>
bool ParseInteger(std::string_view text, Integer* output) {
  const auto parsed =
      std::from_chars(text.data(), text.data() + text.size(), *output);
  return parsed.ec == std::errc{} && parsed.ptr == text.data() + text.size();
}

bool EqualsIgnoreCase(std::string_view left, std::string_view lower) {
  if (left.size() != lower.size()) return false;
  for (std::size_t i = 0; i < left.size(); ++i) {
    unsigned char current = static_cast<unsigned char>(left[i]);
    if (current >= 'A' && current <= 'Z') current += 'a' - 'A';
    if (current != static_cast<unsigned char>(lower[i])) return false;
  }
  return true;
}

template <class Builder>
Task<CommandReply> ExecuteHashCommandImpl(
    const CommandRequest& request, const storage::Digest* digest,
    storage::TxShardWrites* tx, Builder& reply_builder,
    const storage::CompactReadResult* compact = nullptr) {
  if (compact != nullptr) {
    if (auto reply =
            TryExecuteCompactHashRead(request, *compact, reply_builder))
      co_return std::move(*reply);
  }
  const auto& args = request.args_;
  if (request.kind_ == CommandKind::kHIncrBy ||
      request.kind_ == CommandKind::kHIncrByFloat) {
    MarkReplicationCommandHandled(request);
  }
  storage::HashOperation operation;
  operation.diagnostics_ = request.latency_trace_;
  operation.now_ms_ = request.now_ms_;
  switch (request.kind_) {
    case CommandKind::kHSet:
    case CommandKind::kHMSet:
    case CommandKind::kHReplace:
      if ((args.size() - 2) % 2 != 0) {
        co_return BuiltReply(reply_builder.AppendError(
            CommandErrorReason::kArity, "ERR wrong number of arguments for '" +
                                            std::string(args.front()) +
                                            "' command"));
      }
      operation.kind_ = request.kind_ == CommandKind::kHReplace
                            ? storage::HashOperationKind::kReplaceOnly
                            : storage::HashOperationKind::kSet;
      // RESP arity gives the exact pair count. Reserve once instead of growing
      // two arrays geometrically; these remain views into the owned request.
      operation.fields_.reserve((args.size() - 2) / 2);
      operation.values_.reserve((args.size() - 2) / 2);
      for (std::size_t i = 2; i < args.size(); i += 2) {
        operation.fields_.push_back(args[i]);
        operation.values_.push_back(args[i + 1]);
      }
      break;
    case CommandKind::kHSetNx:
      operation.kind_ = storage::HashOperationKind::kSetIfAbsent;
      operation.fields_.push_back(args[2]);
      operation.values_.push_back(args[3]);
      break;
    case CommandKind::kHGet:
      operation.kind_ = storage::HashOperationKind::kGet;
      operation.fields_.push_back(args[2]);
      break;
    case CommandKind::kHMGet:
      operation.kind_ = storage::HashOperationKind::kGetMany;
      operation.fields_.reserve(args.size() - 2);
      for (std::size_t i = 2; i < args.size(); ++i) {
        operation.fields_.push_back(args[i]);
      }
      break;
    case CommandKind::kHDel:
      operation.kind_ = storage::HashOperationKind::kDelete;
      operation.fields_.reserve(args.size() - 2);
      for (std::size_t i = 2; i < args.size(); ++i) {
        operation.fields_.push_back(args[i]);
      }
      break;
    case CommandKind::kHLen:
      operation.kind_ = storage::HashOperationKind::kLength;
      break;
    case CommandKind::kHExists:
      operation.kind_ = storage::HashOperationKind::kExists;
      operation.fields_.push_back(args[2]);
      break;
    case CommandKind::kHGetAll:
      operation.kind_ = storage::HashOperationKind::kGetAll;
      operation.packed_output_ = true;
      break;
    case CommandKind::kHKeys:
      operation.kind_ = storage::HashOperationKind::kKeys;
      operation.packed_output_ = true;
      break;
    case CommandKind::kHVals:
      operation.kind_ = storage::HashOperationKind::kValues;
      operation.packed_output_ = true;
      break;
    case CommandKind::kHStrlen:
      operation.kind_ = storage::HashOperationKind::kStringLength;
      operation.fields_.push_back(args[2]);
      break;
    case CommandKind::kHIncrBy:
      operation.kind_ = storage::HashOperationKind::kIncrementInteger;
      operation.fields_.push_back(args[2]);
      operation.values_.push_back(args[3]);
      break;
    case CommandKind::kHIncrByFloat:
      operation.kind_ = storage::HashOperationKind::kIncrementFloat;
      operation.fields_.push_back(args[2]);
      operation.values_.push_back(args[3]);
      break;
    case CommandKind::kHRandField:
      operation.kind_ = storage::HashOperationKind::kRandomFields;
      if (args.size() >= 3) {
        if (!ParseInteger(args[2], &operation.count_)) {
          co_return BuiltReply(reply_builder.AppendError(
              CommandErrorReason::kInvalidValue,
              "ERR value is not an integer or out of range"));
        }
        operation.count_provided_ = true;
        if (operation.count_ == std::numeric_limits<std::int64_t>::min()) {
          co_return BuiltReply(reply_builder.AppendError(
              CommandErrorReason::kInvalidValue, "ERR value is out of range"));
        }
      }
      if (args.size() == 4) {
        if (!EqualsIgnoreCase(args[3], "withvalues")) {
          co_return BuiltReply(reply_builder.AppendError(
              CommandErrorReason::kSyntax, "ERR syntax error"));
        }
        const std::uint64_t magnitude = static_cast<std::uint64_t>(
            operation.count_ < 0 ? -operation.count_ : operation.count_);
        if (magnitude > static_cast<std::uint64_t>(
                            std::numeric_limits<std::int64_t>::max()) /
                            2) {
          co_return BuiltReply(reply_builder.AppendError(
              CommandErrorReason::kInvalidValue, "ERR value is out of range"));
        }
        operation.with_values_ = true;
      }
      break;
    case CommandKind::kHScan: {
      operation.kind_ = storage::HashOperationKind::kScan;
      if (!ParseInteger(args[2], &operation.cursor_)) {
        co_return BuiltReply(reply_builder.AppendError("ERR invalid cursor"));
      }
      for (std::size_t i = 3; i < args.size();) {
        if (EqualsIgnoreCase(args[i], "match") && i + 1 < args.size()) {
          operation.match_ = args[i + 1];
          i += 2;
        } else if (EqualsIgnoreCase(args[i], "count") && i + 1 < args.size()) {
          if (!ParseInteger(args[i + 1], &operation.scan_count_) ||
              operation.scan_count_ == 0) {
            co_return BuiltReply(reply_builder.AppendError(
                CommandErrorReason::kSyntax, "ERR syntax error"));
          }
          i += 2;
        } else {
          co_return BuiltReply(reply_builder.AppendError(
              CommandErrorReason::kSyntax, "ERR syntax error"));
        }
      }
      break;
    }
    default:
      co_return BuiltReply(
          reply_builder.AppendError("ERR unsupported Hash command path"));
  }

  // Both locked and ordinary dispatch assign this placeholder. A non-empty
  // diagnostic here only allocates a StatusRep that is discarded immediately.
  absl::StatusOr<storage::HashResult> result;
  auto replication =
      tx == nullptr ? PrepareReplicationCommand(request) : std::nullopt;
  if (compact != nullptr) {
    result = storage::ReadCompactHash(*compact, operation,
                                      storage::ValueType::kHash);
  } else if (digest == nullptr) {
    const storage::MutationPrecondition mutation_precondition =
        ClusterMutationPrecondition(request);
    result = co_await g_storage->ExecuteHash(
        request.db_id_, args[1], operation,
        replication ? &*replication : nullptr, &mutation_precondition);
  } else {
    result = co_await g_storage->ExecuteHashLocked(
        request.db_id_, args[1], *digest, operation, tx,
        replication ? &*replication : nullptr);
  }
  if (!result.ok()) {
    co_return BuiltReply(AppendStorageError(reply_builder, result.status()));
  }
  if (request.kind_ == CommandKind::kHReplace && !result->key_exists_) {
    // A failed existence condition is a successful no-op, not an effect to
    // replay later when another command may have created the key.
    MarkReplicationCommandHandled(request);
    co_return BuiltReply(NullReply(reply_builder));
  }
  if (request.replication_capture_ != nullptr &&
      request.kind_ == CommandKind::kHIncrBy) {
    CaptureReplicationCommand(
        request,
        {"HSET", args[1], args[2], std::to_string(result->signed_integer_)});
  } else if (request.replication_capture_ != nullptr &&
             request.kind_ == CommandKind::kHIncrByFloat) {
    CaptureReplicationCommand(request,
                              {"HSET", args[1], args[2], result->scalar_});
  }
  switch (request.kind_) {
    case CommandKind::kHSet:
    case CommandKind::kHSetNx:
    case CommandKind::kHDel:
      co_return BuiltReply(IntegerReply(reply_builder, result->integer_));
    case CommandKind::kHMSet:
    case CommandKind::kHReplace:
      co_return BuiltReply(SimpleStringReply(reply_builder, "OK"));
    case CommandKind::kHLen:
      co_return BuiltReply(IntegerReply(reply_builder, result->length_));
    case CommandKind::kHExists:
    case CommandKind::kHStrlen:
      co_return BuiltReply(IntegerReply(reply_builder, result->integer_));
    case CommandKind::kHIncrBy:
      co_return BuiltReply(
          IntegerReply(reply_builder, result->signed_integer_));
    case CommandKind::kHIncrByFloat:
      // RESP3 has a native double; RESP2 keeps Redis' bulk-string shape.
      co_return BuiltReply(WriteReply(reply_builder, [&](auto& out) {
        out.AppendDoubleText(result->scalar_);
      }));
    case CommandKind::kHGet:
      co_return BuiltReply(
          result->values_.empty() || !result->values_.front().has_value()
              ? NullReply(reply_builder)
              : BulkStringReply(reply_builder, *result->values_.front()));
    case CommandKind::kHMGet:
    case CommandKind::kHKeys:
    case CommandKind::kHVals:
    case CommandKind::kHGetAll:
      co_return BuiltReply(WriteReply(reply_builder, [&](auto& out) {
        if (request.kind_ == CommandKind::kHGetAll)
          out.AppendMapHeader(result->value_count() / 2);
        else
          out.AppendArrayHeader(result->value_count());
        out.AppendBulkStrings(
            std::views::iota(std::size_t{0}, result->value_count()),
            [&result](std::size_t i) noexcept {
              return result->value_view(i);
            });
      }));
    case CommandKind::kHRandField:
      if (!operation.count_provided_) {
        co_return BuiltReply(
            result->values_.empty() || !result->values_.front().has_value()
                ? NullReply(reply_builder)
                : BulkStringReply(reply_builder, *result->values_.front()));
      }
      co_return BuiltReply(WriteReply(reply_builder, [&](auto& out) {
        if (operation.with_values_ && out.version() == RespVersion::k3) {
          out.AppendArrayHeader(result->values_.size() / 2);
          for (std::size_t i = 0; i < result->values_.size(); i += 2) {
            out.AppendArrayHeader(2);
            out.AppendBulkString(*result->values_[i]);
            out.AppendBulkString(*result->values_[i + 1]);
          }
        } else {
          out.AppendArrayHeader(result->values_.size());
          out.AppendBulkStrings(result->values_);
        }
      }));
    case CommandKind::kHScan:
      co_return BuiltReply(WriteReply(reply_builder, [&](auto& out) {
        out.AppendArrayHeader(2);
        out.AppendBulkString(std::to_string(result->cursor_));
        out.AppendArrayHeader(result->values_.size());
        out.AppendBulkStrings(result->values_);
      }));
    default:
      break;
  }
  co_return BuiltReply(reply_builder.AppendError("ERR unreachable Hash reply"));
}

template <class Builder>
CommandReply CompactSetMembershipReply(
    const CommandRequest& request,
    const std::optional<storage::CompactValueView>& value, Builder& builder) {
  const auto count = request.args_.size() - 2;
  const auto emit = [&](std::span<const std::uint8_t> present) {
    return BuiltReply(WriteReply(builder, [&](auto& out) {
      out.AppendArrayHeader(count);
      for (std::size_t i = 0; i < count; ++i)
        out.AppendInteger(present.empty() ? 0 : present[i]);
    }));
  };
  if (!value) return emit({});

  // One sorted lookup scans the payload once. Keep only a presence byte per
  // original position, including duplicates. Admit both arrays before either
  // spills from the stack and release them before returning the read lease.
  constexpr std::size_t kInline = 8;
  constexpr std::size_t kBytesPerMember =
      sizeof(storage::HashFieldLookup) + sizeof(std::uint8_t);
  std::optional<MemoryReservation> scratch;
  if (count > kInline) {
    if (count > SIZE_MAX / kBytesPerMember ||
        !(scratch = TryReserveMemory(count * kBytesPerMember))) {
      RecordMemoryRejection();
      return BuiltReply(AppendStorageError(
          builder, MemoryLimitError("OOM Set membership lookup")));
    }
  }
  absl::FixedArray<storage::HashFieldLookup, kInline> lookups(count);
  for (std::size_t i = 0; i < count; ++i) {
    lookups[i].field_ = request.args_[i + 2];
    lookups[i].result_index_ = i;
  }
  std::ranges::sort(lookups, {}, &storage::HashFieldLookup::field_);
  auto status = storage::FindCompactHashFields(value->encoded_,
                                               value->logical_size_, lookups);
  if (!status.ok()) return BuiltReply(AppendStorageError(builder, status));
  absl::FixedArray<std::uint8_t, kInline> present(count);
  for (const auto& lookup : lookups)
    present[lookup.result_index_] = lookup.value_.has_value();
  return emit(present);
}

}  // namespace

template <class Builder>
std::optional<CommandReply> TryExecuteCompactHashRead(
    const CommandRequest& request, const storage::CompactReadResult& compact,
    Builder& reply_builder) {
  const auto kind = request.kind_;
  const auto projection = CompactHashProjection(kind);
  if (!projection) return std::nullopt;
  if (!compact.ok())
    return BuiltReply(AppendStorageError(reply_builder, compact.status()));
  if (kind == CommandKind::kSCard)
    return BuiltReply(
        IntegerReply(reply_builder, *compact ? (**compact).logical_size_ : 0));
  if (kind == CommandKind::kSMIsMember)
    return CompactSetMembershipReply(request, *compact, reply_builder);
  if (kind == CommandKind::kHGet || kind == CommandKind::kSIsMember) {
    // A Set member is a field with an empty value. An engaged optional
    // indicates a match. Both builders consume the view within the lease.
    std::optional<std::string_view> matched;
    if (*compact) {
      const auto& value = **compact;
      auto found = storage::FindCompactHashField(
          value.encoded_, value.logical_size_, request.args_[2]);
      if (!found.ok())
        return BuiltReply(AppendStorageError(reply_builder, found.status()));
      matched = *found;
    }
    if (kind == CommandKind::kSIsMember)
      return BuiltReply(IntegerReply(reply_builder, matched.has_value()));
    return BuiltReply(matched ? BulkStringReply(reply_builder, *matched)
                              : NullReply(reply_builder));
  }
  const auto project = [&](std::size_t count, auto&& append) {
    return BuiltReply(WriteReply(reply_builder, [&](auto& out) {
      if (kind == CommandKind::kHGetAll)
        out.AppendMapHeader(count);
      else if (kind == CommandKind::kSMembers)
        out.AppendSetHeader(count);
      else
        out.AppendArrayHeader(count);
      append(out);
    }));
  };
  if (!*compact) return project(0, [](auto&) {});

  // This synchronous stack workspace never enlarges a coroutine frame. Small
  // projections borrow the physical read lease until reply construction
  // completes, avoiding the owned snapshot, its two vectors and its payload
  // copy. Larger projections keep the existing admitted output path rather than
  // growing unaccounted scratch. Validate the entire image before emitting a
  // header, so malformed tails cannot leave a partial successful reply.
  constexpr std::size_t kInlineComponents = 32;
  const std::size_t width = kind == CommandKind::kHGetAll ? 2 : 1;
  const auto& value = **compact;
  if (value.logical_size_ <= kInlineComponents / width) {
    auto reader = storage::HashValueReader::Open(value.encoded_);
    if (!reader.ok())
      return BuiltReply(AppendStorageError(reply_builder, reader.status()));
    if (reader->size() != value.logical_size_)
      return BuiltReply(AppendStorageError(
          reply_builder,
          absl::InternalError(
              "Hash element count does not match record metadata")));
    std::array<std::string_view, kInlineComponents> components;
    std::size_t count = 0;
    for (std::size_t i = 0; i < reader->size(); ++i) {
      auto entry = reader->Next();
      if (!entry.ok())
        return BuiltReply(AppendStorageError(reply_builder, entry.status()));
      if (*projection != storage::HashOperationKind::kValues)
        components[count++] = entry->field_;
      if (*projection != storage::HashOperationKind::kKeys)
        components[count++] = entry->value_;
    }
    return project(reader->size(), [&](auto& out) {
      out.AppendBulkStrings(
          std::span<const std::string_view>(components.data(), count));
    });
  } else {
    storage::HashOperation operation;
    operation.kind_ = *projection;
    operation.packed_output_ = true;
    const auto type = kind == CommandKind::kSMembers
                          ? storage::ValueType::kSet
                          : storage::ValueType::kHash;
    auto result = storage::ReadCompactHash(compact, operation, type);
    if (!result.ok())
      return BuiltReply(AppendStorageError(reply_builder, result.status()));
    return project(result->length_, [&](auto& out) {
      out.AppendBulkStrings(
          std::views::iota(std::size_t{0}, result->value_count()),
          [&result](std::size_t i) noexcept { return result->value_view(i); });
    });
  }
}

void InitHashCommandStorage(storage::StorageEngine* engine) {
  g_storage = engine;
}

template <class Builder>
Task<CommandReply> ExecuteHashCommand(
    const CommandRequest& request, Builder& reply_builder,
    const storage::CompactReadResult* compact) {
  return ExecuteHashCommandImpl(request, nullptr, nullptr, reply_builder,
                                compact);
}

Task<CommandReply> ExecuteHashCommandLocked(const CommandRequest& request,
                                            const storage::Digest& digest,
                                            storage::TxShardWrites* tx,
                                            ReplyBuilder& reply_builder) {
  return ExecuteHashCommandImpl(request, &digest, tx, reply_builder);
}

template decltype(TryExecuteCompactHashRead<ReplyBuilder>)
    TryExecuteCompactHashRead<ReplyBuilder>;
template decltype(TryExecuteCompactHashRead<EmbeddedReplyBuilder>)
    TryExecuteCompactHashRead<EmbeddedReplyBuilder>;
template decltype(ExecuteHashCommand<ReplyBuilder>)
    ExecuteHashCommand<ReplyBuilder>;
template decltype(ExecuteHashCommand<EmbeddedReplyBuilder>)
    ExecuteHashCommand<EmbeddedReplyBuilder>;

}  // namespace lavik
