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

#include "set_command.h"

#include <algorithm>
#include <charconv>
#include <cstdint>
#include <limits>
#include <optional>
#include <ranges>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "../embedded/reply_builder.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/str_cat.h"
#include "bycorf/runtime/cross_core.h"
#include "bycorf/runtime/worker.h"
#include "cluster_gate.h"
#include "hash_command.h"
#include "lavik/command_table.h"
#include "lavik/error_detail.h"
#include "lavik/memory.h"
#include "lavik/resp.h"
#include "lavik/storage/engine.h"
#include "lavik/tx/transaction.h"
#include "set_aggregate.h"

namespace lavik {
using namespace bycorf;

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
  if (status.code() == absl::StatusCode::kResourceExhausted &&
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

bool EqualsIgnoreCase(std::string_view left, std::string_view lower) {
  if (left.size() != lower.size()) return false;
  for (std::size_t i = 0; i < left.size(); ++i) {
    unsigned char current = static_cast<unsigned char>(left[i]);
    if (current >= 'A' && current <= 'Z') current += 'a' - 'A';
    if (current != static_cast<unsigned char>(lower[i])) return false;
  }
  return true;
}

template <typename Integer>
bool ParseInteger(std::string_view text, Integer* output) {
  const auto parsed =
      std::from_chars(text.data(), text.data() + text.size(), *output);
  return parsed.ec == std::errc{} && parsed.ptr == text.data() + text.size();
}

void AppendBulkArray(auto& builder,
                     const std::vector<std::optional<std::string>>& values) {
  builder.AppendArrayHeader(values.size());
  builder.AppendBulkStrings(values);
}

template <class Builder>
Task<CommandReply> ExecuteSetCommandImpl(
    const CommandRequest& request, const storage::Digest* digest,
    storage::TxShardWrites* tx, Builder& reply_builder,
    const storage::CompactReadResult* compact = nullptr) {
  if (compact != nullptr) {
    if (auto reply =
            TryExecuteCompactHashRead(request, *compact, reply_builder))
      co_return std::move(*reply);
  }
  const auto& args = request.args_;
  if (request.kind_ == CommandKind::kSPop) {
    MarkReplicationCommandHandled(request);
  }
  storage::HashOperation operation;
  operation.diagnostics_ = request.latency_trace_;
  operation.now_ms_ = request.now_ms_;
  switch (request.kind_) {
    case CommandKind::kSAdd:
      operation.kind_ = storage::HashOperationKind::kSet;
      for (std::size_t i = 2; i < args.size(); ++i) {
        operation.fields_.push_back(args[i]);
        operation.values_.push_back({});
      }
      break;
    case CommandKind::kSCard:
      operation.kind_ = storage::HashOperationKind::kLength;
      break;
    case CommandKind::kSIsMember:
      operation.kind_ = storage::HashOperationKind::kExists;
      operation.fields_.push_back(args[2]);
      break;
    case CommandKind::kSMembers:
      operation.kind_ = storage::HashOperationKind::kKeys;
      operation.packed_output_ = true;
      break;
    case CommandKind::kSMIsMember:
      operation.kind_ = storage::HashOperationKind::kGetMany;
      for (std::size_t i = 2; i < args.size(); ++i) {
        operation.fields_.push_back(args[i]);
      }
      break;
    case CommandKind::kSRem:
      operation.kind_ = storage::HashOperationKind::kDelete;
      for (std::size_t i = 2; i < args.size(); ++i) {
        operation.fields_.push_back(args[i]);
      }
      break;
    case CommandKind::kSPop:
      operation.kind_ = storage::HashOperationKind::kPopRandom;
      if (args.size() == 3) {
        if (!ParseInteger(args[2], &operation.count_) || operation.count_ < 0) {
          co_return BuiltReply(reply_builder.AppendError(
              CommandErrorReason::kInvalidValue,
              "ERR value is out of range, must be positive"));
        }
        operation.count_provided_ = true;
      }
      break;
    case CommandKind::kSRandMember:
      operation.kind_ = storage::HashOperationKind::kRandomFields;
      if (args.size() == 3) {
        if (!ParseInteger(args[2], &operation.count_)) {
          co_return BuiltReply(reply_builder.AppendError(
              CommandErrorReason::kInvalidValue,
              "ERR value is not an integer or out of range"));
        }
        if (operation.count_ == std::numeric_limits<std::int64_t>::min()) {
          co_return BuiltReply(reply_builder.AppendError(
              CommandErrorReason::kInvalidValue, "ERR value is out of range"));
        }
        operation.count_provided_ = true;
      }
      break;
    case CommandKind::kSScan:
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
    default:
      co_return BuiltReply(
          reply_builder.AppendError("ERR unsupported Set command path"));
  }

  // Both locked and ordinary dispatch assign this placeholder. A non-empty
  // diagnostic here only allocates a StatusRep that is discarded immediately.
  absl::StatusOr<storage::HashResult> result;
  auto replication =
      tx == nullptr ? PrepareReplicationCommand(request) : std::nullopt;
  if (compact != nullptr) {
    result =
        storage::ReadCompactHash(*compact, operation, storage::ValueType::kSet);
  } else if (digest == nullptr) {
    const storage::MutationPrecondition mutation_precondition =
        ClusterMutationPrecondition(request);
    result = co_await g_storage->ExecuteSet(
        request.db_id_, args[1], operation,
        replication ? &*replication : nullptr, &mutation_precondition);
  } else {
    result = co_await g_storage->ExecuteSetLocked(
        request.db_id_, args[1], *digest, operation, tx,
        replication ? &*replication : nullptr);
  }
  if (!result.ok()) {
    co_return BuiltReply(AppendStorageError(reply_builder, result.status()));
  }
  if (request.replication_capture_ != nullptr &&
      request.kind_ == CommandKind::kSPop && !result->values_.empty()) {
    auto canonical = CopyCommandArgs({"SREM", args[1]});
    canonical.reserve(result->values_.size() + 2);
    for (const auto& member : result->values_) {
      if (member.has_value()) canonical.push_back(*member);
    }
    CaptureReplicationCommand(request, std::move(canonical));
  }

  switch (request.kind_) {
    case CommandKind::kSAdd:
    case CommandKind::kSRem:
    case CommandKind::kSIsMember:
      co_return BuiltReply(IntegerReply(reply_builder, result->integer_));
    case CommandKind::kSCard:
      co_return BuiltReply(IntegerReply(reply_builder, result->length_));
    case CommandKind::kSMembers:
      co_return BuiltReply(WriteReply(reply_builder, [&](auto& out) {
        out.AppendSetHeader(result->value_count());
        out.AppendBulkStrings(
            std::views::iota(std::size_t{0}, result->value_count()),
            [&result](std::size_t i) noexcept {
              return result->value_view(i);
            });
      }));
    case CommandKind::kSMIsMember:
      co_return BuiltReply(WriteReply(reply_builder, [&](auto& out) {
        out.AppendArrayHeader(result->values_.size());
        for (const auto& value : result->values_) {
          out.AppendInteger(value.has_value() ? 1 : 0);
        }
      }));
    case CommandKind::kSPop:
      if (!operation.count_provided_) {
        co_return BuiltReply(
            result->values_.empty()
                ? NullReply(reply_builder)
                : BulkStringReply(reply_builder, *result->values_.front()));
      }
      co_return BuiltReply(WriteReply(reply_builder, [&](auto& out) {
        out.AppendSetHeader(result->values_.size());
        out.AppendBulkStrings(result->values_);
      }));
    case CommandKind::kSRandMember:
      if (!operation.count_provided_) {
        co_return BuiltReply(
            result->values_.empty()
                ? NullReply(reply_builder)
                : BulkStringReply(reply_builder, *result->values_.front()));
      }
      co_return BuiltReply(WriteReply(reply_builder, [&](auto& out) {
        AppendBulkArray(out, result->values_);
      }));
    case CommandKind::kSScan:
      co_return BuiltReply(WriteReply(reply_builder, [&](auto& out) {
        out.AppendArrayHeader(2);
        out.AppendBulkString(std::to_string(result->cursor_));
        AppendBulkArray(out, result->values_);
      }));
    default:
      break;
  }
  co_return BuiltReply(reply_builder.AppendError("ERR unreachable Set reply"));
}

struct SetMultiContext {
  // Destroy charges after the strings and operation views. Aggregation can
  // run inside an owner callback while reply destruction runs on the
  // coordinator; a worker-local reservation cannot represent that handoff.
  RetainedMemoryCharge aggregate_charge_;
  RetainedMemoryCharge effect_charge_;
  const CommandRequest* request_ = nullptr;
  std::vector<std::string> output_;
  std::vector<storage::TxShardWrites> tx_writes_;
  std::string_view move_member_;
  storage::HashOperation add_;
  storage::HashOperation remove_;
  ReplicationTransactionGuard* replication_ = nullptr;
  unsigned coordinator_ = 0;
  bool effects_prepared_ = false;
  bool source_exists_ = false;
  bool source_contains_ = false;
  bool validate_move_destination_ = false;
  bool changed_ = false;
  bool rollback_ = false;
  bool single_shard_ = false;
  std::size_t last_source_arg_ = 0;
  std::uint64_t cardinality_limit_ = 0;
  std::uint64_t cardinality_ = 0;
  SetAggregate aggregate_ = SetAggregate::kUnion;
};

absl::Status SetMultiOom() {
  return MemoryLimitError("OOM Set multi-key working set exceeds maxmemory");
}

bool AddWorkingBytes(std::size_t* bytes, std::size_t count,
                     std::size_t width = 1) {
  if (count > (std::numeric_limits<std::size_t>::max() - *bytes) / width) {
    return false;
  }
  *bytes += count * width;
  return true;
}

void ReleaseSetWorkingSet(SetMultiContext* context) noexcept {
  // All write callbacks have returned before rollback. The undo journal owns
  // its predecessor and receipts independently; none of these borrowed views
  // or aggregate copies are needed to compensate a failed command.
  context->add_ = {};
  context->remove_ = {};
  std::vector<std::string>().swap(context->output_);
  context->aggregate_charge_.Reset();
  context->effect_charge_.Reset();
}

storage::TxShardWrites* LocalWrites(SetMultiContext& context) {
  return context.tx_writes_.empty()
             ? nullptr
             : &context.tx_writes_[bycorf::ThisWorker().id_];
}

Task<absl::Status> ComputeAggregate(SetMultiContext* context,
                                    std::uint64_t now_ms) {
  try {
    const auto& request = *context->request_;
    const bool store = request.kind_ == CommandKind::kSDiffStore ||
                       request.kind_ == CommandKind::kSInterStore ||
                       request.kind_ == CommandKind::kSUnionStore;
    const bool cardinality = request.kind_ == CommandKind::kSInterCard;
    const std::size_t first_source = cardinality || store ? 2 : 1;
    auto read = [&](std::size_t argument, storage::HashOperation operation)
        -> Task<absl::StatusOr<storage::HashResult>> {
      operation.diagnostics_ = request.latency_trace_;
      auto execute = [&]() -> Task<absl::StatusOr<storage::HashResult>> {
        auto result = co_await g_storage->ExecuteSetLocked(
            request.db_id_, request.args_[argument],
            storage::ComputeDigest(request.args_[argument]), operation);
        if (!result.ok()) co_return result.status();
        auto admitted = AdmitSetReadResult(&*result);
        if (!admitted.ok()) co_return admitted;
        co_return result;
      };
      const unsigned owner = g_storage->OwnerForKey(request.args_[argument]);
      if (owner == ThisWorker().id_) co_return co_await execute();
      co_return co_await SubmitTaskTo(owner, execute);
    };
    auto aggregated = co_await AggregateSetPages(
        request.args_, first_source, context->last_source_arg_,
        context->aggregate_, cardinality, context->cardinality_limit_, read,
        now_ms, request.latency_trace_);
    if (!aggregated.ok()) co_return aggregated.status();
    context->aggregate_charge_ = std::move(aggregated->charge_);
    context->output_ = std::move(aggregated->members_);
    context->cardinality_ = aggregated->cardinality_;
    if (store) {
      context->add_.kind_ = storage::HashOperationKind::kSet;
      context->add_.fields_.reserve(context->output_.size());
      context->add_.values_.resize(context->output_.size());
      for (const auto& member : context->output_) {
        context->add_.fields_.push_back(member);
      }
    }
    co_return absl::OkStatus();
  } catch (const std::length_error&) {
    co_return SetMultiOom();
  }
}

std::vector<std::string> EncodeSetMoveEffects(const CommandRequest& request) {
  CapturedReplicationCommands effects;
  effects.reserve(2);
  effects.push_back(CapturedReplicationCommand{
      request.db_id_, {"SREM", request.args_[1], request.args_[3]}});
  effects.push_back(CapturedReplicationCommand{
      request.db_id_, {"SADD", request.args_[2], request.args_[3]}});
  return EncodeReplicationCommandEffects(std::move(effects));
}

std::vector<std::string> EncodeSetReplacement(
    const CommandRequest& request, const std::vector<std::string>& members) {
  CapturedReplicationCommands effects;
  effects.reserve(members.empty() ? 1 : 2);
  effects.push_back(
      CapturedReplicationCommand{request.db_id_, {"DEL", request.args_[1]}});
  if (!members.empty()) {
    auto add = CopyCommandArgs({"SADD", request.args_[1]});
    add.insert(add.end(), members.begin(), members.end());
    effects.push_back(
        CapturedReplicationCommand{request.db_id_, std::move(add)});
  }
  return EncodeReplicationCommandEffects(std::move(effects));
}

Task<absl::Status> PrepareSetEffects(SetMultiContext* context) {
  if (context->effects_prepared_) co_return absl::OkStatus();
  const auto& request = *context->request_;
  const bool move = request.kind_ == CommandKind::kSMove;
  std::size_t bytes = 4096;
  for (const auto& argument : request.args_) {
    if (!AddWorkingBytes(&bytes, argument.size() + 1, 8))
      co_return SetMultiOom();
  }
  for (const auto& member : context->output_) {
    if (!AddWorkingBytes(&bytes, member.size() + 1, 4) ||
        !AddWorkingBytes(&bytes, 1, 256))
      co_return SetMultiOom();
  }
  auto admission = TryReserveMemory(bytes);
  if (!admission) co_return SetMultiOom();
  context->effect_charge_.Adopt(&*admission, bytes);
  try {
    auto effects = move ? EncodeSetMoveEffects(request)
                        : EncodeSetReplacement(request, context->output_);
    // The guard owns coordinator-local replication state. Prepare its durable
    // command image before DEL/SREM, even for a single owner callback running
    // elsewhere; an allocation failure must still be an untouched transaction.
    absl::Status status;
    if (ThisWorker().id_ == context->coordinator_) {
      status = context->replication_->TrySetCommandArgs(std::move(effects));
    } else {
      status = co_await SubmitTo(
          context->coordinator_, [guard = context->replication_,
                                  effects = std::move(effects)]() mutable {
            return guard->TrySetCommandArgs(std::move(effects));
          });
    }
    if (!status.ok()) co_return status;
    context->effects_prepared_ = true;
    co_return absl::OkStatus();
  } catch (const std::length_error&) {
    co_return SetMultiOom();
  }
}

Task<absl::Status> ReplaceDestination(SetMultiContext* context,
                                      std::uint64_t now_ms) {
  try {
    const auto& request = *context->request_;
    const std::string_view destination = request.args_[1];
    const storage::Digest digest = storage::ComputeDigest(destination);
    if (context->output_.empty()) {
      auto deleted = co_await g_storage->DeleteLocked(
          request.db_id_, destination, digest, LocalWrites(*context), nullptr,
          nullptr, request.latency_trace_, now_ms);
      if (!deleted.ok()) co_return deleted.status();
      context->changed_ = *deleted;
      co_return absl::OkStatus();
    }
    context->add_.replace_existing_ = true;
    auto added = co_await g_storage->ExecuteSetLocked(
        request.db_id_, destination, digest, context->add_,
        LocalWrites(*context));
    if (!added.ok()) co_return added.status();
    context->changed_ = true;
    co_return absl::OkStatus();
  } catch (const std::length_error&) {
    co_return SetMultiOom();
  }
}

Task<absl::Status> SetReadShardCallback(void* opaque,
                                        const tx::ShardSlice& slice) {
  try {
    auto* context = static_cast<SetMultiContext*>(opaque);
    const auto& request = *context->request_;
    const bool store = request.kind_ == CommandKind::kSDiffStore ||
                       request.kind_ == CommandKind::kSInterStore ||
                       request.kind_ == CommandKind::kSUnionStore;
    const bool move = request.kind_ == CommandKind::kSMove;
    for (const tx::TxKey& key : slice.keys_) {
      if (store && key.arg_index_ == 1) continue;
      if (move) {
        if (context->validate_move_destination_) {
          if (key.arg_index_ != 2) continue;
          storage::HashOperation length;
          length.diagnostics_ = request.latency_trace_;
          length.now_ms_ = slice.now_ms_;
          length.kind_ = storage::HashOperationKind::kLength;
          auto result = co_await g_storage->ExecuteSetLocked(
              request.db_id_, request.args_[2], key.digest_, length);
          if (!result.ok()) co_return result.status();
          continue;
        }
        if (key.arg_index_ != 1) continue;
        storage::HashOperation contains;
        contains.diagnostics_ = request.latency_trace_;
        contains.now_ms_ = slice.now_ms_;
        contains.kind_ = storage::HashOperationKind::kGet;
        contains.fields_.push_back(context->move_member_);
        auto result = co_await g_storage->ExecuteSetLocked(
            request.db_id_, request.args_[1], key.digest_, contains);
        if (!result.ok()) co_return result.status();
        context->source_exists_ = result->key_exists_;
        context->source_contains_ =
            !result->values_.empty() && result->values_.front().has_value();
        continue;
      }
    }
    if (!move && context->single_shard_) {
      auto aggregated = co_await ComputeAggregate(context, slice.now_ms_);
      if (!aggregated.ok()) co_return aggregated;
    }
    if (context->single_shard_ && store) {
      auto prepared = co_await PrepareSetEffects(context);
      if (!prepared.ok()) co_return prepared;
      absl::Status replaced =
          co_await ReplaceDestination(context, slice.now_ms_);
      if (!replaced.ok()) {
        ReleaseSetWorkingSet(context);
        if (!context->tx_writes_.empty()) {
          auto restored = co_await g_storage->FinishTxLocal(
              context->tx_writes_[bycorf::ThisWorker().id_], /*rollback=*/true);
          if (!restored.ok()) co_return restored;
        }
        co_return replaced;
      }
      if (!context->tx_writes_.empty()) {
        co_return co_await g_storage->FinishTxLocal(
            context->tx_writes_[bycorf::ThisWorker().id_]);
      }
    }
    co_return absl::OkStatus();
  } catch (const std::length_error&) {
    co_return SetMultiOom();
  }
}

Task<absl::Status> SetWriteShardCallback(void* opaque,
                                         const tx::ShardSlice& slice) {
  try {
    auto* context = static_cast<SetMultiContext*>(opaque);
    const auto& request = *context->request_;
    if (request.kind_ != CommandKind::kSMove) {
      for (const tx::TxKey& key : slice.keys_) {
        if (key.arg_index_ == 1)
          co_return co_await ReplaceDestination(context, slice.now_ms_);
      }
      co_return absl::OkStatus();
    }
    for (const tx::TxKey& key : slice.keys_) {
      if (key.arg_index_ != 1 && key.arg_index_ != 2) continue;
      // Copies one inline operand, so it allocates nothing after the removal.
      auto operation = key.arg_index_ == 1 ? context->remove_ : context->add_;
      operation.now_ms_ = slice.now_ms_;
      auto result = co_await g_storage->ExecuteSetLocked(
          request.db_id_, request.args_[key.arg_index_], key.digest_, operation,
          LocalWrites(*context));
      if (!result.ok()) co_return result.status();
      context->changed_ = true;
    }
    co_return absl::OkStatus();
  } catch (const std::length_error&) {
    co_return SetMultiOom();
  }
}

Task<absl::Status> SetFinishShardCallback(void* opaque, const tx::ShardSlice&) {
  auto* context = static_cast<SetMultiContext*>(opaque);
  if (context->tx_writes_.empty()) co_return absl::OkStatus();
  co_return co_await g_storage->FinishTxLocal(
      context->tx_writes_[bycorf::ThisWorker().id_], context->rollback_);
}

}  // namespace

void InitSetCommandStorage(storage::StorageEngine* engine) {
  g_storage = engine;
}

template <class Builder>
Task<CommandReply> ExecuteSetCommand(
    const CommandRequest& request, Builder& reply_builder,
    const storage::CompactReadResult* compact) {
  return ExecuteSetCommandImpl(request, nullptr, nullptr, reply_builder,
                               compact);
}

Task<CommandReply> ExecuteSetCommandLocked(const CommandRequest& request,
                                           const storage::Digest& digest,
                                           storage::TxShardWrites* tx,
                                           ReplyBuilder& reply_builder) {
  return ExecuteSetCommandImpl(request, &digest, tx, reply_builder);
}

template <class Builder>
Task<CommandReply> ExecuteSetMultiKey(const CommandRequest& request,
                                      Builder& reply_builder) {
  const auto& args = request.args_;
  auto key_view = DetermineKeys(*request.spec_, args);
  if (!key_view.ok()) {
    co_return BuiltReply(reply_builder.AppendError(
        CommandErrorReasonForStatus(key_view.status()),
        absl::StrCat("ERR ", key_view.status().message())));
  }

  std::uint64_t cardinality_limit = 0;
  if (request.kind_ == CommandKind::kSInterCard) {
    const std::size_t after_keys = key_view->last_ + 1;
    for (std::size_t option = after_keys; option < args.size(); option += 2) {
      std::int64_t parsed_limit = 0;
      if (option + 1 >= args.size() ||
          !EqualsIgnoreCase(args[option], "limit")) {
        co_return BuiltReply(reply_builder.AppendError(
            CommandErrorReason::kSyntax, "ERR syntax error"));
      }
      if (!ParseInteger(args[option + 1], &parsed_limit) || parsed_limit < 0) {
        co_return BuiltReply(
            reply_builder.AppendError("ERR LIMIT can't be negative"));
      }
      cardinality_limit = static_cast<std::uint64_t>(parsed_limit);
    }
  }

  SetMultiContext context;
  context.request_ = &request;
  context.add_.diagnostics_ = request.latency_trace_;
  context.remove_.diagnostics_ = request.latency_trace_;
  context.last_source_arg_ = key_view->last_;
  context.cardinality_limit_ = cardinality_limit;
  const bool store = request.kind_ == CommandKind::kSDiffStore ||
                     request.kind_ == CommandKind::kSInterStore ||
                     request.kind_ == CommandKind::kSUnionStore;
  const bool move = request.kind_ == CommandKind::kSMove;
  const bool write = store || move;
  if (request.kind_ == CommandKind::kSDiff ||
      request.kind_ == CommandKind::kSDiffStore) {
    context.aggregate_ = SetAggregate::kDifference;
  } else if (request.kind_ == CommandKind::kSInter ||
             request.kind_ == CommandKind::kSInterCard ||
             request.kind_ == CommandKind::kSInterStore) {
    context.aggregate_ = SetAggregate::kIntersection;
  }
  if (move) {
    context.move_member_ = args[3];
    // Both owners borrow these vectors. No operation-vector allocation is
    // allowed after the source removal, including the second owner hop.
    context.remove_.kind_ = storage::HashOperationKind::kDelete;
    context.remove_.fields_.push_back(context.move_member_);
    context.add_.kind_ = storage::HashOperationKind::kSet;
    context.add_.fields_.push_back(context.move_member_);
    context.add_.values_.push_back({});
  }

  tx::Transaction transaction(request.latency_trace_, request.now_ms_);
  for (std::size_t i = key_view->first_; i <= key_view->last_;
       i += key_view->step_) {
    const tx::LockMode lock_mode = move || (store && i == 1)
                                       ? tx::LockMode::kExclusive
                                       : tx::LockMode::kShared;
    transaction.AddKey(g_storage->OwnerForKey(args[i]), request.db_id_,
                       storage::ComputeDigest(args[i]),
                       static_cast<std::uint32_t>(i), lock_mode,
                       storage::RedisSlot(args[i]));
  }
  transaction.Seal();
  // Cluster owner-side re-check: the admission was captured at dispatch time;
  // a newer Meta projection or lease transition may have fenced it since.
  // Single-shard executions (the only shape cluster admission allows) mutate
  // inside the one callback hop, so the pre-callback validator is airtight
  // there; multi-shard flows validate per hop and clear the hook before the
  // settle hop below.
  ClusterShardValidatorContext cluster_validator;
  if (write) {
    InstallClusterShardValidator(transaction, request, cluster_validator);
  }
  ReplicationTransactionGuard replication(request, &transaction);
  context.replication_ = &replication;
  context.coordinator_ = ThisWorker().id_;
  if (!replication.status().ok()) {
    co_return BuiltReply(
        AppendStorageError(reply_builder, replication.status()));
  }
  context.single_shard_ = transaction.single_shard();

  std::uint64_t txid = 0;
  if (write) {
    txid = storage::StorageEngine::AllocateWriteTxid();
    context.tx_writes_.resize(g_storage->worker_count());
    g_storage->InitializeTxWrites(txid, context.tx_writes_,
                                  ClusterMutationPrecondition(request),
                                  request.latency_trace_);
    for (auto& shard : context.tx_writes_) {
      shard.collect_undo_ = true;
    }
  }

  absl::Status status = co_await transaction.Schedule();
  if (!status.ok()) {
    co_return BuiltReply(
        reply_builder.AppendError(CommandErrorReasonForStatus(status),
                                  absl::StrCat("ERR ", status.message())));
  }

  if (context.single_shard_ && move) {
    // Keep the source check, destination type check, and both writes in the
    // same owner callback for the single-shard case.
    auto single_move = [](void* opaque,
                          const tx::ShardSlice& slice) -> Task<absl::Status> {
      auto* ctx = static_cast<SetMultiContext*>(opaque);
      absl::Status read = co_await SetReadShardCallback(opaque, slice);
      if (!read.ok() || ctx->request_->args_[1] == ctx->request_->args_[2] ||
          !ctx->source_exists_) {
        co_return read;
      }
      ctx->validate_move_destination_ = true;
      read = co_await SetReadShardCallback(opaque, slice);
      if (!read.ok() || !ctx->source_contains_) co_return read;
      read = co_await PrepareSetEffects(ctx);
      if (!read.ok()) co_return read;
      absl::Status written = co_await SetWriteShardCallback(opaque, slice);
      if (!written.ok()) {
        ReleaseSetWorkingSet(ctx);
        auto restored = co_await g_storage->FinishTxLocal(
            ctx->tx_writes_[bycorf::ThisWorker().id_], /*rollback=*/true);
        if (!restored.ok()) co_return restored;
        co_return written;
      }
      co_return co_await g_storage->FinishTxLocal(
          ctx->tx_writes_[bycorf::ThisWorker().id_]);
    };
    status = co_await transaction.Execute(single_move, &context, true);
  } else {
    // Pagewise aggregation and membership probes share the same snapshot:
    // multi-owner reads retain all key holds until aggregation completes.
    const bool release_after_read = context.single_shard_;
    status = co_await transaction.Execute(&SetReadShardCallback, &context,
                                          release_after_read);
  }
  if (!status.ok()) {
    if (cluster_validator.tripped_.load(std::memory_order_relaxed)) {
      // A multi-shard read hop retains its holds on failure; drop them before
      // answering. Single-shard hops already released in-band (the failing
      // hop itself was armed with release=true).
      if (!context.single_shard_ && !transaction.releasing()) {
        (void)co_await transaction.Release();
      }
      co_return ClusterValidatorFailureReply(transaction, cluster_validator,
                                             request.connection_tls_,
                                             reply_builder);
    }
    if (!context.single_shard_) {
      (void)co_await transaction.Release();
    }
    co_return BuiltReply(AppendStorageError(reply_builder, status));
  }

  if (move) {
    if (args[1] == args[2]) {
      if (!context.single_shard_) (void)co_await transaction.Release();
      co_return BuiltReply(
          IntegerReply(reply_builder, context.source_contains_ ? 1 : 0));
    }
    if (!context.source_exists_) {
      if (!context.single_shard_) (void)co_await transaction.Release();
      co_return BuiltReply(IntegerReply(reply_builder, 0));
    }
    if (!context.single_shard_) {
      context.validate_move_destination_ = true;
      status =
          co_await transaction.Execute(&SetReadShardCallback, &context, false);
      if (!status.ok()) {
        if (cluster_validator.tripped_.load(std::memory_order_relaxed)) {
          (void)co_await transaction.Release();
          co_return ClusterValidatorFailureReply(transaction, cluster_validator,
                                                 request.connection_tls_,
                                                 reply_builder);
        }
        (void)co_await transaction.Release();
        co_return BuiltReply(AppendStorageError(reply_builder, status));
      }
      if (!context.source_contains_) {
        (void)co_await transaction.Release();
        co_return BuiltReply(IntegerReply(reply_builder, 0));
      }
      status = co_await PrepareSetEffects(&context);
      if (!status.ok()) {
        (void)co_await transaction.Release();
        co_return BuiltReply(AppendStorageError(reply_builder, status));
      }
      status =
          co_await transaction.Execute(&SetWriteShardCallback, &context, false);
      context.rollback_ = !status.ok();
      if (context.rollback_) ReleaseSetWorkingSet(&context);
      // The finish hop settles (or rolls back) what the write hop did; it must
      // not be fenced off by an authority change the write hop already beat.
      transaction.SetShardValidator(nullptr, nullptr);
      absl::Status finished =
          co_await transaction.Execute(&SetFinishShardCallback, &context, true);
      if (!finished.ok()) status = finished;
    }
    if (context.single_shard_ && !context.source_contains_) {
      co_return BuiltReply(IntegerReply(reply_builder, 0));
    }
  } else if (store) {
    if (!context.single_shard_) {
      status = co_await ComputeAggregate(&context, transaction.NowMs());
      if (status.ok()) status = co_await PrepareSetEffects(&context);
      if (!status.ok()) {
        (void)co_await transaction.Release();
        co_return BuiltReply(AppendStorageError(reply_builder, status));
      }
      status =
          co_await transaction.Execute(&SetWriteShardCallback, &context, false);
      context.rollback_ = !status.ok();
      if (context.rollback_) ReleaseSetWorkingSet(&context);
      transaction.SetShardValidator(nullptr, nullptr);
      absl::Status finished =
          co_await transaction.Execute(&SetFinishShardCallback, &context, true);
      if (!finished.ok()) status = finished;
    }
  } else if (!context.single_shard_) {
    status = co_await ComputeAggregate(&context, transaction.NowMs());
    const auto released = co_await transaction.Release();
    if (status.ok()) status = released;
  }
  if (!status.ok()) {
    if (cluster_validator.tripped_.load(std::memory_order_relaxed)) {
      co_return ClusterValidatorFailureReply(transaction, cluster_validator,
                                             request.connection_tls_,
                                             reply_builder);
    }
    co_return BuiltReply(AppendStorageError(reply_builder, status));
  }

  if (write) {
    replication.SetFinalExpirations(context.tx_writes_);
    replication.Commit();
    // FinishTxLocal settled all participants before the background handoff.
    for (auto& shard : context.tx_writes_) shard.collect_undo_ = false;
    const bool capacity =
        g_storage->EnqueueTxCommit(txid, std::move(context.tx_writes_));
    if (!capacity) co_await g_storage->WaitForTxCommitCapacity();
  }

  if (store) {
    co_return BuiltReply(IntegerReply(reply_builder, context.output_.size()));
  }
  if (move) {
    co_return BuiltReply(IntegerReply(reply_builder, 1));
  }
  if (request.kind_ == CommandKind::kSInterCard) {
    co_return BuiltReply(IntegerReply(reply_builder, context.cardinality_));
  }
  try {
    co_return BuiltReply(WriteReply(reply_builder, [&](auto& out) {
      out.AppendSetHeader(context.output_.size());
      out.AppendBulkStrings(context.output_);
    }));
  } catch (const std::length_error&) {
    co_return BuiltReply(AppendStorageError(reply_builder, SetMultiOom()));
  }
}

template decltype(ExecuteSetCommand<ReplyBuilder>)
    ExecuteSetCommand<ReplyBuilder>;
template decltype(ExecuteSetCommand<EmbeddedReplyBuilder>)
    ExecuteSetCommand<EmbeddedReplyBuilder>;
template decltype(ExecuteSetMultiKey<ReplyBuilder>)
    ExecuteSetMultiKey<ReplyBuilder>;
template decltype(ExecuteSetMultiKey<EmbeddedReplyBuilder>)
    ExecuteSetMultiKey<EmbeddedReplyBuilder>;

}  // namespace lavik
