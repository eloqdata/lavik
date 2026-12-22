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

#include "lavik/resp.h"

#include <algorithm>
#include <array>
#include <cassert>
#include <charconv>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <limits>
#include <new>
#include <stdexcept>
#include <string_view>

#include "absl/strings/str_cat.h"

namespace lavik {

namespace {

// Valkey accepts multibulk lengths up to INT_MAX. Its parser uses 1024 only
// as the initial argv capacity and grows the array as arguments arrive; it is
// not a protocol limit.
constexpr long long kMaxArrayLen = std::numeric_limits<int>::max();
constexpr std::size_t kInitialArgCapacity = 1024;
constexpr std::size_t kMaxBulkLen = 512ULL * 1024 * 1024;
constexpr std::size_t kDirectBulkThreshold = 32 * 1024;
constexpr std::size_t kDirectBulkReservation = 1024 * 1024;
constexpr std::size_t kDirectBulkReadBytes = 256 * 1024;
constexpr std::size_t kMaxLengthTextBytes = 32;

// Return the wire size only for a complete, valid length at the start of
// input. Bound the numeric scan even when the line terminator hasn't arrived.
std::size_t CompleteLength(std::string_view input, long long& parsed) {
  // Command names, short keys and array counts often have one digit.
  if (input.size() >= 3 && input[0] >= '0' && input[0] <= '9' &&
      input[1] == '\r' && input[2] == '\n') {
    parsed = input[0] - '0';
    return 3;
  }
  const char* first = input.data();
  const auto [end, error] = std::from_chars(
      first, first + std::min(input.size(), kMaxLengthTextBytes), parsed);
  const auto digits = static_cast<std::size_t>(end - first);
  if (error != std::errc{} || parsed < 0 || input.size() - digits < 2 ||
      end[0] != '\r' || end[1] != '\n')
    return 0;
  return digits + 2;
}

absl::Status AppendArgument(CommandArgs* output, std::string_view value) {
  try {
    output->AppendLast(value);
  } catch (const std::length_error&) {
    return absl::ResourceExhaustedError("client argument is too large");
  }
  return absl::OkStatus();
}

absl::Status ReserveArguments(CommandArgs* output, std::size_t desired) {
  if (desired <= output->capacity()) return absl::OkStatus();
  std::size_t allocation_capacity = desired;
  if (output->capacity() <= std::numeric_limits<std::size_t>::max() / 2) {
    allocation_capacity = std::max(allocation_capacity, output->capacity() * 2);
  } else {
    return absl::ResourceExhaustedError("too many client arguments");
  }
  if (allocation_capacity >
      std::numeric_limits<std::size_t>::max() / sizeof(OffsetAndLength)) {
    return absl::ResourceExhaustedError("too many client arguments");
  }
  try {
    // Keep argument-index growth geometric. Reserving only `desired` here
    // makes every argument after the initial 1024 move the complete vector.
    output->reserve(allocation_capacity);
  } catch (const std::length_error&) {
    return absl::ResourceExhaustedError("too many client arguments");
  }
  return absl::OkStatus();
}

absl::Status ParseInlineArguments(CommandArgs& args) {
  const std::string_view line(args.bytes.data(), args.bytes.size());
  std::size_t output = 0;
  std::size_t pos = 0;
  while (pos < line.size()) {
    while (pos < line.size() && (line[pos] == ' ' || line[pos] == '\t')) ++pos;
    if (pos == line.size()) break;
    if (args.size() == args.capacity()) [[unlikely]] {
      absl::Status reserved = ReserveArguments(&args, args.size() + 1);
      if (!reserved.ok()) return reserved;
    }
    args.args.push_back({output, 0});
    char quote = 0;
    if (line[pos] == '\'' || line[pos] == '"') quote = line[pos++];
    bool closed = quote == 0;
    while (pos < line.size()) {
      char value = line[pos++];
      if (quote != 0 && value == quote) {
        closed = true;
        break;
      }
      if (quote == 0 && (value == ' ' || value == '\t')) break;
      if (value != '\\') {
        args.bytes[output++] = value;
        ++args.args.back().length;
        continue;
      }
      if (pos == line.size())
        return absl::InvalidArgumentError("unterminated inline escape");
      const char escaped = line[pos++];
      switch (escaped) {
        case 'n':
          value = '\n';
          break;
        case 'r':
          value = '\r';
          break;
        case 't':
          value = '\t';
          break;
        case 'b':
          value = '\b';
          break;
        case 'a':
          value = '\a';
          break;
        case 'x': {
          if (pos + 2 > line.size())
            return absl::InvalidArgumentError("invalid inline hex escape");
          unsigned byte = 0;
          const auto parsed = std::from_chars(line.data() + pos,
                                              line.data() + pos + 2, byte, 16);
          if (parsed.ec != std::errc{} || parsed.ptr != line.data() + pos + 2)
            return absl::InvalidArgumentError("invalid inline hex escape");
          value = static_cast<char>(byte);
          pos += 2;
          break;
        }
        default:
          value = escaped;
          break;
      }
      args.bytes[output++] = value;
      ++args.args.back().length;
    }
    if (!closed) return absl::InvalidArgumentError("unterminated inline quote");
    if (quote != 0 && pos < line.size() && line[pos] != ' ' &&
        line[pos] != '\t')
      return absl::InvalidArgumentError("characters after inline quote");
  }
  // Decoding only removes framing/escapes, so output never overtakes input.
  // No byte-buffer growth or argument string allocation occurs while decoding.
  args.bytes.resize(output);
  return absl::OkStatus();
}

}  // namespace

void RespCommandParser::ResetCommand() {
  state_ = State::kArrayStart;
  length_text_.clear();
  // A completed command has already transferred its handle. An abandoned
  // command returns its argument handle through the same release path.
  command_.args_.Reset();
  arguments_remaining_ = 0;
  bulk_remaining_ = 0;
  bulk_prepared_ = 0;
  terminator_bytes_ = 0;
  command_bytes_ = 0;
}

void RespCommandParser::Reset() { ResetCommand(); }

// Keep the storage-selection wrapper inline even when its allocation fallback
// exceeds the compiler's automatic inlining budget. Existing-capacity parsing
// should not pay an out-of-line call just to obtain the argument owner.
[[gnu::always_inline]] inline CommandArgs& RespCommandParser::Arguments() {
  if (!command_.args_.HasStorage() && args_storage_ != nullptr)
    command_.args_ = CommandArgsHandle::TryBorrow(*args_storage_);
  return command_.args_.Get();
}

std::size_t RespCommandParser::BulkReadReservationSize() const noexcept {
  if (state_ != State::kBulkData || command_.args_.back().empty() ||
      bulk_prepared_ != 0 ||
      command_.args_.back().size() + bulk_remaining_ < kDirectBulkThreshold ||
      command_bytes_ >= query_buffer_limit_)
    return 0;
  return std::min({bulk_remaining_, kDirectBulkReservation,
                   query_buffer_limit_ - command_bytes_});
}

absl::Status RespCommandParser::PrepareBulkRead(std::size_t bytes) {
  if (bytes == 0 || bytes > BulkReadReservationSize())
    return absl::InvalidArgumentError("invalid RESP bulk read reservation");
  // Resize makes the whole writable range valid byte storage. Tracking its
  // unread tail prevents initialized but unreceived bytes becoming payload.
  // Allocation failure follows Parse's process-fatal allocation policy.
  command_.args_.Get().ResizeLast(command_.args_.back().size() + bytes);
  bulk_prepared_ = bytes;
  return absl::OkStatus();
}

std::span<char> RespCommandParser::BulkReadBuffer() noexcept {
  if (state_ != State::kBulkData) return {};
  const auto bytes = std::min(bulk_prepared_, kDirectBulkReadBytes);
  return {command_.args_.Get().MutableLast().data() +
              command_.args_.back().size() - bulk_prepared_,
          bytes};
}

absl::Status RespCommandParser::CommitBulkRead(std::size_t bytes) {
  if (state_ != State::kBulkData || bulk_prepared_ == 0 ||
      bytes > std::min(bulk_prepared_, kDirectBulkReadBytes))
    return absl::InvalidArgumentError("invalid RESP bulk read length");
  // The query limit can change while a socket read is suspended. Recheck
  // accounting before advancing any logical state, even for an earlier span.
  if (!Account(bytes))
    return absl::ResourceExhaustedError(
        "client request exceeds the query buffer limit");
  bulk_prepared_ -= bytes;
  bulk_remaining_ -= bytes;
  if (bulk_remaining_ == 0) {
    terminator_bytes_ = 0;
    state_ = State::kBulkTerminator;
  }
  return absl::OkStatus();
}

bool RespCommandParser::Account(std::size_t bytes) {
  if (bytes > query_buffer_limit_ ||
      command_bytes_ > query_buffer_limit_ - bytes) {
    return false;
  }
  command_bytes_ += bytes;
  return true;
}

RespParseResult RespCommandParser::Error(absl::Status status,
                                         std::size_t consumed) {
  RespParseResult result;
  result.state_ = RespParseState::kError;
  result.consumed_ = consumed;
  result.status_ = std::move(status);
  return result;
}

RespParseResult RespCommandParser::Parse(std::string_view input) {
  RespParseResult result;
  std::size_t pos = 0;

  const auto consume = [&](std::size_t bytes) {
    pos += bytes;
    return state_ == State::kArrayStart || Account(bytes);
  };

  while (pos < input.size()) {
    switch (state_) {
      case State::kInline: {
        const std::size_t newline = input.find('\n', pos);
        const std::size_t end =
            newline == std::string_view::npos ? input.size() : newline + 1;
        auto& bytes = Arguments().bytes;
        const auto part = input.substr(pos, end - pos);
        if (part.size() > bytes.max_size() - bytes.size())
          return Error(
              absl::ResourceExhaustedError("client argument is too large"),
              pos);
        bytes.insert(bytes.end(), part.begin(), part.end());
        if (!consume(end - pos)) {
          return Error(absl::ResourceExhaustedError(
                           "client request exceeds the query buffer limit"),
                       pos);
        }
        if (newline == std::string_view::npos) break;
        bytes.pop_back();
        if (!bytes.empty() && bytes.back() == '\r') bytes.pop_back();
        auto parsed = ParseInlineArguments(command_.args_.Get());
        if (!parsed.ok()) return Error(parsed, pos);
        if (command_.args_.empty()) {
          ResetCommand();
          break;
        }
        result.state_ = RespParseState::kOk;
        result.consumed_ = pos;
        result.command_ = std::move(command_);
        ResetCommand();
        return result;
      }

      case State::kArrayStart: {
        while (pos < input.size() &&
               (input[pos] == '\r' || input[pos] == '\n')) {
          ++pos;
        }
        if (pos == input.size()) break;
        if (input[pos] != '*') {
          command_bytes_ = 0;
          state_ = State::kInline;
          break;
        }
        command_bytes_ = 1;
        ++pos;
        state_ = State::kArrayLength;
        if (pos == input.size()) break;
        [[fallthrough]];
      }

      case State::kArrayLength:
      case State::kBulkLength: {
        const bool array_length = state_ == State::kArrayLength;
        long long parsed = 0;
        const auto header = length_text_.empty()
                                ? CompleteLength(input.substr(pos), parsed)
                                : 0;
        if (header && Account(header)) {
          pos += header;
        } else {
          // Preserve partial digits across reads and consume bytes in their
          // original order for malformed headers or query-limit errors.
          const auto invalid_length = [&] {
            return Error(absl::InvalidArgumentError(
                             array_length ? "invalid RESP array length"
                                          : "invalid RESP bulk string length"),
                         pos);
          };
          while (pos < input.size() && input[pos] != '\r') {
            if (input[pos] == '\n' ||
                length_text_.size() >= kMaxLengthTextBytes)
              return invalid_length();
            length_text_.push_back(input[pos]);
            if (!consume(1))
              return Error(absl::ResourceExhaustedError(
                               "client request exceeds the query buffer limit"),
                           pos);
          }
          if (input.size() - pos < 2) {
            result.consumed_ = pos;
            return result;
          }
          if (input[pos + 1] != '\n') return invalid_length();
          if (!consume(2))
            return Error(absl::ResourceExhaustedError(
                             "client request exceeds the query buffer limit"),
                         pos);
          const char* last = length_text_.data() + length_text_.size();
          const auto [end, error] =
              std::from_chars(length_text_.data(), last, parsed);
          if (error != std::errc{} || end != last || parsed < 0)
            return invalid_length();
          length_text_.clear();
        }

        if (array_length) {
          if (parsed > kMaxArrayLen) {
            return Error(
                absl::InvalidArgumentError("invalid RESP array length"), pos);
          }
          if (parsed == 0) {
            ResetCommand();
            break;
          }
          arguments_remaining_ = static_cast<std::size_t>(parsed);
          auto& args = Arguments();
          const auto desired =
              std::min(arguments_remaining_, kInitialArgCapacity);
          if (desired > args.capacity()) [[unlikely]] {
            absl::Status reserved = ReserveArguments(&args, desired);
            if (!reserved.ok()) return Error(reserved, pos);
          }
          state_ = State::kArgumentStart;
        } else {
          if (parsed > static_cast<long long>(kMaxBulkLen) ||
              static_cast<unsigned long long>(parsed) >
                  command_.args_.Get().bytes.max_size()) {
            return Error(absl::OutOfRangeError("RESP bulk string too large"),
                         pos);
          }
          bulk_remaining_ = static_cast<std::size_t>(parsed);
          assert(bulk_prepared_ == 0);
          assert(command_.args_.back().empty());
          state_ = State::kBulkData;
          break;
        }
        [[fallthrough]];
      }

      case State::kArgumentStart: {
        // Consume a run of bulk strings directly into the command. On a
        // boundary, only the current argument needs incremental parsing.
        auto& args = command_.args_.Get();
        while (pos < input.size() && input[pos] == '$' &&
               args.size() < args.capacity()) {
          long long length;
          const auto length_bytes =
              CompleteLength(input.substr(pos + 1), length);
          if (!length_bytes || length > static_cast<long long>(kMaxBulkLen))
            break;
          const auto n = static_cast<std::size_t>(length);
          const auto header = 1 + length_bytes;  // Include the '$' marker.
          const auto body = pos + header;
          if (input.size() - body < n + 2 || input[body + n] != '\r' ||
              input[body + n + 1] != '\n' || !Account(header + n + 2)) {
            // Account framing separately so partial payloads can still
            // enter the direct-read path and errors retain byte offsets.
            if (Account(header)) {
              pos = body;
              args.StartArgument();
              argument_type_ = '$';
              bulk_remaining_ = n;
              state_ = State::kBulkData;
            }
            break;
          }
          args.push_back(input.substr(body, n));
          pos = body + n + 2;
          if (--arguments_remaining_ == 0) {
            result.state_ = RespParseState::kOk;
            result.consumed_ = pos;
            result.command_ = std::move(command_);
            ResetCommand();
            return result;
          }
        }
        if (pos == input.size() || state_ != State::kArgumentStart) break;
        argument_type_ = input[pos];
        if (argument_type_ != '$' && argument_type_ != '=' &&
            argument_type_ != '+' && argument_type_ != ':' &&
            argument_type_ != ',' && argument_type_ != '(' &&
            argument_type_ != '#') {
          return Error(absl::InvalidArgumentError(
                           "expected RESP string or scalar argument"),
                       pos);
        }
        if (!consume(1)) {
          return Error(absl::ResourceExhaustedError(
                           "client request exceeds the query buffer limit"),
                       pos);
        }
        // The nonempty array header already acquired storage. Only invoke the
        // growth helper after exhausting its index capacity, not per argument.
        if (args.size() == args.capacity()) [[unlikely]] {
          absl::Status reserved = ReserveArguments(&args, args.size() + 1);
          if (!reserved.ok()) return Error(reserved, pos);
        }
        args.StartArgument();
        state_ = argument_type_ == '$' || argument_type_ == '='
                     ? State::kBulkLength
                     : State::kLineArgument;
        break;
      }

      case State::kLineArgument: {
        const std::size_t newline = input.find('\n', pos);
        const std::size_t end =
            newline == std::string_view::npos ? input.size() : newline + 1;
        absl::Status appended =
            AppendArgument(&command_.args_.Get(), input.substr(pos, end - pos));
        if (!appended.ok()) return Error(appended, pos);
        if (!consume(end - pos)) {
          return Error(absl::ResourceExhaustedError(
                           "client request exceeds the query buffer limit"),
                       pos);
        }
        if (newline == std::string_view::npos) break;
        if (command_.args_.back().size() < 2 ||
            command_.args_.back()[command_.args_.back().size() - 2] != '\r') {
          return Error(
              absl::InvalidArgumentError("malformed RESP scalar terminator"),
              pos);
        }
        command_.args_.Get().ResizeLast(command_.args_.back().size() - 2);
        if (argument_type_ == '#') {
          const auto value = command_.args_.back();
          if (value != "t" && value != "f")
            return Error(absl::InvalidArgumentError("invalid RESP boolean"),
                         pos);
          const char digit = value == "t" ? '1' : '0';
          command_.args_.Get().MutableLast()[0] = digit;
        }
        --arguments_remaining_;
        if (arguments_remaining_ != 0) {
          state_ = State::kArgumentStart;
          break;
        }
        result.state_ = RespParseState::kOk;
        result.consumed_ = pos;
        result.command_ = std::move(command_);
        ResetCommand();
        return result;
      }

      case State::kBulkData: {
        const std::size_t available = input.size() - pos;
        const std::size_t take = std::min(available, bulk_remaining_);
        if (take != 0) {
          // bulk_remaining_ bounds this argument; AppendLast also checks the
          // total packed size because earlier arguments share the same buffer.
          // Allocation failure remains process-fatal through the coroutine's
          // unhandled-exception policy.
          if (bulk_prepared_ == 0) [[likely]] {
            command_.args_.Get().AppendLast(input.substr(pos, take));
          } else {
            const auto prepared = std::min(take, bulk_prepared_);
            std::memcpy(command_.args_.Get().MutableLast().data() +
                            command_.args_.back().size() - bulk_prepared_,
                        input.data() + pos, prepared);
            bulk_prepared_ -= prepared;
            if (take > prepared)
              command_.args_.Get().AppendLast(
                  input.substr(pos + prepared, take - prepared));
          }
          bulk_remaining_ -= take;
          if (!consume(take)) {
            return Error(absl::ResourceExhaustedError(
                             "client request exceeds the query buffer limit"),
                         pos);
          }
        }
        if (bulk_remaining_ != 0) break;
        terminator_bytes_ = 0;
        state_ = State::kBulkTerminator;
        [[fallthrough]];
      }

      case State::kBulkTerminator:
        // Consume a complete delimiter together. The incremental path preserves
        // the consumed offset for split delimiters and query-limit errors.
        if (terminator_bytes_ == 0 && input.size() - pos >= 2 &&
            input[pos] == '\r' && input[pos + 1] == '\n' && Account(2)) {
          pos += 2;
        } else {
          while (pos < input.size() && terminator_bytes_ < 2) {
            const char expected = terminator_bytes_ == 0 ? '\r' : '\n';
            if (input[pos] != expected) {
              return Error(absl::InvalidArgumentError(
                               "malformed RESP bulk string terminator"),
                           pos);
            }
            ++terminator_bytes_;
            if (!consume(1)) {
              return Error(absl::ResourceExhaustedError(
                               "client request exceeds the query buffer limit"),
                           pos);
            }
          }
          if (terminator_bytes_ != 2) break;
        }

        if (argument_type_ == '=') {
          if (command_.args_.back().size() < 4 ||
              command_.args_.back()[3] != ':') {
            return Error(
                absl::InvalidArgumentError("invalid RESP verbatim string"),
                pos);
          }
          command_.args_.Get().RemoveLastPrefix(4);
        }

        --arguments_remaining_;
        if (arguments_remaining_ != 0) {
          state_ = State::kArgumentStart;
          break;
        }

        result.state_ = RespParseState::kOk;
        result.consumed_ = pos;
        result.command_ = std::move(command_);
        ResetCommand();
        return result;
    }
  }

  result.consumed_ = pos;
  return result;
}

RespParseResult ParseRespCommand(std::string_view input) {
  RespCommandParser parser;
  return parser.Parse(input);
}

namespace {

void AppendUnsigned(std::string& output, std::uint64_t value) {
  char digits[std::numeric_limits<std::uint64_t>::digits10 + 2];
  const auto [end, error] =
      std::to_chars(digits, digits + sizeof(digits), value);
  assert(error == std::errc{});
  output.append(digits, end);
}

}  // namespace

void ReplyBuilder::Reset() {
  execution_started_ = 0;
  excluded_execution_ticks_ = 0;
  ResetReply();
}

void ReplyBuilder::ResetReply() {
  outcome_ = {};
  constexpr std::size_t kMaximumRetainedCapacity = 64 * 1024;
  if (buffer_.capacity() > kMaximumRetainedCapacity) {
    std::string{}.swap(buffer_);
  } else {
    buffer_.clear();
  }
}

void ReplyBuilder::Reserve(std::size_t capacity) { buffer_.reserve(capacity); }

std::string_view ReplyBuilder::AppendSimpleString(std::string_view value) {
  buffer_.push_back('+');
  buffer_.append(value);
  buffer_.append("\r\n");
  return buffer_;
}

std::string_view ReplyBuilder::AppendBulkString(std::string_view value) {
  char header[std::numeric_limits<std::size_t>::digits10 + 5];
  header[0] = '$';
  auto [end, error] =
      std::to_chars(header + 1, header + sizeof(header) - 2, value.size());
  assert(error == std::errc{});
  *end++ = '\r';
  *end++ = '\n';
  const auto prefix = buffer_.size();
  const auto framing = static_cast<std::size_t>(end - header);
  const auto remaining = buffer_.max_size() - prefix;
  if (value.size() > remaining || framing + 2 > remaining - value.size())
    throw std::length_error("RESP reply is too large");
  const auto bytes = prefix + framing + value.size() + 2;
  // Commit one complete scalar instead of repeatedly growing/checking the
  // string for its marker, length, delimiters and payload. Preserve an existing
  // composite prefix and avoid zero-filling the tail before overwriting it.
  buffer_.resize_and_overwrite(bytes, [&](char* data, std::size_t) noexcept {
    auto* output = data + prefix;
    std::memcpy(output, header, framing);
    output += framing;
    if (!value.empty()) std::memcpy(output, value.data(), value.size());
    output += value.size();
    *output++ = '\r';
    *output = '\n';
    return bytes;
  });
  return buffer_;
}

std::string_view ReplyBuilder::AppendBulkStrings(
    std::span<const std::string> values) {
  return AppendBulkStrings(values, [](const std::string& value) noexcept {
    return std::string_view(value);
  });
}

std::string_view ReplyBuilder::AppendBulkStrings(
    std::span<const std::string_view> values) {
  return AppendBulkStrings(values, std::identity{});
}

std::string_view ReplyBuilder::AppendBulkStrings(
    std::span<const std::optional<std::string>> values) {
  return AppendBulkStrings(
      values,
      [](const std::optional<std::string>& value) noexcept
          -> std::optional<std::string_view> {
        return value ? std::optional<std::string_view>(*value) : std::nullopt;
      });
}

std::string_view ReplyBuilder::AppendNullBulkString() {
  buffer_.append("$-1\r\n");
  return buffer_;
}

std::string_view ReplyBuilder::AppendNullArray() {
  if (version_ == RespVersion::k3) {
    buffer_.append("_\r\n");
  } else {
    buffer_.append("*-1\r\n");
  }
  return buffer_;
}

std::string_view ReplyBuilder::AppendNull() {
  if (version_ == RespVersion::k3) {
    buffer_.append("_\r\n");
    return buffer_;
  }
  return AppendNullBulkString();
}

std::string_view ReplyBuilder::AppendInteger(long long value) {
  char digits[std::numeric_limits<long long>::digits10 + 3];
  const auto [end, error] =
      std::to_chars(digits, digits + sizeof(digits), value);
  assert(error == std::errc{});
  buffer_.push_back(':');
  buffer_.append(digits, end);
  buffer_.append("\r\n");
  return buffer_;
}

std::string_view ReplyBuilder::AppendBoolean(bool value) {
  if (version_ == RespVersion::k3) {
    buffer_.append(value ? "#t\r\n" : "#f\r\n");
    return buffer_;
  }
  return AppendInteger(value ? 1 : 0);
}

std::string_view FormatDoubleTo(
    double value, std::span<char, kMaximumFormattedDoubleBytes> output) {
  if (value == 0) return std::signbit(value) ? "-0" : "0";
  if (std::isnan(value)) return "nan";
  if (std::isinf(value)) return value < 0 ? "-inf" : "inf";
  char buffer[128];
  constexpr double kSafeIntegerLimit =
      static_cast<double>(std::numeric_limits<std::int64_t>::max() / 2);
  if (std::isfinite(value) && value >= -kSafeIntegerLimit &&
      value <= kSafeIntegerLimit && std::trunc(value) == value) {
    const auto formatted =
        std::to_chars(output.data(), output.data() + output.size(),
                      static_cast<std::int64_t>(value));
    return formatted.ec == std::errc{}
               ? std::string_view(output.data(), formatted.ptr)
               : std::string_view("0");
  }

  // Redis 7.2's fpconv_dtoa and std::to_chars agree on the shortest
  // significant digits, but not on when to select fixed notation or how to
  // spell the exponent. Normalize the shortest representation through
  // fpconv's emit_digits rules so replies are byte-for-byte compatible. Ask
  // for scientific notation: in fixed notation std::to_chars writes all digits
  // of a large whole number, not only the shortest ones.
  const auto formatted = std::to_chars(buffer, buffer + sizeof(buffer), value,
                                       std::chars_format::scientific);
  if (formatted.ec != std::errc{}) return "0";
  std::string_view shortest(buffer, formatted.ptr);
  const bool negative = shortest.starts_with('-');
  if (negative) shortest.remove_prefix(1);

  const std::size_t exponent_at = shortest.find_first_of("eE");
  const std::string_view mantissa = shortest.substr(0, exponent_at);
  int explicit_exponent = 0;
  if (exponent_at != std::string_view::npos) {
    std::string_view exponent = shortest.substr(exponent_at + 1);
    bool exponent_negative = false;
    if (!exponent.empty() &&
        (exponent.front() == '+' || exponent.front() == '-')) {
      exponent_negative = exponent.front() == '-';
      exponent.remove_prefix(1);
    }
    const auto parsed = std::from_chars(
        exponent.data(), exponent.data() + exponent.size(), explicit_exponent);
    if (parsed.ec != std::errc{} ||
        parsed.ptr != exponent.data() + exponent.size()) {
      return "0";
    }
    if (exponent_negative) explicit_exponent = -explicit_exponent;
  }

  const std::size_t decimal_at = mantissa.find('.');
  const std::size_t decimal_position =
      decimal_at == std::string_view::npos ? mantissa.size() : decimal_at;
  char significant[128];
  auto* significant_end = significant;
  for (char digit : mantissa) {
    if (digit != '.') *significant_end++ = digit;
  }
  std::string_view digits(significant, significant_end);
  const std::size_t leading = digits.find_first_not_of('0');
  if (leading == std::string_view::npos) return negative ? "-0" : "0";
  digits.remove_prefix(leading);
  const std::int64_t significant_decimal_position =
      static_cast<std::int64_t>(decimal_position) -
      static_cast<std::int64_t>(leading);
  int k = explicit_exponent + static_cast<int>(significant_decimal_position) -
          static_cast<int>(digits.size());
  while (digits.size() > 1 && digits.back() == '0') {
    digits.remove_suffix(1);
    ++k;
  }

  const int ndigits = static_cast<int>(digits.size());
  const int scientific_exponent = k + ndigits - 1;
  const int exponent_magnitude = std::abs(scientific_exponent);
  auto* end = output.data();
  auto append = [&](std::string_view text) {
    assert(text.size() <=
           static_cast<std::size_t>(output.data() + output.size() - end));
    if (!text.empty()) std::memcpy(end, text.data(), text.size());
    end += text.size();
  };
  auto zeroes = [&](std::size_t count) {
    assert(count <=
           static_cast<std::size_t>(output.data() + output.size() - end));
    std::memset(end, '0', count);
    end += count;
  };
  if (negative) *end++ = '-';
  if (k >= 0 && exponent_magnitude < ndigits + 7) {
    append(digits);
    zeroes(static_cast<std::size_t>(k));
    return std::string_view(output.data(), end);
  }
  if (k < 0 && (k > -7 || exponent_magnitude < 4)) {
    const int offset = ndigits - std::abs(k);
    if (offset <= 0) {
      append("0.");
      zeroes(static_cast<std::size_t>(-offset));
      append(digits);
    } else {
      append(digits.substr(0, static_cast<std::size_t>(offset)));
      *end++ = '.';
      append(digits.substr(static_cast<std::size_t>(offset)));
    }
    return std::string_view(output.data(), end);
  }
  *end++ = digits.front();
  if (digits.size() > 1) {
    *end++ = '.';
    append(digits.substr(1));
  }
  *end++ = 'e';
  *end++ = scientific_exponent < 0 ? '-' : '+';
  const auto exponent =
      std::to_chars(end, output.data() + output.size(), exponent_magnitude);
  assert(exponent.ec == std::errc{});
  return std::string_view(output.data(), exponent.ptr);
}

std::string_view ReplyBuilder::AppendDouble(double value) {
  std::array<char, kMaximumFormattedDoubleBytes> buffer;
  return AppendDoubleText(FormatDoubleTo(value, buffer));
}

std::string_view ReplyBuilder::AppendDoubleText(std::string_view value) {
  if (version_ == RespVersion::k2) return AppendBulkString(value);
  buffer_.push_back(',');
  buffer_.append(value);
  buffer_.append("\r\n");
  return buffer_;
}

std::string_view ReplyBuilder::AppendBigNumber(std::string_view value) {
  if (version_ == RespVersion::k2) return AppendBulkString(value);
  buffer_.push_back('(');
  buffer_.append(value);
  buffer_.append("\r\n");
  return buffer_;
}

std::string_view ReplyBuilder::AppendVerbatimString(std::string_view format,
                                                    std::string_view value) {
  if (version_ == RespVersion::k2) return AppendBulkString(value);
  if (format.size() != 3) format = "txt";
  buffer_.push_back('=');
  AppendUnsigned(buffer_, value.size() + 4);
  buffer_.append("\r\n");
  buffer_.append(format.substr(0, 3));
  buffer_.push_back(':');
  buffer_.append(value);
  buffer_.append("\r\n");
  return buffer_;
}

EncodedCommandReply EncodeCommandRejection(std::string_view message,
                                           CommandErrorReason reason) {
  return {
      EncodeError(message),
      {CommandResult::kRejected, reason, CommandErrorPrefixForReply(message)}};
}

EncodedCommandReply EncodeCommandError(std::string_view message,
                                       CommandErrorReason reason) {
  return {
      EncodeError(message),
      {CommandResult::kFailed, reason, CommandErrorPrefixForReply(message)}};
}

std::string_view ReplyBuilder::AppendError(std::string_view message) {
  return AppendError(std::string_view{}, message);
}

std::string_view ReplyBuilder::AppendError(CommandErrorReason reason,
                                           std::string_view message) {
  const auto encoded = AppendError(std::string_view{}, message);
  outcome_.reason_ = reason;
  return encoded;
}

std::string_view ReplyBuilder::AppendError(std::string_view prefix,
                                           std::string_view message) {
  outcome_ = {CommandResult::kFailed, CommandErrorReason::kClientError,
              CommandErrorPrefixForReply(prefix.empty() ? message : prefix)};
  buffer_.push_back('-');
  const std::size_t line = buffer_.size();
  buffer_.append(prefix);
  buffer_.append(message);
  // An error is one line, and messages can quote client or script text. A line
  // break inside would end this reply and start a forged one.
  std::replace_if(
      buffer_.begin() + static_cast<std::ptrdiff_t>(line), buffer_.end(),
      [](char byte) { return byte == '\r' || byte == '\n'; }, ' ');
  buffer_.append("\r\n");
  return buffer_;
}

std::string_view ReplyBuilder::AppendArrayHeader(std::uint64_t count) {
  buffer_.push_back('*');
  AppendUnsigned(buffer_, count);
  buffer_.append("\r\n");
  return buffer_;
}

std::string_view ReplyBuilder::AppendMapHeader(std::uint64_t count) {
  if (version_ == RespVersion::k2) {
    return AppendArrayHeader(count * 2);
  }
  buffer_.push_back('%');
  AppendUnsigned(buffer_, count);
  buffer_.append("\r\n");
  return buffer_;
}

std::string_view ReplyBuilder::AppendSetHeader(std::uint64_t count) {
  if (version_ == RespVersion::k2) return AppendArrayHeader(count);
  buffer_.push_back('~');
  AppendUnsigned(buffer_, count);
  buffer_.append("\r\n");
  return buffer_;
}

std::string_view ReplyBuilder::AppendPushHeader(std::uint64_t count) {
  if (version_ == RespVersion::k2) return AppendArrayHeader(count);
  buffer_.push_back('>');
  AppendUnsigned(buffer_, count);
  buffer_.append("\r\n");
  return buffer_;
}

std::string_view ReplyBuilder::AppendRaw(std::string_view encoded) {
  buffer_.append(encoded);
  return buffer_;
}

std::string EncodeSimpleString(std::string_view value) {
  ReplyBuilder builder;
  builder.Reserve(value.size() + 3);
  builder.AppendSimpleString(value);
  return std::move(builder).Release();
}

std::string EncodeBulkString(std::string_view value) {
  ReplyBuilder builder;
  builder.Reserve(value.size() + 32);
  builder.AppendBulkString(value);
  return std::move(builder).Release();
}

std::string EncodeNullBulkString() { return "$-1\r\n"; }

std::string EncodeInteger(long long value) {
  ReplyBuilder builder;
  builder.Reserve(32);
  builder.AppendInteger(value);
  return std::move(builder).Release();
}

std::string EncodeError(std::string_view message) {
  ReplyBuilder builder;
  builder.Reserve(message.size() + 3);
  builder.AppendError(message);
  return std::move(builder).Release();
}

std::string ClusterMovedMessage(std::uint16_t slot, std::string_view host,
                                std::uint16_t port) {
  return absl::StrCat("MOVED ", slot, " ", host, ":", port);
}

std::string ClusterTryAgainMessage(std::string_view message) {
  return absl::StrCat("TRYAGAIN ", message);
}

std::string_view AppendMovedError(ReplyBuilder& builder, std::uint16_t slot,
                                  std::string_view host, std::uint16_t port) {
  if (port == 0) {
    return builder.AppendRejectedError(
        CommandErrorReason::kClusterDown,
        "CLUSTERDOWN No reachable primary endpoint for this connection");
  }
  return builder.AppendRejectedError(CommandErrorReason::kMoved,
                                     ClusterMovedMessage(slot, host, port));
}

std::string_view AppendCrossSlotError(ReplyBuilder& builder) {
  return builder.AppendRejectedError(CommandErrorReason::kClientError,
                                     kClusterCrossSlotMessage);
}

std::string_view AppendClusterDownUnboundError(ReplyBuilder& builder) {
  return builder.AppendRejectedError(CommandErrorReason::kClusterDown,
                                     kClusterDownUnboundMessage);
}

std::string_view AppendTryAgainError(ReplyBuilder& builder,
                                     std::string_view message) {
  return builder.AppendRejectedError(CommandErrorReason::kTryAgain,
                                     ClusterTryAgainMessage(message));
}

std::string_view EncodeScanReply(ReplyBuilder& builder, std::uint64_t cursor,
                                 const std::vector<std::string>& keys) {
  char cursor_digits[std::numeric_limits<std::uint64_t>::digits10 + 2];
  const auto [cursor_end, error] = std::to_chars(
      cursor_digits, cursor_digits + sizeof(cursor_digits), cursor);
  assert(error == std::errc{});
  builder.Reserve(builder.View().size() + 64 + keys.size() * 16);
  builder.AppendArrayHeader(2);
  builder.AppendBulkString(std::string_view(
      cursor_digits, static_cast<std::size_t>(cursor_end - cursor_digits)));
  builder.AppendArrayHeader(keys.size());
  for (const std::string& key : keys) {
    builder.AppendBulkString(key);
  }
  return builder.View();
}

std::string EncodeScanReply(std::uint64_t cursor,
                            const std::vector<std::string>& keys) {
  ReplyBuilder builder;
  EncodeScanReply(builder, cursor, keys);
  return std::move(builder).Release();
}

}  // namespace lavik
