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

#pragma once

#include <charconv>
#include <functional>
#include <new>
#include <optional>
#include <stdexcept>

#include "absl/container/inlined_vector.h"
#include "lavik/db.h"
#include "lavik/resp.h"

namespace lavik::embedded {

// Keep matching alternatives alive so successive calls reuse string capacity
// and the backing storage of nested aggregate elements.
template <class T>
T& Reuse(DBReply& reply) {
  if (auto* value = std::get_if<T>(&reply.value)) return *value;
  return reply.value.emplace<T>();
}

// Floating-point increments can carry more range than a C++ double.
inline bool AssignDoubleText(DBReply& reply, std::string_view text) {
  double value;
  const auto [end, error] =
      std::from_chars(text.data(), text.data() + text.size(), value);
  if (end != text.data() + text.size()) return false;
  if (error == std::errc::result_out_of_range)
    Reuse<DBReply::Decimal>(reply).text.assign(text);
  else if (error == std::errc{})
    reply.value = value;
  else
    return false;
  return true;
}

}  // namespace lavik::embedded

namespace lavik {

// Consumes the same sequence of scalar and aggregate writes as a RESP3
// builder. The destination belongs to the blocked caller. A handler must
// finish the entire result synchronously while its source views are valid.
class EmbeddedReplyBuilder {
 public:
  explicit EmbeddedReplyBuilder(DBReply& out) : out_(out) {}

  // Bycorf terminates on exceptions escaping a coroutine. Catch allocation
  // failures here, before control returns to the handler. A write may have
  // committed already, so the caller receives a status without re-execution.
  // Keep the typed projection and exception handling out of the network
  // handler's stack frame, even for large inlined collection projections.
  template <class Emit>
  [[gnu::noinline]] void Write(Emit emit) {
    frames_.clear();
    written_ = false;
    try {
      emit(*this);
      if (!written_ || !frames_.empty()) throw InvalidReply{};
      status_ = absl::OkStatus();
    } catch (const std::bad_alloc&) {
      status_ = absl::Status(absl::StatusCode::kResourceExhausted, "");
    } catch (const std::length_error&) {
      status_ = absl::Status(absl::StatusCode::kInvalidArgument, "");
    } catch (InvalidReply) {
      status_ = absl::Status(absl::StatusCode::kInternal, "");
    }
  }

  const absl::Status& status() const { return status_; }
  static constexpr RespVersion version() { return RespVersion::k3; }

  void AppendNull() { Next().value = std::monostate{}; }
  void AppendNullArray() { AppendNull(); }
  void AppendInteger(std::int64_t value) { Next().value = value; }
  void AppendDouble(double value) { Next().value = value; }
  void AppendDoubleText(std::string_view value) {
    if (!embedded::AssignDoubleText(Next(), value)) throw InvalidReply{};
  }
  void AppendSimpleString(std::string_view value) {
    embedded::Reuse<DBReply::SimpleString>(Next()).text.assign(value);
  }
  void AppendError(std::string_view prefix, std::string_view message) {
    auto& text = embedded::Reuse<DBReply::Error>(Next()).text;
    text.assign(prefix);
    text.append(message);
  }
  void AppendBulkString(std::string_view value) {
    embedded::Reuse<std::string>(Next()).assign(value);
  }

  template <class Range, class Projection = std::identity>
  void AppendBulkStrings(const Range& values, Projection project = {}) {
    for (const auto& entry : values) {
      const std::optional<std::string_view> value = project(entry);
      if (value)
        AppendBulkString(*value);
      else
        AppendNull();
    }
  }

  void AppendArrayHeader(std::size_t count) {
    BeginArray(embedded::Reuse<DBReply::Array>(Next()), count);
  }
  void AppendSetHeader(std::size_t count) {
    BeginArray(embedded::Reuse<DBReply::Set>(Next()).members, count);
  }
  void AppendMapHeader(std::size_t count) {
    auto& entries = embedded::Reuse<DBReply::Map>(Next()).entries;
    entries.resize(count);
    if (count) frames_.push_back({nullptr, entries.data(), 0, count * 2});
  }

 private:
  struct InvalidReply {};
  struct Frame {
    DBReply* elements;
    std::pair<DBReply, DBReply>* entries;
    std::size_t index;
    std::size_t size;
  };

  void BeginArray(DBReply::Array& array, std::size_t count) {
    array.resize(count);
    if (count) frames_.push_back({array.data(), nullptr, 0, count});
  }

  // Each parent is resized once before any child is written. This keeps
  // element addresses stable even if a nested header grows the frame stack.
  DBReply& Next() {
    if (frames_.empty()) {
      if (written_) throw InvalidReply{};
      written_ = true;
      return out_;
    }
    auto& frame = frames_.back();
    const auto index = frame.index++;
    DBReply* slot;
    if (frame.entries) {
      auto& [key, value] = frame.entries[index / 2];
      slot = index % 2 == 0 ? &key : &value;
    } else {
      slot = &frame.elements[index];
    }
    if (frame.index == frame.size) frames_.pop_back();
    return *slot;
  }

  DBReply& out_;
  absl::InlinedVector<Frame, 2> frames_;
  bool written_ = false;
  absl::Status status_ = absl::Status(absl::StatusCode::kInternal, "");
};

// Select once per complete reply. Both instantiations use concrete builders
// throughout the projection, including loops over large collections.
template <class Emit>
std::string_view WriteReply(ReplyBuilder& builder, Emit emit) {
  if (auto* output = builder.embedded_output()) [[unlikely]] {
    output->Write(emit);
    return {};
  }
  emit(builder);
  return builder.View();
}

// Single-value replies use the same selection boundary as aggregates.
inline std::string_view IntegerReply(ReplyBuilder& builder, long long value) {
  return WriteReply(builder, [&](auto& out) { out.AppendInteger(value); });
}

inline std::string_view NullReply(ReplyBuilder& builder) {
  return WriteReply(builder, [](auto& out) { out.AppendNull(); });
}

inline std::string_view NullArrayReply(ReplyBuilder& builder) {
  return WriteReply(builder, [](auto& out) { out.AppendNullArray(); });
}

inline std::string_view SimpleStringReply(ReplyBuilder& builder,
                                          std::string_view text) {
  return WriteReply(builder, [&](auto& out) { out.AppendSimpleString(text); });
}

inline std::string_view BulkStringReply(ReplyBuilder& builder,
                                        std::string_view text) {
  return WriteReply(builder, [&](auto& out) { out.AppendBulkString(text); });
}

}  // namespace lavik
