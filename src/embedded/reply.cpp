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

#include "reply.h"

#include <charconv>

namespace lavik::embedded {
namespace {
absl::Status BadReply() {
  return absl::InternalError("malformed embedded command reply");
}

// Keep the active alternative when possible: emplacing it unconditionally
// would discard the capacity the application reserved for the next call.
template <class T>
T& Reuse(DBReply& reply) {
  if (auto* value = std::get_if<T>(&reply.value)) return *value;
  return reply.value.emplace<T>();
}

}  // namespace

absl::Status Decode(std::string_view& bytes, DBReply& out,
                    std::string* get_output) {
  const auto end = bytes.find("\r\n");
  if (end == bytes.npos || end == 0) return BadReply();
  const char kind = bytes.front();
  const auto field = bytes.substr(1, end - 1);
  bytes.remove_prefix(end + 2);
  switch (kind) {
    case '+':
      Reuse<DBReply::SimpleString>(out).text.assign(field);
      return absl::OkStatus();
    case '-':
      Reuse<DBReply::Error>(out).text.assign(field);
      return absl::OkStatus();
    case '_':
      if (!field.empty()) return BadReply();
      out.value = std::monostate{};
      return absl::OkStatus();
    case '#':
      if (field != "t" && field != "f") return BadReply();
      out.value = field == "t";
      return absl::OkStatus();
    case '(':
      Reuse<DBReply::BigNumber>(out).digits.assign(field);
      return absl::OkStatus();
    case ',': {
      double value;
      auto [ptr, error] =
          std::from_chars(field.data(), field.data() + field.size(), value);
      if (ptr != field.data() + field.size()) return BadReply();
      if (error == std::errc::result_out_of_range)
        Reuse<DBReply::Decimal>(out).text.assign(field);
      else if (error == std::errc{})
        out.value = value;
      else
        return BadReply();
      return absl::OkStatus();
    }
  }
  std::int64_t n;
  const auto [ptr, ec] =
      std::from_chars(field.data(), field.data() + field.size(), n);
  if (ec != std::errc{} || ptr != field.data() + field.size())
    return BadReply();
  if (kind == ':') {
    out.value = n;
    return absl::OkStatus();
  }
  if (kind != '$' && kind != '*' && kind != '%' && kind != '~' && kind != '=')
    return BadReply();
  if (n == -1) {
    out.value = std::monostate{};
    return absl::OkStatus();
  }
  if (n < 0 || static_cast<std::uint64_t>(n) > bytes.size()) return BadReply();
  if (kind == '$' || kind == '=') {
    if (!bytes.substr(n).starts_with("\r\n")) return BadReply();
    auto payload = bytes.substr(0, n);
    bytes.remove_prefix(n + 2);
    if (kind == '=') {
      if (payload.size() < 4 || payload[3] != ':') return BadReply();
      auto& value = Reuse<DBReply::VerbatimString>(out);
      value.format.assign(payload.substr(0, 3));
      value.text.assign(payload.substr(4));
    } else if (get_output) {
      if (!bytes.empty()) return BadReply();
      get_output->assign(payload);
      out.value = true;
    } else
      Reuse<std::string>(out).assign(payload);
    return absl::OkStatus();
  }
  if (kind == '%') {
    auto& entries = Reuse<DBReply::Map>(out).entries;
    entries.resize(n);
    for (auto& [key, value] : entries) {
      auto status = Decode(bytes, key);
      if (!status.ok()) return status;
      status = Decode(bytes, value);
      if (!status.ok()) return status;
    }
  } else {
    auto& values = kind == '~' ? Reuse<DBReply::Set>(out).members
                               : Reuse<DBReply::Array>(out);
    values.resize(n);
    for (auto& value : values) {
      auto status = Decode(bytes, value);
      if (!status.ok()) return status;
    }
  }
  return absl::OkStatus();
}

}  // namespace lavik::embedded
