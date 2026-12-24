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

#include <cstring>

#include "slot_transfer.h"

namespace lavik::storage::slot_wire {

// Canonical little-endian lengths and integer fields. Decode bounds every
// length against the enclosing admitted buffer before using it for a copy.
struct Writer {
  std::string bytes;
  void U(std::uint64_t v) {
    for (unsigned i = 0; i < 8; ++i)
      bytes.push_back(static_cast<char>(v >> (i * 8)));
  }
  void Blob(std::string_view v) {
    U(v.size());
    bytes.append(v);
  }
  template <std::size_t N>
  void Fixed(const std::array<std::uint8_t, N>& v) {
    bytes.append(reinterpret_cast<const char*>(v.data()), v.size());
  }
  void Positions(const std::vector<std::uint64_t>& v) {
    U(v.size());
    for (auto n : v) U(n);
  }
};

struct Reader {
  std::string_view bytes;
  template <typename T>
  bool U(T& n) {
    if (bytes.size() < 8) return false;
    std::uint64_t v = 0;
    for (unsigned i = 0; i < 8; ++i)
      v |= static_cast<std::uint64_t>(static_cast<unsigned char>(bytes[i]))
           << (i * 8);
    bytes.remove_prefix(8);
    n = static_cast<T>(v);
    return static_cast<std::uint64_t>(n) == v;
  }
  bool Blob(std::string& s) {
    std::uint64_t n = 0;
    if (!U(n) || n > bytes.size()) return false;
    s.assign(bytes.substr(0, n));
    bytes.remove_prefix(n);
    return true;
  }
  template <std::size_t N>
  bool Fixed(std::array<std::uint8_t, N>& v) {
    if (bytes.size() < N) return false;
    std::memcpy(v.data(), bytes.data(), N);
    bytes.remove_prefix(N);
    return true;
  }
  bool Positions(std::vector<std::uint64_t>& v) {
    std::uint64_t count = 0;
    if (!U(count) || count > 16384 || count > bytes.size() / 8) return false;
    v.resize(count);
    for (auto& position : v)
      if (!U(position)) return false;
    return true;
  }
};

inline SlotDigest Extend(const SlotDigest& before, const SlotDigest& item) {
  Writer w;
  w.Fixed(before);
  w.Fixed(item);
  return SlotHash(w.bytes);
}

}  // namespace lavik::storage::slot_wire
