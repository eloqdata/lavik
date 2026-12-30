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

#include <array>
#include <bit>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <string_view>

#include "lavik/storage/format.h"
#if defined(__SSE2__)
#include <emmintrin.h>
#elif defined(__ARM_NEON)
#include <arm_neon.h>
#endif

namespace lavik::storage::index_key {
static_assert(std::endian::native == std::endian::little);

// Page variants are private to the runtime index. A length always counts
// original bytes. This preserves leading zeros, odd final digits and arbitrary
// binary keys without changing varints or the digest input.
enum Encoding : std::uint8_t {
  kRaw,
  kBcd,
  kAscii,
  kPrefixBcd,
  kAsciiPrefixBcd
};
using Scratch = std::array<char, kInlineKeyMaxBytes>;

// The last partial ASCII group stays verbatim. BCD rounds an odd suffix up.
inline std::size_t BcdBytes(std::size_t n) noexcept { return (n + 1) / 2; }
inline std::size_t AsciiBytes(std::size_t n) noexcept { return n - n / 8; }

inline bool Ascii(std::string_view s) noexcept {
  unsigned char high = 0;
  for (unsigned char c : s) high |= c;
  return high < 128;
}

using Word = std::uint64_t;
// Copies of a seven-bit value spaced seven bits apart place each bit of
// character eight into the unused high bit of a different ASCII byte.
inline constexpr Word kScatter = 0x2040810204080ULL;
inline constexpr Word kHigh = 0x0080808080808080ULL;
inline Word Load(const void* p) noexcept {
  Word v;
  std::memcpy(&v, p, 8);
  return v;
}

// Only a trailing run needs to be numeric. The prefix may contain zeros,
// high bytes or other digit runs. Check groups from the end so a long
// nonnumeric prefix costs at most one partial group.
inline std::size_t PrefixLength(std::string_view key) noexcept {
  std::size_t n = key.size();
  while (n >= 8) {
    const Word x = Load(key.data() + n - 8);
    // With all high nibbles equal to 3, adding six cannot carry across
    // bytes. It changes a high nibble exactly for low nibbles 10..15.
    constexpr Word mask = 0xf0f0f0f0f0f0f0f0ULL;
    constexpr Word zero = 0x3030303030303030ULL;
    if ((x & mask) != zero || ((x + 0x0606060606060606ULL) & mask) != zero)
      break;
    n -= 8;
  }
  while (n && static_cast<unsigned>(key[n - 1] - '0') <= 9) --n;
  return n;
}

// A nonempty prefix is followed by at least one digit, so its unsigned
// varint fits in two bytes. The outer key length includes both parts.
static_assert(kInlineKeyMaxBytes <= (1U << 14));
inline std::size_t ReadPrefix(const unsigned char*& p) noexcept {
  const unsigned first = *p++;
  if (first < 128) return first;
  return (first & 127) | (static_cast<unsigned>(*p++) << 7);
}

// A partial ASCII group ends at the prefix boundary. Its bytes stay
// verbatim even when a packed digit immediately follows.
inline unsigned char* WriteAscii(unsigned char* p, const char* s,
                                 std::size_t n) noexcept {
  while (n >= 8) {
    Word x = Load(s);
    x |= ((x >> 56) * kScatter) & kHigh;
    std::memcpy(p, &x, 7);
    p += 7;
    s += 8;
    n -= 8;
  }
  if (n) std::memcpy(p, s, n);
  return p + n;
}

// The planner has validated the selected representation. The caller writes
// any prefix-length varint before we write directly into the final slot.
inline void Write(std::byte* dst, std::string_view key, std::uint8_t enc,
                  std::size_t prefix) noexcept {
  auto* p = reinterpret_cast<unsigned char*>(dst);
  auto* s = key.data();
  auto n = key.size();
  if (enc == kRaw) {
    if (n) std::memcpy(p, s, n);
    return;
  }
  if (enc == kAscii) {
    WriteAscii(p, s, n);
    return;
  }
  if (enc == kPrefixBcd || enc == kAsciiPrefixBcd) {
    assert(prefix && prefix < n);
    if (enc == kAsciiPrefixBcd) {
      p = WriteAscii(p, s, prefix);
    } else {
      std::memcpy(p, s, prefix);
      p += prefix;
    }
    s += prefix;
    n -= prefix;
  }
  while (n >= 2) {
    *p++ = (s[0] - '0') | ((s[1] - '0') << 4);
    s += 2;
    n -= 2;
  }
  if (n) *p = *s - '0';
}

// Read the preceding varint or packed byte instead of overreading the slot.
inline Word UnpackAscii(const unsigned char* p) noexcept {
  Word w = Load(p - 1) >> 8;
  return (w & ~kHigh) | (((w & kHigh) * kScatter) & 0x7f00000000000000ULL);
}

inline Word UnpackBcd(const unsigned char* p) noexcept {
  std::uint32_t v;
  std::memcpy(&v, p, 4);
  Word x = v;
  x = (x | x << 16) & 0x0000ffff0000ffffULL;
  x = (x | x << 8) & 0x00ff00ff00ff00ffULL;
  x = (x | x << 4) & 0x0f0f0f0f0f0f0f0fULL;
  return x | 0x3030303030303030ULL;
}

inline const unsigned char* DecodeAscii(const unsigned char* p, char* out,
                                        std::size_t n) noexcept {
  while (n >= 8) {
    const Word x = UnpackAscii(p);
    std::memcpy(out, &x, 8);
    out += 8;
    p += 7;
    n -= 8;
  }
  if (n) std::memcpy(out, p, n);
  return p + n;
}

// Raw views borrow the entry. Packed views use the caller's scratch buffer.
inline std::string_view Decode(const std::byte* data, std::size_t n,
                               std::uint8_t enc, char* buffer) noexcept {
  if (!enc) return {reinterpret_cast<const char*>(data), n};
  assert(n <= kInlineKeyMaxBytes);
  auto* p = reinterpret_cast<const unsigned char*>(data);
  if (enc == kAscii) {
    DecodeAscii(p, buffer, n);
    return {buffer, n};
  }
  auto* out = buffer;
  const auto length = n;
  if (enc == kPrefixBcd || enc == kAsciiPrefixBcd) {
    const auto prefix = ReadPrefix(p);
    assert(prefix && prefix < n);
    if (enc == kAsciiPrefixBcd) {
      p = DecodeAscii(p, out, prefix);
    } else {
      std::memcpy(out, p, prefix);
      p += prefix;
    }
    out += prefix;
    n -= prefix;
  }
  while (n >= 8) {
    const Word x = UnpackBcd(p);
    std::memcpy(out, &x, 8);
    out += 8;
    n -= 8;
    p += 4;
  }
  for (unsigned i = 0; i < n; ++i)
    out[i] = '0' + ((p[i / 2] >> (4 * (i % 2))) & 15);
  return {buffer, length};
}

inline bool EqualAscii(const unsigned char* p, const char* s,
                       std::size_t n) noexcept {
  while (n >= 16) {
    if (((Load(s) ^ UnpackAscii(p)) | (Load(s + 8) ^ UnpackAscii(p + 7))) != 0)
      return false;
    n -= 16;
    p += 14;
    s += 16;
  }
  if (n >= 8) {
    if (Load(s) != UnpackAscii(p)) return false;
    p += 7;
    s += 8;
    n -= 8;
  }
  for (unsigned i = 0; i < n; i++)
    if (static_cast<unsigned char>(s[i]) != p[i]) return false;
  return true;
}

// Keep packed comparison separate from raw lookup. Expand into registers
// and compare full bytes so a binary probe cannot alias an ASCII digit.
[[gnu::noinline]] inline bool Equal(const std::byte* data, std::string_view key,
                                    std::uint8_t enc) noexcept {
  auto* p = reinterpret_cast<const unsigned char*>(data);
  auto* s = key.data();
  auto n = key.size();
  if (enc == kPrefixBcd || enc == kAsciiPrefixBcd) {
    const auto prefix = ReadPrefix(p);
    assert(prefix && prefix < n);
    if (enc == kAsciiPrefixBcd) {
      if (!EqualAscii(p, s, prefix)) return false;
      p += AsciiBytes(prefix);
    } else {
      // Four-byte prefixes are common on short decimal IDs. A fixed width
      // lets the compiler compare one unaligned word without a libc call.
      if (prefix == 4) {
        if (std::memcmp(s, p, 4) != 0) return false;
      } else if (std::memcmp(s, p, prefix) != 0) {
        return false;
      }
      p += prefix;
    }
    s += prefix;
    n -= prefix;
    enc = kBcd;
  }
  if (enc == kBcd) {
#if defined(__SSE2__) || defined(__ARM_NEON)
    while (n >= 16) {
#if defined(__SSE2__)
      auto v = _mm_loadl_epi64(reinterpret_cast<const __m128i*>(p));
      auto digits = _mm_unpacklo_epi8(v, _mm_srli_epi16(v, 4));
      auto expanded = _mm_or_si128(_mm_and_si128(digits, _mm_set1_epi8(15)),
                                   _mm_set1_epi8('0'));
      auto probe = _mm_loadu_si128(reinterpret_cast<const __m128i*>(s));
      if (_mm_movemask_epi8(_mm_cmpeq_epi8(expanded, probe)) != 0xffff)
        return false;
#else
      auto v = vld1_u8(p);
      auto digits =
          vzip1q_u8(vcombine_u8(v, v), vcombine_u8(vshr_n_u8(v, 4), v));
      auto expanded =
          vorrq_u8(vandq_u8(digits, vdupq_n_u8(15)), vdupq_n_u8('0'));
      if (vminvq_u8(vceqq_u8(
              expanded, vld1q_u8(reinterpret_cast<const unsigned char*>(s)))) !=
          255)
        return false;
#endif
      p += 8;
      s += 16;
      n -= 16;
    }
#endif
    while (n >= 8) {
      if (Load(s) != UnpackBcd(p)) return false;
      p += 4;
      s += 8;
      n -= 8;
    }
    for (unsigned i = 0; i < n; ++i)
      if (static_cast<unsigned char>(s[i]) !=
          '0' + ((p[i / 2] >> (4 * (i % 2))) & 15))
        return false;
    return true;
  }
  assert(enc == kAscii);
  return EqualAscii(p, s, n);
}
}  // namespace lavik::storage::index_key
