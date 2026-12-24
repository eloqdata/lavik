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

#include <sys/uio.h>

#include <cassert>
#include <span>
#include <string_view>
#include <vector>

#include "batch_limits.h"
#include "bycorf/net/tcp_stream.h"

namespace lavik::transfer {

// The protocol caller validates the length and owns the destination. A
// short read is normal on both TCP and TLS, EOF mid-frame is never success.
inline bycorf::Task<absl::Status> ReadExact(bycorf::TcpStream& stream,
                                            std::span<std::byte> dst,
                                            const char* eof) {
  while (!dst.empty()) {
    auto n = co_await stream.ReadSome(dst);
    if (!n.ok()) co_return n.status();
    if (*n == 0) co_return absl::UnavailableError(eof);
    dst = dst.subspan(*n);
  }
  co_return absl::OkStatus();
}

// The caller finishes growing its header and payload storage before
// borrowing views. It must keep both alive until WriteAllV returns. Batch
// sizing and the ACK ledger remain local to each protocol.
class FrameBatch {
 public:
  explicit FrameBatch(std::size_t count) { parts_.reserve(2 * count); }

  void Append(std::string_view header, std::string_view payload) {
    parts_.push_back({const_cast<char*>(header.data()), header.size()});
    parts_.push_back({const_cast<char*>(payload.data()), payload.size()});
    bytes_ += header.size() + payload.size();
  }
  // Release borrowed views only after Write completes. Retain the iovec
  // capacity for the next flush on this connection.
  void Reset() {
    parts_.clear();
    bytes_ = 0;
  }
  std::size_t bytes() const { return bytes_; }
  bool empty() const { return parts_.empty(); }
  auto Write(bycorf::TcpStream& stream) {
    assert(!empty());
    return stream.WriteAllV(parts_);
  }

 private:
  std::vector<iovec> parts_;
  std::size_t bytes_ = 0;
};

}  // namespace lavik::transfer
