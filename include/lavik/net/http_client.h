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

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "absl/status/statusor.h"
#include "bycorf/net/tls.h"
#include "bycorf/runtime/task.h"

namespace lavik::net {

struct HttpEndpoint {
  // Set a numeric address to pin the dial target, or leave it empty to
  // resolve host_ asynchronously on each new connection. host_ supplies the
  // unbracketed HTTP host and TLS peer name, defaulting to address_ if empty.
  std::string address_;
  std::uint16_t port_ = 0;
  std::string host_;
  // A client TLS context, prepared off-worker. Empty selects plaintext.
  std::shared_ptr<bycorf::TlsContext> tls_;

  // Exact Host field used on the wire, including a non-default port.
  [[nodiscard]] std::string Authority() const;
};

enum class HttpMethod { kGet, kHead, kPut, kPost, kPatch, kDelete };

// HTTP method token used in the request line and signature.
[[nodiscard]] std::string_view MethodName(HttpMethod method);

struct HttpHeader {
  std::string name_;
  std::string value_;
};

struct HttpRequest {
  HttpMethod method_ = HttpMethod::kGet;
  // Already encoded origin-form path and query, preserved byte for byte.
  std::string target_;
  std::vector<HttpHeader> headers_;
  // Borrowed binary payload must stay valid and immutable until completion.
  std::string_view body_;
  // Optional continuation of the same payload, with the same lifetime.
  std::string_view body_tail_{};
  [[nodiscard]] std::size_t BodySize() const {
    return body_.size() + body_tail_.size();
  }
};

struct HttpResponse {
  unsigned status_ = 0;
  // Final response fields in wire order, including repeated names.
  std::vector<HttpHeader> headers_;
  std::string body_;

  // First matching field, compared case-insensitively. Borrows from headers_.
  [[nodiscard]] std::optional<std::string_view> Header(
      std::string_view name) const;
};

struct HttpRequestOptions {
  std::chrono::milliseconds timeout_{30000};
  std::size_t max_response_body_bytes_ = 16 * 1024 * 1024;
  // Status-only consumers can close after the headers of a 4xx/5xx response.
  bool skip_error_body_ = false;
};

// What a caller may do after a transient failure. A request that was sent and
// got no answer can still take effect later, also after the caller has gone on
// with another request for the same resource.
enum class HttpRetry : std::uint8_t {
  // Not known to be transient.
  kNo,
  // Repeat only a request that does no harm when it takes effect again later.
  kIfRepeatable,
  // The failed attempt is over. Any request may be repeated.
  kAlways,
};

// The classification travels as a payload of the error status. The first one
// wins, and an unmarked status is kNo.
[[nodiscard]] absl::Status MarkHttpRetry(absl::Status status, HttpRetry retry);
[[nodiscard]] HttpRetry GetHttpRetry(const absl::Status& status);

// Each worker shares three HTTP/1.1 connection slots across its clients.
// Concurrent exchanges lease independent streams. The client may serve
// concurrent callers and must outlive their tasks. Each Send executes entirely
// on the calling Bycorf worker. It returns HTTP statuses (including 4xx/5xx)
// verbatim; transport, protocol, deadline and size failures return an error.
class HttpClient {
 public:
  explicit HttpClient(HttpEndpoint endpoint);

  // The deadline covers pool admission, connect, TLS, send and response. The
  // client manages Host, framing and connection headers and performs no
  // automatic retries, but marks transient errors with MarkHttpRetry. A
  // complete final response can end an upload early. Any outstanding write
  // retires before Send returns and the caller may reuse the request body.
  [[nodiscard]] bycorf::Task<absl::StatusOr<HttpResponse>> Send(
      HttpRequest request, HttpRequestOptions options = {}) const;

 private:
  std::shared_ptr<const HttpEndpoint> endpoint_;
};

}  // namespace lavik::net
