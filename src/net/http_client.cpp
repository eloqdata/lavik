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

#include "lavik/net/http_client.h"

#include <arpa/inet.h>

#include <algorithm>
#include <array>
#include <charconv>
#include <cstring>
#include <list>
#include <optional>
#include <utility>

#include "absl/cleanup/cleanup.h"
#include "absl/strings/ascii.h"
#include "absl/strings/cord.h"
#include "absl/strings/match.h"
#include "absl/strings/str_cat.h"
#include "bycorf/base/local_shared_ptr.h"
#include "bycorf/io/storage.h"
#include "bycorf/net/tcp_stream.h"
#include "bycorf/runtime/worker.h"
#include "lavik/async_dns.h"

namespace lavik::net {
namespace {
constexpr std::size_t kMaxHeaders = 8192;
bool IsToken(std::string_view s) {
  return !s.empty() && std::ranges::all_of(s, [](unsigned char c) {
    return absl::ascii_isalnum(c) ||
           std::string_view("!#$%&'*+-.^_`|~").find(c) !=
               std::string_view::npos;
  });
}
bool IsFieldValue(std::string_view s) {
  return std::ranges::all_of(
      s, [](unsigned char c) { return c == '\t' || (c >= 32 && c != 127); });
}
bool IsHost(const std::string& host) {
  if (host.find(':') != host.npos) {
    in6_addr ip{};
    return host.find('\0') == host.npos &&
           inet_pton(AF_INET6, host.c_str(), &ip) == 1;
  }
  return !host.empty() && std::ranges::all_of(host, [](unsigned char c) {
    return absl::ascii_isalnum(c) || c == '-' || c == '.';
  });
}

bool Number(std::string_view field, int base, std::size_t& value) {
  if (field.empty()) return false;
  auto [end, ec] =
      std::from_chars(field.data(), field.data() + field.size(), value, base);
  return ec == std::errc{} && end == field.data() + field.size();
}

// Only unconsumed bytes survive a refill. Views returned by Line remain valid
// until the next refill; fields retained in the response must be copied.
class Reader {
 public:
  Reader(bycorf::TcpStream& stream, std::size_t limit)
      : stream_(stream), limit_(limit) {}
  bycorf::Task<absl::StatusOr<std::string_view>> Line() {
    for (;;) {
      auto end = Remaining().find("\r\n");
      if (end != std::string::npos) {
        auto line = Remaining().substr(0, end);
        if (line.size() > kMaxHeaders)
          co_return absl::DataLossError("HTTP line too long");
        position_ += end + 2;
        co_return line;
      }
      // A CR at the end of a read can still become the line delimiter.
      auto partial = Remaining();
      if (partial.ends_with('\r')) partial.remove_suffix(1);
      if (partial.size() > kMaxHeaders)
        co_return absl::DataLossError("HTTP line too long");
      auto n = co_await Refill();
      if (!n.ok()) co_return n.status();
      if (!*n) co_return absl::DataLossError("truncated HTTP line");
    }
  }

  bool empty() const { return position_ == end_; }

  // A missing length denotes a close-delimited response.
  bycorf::Task<absl::Status> Append(std::string& out,
                                    std::optional<std::size_t> length) {
    if (length && *length > limit_ - out.size())
      co_return absl::ResourceExhaustedError("HTTP body too large");
    while (!length || *length != 0) {
      if (Remaining().empty()) {
        auto n = co_await Refill();
        if (!n.ok()) co_return n.status();
        if (!*n)
          co_return length ? absl::DataLossError("truncated HTTP body")
                           : absl::OkStatus();
      }
      auto data =
          Remaining().substr(0, length.value_or(std::string_view::npos));
      if (data.size() > limit_ - out.size())
        co_return absl::ResourceExhaustedError("HTTP body too large");
      out.append(data);
      position_ += data.size();
      if (length) *length -= data.size();
    }
    co_return absl::OkStatus();
  }

 private:
  std::string_view Remaining() const {
    return {buffer_.data() + position_, end_ - position_};
  }
  bycorf::Task<absl::StatusOr<std::size_t>> Refill() {
    const auto tail = Remaining();
    if (position_ != 0 && !tail.empty())
      std::memmove(buffer_.data(), tail.data(), tail.size());
    position_ = 0;
    end_ = tail.size();
    auto n = co_await stream_.ReadSome(
        std::as_writable_bytes(std::span(buffer_).subspan(end_)));
    if (n.ok()) end_ += *n;
    co_return n;
  }
  bycorf::TcpStream& stream_;
  std::size_t limit_;
  static constexpr std::size_t kReadBytes = 16 * 1024;
  static_assert(kMaxHeaders + 2 <= kReadBytes);
  std::array<char, kReadBytes> buffer_;
  std::size_t end_ = 0;
  std::size_t position_ = 0;
};
bycorf::Task<absl::StatusOr<HttpResponse>> ReadResponse(
    bycorf::TcpStream& stream, HttpMethod method, HttpRequestOptions options,
    bool& reusable) {
  Reader reader(stream, options.max_response_body_bytes_);
  HttpResponse response;
  std::size_t header_bytes = 0;
  bool persistent = true;
  do {
    auto line = co_await reader.Line();
    if (!line.ok()) co_return line.status();
    std::size_t status;
    if ((!line->starts_with("HTTP/1.1 ") && !line->starts_with("HTTP/1.0 ")) ||
        line->size() < 12 || (line->size() > 12 && (*line)[12] != ' ') ||
        !Number(line->substr(9, 3), 10, status) || status < 100 ||
        status > 599 || status == 101)
      co_return absl::DataLossError("invalid HTTP status");
    persistent &= line->starts_with("HTTP/1.1 ");
    response.status_ = status;
    response.headers_.clear();
    header_bytes += line->size() + 2;
    for (;;) {
      line = co_await reader.Line();
      if (!line.ok()) co_return line.status();
      header_bytes += line->size() + 2;
      if (header_bytes > kMaxHeaders)
        co_return absl::DataLossError("HTTP headers too large");
      if (line->empty()) break;
      const auto colon = line->find(':');
      if (colon == line->npos || colon == 0)
        co_return absl::DataLossError("invalid HTTP field");
      const auto name = line->substr(0, colon);
      auto value = line->substr(colon + 1);
      if (!IsToken(name) || !IsFieldValue(value))
        co_return absl::DataLossError("invalid HTTP header");
      value = absl::StripAsciiWhitespace(value);
      if (absl::EqualsIgnoreCase(name, "Connection")) {
        std::string_view tokens = value;
        while (!tokens.empty()) {
          const auto comma = tokens.find(',');
          const auto token =
              absl::StripAsciiWhitespace(tokens.substr(0, comma));
          if (!IsToken(token) || absl::EqualsIgnoreCase(token, "close"))
            persistent = false;
          if (comma == tokens.npos) break;
          tokens.remove_prefix(comma + 1);
        }
      }
      response.headers_.push_back({std::string(name), std::string(value)});
    }
  } while (response.status_ < 200);

  // Framing fields on HEAD and 304 can describe a hypothetical GET.
  if (method == HttpMethod::kHead || response.status_ == 204 ||
      response.status_ == 304) {
    reusable = persistent && reader.empty();
    co_return response;
  }
  if (options.skip_error_body_ && response.status_ >= 400) co_return response;

  std::optional<std::size_t> length;
  bool chunked = false;
  for (const auto& [name, value] : response.headers_) {
    if (absl::EqualsIgnoreCase(name, "Content-Length")) {
      std::size_t size;
      if (!Number(value, 10, size) || (length && *length != size))
        co_return absl::DataLossError("invalid Content-Length");
      length = size;
    } else if (absl::EqualsIgnoreCase(name, "Transfer-Encoding")) {
      if (chunked || !absl::EqualsIgnoreCase(value, "chunked"))
        co_return absl::DataLossError("unsupported Transfer-Encoding");
      chunked = true;
    }
  }
  if (chunked && length)
    co_return absl::DataLossError("ambiguous HTTP framing");
  if (!chunked) {
    auto status = co_await reader.Append(response.body_, length);
    if (!status.ok()) co_return status;
    reusable = persistent && length.has_value() && reader.empty();
    co_return response;
  }
  for (;;) {
    auto line = co_await reader.Line();
    if (!line.ok()) co_return line.status();
    std::size_t size;
    auto digits = *line;
    if (const auto ext = digits.find(';'); ext != digits.npos) {
      digits = digits.substr(0, ext);
      while (digits.ends_with(' ') || digits.ends_with('\t'))
        digits.remove_suffix(1);
    }
    if (!Number(digits, 16, size))
      co_return absl::DataLossError("invalid HTTP chunk size");
    if (size == 0) break;
    auto status = co_await reader.Append(response.body_, size);
    if (!status.ok()) co_return status;
    line = co_await reader.Line();
    if (!line.ok()) co_return line.status();
    if (!line->empty())
      co_return absl::DataLossError("invalid HTTP chunk ending");
  }
  for (;;) {
    auto line = co_await reader.Line();
    if (!line.ok()) co_return line.status();
    header_bytes += line->size() + 2;
    if (header_bytes > kMaxHeaders)
      co_return absl::DataLossError("HTTP trailers too large");
    if (line->empty()) {
      reusable = persistent && reader.empty();
      co_return response;
    }
    const auto colon = line->find(':');
    if (colon == line->npos || !IsToken(line->substr(0, colon)) ||
        !IsFieldValue(line->substr(colon + 1)))
      co_return absl::DataLossError("invalid HTTP trailer");
  }
}

absl::StatusOr<std::string> RequestHead(const HttpEndpoint& endpoint,
                                        const HttpRequest& request) {
  const auto& host =
      endpoint.host_.empty() ? endpoint.address_ : endpoint.host_;
  const auto method = MethodName(request.method_);
  if (endpoint.port_ == 0 || !IsHost(host) ||
      endpoint.address_.find('\0') != std::string::npos || method.empty() ||
      !request.target_.starts_with('/') ||
      !std::ranges::all_of(request.target_, [](unsigned char c) {
        return c > 32 && c < 127 && c != '#';
      }))
    return absl::InvalidArgumentError(
        "invalid HTTP endpoint, method or request target");
  std::string head =
      absl::StrCat(method, " ", request.target_,
                   " HTTP/1.1\r\nHost: ", endpoint.Authority(), "\r\n");
  for (const auto& [name, value] : request.headers_) {
    if (!IsToken(name) || !IsFieldValue(value))
      return absl::InvalidArgumentError("invalid HTTP request field");
    for (auto reserved : {"Host", "Content-Length", "Transfer-Encoding",
                          "Connection", "Expect", "Upgrade", "Trailer"})
      if (absl::EqualsIgnoreCase(name, reserved))
        return absl::InvalidArgumentError("HTTP client owns request framing");
    absl::StrAppend(&head, name, ": ", value, "\r\n");
  }
  if (request.BodySize() != 0 || method == "PUT" || method == "POST" ||
      method == "PATCH")
    absl::StrAppend(&head, "Content-Length: ", request.BodySize(), "\r\n");
  head += "\r\n";
  return head;
}

// The borrow survives idle peer closure, which can retire the Bycorf
// Connection independently of the next request. All access and destruction
// stay on the worker that connected it.
struct HttpConnection {
  explicit HttpConnection(bycorf::TcpStream stream)
      : stream(std::move(stream)), borrow(this->stream.BorrowStorage()) {}
  ~HttpConnection() { (void)stream.Close(); }
  bycorf::TcpStream stream;
  bycorf::ConnectionStorageBorrow borrow;
};

using Clock = std::chrono::steady_clock;
constexpr auto kIdleTimeout = std::chrono::seconds(5);

struct IdleSlot {
  bycorf::Worker* worker;
  std::weak_ptr<const HttpEndpoint> endpoint;
  std::unique_ptr<HttpConnection> connection;
  Clock::time_point expires;
};

// The expiry task owns the idle socket. Thread-local storage must never keep
// a Connection borrow alive past teardown of its worker.
struct PoolSlot {
  bycorf::LocalWeakPtr<IdleSlot> idle;
  bool leased = false;
};

class WorkerHttpPool {
 public:
  PoolSlot* TryAcquire(const std::shared_ptr<const HttpEndpoint>& endpoint) {
    PoolSlot* available = nullptr;
    for (auto& slot : slots_) {
      if (slot.leased) continue;
      auto idle = slot.idle.lock();
      if (idle && idle->connection && idle->endpoint.lock() == endpoint) {
        available = &slot;
        break;
      }
      if (!available || !idle || !idle->connection) available = &slot;
    }
    if (available) available->leased = true;
    return available;
  }

  bycorf::Task<absl::Status> Wait(bycorf::Worker& worker,
                                  Clock::time_point deadline, PoolSlot*& slot) {
    auto remaining = deadline - Clock::now();
    if (remaining > remaining.zero()) {
      auto timer = bycorf::CancellableSleepFor(worker, remaining);
      auto entry = waiters_.emplace(waiters_.end(), slot, timer.CancelHandle());
      absl::Cleanup unlink = [&] {
        if (!slot) waiters_.erase(entry);
      };
      auto status = co_await timer;
      if (slot && Clock::now() < deadline) co_return absl::OkStatus();
      if (!status.ok() && !absl::IsCancelled(status)) co_return status;
    }
    co_return absl::DeadlineExceededError(
        "HTTP connection pool wait timed out");
  }

  void Release(PoolSlot& slot) {
    if (waiters_.empty()) {
      slot.leased = false;
      return;
    }
    // Assign before waking so a newly arriving request cannot jump the queue.
    // The recipient releases the slot even if its deadline wins the race.
    auto& next = waiters_.front();
    next.slot = &slot;
    next.wake.Cancel();
    waiters_.pop_front();
  }

 private:
  struct Waiter {
    PoolSlot*& slot;
    bycorf::TimerCancelHandle wake;
  };
  std::array<PoolSlot, 3> slots_;
  std::list<Waiter> waiters_;
};

thread_local WorkerHttpPool http_pool;

bycorf::Task<absl::Status> ExpireIdle(bycorf::LocalSharedPtr<IdleSlot> slot) {
  while (slot->connection && !slot->endpoint.expired()) {
    const auto remaining = slot->expires - Clock::now();
    if (remaining <= remaining.zero()) break;
    auto status = co_await bycorf::SleepFor(*slot->worker, remaining);
    if (!status.ok()) break;
  }
  co_return absl::OkStatus();
}

std::unique_ptr<HttpConnection> TakeIdle(
    bycorf::Worker& worker, const std::shared_ptr<const HttpEndpoint>& endpoint,
    PoolSlot& lease) {
  auto slot = lease.idle.lock();
  if (!slot) return nullptr;
  // Evict an incompatible idle connection before dialing its replacement.
  auto connection = std::move(slot->connection);
  if (slot->worker != &worker || slot->endpoint.lock() != endpoint ||
      !connection || !connection->stream.IsIdleForReuse() ||
      Clock::now() >= slot->expires)
    return nullptr;
  return connection;
}

void Park(bycorf::Worker& worker,
          const std::shared_ptr<const HttpEndpoint>& endpoint,
          std::unique_ptr<HttpConnection> connection, PoolSlot& lease) {
  auto slot = lease.idle.lock();
  const bool start = !slot || slot->worker != &worker;
  if (start) {
    slot = bycorf::MakeLocalShared<IdleSlot>();
    slot->worker = &worker;
    lease.idle = slot;
  }
  slot->endpoint = endpoint;
  slot->connection = std::move(connection);
  slot->expires = Clock::now() + kIdleTimeout;
  if (start) worker.Spawn(ExpireIdle(slot));
}

// DNS and all candidate connects share the request deadline. Only transport
// setup may try another address; the HTTP request has not been sent yet.
bycorf::Task<absl::StatusOr<bycorf::TcpStream>> DialEndpoint(
    bycorf::Worker& worker, const HttpEndpoint& endpoint,
    std::chrono::steady_clock::time_point deadline) {
  using Clock = std::chrono::steady_clock;
  const auto remaining = deadline - Clock::now();
  if (remaining <= remaining.zero())
    co_return absl::DeadlineExceededError(
        "HTTP request timed out before connecting");
  if (!endpoint.address_.empty())
    co_return co_await bycorf::ConnectTcp(worker, endpoint.address_,
                                          endpoint.port_, remaining);

  std::shared_ptr<AsyncDnsQuery> query;
  while (Clock::now() < deadline) {
    if (!query) query = AsyncDnsQuery::Start(endpoint.host_, endpoint.port_);
    if (query && query->done_.load(std::memory_order_acquire)) break;
    auto waited =
        co_await bycorf::SleepFor(worker, std::chrono::milliseconds(1));
    if (!waited.ok()) co_return waited;
  }
  if (Clock::now() >= deadline)
    co_return absl::DeadlineExceededError("HTTP endpoint DNS timed out");
  if (query->result_ != 0)
    co_return absl::UnavailableError(absl::StrCat(
        "cannot resolve ", endpoint.host_, ": ", gai_strerror(query->result_)));
  absl::Status last = absl::UnavailableError("no usable HTTP endpoint address");
  for (auto* candidate = query->addresses_; candidate;
       candidate = candidate->ai_next) {
    char ip[NI_MAXHOST]{};
    if (getnameinfo(candidate->ai_addr, candidate->ai_addrlen, ip, sizeof(ip),
                    nullptr, 0, NI_NUMERICHOST) != 0)
      continue;
    auto budget = deadline - Clock::now();
    if (budget <= budget.zero())
      co_return absl::DeadlineExceededError("HTTP connect timed out");
    auto stream =
        co_await bycorf::ConnectTcp(worker, ip, endpoint.port_, budget);
    if (stream.ok()) co_return *std::move(stream);
    last = stream.status();
  }
  co_return last;
}

// The timer and exchange run on the same worker. Clear the stream pointer
// before releasing its storage borrow, even during worker teardown.
struct ExchangeDeadline {
  bycorf::TcpStream* stream = nullptr;
  bycorf::TimerCancelHandle cancel;
  absl::Status failure;

  void Disarm() noexcept {
    if (!stream) return;
    stream = nullptr;
    cancel.Cancel();
  }
};

bycorf::Task<absl::Status> Expire(
    bycorf::Worker& worker, std::shared_ptr<ExchangeDeadline> state,
    std::chrono::steady_clock::time_point deadline) {
  if (!state->stream) co_return absl::OkStatus();
  const auto remaining = deadline - std::chrono::steady_clock::now();
  if (remaining > remaining.zero()) {
    auto timer = bycorf::CancellableSleepFor(worker, remaining);
    state->cancel = timer.CancelHandle();
    auto waited = co_await timer;
    if (state->stream && !waited.ok()) state->failure = std::move(waited);
  }
  if (state->stream) {
    if (state->failure.ok())
      state->failure = absl::DeadlineExceededError("HTTP request timed out");
    state->stream->Abort();
  }
  co_return absl::OkStatus();
}

// The exchange owns both coroutine frames. Start the write on this worker,
// read the response in the parent, and join before releasing borrowed bytes.
// Awaiting the original Task would start an already suspended writer again.
class PendingUpload {
 public:
  using Write = bycorf::Task<absl::Status>;

  PendingUpload(bycorf::Worker& worker, Write write)
      : handle_(std::move(write).ReleaseHandle()), owner_(handle_) {
    // Starting the writer manually bypasses the usual Task awaiter, which
    // registers background children before their first resume.
    if (bycorf::CurrentTaskClass() == bycorf::TaskClass::kBackground)
      worker.RegisterBackground(handle_);
    worker.Enqueue(handle_);
  }
  PendingUpload(const PendingUpload&) = delete;
  PendingUpload& operator=(const PendingUpload&) = delete;

  bool await_ready() const noexcept { return owner_.done(); }
  void await_suspend(std::coroutine_handle<> parent) noexcept {
    handle_.promise().continuation_ = parent;
  }
  absl::Status await_resume() { return std::move(owner_).TakeResult(); }

 private:
  Write::handle_type handle_;
  Write owner_;
};

bycorf::Task<absl::Status> WriteBody(
    bycorf::TcpStream& stream, const HttpRequest& request,
    std::chrono::steady_clock::time_point deadline) {
  for (auto part : {request.body_, request.body_tail_}) {
    if (part.empty()) continue;
    if (std::chrono::steady_clock::now() >= deadline)
      co_return absl::DeadlineExceededError(
          "HTTP request timed out before sending body");
    auto status = co_await stream.WriteAll(std::as_bytes(std::span(part)));
    if (!status.ok()) co_return status;
  }
  co_return absl::OkStatus();
}

bycorf::Task<absl::StatusOr<HttpResponse>> Exchange(
    bycorf::TcpStream& stream, const HttpEndpoint& endpoint,
    const HttpRequest& request, const std::string& head,
    HttpRequestOptions options, std::chrono::steady_clock::time_point deadline,
    ExchangeDeadline& timer, bool fresh, bool& sent, bool& reusable) {
  if (fresh && endpoint.tls_) {
    auto status = co_await stream.StartTls(
        endpoint.tls_, false,
        endpoint.host_.empty() ? endpoint.address_ : endpoint.host_);
    if (!status.ok()) co_return status;
  }
  if (std::chrono::steady_clock::now() >= deadline)
    co_return absl::DeadlineExceededError(
        "HTTP request timed out before sending headers");
  sent = true;
  auto status = co_await stream.WriteAll(std::as_bytes(std::span(head)));
  if (!status.ok()) co_return status;
  if (request.BodySize() == 0)
    co_return co_await ReadResponse(stream, request.method_, options, reusable);

  PendingUpload upload(*bycorf::ThisWorker().self_,
                       WriteBody(stream, request, deadline));
  auto response =
      co_await ReadResponse(stream, request.method_, options, reusable);
  // Once a complete final response is in hand, retiring the send can take a
  // CQ turn. That bookkeeping must not turn an on-time response into a timeout.
  if (response.ok() && timer.failure.ok() &&
      std::chrono::steady_clock::now() < deadline)
    timer.Disarm();
  const bool finished_sending = upload.await_ready();
  if (!finished_sending) stream.Abort();
  auto uploaded = co_await upload;
  reusable &= finished_sending && uploaded.ok();
  if (!response.ok() && finished_sending && !uploaded.ok()) co_return uploaded;
  co_return response;
}
}  // namespace

std::string_view MethodName(HttpMethod method) {
  switch (method) {
    case HttpMethod::kGet:
      return "GET";
    case HttpMethod::kHead:
      return "HEAD";
    case HttpMethod::kPut:
      return "PUT";
    case HttpMethod::kPost:
      return "POST";
    case HttpMethod::kPatch:
      return "PATCH";
    case HttpMethod::kDelete:
      return "DELETE";
  }
  return {};
}

std::string HttpEndpoint::Authority() const {
  const auto& host = host_.empty() ? address_ : host_;
  std::string authority =
      host.contains(':') ? absl::StrCat("[", host, "]") : host;
  if (port_ != (tls_ ? 443 : 80)) absl::StrAppend(&authority, ":", port_);
  return authority;
}

std::optional<std::string_view> HttpResponse::Header(
    std::string_view name) const {
  for (const auto& field : headers_)
    if (absl::EqualsIgnoreCase(field.name_, name)) return field.value_;
  return std::nullopt;
}

namespace {
constexpr std::string_view kRetryPayload = "lavik/http-retry";

// Network failures pass by themselves. A TLS error such as a wrong certificate,
// an invalid request or an oversized response has another code and does not.
HttpRetry ClassifyFailure(const absl::Status& status, HttpMethod method,
                          bool sent) {
  switch (status.code()) {
    case absl::StatusCode::kUnavailable:
    case absl::StatusCode::kDeadlineExceeded:
    case absl::StatusCode::kDataLoss:  // truncated or malformed response
    case absl::StatusCode::kUnknown:   // other socket errors, such as a reset
      break;
    default:
      return HttpRetry::kNo;
  }
  const bool reads = method == HttpMethod::kGet || method == HttpMethod::kHead;
  return sent && !reads ? HttpRetry::kIfRepeatable : HttpRetry::kAlways;
}
}  // namespace

absl::Status MarkHttpRetry(absl::Status status, HttpRetry retry) {
  if (!status.ok() && !status.GetPayload(kRetryPayload)) {
    status.SetPayload(kRetryPayload,
                      absl::Cord(std::string(1, static_cast<char>(retry))));
  }
  return status;
}

HttpRetry GetHttpRetry(const absl::Status& status) {
  const auto payload = status.GetPayload(kRetryPayload);
  return payload && payload->size() == 1
             ? static_cast<HttpRetry>(std::string(*payload)[0])
             : HttpRetry::kNo;
}

HttpClient::HttpClient(HttpEndpoint endpoint)
    : endpoint_(std::make_shared<const HttpEndpoint>(std::move(endpoint))) {}

bycorf::Task<absl::StatusOr<HttpResponse>> HttpClient::Send(
    HttpRequest request, HttpRequestOptions options) const {
  auto* worker = bycorf::ThisWorker().self_;
  if (!worker)
    co_return absl::FailedPreconditionError(
        "HTTP client requires a Bycorf worker");
  const auto now = std::chrono::steady_clock::now();
  if (options.timeout_.count() <= 0 ||
      options.timeout_ >=
          std::chrono::duration_cast<std::chrono::milliseconds>(
              std::chrono::steady_clock::time_point::max() - now))
    co_return absl::InvalidArgumentError("invalid HTTP request timeout");
  const auto deadline = now + options.timeout_;
  auto head = RequestHead(*endpoint_, request);
  if (!head.ok()) co_return head.status();
  bool sent = false;
  auto failed = [&](absl::Status status) {
    const auto retry = ClassifyFailure(status, request.method_, sent);
    return MarkHttpRetry(std::move(status), retry);
  };
  auto* slot = http_pool.TryAcquire(endpoint_);
  absl::Cleanup release = [&] {
    if (slot) http_pool.Release(*slot);
  };
  if (!slot) {
    auto status = co_await http_pool.Wait(*worker, deadline, slot);
    if (!status.ok()) co_return failed(std::move(status));
  }
  auto connection = TakeIdle(*worker, endpoint_, *slot);
  const bool fresh = !connection;
  if (fresh) {
    auto stream = co_await DialEndpoint(*worker, *endpoint_, deadline);
    if (!stream.ok()) co_return failed(stream.status());
    connection = std::make_unique<HttpConnection>(*std::move(stream));
    // One-shot reads keep idle bytes visible at checkout instead of allowing
    // an outstanding multishot receive to consume them between worker polls.
    auto configured = connection->stream.SetReadAhead(false);
    if (!configured.ok()) co_return configured;
  }
  auto state = std::make_shared<ExchangeDeadline>();
  state->stream = &connection->stream;
  absl::Cleanup disarm = [&] { state->Disarm(); };
  // Connect may have succeeded while this worker was descheduled. The timer
  // runs on this worker too, so check before submitting TLS or HTTP bytes.
  if (std::chrono::steady_clock::now() >= deadline)
    co_return failed(absl::DeadlineExceededError(
        "HTTP request timed out before sending headers"));
  worker->Spawn(Expire(*worker, state, deadline));
  bool reusable = false;
  auto result =
      co_await Exchange(connection->stream, *endpoint_, request, *head, options,
                        deadline, *state, fresh, sent, reusable);
  if (!state->failure.ok()) co_return failed(state->failure);
  if (state->stream && std::chrono::steady_clock::now() >= deadline)
    co_return failed(absl::DeadlineExceededError("HTTP request timed out"));
  state->Disarm();
  if (!result.ok()) co_return failed(result.status());
  if (result.ok() && reusable)
    Park(*worker, endpoint_, std::move(connection), *slot);
  co_return result;
}

}  // namespace lavik::net
