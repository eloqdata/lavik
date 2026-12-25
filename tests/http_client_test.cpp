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

#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/socket.h>

#include <array>
#include <chrono>
#include <cstring>
#include <iostream>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <thread>

#include "absl/cleanup/cleanup.h"
#include "bycorf/io/storage.h"
#include "bycorf/net/tcp_listener.h"
#include "bycorf/net/tcp_stream.h"
#include "bycorf/runtime/runtime.h"

namespace {
using namespace lavik::net;
using namespace std::chrono_literals;
// Both ends run on one worker. A blocking receive prevents the peer's timer
// from resuming and sending the final chunk, and CTest times out.
struct Peer {
  std::string first;
  std::string last{};
  std::chrono::milliseconds delay{};
  std::shared_ptr<bycorf::TlsContext> tls{};
  std::chrono::milliseconds before_reply{};
};

bycorf::Task<absl::Status> ReadRequest(bycorf::TcpStream& stream,
                                       std::string_view expected_body = {}) {
  std::array<char, 512> request;
  std::size_t used = 0;
  while (!std::string_view(request.data(), used).contains("\r\n\r\n")) {
    if (used == request.size())
      co_return absl::DataLossError("unexpected probe request");
    auto count = co_await stream.ReadSome(
        std::as_writable_bytes(std::span(request).subspan(used)));
    if (!count.ok()) co_return count.status();
    if (!*count) co_return absl::DataLossError("incomplete probe request");
    used += *count;
  }
  if (!expected_body.empty()) {
    const auto start =
        std::string_view(request.data(), used).find("\r\n\r\n") + 4;
    const auto length =
        "Content-Length: " + std::to_string(expected_body.size()) + "\r\n";
    if (!std::string_view(request.data(), start).contains(length))
      co_return absl::DataLossError("unexpected probe content length");
    if (expected_body.size() > request.size() - start)
      co_return absl::InternalError("probe payload exceeds buffer");
    while (used - start < expected_body.size()) {
      auto count = co_await stream.ReadSome(
          std::as_writable_bytes(std::span(request).subspan(used)));
      if (!count.ok()) co_return count.status();
      if (!*count) co_return absl::DataLossError("incomplete probe body");
      used += *count;
    }
    if (std::string_view(request.data() + start, used - start) != expected_body)
      co_return absl::DataLossError("unexpected probe body");
  }
  co_return absl::OkStatus();
}

bycorf::Task<absl::Status> Reply(bycorf::Worker& worker,
                                 std::unique_ptr<bycorf::TcpListener> listener,
                                 Peer peer) {
  auto accepted = co_await listener->Accept();
  (void)listener->Close();
  if (!accepted.ok()) co_return accepted.status();
  bycorf::TcpStream stream(*accepted);
  auto borrow = stream.BorrowStorage();
  absl::Cleanup close = [&] { (void)stream.Close(); };
  if (peer.tls) {
    auto tls = co_await stream.StartTls(peer.tls, true);
    if (!tls.ok()) co_return tls;
  }
  auto received = co_await ReadRequest(stream);
  if (!received.ok()) co_return received;
  if (peer.before_reply.count()) {
    auto wait = co_await bycorf::SleepFor(worker, peer.before_reply);
    if (!wait.ok()) co_return wait;
  }
  auto status = co_await stream.WriteAll(std::as_bytes(std::span(peer.first)));
  if (!status.ok()) co_return status;
  if (peer.delay.count() > 0) {
    status = co_await bycorf::SleepFor(worker, peer.delay);
    if (!status.ok()) co_return status;
  }
  co_return co_await stream.WriteAll(std::as_bytes(std::span(peer.last)));
}

absl::StatusOr<std::uint16_t> BindLoopback(bycorf::Worker& worker,
                                           bycorf::TcpListener& listener,
                                           uint32_t ip = INADDR_LOOPBACK,
                                           uint16_t port = 0) {
  sockaddr_in address{};
  address.sin_family = AF_INET;
  address.sin_addr.s_addr = htonl(ip);
  address.sin_port = htons(port);
  bycorf::ResolvedTcpAddress loopback{};
  std::memcpy(&loopback.address_, &address, sizeof(address));
  loopback.length_ = sizeof(address);
  auto status = listener.Bind(&worker, loopback);
  if (!status.ok()) return status;
  socklen_t size = sizeof(address);
  if (::getsockname(listener.NativeFd(), reinterpret_cast<sockaddr*>(&address),
                    &size) != 0) {
    (void)listener.Close();
    return absl::InternalError("cannot read loopback listener port");
  }
  return ntohs(address.sin_port);
}

bycorf::Task<absl::StatusOr<HttpResponse>> SendToPeer(
    bycorf::Worker& worker, Peer peer, HttpRequest request,
    HttpRequestOptions options = {},
    const std::shared_ptr<bycorf::TlsContext>& tls = {},
    std::string host = "localhost") {
  auto listener = std::make_unique<bycorf::TcpListener>();
  auto port = BindLoopback(worker, *listener);
  if (!port.ok()) co_return port.status();
  HttpClient client({.address_ = "127.0.0.1",
                     .port_ = *port,
                     .host_ = std::move(host),
                     .tls_ = tls});
  worker.Spawn(Reply(worker, std::move(listener), std::move(peer)));
  co_return co_await client.Send(std::move(request), options);
}

// Refuse to accept the next socket until the expected exchanges have arrived
// on this one. Waiting for EOF after "close" and a skipped error body checks
// that the client discards both connections even if the peer keeps them open.
bycorf::Task<absl::Status> PersistentPeer(
    std::unique_ptr<bycorf::TcpListener> listener,
    std::shared_ptr<bycorf::TlsContext> tls, std::shared_ptr<int> idle_event) {
  constexpr std::array<std::string_view, 7> replies{
      "HTTP/1.1 200 OK\r\nContent-Length: 1\r\n\r\na",
      "HTTP/1.1 200 OK\r\nTransfer-Encoding: "
      "chunked\r\n\r\n1\r\nb\r\n0\r\nX-End: ok\r\n\r\n",
      "HTTP/1.1 200 OK\r\nContent-Length: 1\r\nConnection: "
      "keep-alive\r\nConnection: x, ClOsE\r\n\r\nc",
      "HTTP/1.1 404 Missing\r\nContent-Length: 100\r\n\r\n",
      "HTTP/1.1 200 OK\r\nContent-Length: 1\r\n\r\ne",
      "HTTP/1.1 200 OK\r\nContent-Length: 1\r\n\r\nf",
      "HTTP/1.1 200 OK\r\nContent-Length: 1\r\n\r\ng"};
  size_t i = 0;
  for (size_t end : {3, 4, 5, 6, 7}) {
    auto accepted = co_await listener->Accept();
    if (!accepted.ok()) co_return accepted.status();
    bycorf::TcpStream stream(*accepted);
    auto borrow = stream.BorrowStorage();
    absl::Cleanup close = [&] { (void)stream.Close(); };
    const int nodelay = 1;
    if (setsockopt(stream.NativeFd(), IPPROTO_TCP, TCP_NODELAY, &nodelay,
                   sizeof(nodelay)) != 0)
      co_return absl::InternalError("cannot disable Nagle in loopback peer");
    if (tls) {
      auto status = co_await stream.StartTls(tls, true);
      if (!status.ok()) co_return status;
    }
    while (i < end) {
      auto request = co_await ReadRequest(stream, i == 0 ? "value" : "");
      if (!request.ok()) co_return request;
      auto sent =
          co_await stream.WriteAll(std::as_bytes(std::span(replies[i++])));
      if (!sent.ok()) co_return sent;
    }
    if (end == 5) {
      (void)stream.Close();
      *idle_event = 5;
    }
    if (end == 6) {
      auto waited = co_await bycorf::SleepFor(*bycorf::ThisWorker().self_, 5ms);
      if (!waited.ok()) co_return waited;
      constexpr std::string_view extra = "idle data";
      auto sent = co_await stream.WriteAll(std::as_bytes(std::span(extra)));
      if (!sent.ok()) co_return sent;
      *idle_event = 6;
    }
    if (end == 3 || end == 4 || end == 6) {
      std::array<std::byte, 1> buffer;
      auto n = co_await stream.ReadSome(buffer);
      if (n.ok() && *n != 0)
        co_return absl::InternalError("reused a nonpersistent HTTP stream");
    }
  }
  (void)listener->Close();
  co_return absl::OkStatus();
}

bycorf::Task<absl::Status> CheckReuse(
    bycorf::Worker& worker, std::shared_ptr<bycorf::TlsContext> server_tls,
    std::shared_ptr<bycorf::TlsContext> client_tls) {
  auto listener = std::make_unique<bycorf::TcpListener>();
  auto port = BindLoopback(worker, *listener);
  if (!port.ok()) co_return port.status();
  HttpClient client({.address_ = "127.0.0.1",
                     .port_ = *port,
                     .host_ = "localhost",
                     .tls_ = client_tls});
  auto idle_event = std::make_shared<int>(0);
  worker.Spawn(
      PersistentPeer(std::move(listener), std::move(server_tls), idle_event));
  for (auto expected : {"a", "b", "c", "", "e", "f", "g"}) {
    if (*expected == 'f' || *expected == 'g') {
      // Allow the peer's FIN or delayed data to arrive during the idle
      // interval.
      auto waited = co_await bycorf::SleepFor(worker, 30ms);
      if (!waited.ok()) co_return waited;
    }
    HttpRequest request{.target_ = "/object"};
    if (*expected == 'a') {
      request.method_ = HttpMethod::kPut;
      request.body_ = "va";
      request.body_tail_ = "lue";
    }
    auto reply = co_await client.Send(
        std::move(request), {.timeout_ = 2s, .skip_error_body_ = true});
    if (!reply.ok())
      co_return absl::Status(reply.status().code(),
                             std::string(client_tls ? "HTTPS" : "HTTP") +
                                 " response '" + expected +
                                 "': " + reply.status().ToString());
    if (reply->body_ != expected || reply->status_ != (*expected ? 200u : 404u))
      co_return absl::DataLossError(
          "unexpected response on persistent connection");
  }
  co_return absl::OkStatus();
}

struct PoolProbe {
  explicit PoolProbe(std::uint16_t port)
      : client({.address_ = "127.0.0.1", .port_ = port}) {}
  HttpClient client;
  int completed = 0;
  absl::Status status;
};

bycorf::Task<absl::Status> RequestFromPool(std::shared_ptr<PoolProbe> probe) {
  HttpRequest request{.target_ = "/object"};
  auto reply =
      co_await probe->client.Send(std::move(request), {.timeout_ = 2s});
  if (!reply.ok())
    probe->status = reply.status();
  else if (reply->status_ != 200)
    probe->status = absl::DataLossError("unexpected pool response");
  ++probe->completed;
  co_return absl::OkStatus();
}

bycorf::Task<absl::Status> CheckPool(bycorf::Worker& worker) {
  bycorf::TcpListener listener;
  auto port = BindLoopback(worker, listener);
  if (!port.ok()) co_return port.status();
  absl::Cleanup close_listener = [&] { (void)listener.Close(); };
  auto probe = std::make_shared<PoolProbe>(*port);
  std::array<bycorf::TcpStream, 3> streams;
  std::array<std::optional<bycorf::ConnectionStorageBorrow>, 3> borrows;
  absl::Cleanup close = [&] {
    for (auto& stream : streams) (void)stream.Close();
  };
  for (size_t i = 0; i < streams.size(); ++i)
    worker.Spawn(RequestFromPool(probe));
  for (size_t i = 0; i < streams.size(); ++i) {
    auto accepted = co_await listener.Accept();
    if (!accepted.ok()) co_return accepted.status();
    streams[i] = bycorf::TcpStream(*accepted);
    borrows[i].emplace(streams[i].BorrowStorage());
    auto status = co_await ReadRequest(streams[i]);
    if (!status.ok()) co_return status;
  }

  // With three responses withheld, later requests must wait. Closing the
  // listener makes any attempt to dial a fourth socket fail immediately.
  (void)listener.Close();
  for (size_t i = 0; i < streams.size(); ++i)
    worker.Spawn(RequestFromPool(probe));
  HttpRequest request{.target_ = "/expires-in-queue"};
  auto expired =
      co_await probe->client.Send(std::move(request), {.timeout_ = 20ms});
  if (!absl::IsDeadlineExceeded(expired.status()))
    co_return absl::InternalError(
        "expected a deadline while the HTTP pool was full");
  if (GetHttpRetry(expired.status()) != HttpRetry::kAlways)
    co_return absl::InternalError("wrong retry class for a queued request");

  constexpr std::string_view ok =
      "HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n";
  for (auto& stream : streams) {
    auto status = co_await stream.WriteAll(std::as_bytes(std::span(ok)));
    if (!status.ok()) co_return status;
  }
  // Each of the three queued callers must use a returned connection.
  for (auto& stream : streams) {
    auto status = co_await ReadRequest(stream);
    if (!status.ok()) co_return status;
  }
  for (auto& stream : streams) {
    auto status = co_await stream.WriteAll(std::as_bytes(std::span(ok)));
    if (!status.ok()) co_return status;
  }
  while (probe->completed < 6) {
    auto waited = co_await bycorf::SleepFor(worker, 1ms);
    if (!waited.ok()) co_return waited;
  }
  co_return probe->status;
}

// Simulate a descheduled worker. Send submits its connect and suspends before
// this queued task runs. The peer can accept a connection even though the
// client can no longer start the PUT when it resumes.
bycorf::Task<absl::Status> DelayWorkerResume() {
  std::this_thread::sleep_for(100ms);
  co_return absl::OkStatus();
}

bycorf::Task<absl::Status> CheckExpiredConnect(bycorf::Worker& worker) {
  bycorf::TcpListener listener;
  auto port = BindLoopback(worker, listener);
  if (!port.ok()) co_return port.status();
  absl::Cleanup close_listener = [&] { (void)listener.Close(); };
  HttpClient client({.address_ = "127.0.0.1", .port_ = *port});
  HttpRequest put{
      .method_ = HttpMethod::kPut, .target_ = "/object", .body_ = "value"};
  worker.Spawn(DelayWorkerResume());
  auto reply = co_await client.Send(std::move(put), {.timeout_ = 50ms});
  // A deschedule before connect is submitted leaves the accept queue empty.
  if (absl::IsDeadlineExceeded(reply.status()) &&
      reply.status().message() == "HTTP request timed out before connecting")
    co_return absl::OkStatus();
  if (!absl::IsDeadlineExceeded(reply.status()) ||
      !reply.status().message().contains("before sending headers"))
    co_return absl::InternalError(
        "PUT should expire after connecting and before writing: " +
        reply.status().ToString());

  auto accepted = co_await listener.Accept();
  if (!accepted.ok()) co_return accepted.status();
  bycorf::TcpStream stream(*accepted);
  auto borrow = stream.BorrowStorage();
  absl::Cleanup close_stream = [&] { (void)stream.Close(); };
  std::array<std::byte, 1> byte;
  auto count = co_await stream.ReadSome(byte);
  if (!count.ok()) co_return count.status();
  if (*count != 0)
    co_return absl::InternalError("expired PUT sent request bytes");
  co_return absl::OkStatus();
}

bycorf::Task<absl::Status> CheckClient(
    bycorf::Worker& worker,
    const std::shared_ptr<bycorf::TlsContext>& server_tls,
    const std::shared_ptr<bycorf::TlsContext>& client_tls) {
  auto expired = co_await CheckExpiredConnect(worker);
  if (!expired.ok()) co_return expired;

  auto pooled = co_await CheckPool(worker);
  if (!pooled.ok()) co_return pooled;

  for (bool https : {false, true}) {
    auto reused = co_await CheckReuse(worker, https ? server_tls : nullptr,
                                      https ? client_tls : nullptr);
    if (!reused.ok()) co_return reused;
  }
  HttpRequest get{.target_ = "/object"};
  Peer chunked{.first =
                   "HTTP/1.1 103 Early Hints\r\nLink: hint\r\n\r\nHTTP/1.1 200 "
                   "OK\r\nTransfer-Encoding: chunked\r\nETag: "
                   "opaque\r\nX-Value: one\r\nX-Value: two\r\n\r\n2\r\no",
               .last = "k\r\n0\r\n\r\n",
               .delay = 25ms,
               .tls = server_tls};
  auto reply = co_await SendToPeer(worker, chunked, get, {}, client_tls);
  if (!reply.ok()) co_return reply.status();
  if (reply->status_ != 200 || reply->body_ != "ok" ||
      reply->Header("etag") != "opaque" || reply->Header("Link") ||
      reply->headers_.size() != 4 || reply->headers_[3].value_ != "two")
    co_return absl::DataLossError("unexpected delayed HTTPS response");

  reply = co_await SendToPeer(worker, chunked, get, {}, client_tls,
                              "wrong.invalid");
  // The same certificate and trust root just succeeded for localhost. Require
  // a verification error from TLS itself when only the requested name changes.
  const auto& tls_error = reply.status();
  if (!((absl::IsInternal(tls_error) &&
         tls_error.message().starts_with("TLS handshake failed:") &&
         tls_error.message().contains("certificate verify failed")) ||
        (absl::IsPermissionDenied(tls_error) &&
         tls_error.message().contains("hostname mismatch"))))
    co_return absl::InternalError(
        "expected certificate verification failure for wrong.invalid: " +
        tls_error.ToString());

  // Withhold window updates for the rest of the request. A sequential
  // uploader cannot observe the rejection before its deadline. The delayed
  // response also makes the TLS writer contend on real socket backpressure.
  std::string large_body(16 * 1024 * 1024, 'x');
  HttpRequest put{
      .method_ = HttpMethod::kPut, .target_ = "/object", .body_ = large_body};
  for (bool https : {false, true}) {
    Peer reject{
        .first =
            "HTTP/1.1 412 Precondition Failed\r\nContent-Length: 3\r\n\r\nold",
        .delay = 4s,
        .tls = https ? server_tls : nullptr,
        .before_reply = 100ms};
    reply = co_await SendToPeer(worker, reject, put, {.timeout_ = 2s},
                                https ? client_tls : nullptr);
    if (!reply.ok()) co_return reply.status();
    if (reply->status_ != 412 || reply->body_ != "old")
      co_return absl::DataLossError(
          "lost final response during backpressured upload");
  }

  Peer silent{.first = "", .before_reply = 4s};
  reply = co_await SendToPeer(worker, silent, put, {.timeout_ = 100ms});
  if (!absl::IsDeadlineExceeded(reply.status()))
    co_return absl::InternalError("missing stalled upload deadline");
  // The peer has the request and can still act on it.
  if (GetHttpRetry(reply.status()) != HttpRetry::kIfRepeatable)
    co_return absl::InternalError("wrong retry class for an unanswered PUT");

  HttpRequest head{.method_ = HttpMethod::kHead, .target_ = "/object"};
  Peer headers{.first = "HTTP/1.1 200 OK\r\nContent-Length: 8192\r\n\r\n"};
  reply = co_await SendToPeer(worker, headers, head);
  if (!reply.ok() || !reply->body_.empty())
    co_return absl::DataLossError("HEAD expected headers only");

  Peer metadata{
      .first = "HTTP/1.1 200 OK\r\nTransfer-Encoding: gzip, chunked\r\n\r\n"};
  reply = co_await SendToPeer(worker, metadata, head);
  if (!reply.ok() || !reply->body_.empty() ||
      reply->Header("Transfer-Encoding") != "gzip, chunked")
    co_return absl::InternalError("HEAD transfer coding metadata lost");

  // Deliver CR and LF in different reads on a maximum-length chunk-size line.
  std::string first = "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n";
  std::string size_line = "1 \t;x=";
  size_line.resize(8192, 'a');
  first += size_line + "\r";
  Peer split{.first = first, .last = "\nx\r\n0\r\n\r\n", .delay = 10ms};
  reply = co_await SendToPeer(worker, split, get);
  if (!reply.ok() || reply->body_ != "x")
    co_return absl::InternalError("split chunk-size delimiter rejected");
  first.insert(first.size() - 1, 1, 'a');
  split.first = first;
  reply = co_await SendToPeer(worker, split, get);
  if (!absl::IsDataLoss(reply.status()))
    co_return absl::InternalError("accepted oversized chunk-size line");

  reply = co_await SendToPeer(worker, headers, get,
                              {.max_response_body_bytes_ = 16});
  if (!absl::IsResourceExhausted(reply.status()))
    co_return absl::InternalError("missing body limit");
  reply = co_await SendToPeer(worker, headers, get);
  if (!absl::IsDataLoss(reply.status()))
    co_return absl::InternalError("accepted truncated body");
  if (GetHttpRetry(reply.status()) != HttpRetry::kAlways)
    co_return absl::InternalError("wrong retry class for a truncated GET");
  Peer ambiguous{.first =
                     "HTTP/1.1 200 OK\r\nContent-Length: "
                     "1\r\nTransfer-Encoding: chunked\r\n\r\n"};
  reply = co_await SendToPeer(worker, ambiguous, get);
  if (!absl::IsDataLoss(reply.status()))
    co_return absl::InternalError("accepted ambiguous framing");

  HttpClient client({.address_ = "127.0.0.1", .port_ = 1});
  auto invalid = get;
  invalid.headers_.push_back({"Content-Length", "0"});
  reply = co_await client.Send(std::move(invalid));
  if (!absl::IsInvalidArgument(reply.status()))
    co_return absl::InternalError("accepted caller-supplied framing");
  if (GetHttpRetry(reply.status()) != HttpRetry::kNo)
    co_return absl::InternalError("wrong retry class for an invalid request");
  // Nothing listens on the port, so the request was never sent.
  reply = co_await client.Send(put);
  if (GetHttpRetry(reply.status()) != HttpRetry::kAlways)
    co_return absl::InternalError("wrong retry class for a refused connection");

  Peer slow{.first = "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\no",
            .last = "k",
            .delay = 300ms};
  reply = co_await SendToPeer(worker, slow, get, {.timeout_ = 80ms});
  if (!absl::IsDeadlineExceeded(reply.status()))
    co_return absl::InternalError("missing read deadline");

  // The connection and timer for the previous request cannot affect a new
  // exchange.
  Peer closed{.first = "HTTP/1.0 404 Missing\r\n\r\ngone"};
  reply = co_await SendToPeer(worker, closed, get);
  if (!reply.ok() || reply->status_ != 404 || reply->body_ != "gone")
    co_return absl::InternalError(
        "close-delimited response after timeout failed");
  co_return absl::OkStatus();
}

bycorf::Task<absl::Status> CheckBackgroundUpload(bycorf::Worker& worker,
                                                 absl::Status& result) {
  // Keep the writer blocked until the response reader aborts it. The writer
  // then resumes the joining caller on its own scheduling class.
  std::string body(16 * 1024 * 1024, 'x');
  HttpRequest put{.method_ = HttpMethod::kPut,
                  .target_ = "/object",
                  .body_ = "header",
                  .body_tail_ = body};
  Peer reject{
      .first = "HTTP/1.1 412 Precondition Failed\r\nContent-Length: 0\r\n\r\n",
      .delay = 4s,
      .before_reply = 100ms};
  auto reply = co_await SendToPeer(worker, reject, put, {.timeout_ = 2s});
  result = reply.status();
  if (reply.ok() &&
      (reply->status_ != 412 ||
       bycorf::CurrentTaskClass() != bycorf::TaskClass::kBackground))
    result = absl::InternalError("expected early 412 on the background caller");
  worker.RequestStop();
  co_return absl::OkStatus();
}

bycorf::Task<absl::Status> CheckDns(bycorf::Worker& worker) {
  HttpClient slow({.port_ = 80, .host_ = "slow.localhost"});
  HttpRequest get{.target_ = "/object"};
  auto start = std::chrono::steady_clock::now();
  auto timeout = co_await slow.Send(get, {.timeout_ = 50ms});
  if (!absl::IsDeadlineExceeded(timeout.status()) ||
      std::chrono::steady_clock::now() - start >= 800ms)
    co_return absl::InternalError("slow DNS held worker past deadline");

  auto first = std::make_unique<bycorf::TcpListener>();
  auto second = std::make_unique<bycorf::TcpListener>();
  auto port = BindLoopback(worker, *first);
  if (!port.ok()) co_return port.status();
  auto next = BindLoopback(worker, *second, INADDR_LOOPBACK + 1, *port);
  if (!next.ok()) co_return next.status();
  const std::string head =
      "HTTP/1.1 200 OK\r\nContent-Length: 1\r\nConnection: close\r\n\r\n";
  worker.Spawn(Reply(worker, std::move(first), {.first = head + "a"}));
  worker.Spawn(Reply(worker, std::move(second), {.first = head + "b"}));
  HttpClient client({.port_ = *port, .host_ = "rotating.lavik.invalid"});
  for (const auto* expected : {"a", "b"}) {
    auto response = co_await client.Send(get, {.timeout_ = 2s});
    if (!response.ok()) co_return response.status();
    if (response->body_ != expected)
      co_return absl::InternalError("new connection used a stale DNS answer");
  }
  co_return absl::OkStatus();
}

bycorf::Task<absl::Status> Run(
    bycorf::Worker& worker,
    const std::shared_ptr<bycorf::TlsContext>& server_tls,
    const std::shared_ptr<bycorf::TlsContext>& client_tls, absl::Status& result,
    bool dns) {
  if (dns) {
    result = co_await CheckDns(worker);
    worker.RequestStop();
    co_return absl::OkStatus();
  }
  result = co_await CheckClient(worker, server_tls, client_tls);
  if (result.ok())
    worker.SpawnBackground(CheckBackgroundUpload(worker, result));
  else
    worker.RequestStop();
  co_return absl::OkStatus();
}
}  // namespace

int main(int argc, char** argv) {
  const bool dns = argc == 3 && std::string_view(argv[2]) == "--dns";
  if (argc != 2 && !dns) return 2;
  const std::string dir(argv[1]);
  auto server = bycorf::TlsContext::CreateServer(
      {.cert_file_ = dir + "/server.crt", .key_file_ = dir + "/server.key"});
  auto client =
      bycorf::TlsContext::CreateClient({.ca_cert_file_ = dir + "/ca.crt"});
  if (!server.ok() || !client.ok()) return 1;
  bycorf::Runtime runtime;
  absl::Status result;
  runtime.Start(
      1,
      [&](unsigned, bycorf::Worker& worker) {
        bycorf::WorkerOptions options;
        options.recv_buffer_count_ = 0;
        result = worker.Init(options);
        if (!result.ok()) return 1;
        worker.Spawn(Run(worker, *server, *client, result, dns));
        worker.Run();
        worker.Shutdown();
        worker.DestroyDetachedTasks();
        return result.ok() ? 0 : 1;
      },
      false);
  runtime.WaitUntilStopped();
  if (!result.ok()) std::cerr << result << '\n';
  return runtime.exit_code();
}
