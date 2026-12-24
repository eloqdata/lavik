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

#include <arpa/inet.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <functional>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <sstream>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#include "absl/crc/crc32c.h"
#include "absl/status/status.h"
#include "absl/strings/str_cat.h"
#include "bycorf/net/connection.h"
#include "bycorf/net/server.h"
#include "bycorf/runtime/cross_core.h"
#include "gtest/gtest.h"
#include "lavik/cluster/lease_clock.h"
#include "lavik/command.h"
#include "lavik/fault_injection.h"
#include "lavik/memory.h"
#include "lavik/metrics.h"
#include "lavik/replication.h"
#include "lavik/replication_command.h"
#include "lavik/resp.h"
#include "lavik/storage/engine.h"
#include "lavik/tx/tx_shard.h"
#include "spdlog/sinks/callback_sink.h"
#include "spdlog/spdlog.h"
#include "src/replication/native_recovery.h"
#include "src/replication/replication_internal.h"
#include "tests/support/process.h"

namespace {
using namespace std::chrono_literals;

constexpr std::uint64_t kMiB = 1024 * 1024;
constexpr std::uint64_t kPartitionReplicationEpoch = 23;

absl::Status TestFailure(std::string_view message) {
  return absl::FailedPreconditionError(std::string(message));
}

bool IsCanonicalReplicationId(std::string_view value) {
  if (value.size() != 40) return false;
  for (const unsigned char digit : value) {
    if ((digit < '0' || digit > '9') && (digit < 'a' || digit > 'f')) {
      return false;
    }
  }
  return true;
}

void EnsureTxRuntime() {
  // TxRuntime is process-global and intentionally has no teardown API. This
  // integration binary starts several one-worker servers sequentially, so
  // later cases reuse and rebind the same idle shard.
  if (lavik::tx::TxRuntime::Get() == nullptr) {
    lavik::tx::TxRuntime::Create(1);
  }
}

bycorf::Task<absl::Status> AwaitFaultBarrier(const std::filesystem::path& path,
                                             std::string_view description) {
  const auto deadline =
      std::chrono::steady_clock::now() + std::chrono::seconds(5);
  do {
    std::error_code error;
    if (std::filesystem::exists(path, error)) co_return absl::OkStatus();
    if (error) {
      co_return absl::InternalError(absl::StrCat(
          "could not observe ", description, ": ", error.message()));
    }
    absl::Status waited = co_await bycorf::SleepFor(
        *bycorf::ThisWorker().self_, std::chrono::milliseconds(1));
    if (!waited.ok()) co_return waited;
  } while (std::chrono::steady_clock::now() < deadline);
  co_return TestFailure(absl::StrCat(description, " was not acknowledged"));
}

bycorf::Task<absl::Status> CheckLightweightQueries(
    const lavik::ReplicationManager& replication,
    const std::optional<lavik::ReplicaOfConfig>& expected_upstream,
    std::string_view phase) {
  const lavik::ReplicationIdentity identity =
      co_await replication.ObserveIdentity();
  const auto upstream = replication.upstream();
  const lavik::ReplicationStatus status = co_await replication.Observe();
  if (!IsCanonicalReplicationId(identity.local_node_id_) ||
      !IsCanonicalReplicationId(identity.boot_id_) ||
      !IsCanonicalReplicationId(identity.local_history_id_) ||
      identity.local_node_id_ != status.local_node_id_ ||
      identity.boot_id_ != status.boot_id_ ||
      identity.local_history_id_ != status.local_history_id_) {
    co_return TestFailure(std::string(phase) +
                          ": lightweight identity disagrees with Observe");
  }
  if (upstream != expected_upstream || upstream != status.upstream_) {
    co_return TestFailure(std::string(phase) +
                          ": lightweight upstream did not track configuration");
  }
  co_return absl::OkStatus();
}

// Compare the push-published heartbeat view with the existing fresh owner
// query. Version changes bracket genuine concurrent transitions, not missing
// publications.
bycorf::Task<lavik::ClusterPopulationStatus> CheckedPopulation(
    const lavik::ReplicationManager& replication) {
  auto before = replication.ObserveHeartbeat();
  auto fresh = co_await replication.cluster_population_status();
  auto published = replication.ObserveHeartbeat();
  if (before.version_ == published.version_) {
    const auto& actual = published.population_;
    EXPECT_EQ(actual.state_, fresh.state_);
    EXPECT_EQ(actual.local_node_id_, fresh.local_node_id_);
    EXPECT_EQ(actual.local_boot_id_, fresh.local_boot_id_);
    EXPECT_EQ(actual.ready_token_.has_value(), fresh.ready_token_.has_value());
    if (actual.ready_token_ && fresh.ready_token_)
      EXPECT_EQ(actual.ready_token_->identity(),
                fresh.ready_token_->identity());
    EXPECT_EQ(actual.recovered_, fresh.recovered_);
    EXPECT_EQ(actual.failover_candidate_eligible_,
              fresh.failover_candidate_eligible_);
    EXPECT_EQ(actual.operator_recovery_identity_,
              fresh.operator_recovery_identity_);
    EXPECT_EQ(actual.failure_reason_, fresh.failure_reason_);
  }
  co_return fresh;
}

bycorf::Task<lavik::ClusterFailoverActionStatus> CheckedFailover(
    const lavik::ReplicationManager& replication) {
  auto before = replication.ObserveHeartbeat();
  auto fresh = co_await replication.cluster_failover_action_status();
  auto published = replication.ObserveHeartbeat();
  if (before.version_ == published.version_) {
    const auto& actual = published.failover_;
    EXPECT_EQ(actual.state_, fresh.state_);
    EXPECT_EQ(actual.action_, fresh.action_);
    EXPECT_EQ(actual.prepared_, fresh.prepared_);
    EXPECT_EQ(actual.recovery_, fresh.recovery_);
    EXPECT_EQ(actual.failure_class_, fresh.failure_class_);
    EXPECT_EQ(actual.failure_detail_, fresh.failure_detail_);
  }
  co_return fresh;
}

bycorf::Task<lavik::ClusterSourcePauseStatus> CheckedSourcePause(
    const lavik::ReplicationManager& replication) {
  auto before = replication.ObserveHeartbeat();
  auto fresh = co_await replication.cluster_source_pause_status();
  auto published = replication.ObserveHeartbeat();
  if (before.version_ == published.version_) {
    EXPECT_EQ(published.source_pause_.desired_, fresh.desired_);
    EXPECT_EQ(published.source_pause_.stable_next_lsns_,
              fresh.stable_next_lsns_);
    EXPECT_EQ(published.source_pause_.failure_detail_, fresh.failure_detail_);
  }
  co_return fresh;
}

std::string RespBulk(std::string_view value) {
  return "$" + std::to_string(value.size()) + "\r\n" + std::string(value) +
         "\r\n";
}

// A follower sends this query before the sync request. The answer is that of a
// source without the option.
std::string ExplicitExpiryQuery() {
  return "*3\r\n" + RespBulk("REPLCONF") +
         RespBulk(lavik::kExplicitExpiryOption) + RespBulk("?");
}
constexpr std::string_view kNoExplicitExpiry = "+OK\r\n";

std::string HexString(std::string_view value) {
  constexpr char kHex[] = "0123456789abcdef";
  std::string result;
  result.reserve(value.size() * 2);
  for (unsigned char byte : value) {
    result.push_back(kHex[byte >> 4]);
    result.push_back(kHex[byte & 0x0f]);
  }
  return result;
}

// A system-boundary peer that returns one well-formed LVFULLRESYNC, then stalls
// later connections. The default wrong group exercises identity validation;
// a matching group holds admitted FULL at its flow handshakes without exposing
// a test-only manager state mutation.
class StallingNativeSource {
 public:
  StallingNativeSource(std::string expected_target_node_id,
                       std::uint16_t target_port,
                       unsigned lease_suspended_responses = 0,
                       std::string busy_reply = {},
                       std::string source_group_token = std::string(40, 'e'))
      : expected_client_identity_(RespBulk("?" + expected_target_node_id + ":" +
                                           std::to_string(target_port))),
        expected_population_target_(RespBulk(expected_target_node_id)),
        expected_population_epoch_(
            RespBulk(std::to_string(kPartitionReplicationEpoch))),
        first_response_("+LVFULLRESYNC 1 " + std::string(40, 'a') + " " +
                        source_group_token + " " + std::string(40, 'b') + " " +
                        std::string(40, 'c') + " 1 " + std::string(40, 'f') +
                        "\r\n"),
        lease_suspended_responses_(lease_suspended_responses),
        busy_reply_(std::move(busy_reply)) {
    listener_ = ::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
    if (listener_ < 0) {
      error_.store(errno == 0 ? EIO : errno, std::memory_order_release);
      return;
    }
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    address.sin_port = 0;
    if (::bind(listener_, reinterpret_cast<const sockaddr*>(&address),
               sizeof(address)) != 0 ||
        ::listen(listener_, 4) != 0) {
      error_.store(errno == 0 ? EIO : errno, std::memory_order_release);
      (void)::close(listener_);
      listener_ = -1;
      return;
    }
    socklen_t size = sizeof(address);
    if (::getsockname(listener_, reinterpret_cast<sockaddr*>(&address),
                      &size) != 0) {
      error_.store(errno == 0 ? EIO : errno, std::memory_order_release);
      (void)::close(listener_);
      listener_ = -1;
      return;
    }
    port_ = ntohs(address.sin_port);
    thread_ =
        std::jthread([this](std::stop_token stop) { AcceptConnections(stop); });
  }

  StallingNativeSource(const StallingNativeSource&) = delete;
  StallingNativeSource& operator=(const StallingNativeSource&) = delete;

  ~StallingNativeSource() {
    thread_.request_stop();
    const int connection = connection_.load(std::memory_order_acquire);
    if (connection >= 0) (void)::shutdown(connection, SHUT_RDWR);
    if (listener_ >= 0) (void)::shutdown(listener_, SHUT_RDWR);
    if (thread_.joinable()) thread_.join();
    if (listener_ >= 0) (void)::close(listener_);
  }

  std::uint16_t port() const noexcept { return port_; }
  unsigned accepted() const noexcept {
    return accepted_.load(std::memory_order_acquire);
  }
  unsigned closed() const noexcept {
    return closed_.load(std::memory_order_acquire);
  }
  int error() const noexcept { return error_.load(std::memory_order_acquire); }
  bool saw_directive_identity() const noexcept {
    return saw_directive_identity_.load(std::memory_order_acquire);
  }
  bool saw_configured_node_identity() const noexcept {
    return saw_configured_node_identity_.load(std::memory_order_acquire);
  }
  bool saw_source_assignment() const noexcept {
    return saw_source_assignment_.load(std::memory_order_acquire);
  }
  bool saw_population_epoch() const noexcept {
    return saw_population_epoch_.load(std::memory_order_acquire);
  }

 private:
  enum class Query { kAnswered, kPeerClosed, kWrong };

  static Query AnswerExplicitExpiry(int connection) {
    const std::string query = ExplicitExpiryQuery();
    std::string request;
    const auto deadline = std::chrono::steady_clock::now() + 5s;
    while (request.size() < query.size() &&
           std::chrono::steady_clock::now() < deadline) {
      pollfd peer{.fd = connection, .events = POLLIN, .revents = 0};
      if (::poll(&peer, 1, 50) <= 0) continue;
      char buffer[128];
      const ssize_t received =
          ::recv(connection, buffer,
                 std::min(sizeof(buffer), query.size() - request.size()), 0);
      if (received <= 0) return Query::kPeerClosed;
      request.append(buffer, static_cast<std::size_t>(received));
    }
    if (request != query) return Query::kWrong;
    return ::send(connection, kNoExplicitExpiry.data(),
                  kNoExplicitExpiry.size(), MSG_NOSIGNAL) ==
                   static_cast<ssize_t>(kNoExplicitExpiry.size())
               ? Query::kAnswered
               : Query::kPeerClosed;
  }

  void AcceptConnections(std::stop_token stop) noexcept {
    while (!stop.stop_requested()) {
      pollfd listener{.fd = listener_, .events = POLLIN, .revents = 0};
      const int ready = ::poll(&listener, 1, 50);
      if (ready < 0) {
        if (errno == EINTR) continue;
        if (!stop.stop_requested()) {
          error_.store(errno == 0 ? EIO : errno, std::memory_order_release);
        }
        return;
      }
      if (ready == 0) continue;
      if ((listener.revents & POLLIN) == 0) {
        if (!stop.stop_requested())
          error_.store(EIO, std::memory_order_release);
        return;
      }

      const int connection =
          ::accept4(listener_, nullptr, nullptr, SOCK_CLOEXEC | SOCK_NONBLOCK);
      if (connection < 0) {
        if (errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK) continue;
        if (!stop.stop_requested()) {
          error_.store(errno == 0 ? EIO : errno, std::memory_order_release);
        }
        return;
      }
      connection_.store(connection, std::memory_order_release);
      const unsigned accepted =
          accepted_.fetch_add(1, std::memory_order_acq_rel) + 1;
      const bool suspended = accepted <= lease_suspended_responses_;
      bool peer_closed = false;
      if (accepted <= lease_suspended_responses_ + 1) {
        const Query query = AnswerExplicitExpiry(connection);
        // The target can be cancelled in the middle of a suspended attempt.
        peer_closed = suspended && query == Query::kPeerClosed;
        if (query != Query::kAnswered && !peer_closed) {
          error_.store(EPROTO, std::memory_order_release);
          (void)::close(connection);
          return;
        }
      }
      if (suspended && !peer_closed) {
        const std::string_view kSuspended = busy_reply_.empty()
                                                ? "-LVLEASESUSPENDED\r\n"
                                                : std::string_view(busy_reply_);
        const ssize_t sent = ::send(connection, kSuspended.data(),
                                    kSuspended.size(), MSG_NOSIGNAL);
        if (sent < 0 && (errno == EPIPE || errno == ECONNRESET)) {
          peer_closed = true;
        } else if (sent != static_cast<ssize_t>(kSuspended.size())) {
          error_.store(errno == 0 ? EIO : errno, std::memory_order_release);
          (void)::close(connection);
          return;
        }
      } else if (accepted == lease_suspended_responses_ + 1) {
        // Read the complete identity prefix before answering so this test also
        // pins the pre-release POPULATION field order at the network boundary.
        constexpr std::string_view kDirectiveIdentity =
            "$11\r\noperation-a\r\n$11\r\ndirective-a\r\n"
            "$9\r\nattempt-1\r\n$1\r\n1\r\n$64\r\n";
        constexpr std::string_view kSourceAssignment =
            "$19\r\nsource-assignment-a\r\n";
        std::string request;
        const auto deadline = std::chrono::steady_clock::now() + 5s;
        while (
            (request.find(kDirectiveIdentity) == std::string::npos ||
             request.find(kSourceAssignment) == std::string::npos ||
             request.find(expected_client_identity_) == std::string::npos ||
             request.find(expected_population_target_) == std::string::npos ||
             request.find(expected_population_epoch_) == std::string::npos) &&
            std::chrono::steady_clock::now() < deadline) {
          pollfd peer{.fd = connection, .events = POLLIN, .revents = 0};
          const int activity = ::poll(&peer, 1, 50);
          if (activity < 0) {
            if (errno == EINTR) continue;
            break;
          }
          if (activity == 0 || (peer.revents & POLLIN) == 0) continue;
          char buffer[4096];
          const ssize_t received =
              ::recv(connection, buffer, sizeof(buffer), 0);
          if (received <= 0) break;
          request.append(buffer, static_cast<std::size_t>(received));
        }
        if (request.find(kDirectiveIdentity) == std::string::npos) {
          error_.store(EPROTO, std::memory_order_release);
          (void)::close(connection);
          return;
        }
        if (request.find(kSourceAssignment) == std::string::npos) {
          error_.store(EPROTO, std::memory_order_release);
          (void)::close(connection);
          return;
        }
        if (request.find(expected_client_identity_) == std::string::npos ||
            request.find(expected_population_target_) == std::string::npos ||
            request.find(expected_population_epoch_) == std::string::npos) {
          error_.store(EPROTO, std::memory_order_release);
          (void)::close(connection);
          return;
        }
        saw_directive_identity_.store(true, std::memory_order_release);
        saw_source_assignment_.store(true, std::memory_order_release);
        saw_population_epoch_.store(true, std::memory_order_release);
        saw_configured_node_identity_.store(true, std::memory_order_release);
        const ssize_t sent = ::send(connection, first_response_.data(),
                                    first_response_.size(), MSG_NOSIGNAL);
        if (sent != static_cast<ssize_t>(first_response_.size())) {
          error_.store(errno == 0 ? EIO : errno, std::memory_order_release);
          (void)::close(connection);
          return;
        }
      }

      while (!stop.stop_requested() && !peer_closed) {
        pollfd peer{
            .fd = connection, .events = POLLIN | POLLRDHUP, .revents = 0};
        const int activity = ::poll(&peer, 1, 50);
        if (activity < 0) {
          if (errno == EINTR) continue;
          error_.store(errno == 0 ? EIO : errno, std::memory_order_release);
          break;
        }
        if (activity == 0) continue;
        if ((peer.revents & (POLLHUP | POLLRDHUP | POLLERR | POLLNVAL)) != 0) {
          peer_closed = true;
          break;
        }
        if ((peer.revents & POLLIN) == 0) continue;
        char buffer[4096];
        const ssize_t received = ::recv(connection, buffer, sizeof(buffer), 0);
        if (received == 0) {
          peer_closed = true;
        } else if (received < 0 && errno != EINTR && errno != EAGAIN &&
                   errno != EWOULDBLOCK) {
          error_.store(errno == 0 ? EIO : errno, std::memory_order_release);
          break;
        }
      }

      int expected = connection;
      (void)connection_.compare_exchange_strong(
          expected, -1, std::memory_order_acq_rel, std::memory_order_acquire);
      (void)::close(connection);
      if (peer_closed) closed_.fetch_add(1, std::memory_order_acq_rel);
    }
  }

  int listener_ = -1;
  std::uint16_t port_ = 0;
  const std::string expected_client_identity_;
  const std::string expected_population_target_;
  const std::string expected_population_epoch_;
  const std::string first_response_;
  const unsigned lease_suspended_responses_ = 0;
  const std::string busy_reply_;
  std::jthread thread_;
  std::atomic<int> connection_{-1};
  std::atomic<unsigned> accepted_{0};
  std::atomic<unsigned> closed_{0};
  std::atomic<int> error_{0};
  std::atomic<bool> saw_directive_identity_{false};
  std::atomic<bool> saw_source_assignment_{false};
  std::atomic<bool> saw_population_epoch_{false};
  std::atomic<bool> saw_configured_node_identity_{false};
};

// A steady-state Owner endpoint that can hold the authenticated control
// handshake before export readiness, or publish one exact source incarnation
// and then stall FULL or complete the seeded candidate's CONTINUE handshake.
// This keeps the test focused on the target's
// desired-state boundary rather than reimplementing native FULL in a fixture.
class FollowOwnerSource {
 public:
  void SetFullBusy(bool busy) { full_busy_.store(busy); }
  unsigned busy_replies() const { return busy_replies_.load(); }

  FollowOwnerSource(std::string source_node_id, std::string source_boot_id,
                    std::string source_history_id, std::string group_token,
                    bool export_ready, std::string flow_mode = "FULL")
      : source_node_id_(std::move(source_node_id)),
        source_boot_id_(std::move(source_boot_id)),
        source_history_id_(std::move(source_history_id)),
        group_token_(std::move(group_token)),
        export_ready_(export_ready),
        flow_mode_(std::move(flow_mode)) {
    listener_ = ::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
    if (listener_ < 0) {
      error_.store(errno == 0 ? EIO : errno, std::memory_order_release);
      return;
    }
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    address.sin_port = 0;
    if (::bind(listener_, reinterpret_cast<const sockaddr*>(&address),
               sizeof(address)) != 0 ||
        ::listen(listener_, 8) != 0) {
      error_.store(errno == 0 ? EIO : errno, std::memory_order_release);
      (void)::close(listener_);
      listener_ = -1;
      return;
    }
    socklen_t size = sizeof(address);
    if (::getsockname(listener_, reinterpret_cast<sockaddr*>(&address),
                      &size) != 0) {
      error_.store(errno == 0 ? EIO : errno, std::memory_order_release);
      (void)::close(listener_);
      listener_ = -1;
      return;
    }
    port_ = ntohs(address.sin_port);
    thread_ =
        std::jthread([this](std::stop_token stop) { AcceptConnections(stop); });
  }

  FollowOwnerSource(const FollowOwnerSource&) = delete;
  FollowOwnerSource& operator=(const FollowOwnerSource&) = delete;

  ~FollowOwnerSource() {
    thread_.request_stop();
    if (listener_ >= 0) (void)::shutdown(listener_, SHUT_RDWR);
    if (thread_.joinable()) thread_.join();
    {
      std::lock_guard lock(connections_mutex_);
      for (int connection : connections_) {
        (void)::shutdown(connection, SHUT_RDWR);
      }
    }
    for (std::jthread& handler : handlers_) handler.request_stop();
    for (std::jthread& handler : handlers_) {
      if (handler.joinable()) handler.join();
    }
    if (listener_ >= 0) (void)::close(listener_);
  }

  std::uint16_t port() const noexcept { return port_; }
  unsigned controls() const noexcept {
    return controls_.load(std::memory_order_acquire);
  }
  unsigned flows() const noexcept {
    return flows_.load(std::memory_order_acquire);
  }
  unsigned closed() const noexcept {
    return closed_.load(std::memory_order_acquire);
  }
  bool saw_follow_scope() const noexcept {
    return saw_follow_scope_.load(std::memory_order_acquire);
  }
  bool saw_resume_proof() const noexcept {
    return saw_resume_proof_.load(std::memory_order_acquire);
  }
  bool sent_continue() const noexcept {
    return sent_continue_.load(std::memory_order_acquire);
  }
  bool cursor_acknowledged() const noexcept {
    return cursor_acknowledged_.load(std::memory_order_acquire);
  }
  int error() const noexcept { return error_.load(std::memory_order_acquire); }

  // Sends one encoded command as the first event of the CONTINUE flow. Call it
  // at most once, after the flow acknowledged its cursor.
  void SendCommand(std::string_view encoded) {
    using namespace lavik::replication_internal;
    using lavik::storage::ReplicationFrameFlag;
    std::string payload;
    PutU64(payload, 1);
    PutU32(payload, 0);
    PutU8(payload, ReplicationFrameFlag::kFirst | ReplicationFrameFlag::kLast);
    payload.append(encoded);
    if (!AppendDataFrame(&command_frame_, DataFrameKind::kCommand, payload)
             .ok()) {
      error_.store(EIO, std::memory_order_release);
      return;
    }
    command_ready_.store(true, std::memory_order_release);
  }

 private:
  void AcceptConnections(std::stop_token stop) noexcept {
    while (!stop.stop_requested()) {
      pollfd listener{.fd = listener_, .events = POLLIN, .revents = 0};
      const int ready = ::poll(&listener, 1, 50);
      if (ready < 0) {
        if (errno == EINTR) continue;
        if (!stop.stop_requested()) {
          error_.store(errno == 0 ? EIO : errno, std::memory_order_release);
        }
        return;
      }
      if (ready == 0) continue;
      if ((listener.revents & POLLIN) == 0) {
        if (!stop.stop_requested()) {
          error_.store(EIO, std::memory_order_release);
        }
        return;
      }
      const int connection =
          ::accept4(listener_, nullptr, nullptr, SOCK_CLOEXEC | SOCK_NONBLOCK);
      if (connection < 0) {
        if (errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK) continue;
        if (!stop.stop_requested()) {
          error_.store(errno == 0 ? EIO : errno, std::memory_order_release);
        }
        return;
      }
      {
        std::lock_guard lock(connections_mutex_);
        connections_.push_back(connection);
      }
      handlers_.emplace_back([this, connection](std::stop_token handler_stop) {
        HandleConnection(connection, handler_stop);
        {
          std::lock_guard lock(connections_mutex_);
          const auto found =
              std::find(connections_.begin(), connections_.end(), connection);
          if (found != connections_.end()) connections_.erase(found);
        }
        (void)::close(connection);
      });
    }
  }

  void HandleConnection(int connection, std::stop_token stop) noexcept {
    std::string request;
    bool replied = false;
    bool control = false;
    bool online_sent = false;
    bool command_sent = false;
    // The seeded candidate in this fixture has exactly one flow at LSN 1.
    // Use the production frame encoder and wait for its cursor ACK before
    // declaring ONLINE, so readiness does not depend on thread scheduling.
    using namespace lavik::replication_internal;
    std::string cursor_payload;
    PutU64(cursor_payload, 1);
    PutU32(cursor_payload, 0);
    std::string cursor_frame;
    if (!AppendDataFrameHeader(
             &cursor_frame, DataFrameKind::kCursor, cursor_payload.size(),
             static_cast<std::uint32_t>(absl::ComputeCrc32c(cursor_payload)))
             .ok()) {
      error_.store(EIO, std::memory_order_release);
      return;
    }
    cursor_frame += cursor_payload;
    std::string ack_payload;
    PutU16(ack_payload, 0);
    PutU64(ack_payload, 1);
    std::string cursor_ack;
    if (!AppendDataFrameHeader(
             &cursor_ack, DataFrameKind::kAck, ack_payload.size(),
             static_cast<std::uint32_t>(absl::ComputeCrc32c(ack_payload)))
             .ok()) {
      error_.store(EIO, std::memory_order_release);
      return;
    }
    cursor_ack += ack_payload;
    while (!stop.stop_requested()) {
      pollfd peer{.fd = connection, .events = POLLIN | POLLRDHUP, .revents = 0};
      const int activity = ::poll(&peer, 1, 50);
      if (activity < 0) {
        if (errno == EINTR) continue;
        error_.store(errno == 0 ? EIO : errno, std::memory_order_release);
        return;
      }
      if (activity > 0 &&
          (peer.revents & (POLLHUP | POLLRDHUP | POLLERR | POLLNVAL)) != 0) {
        closed_.fetch_add(1, std::memory_order_acq_rel);
        return;
      }
      if (activity > 0 && (peer.revents & POLLIN) != 0) {
        char buffer[4096];
        const ssize_t received = ::recv(connection, buffer, sizeof(buffer), 0);
        if (received == 0) {
          closed_.fetch_add(1, std::memory_order_acq_rel);
          return;
        }
        if (received < 0) {
          if (errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK) {
            continue;
          }
          error_.store(errno == 0 ? EIO : errno, std::memory_order_release);
          return;
        }
        request.append(buffer, static_cast<std::size_t>(received));
        if (request == ExplicitExpiryQuery()) {
          request.clear();
          if (::send(connection, kNoExplicitExpiry.data(),
                     kNoExplicitExpiry.size(), MSG_NOSIGNAL) !=
              static_cast<ssize_t>(kNoExplicitExpiry.size())) {
            error_.store(errno == 0 ? EIO : errno, std::memory_order_release);
            return;
          }
          continue;
        }
        if (!replied && !control &&
            (request.find("LVPSYNC") != std::string::npos ||
             request.find("LVPARENT") != std::string::npos)) {
          control = true;
          controls_.fetch_add(1, std::memory_order_acq_rel);
        } else if (!replied && request.find("LVFLOW") != std::string::npos) {
          const auto parsed = lavik::ParseRespCommand(request);
          if (parsed.state_ == lavik::RespParseState::kNeedMoreData) continue;
          if (parsed.state_ != lavik::RespParseState::kOk ||
              (flow_mode_ == "CONTINUE" && (parsed.command_.args_.size() < 6 ||
                                            parsed.command_.args_[4] != "1" ||
                                            parsed.command_.args_[5] != "0"))) {
            error_.store(EPROTO, std::memory_order_release);
            return;
          }
          flows_.fetch_add(1, std::memory_order_acq_rel);
          std::string response = "+LVFLOW 1 0 " + flow_mode_ + " ACKRANGE\r\n";
          if (flow_mode_ == "CONTINUE") response += cursor_frame;
          const ssize_t sent = ::send(connection, response.data(),
                                      response.size(), MSG_NOSIGNAL);
          if (sent != static_cast<ssize_t>(response.size())) {
            error_.store(errno == 0 ? EIO : errno, std::memory_order_release);
            return;
          }
          if (flow_mode_ == "CONTINUE") {
            sent_continue_.store(true, std::memory_order_release);
          }
          replied = true;
          request.erase(0, parsed.consumed_);
        } else if (!control && replied && flow_mode_ == "CONTINUE" &&
                   request.size() >= cursor_ack.size()) {
          if (!request.starts_with(cursor_ack)) {
            error_.store(EPROTO, std::memory_order_release);
            return;
          }
          cursor_acknowledged_.store(true, std::memory_order_release);
        }
      }
      if (control && replied && !online_sent &&
          cursor_acknowledged_.load(std::memory_order_acquire)) {
        constexpr std::string_view online = "+LVONLINE\r\n";
        if (::send(connection, online.data(), online.size(), MSG_NOSIGNAL) !=
            static_cast<ssize_t>(online.size())) {
          error_.store(errno == 0 ? EIO : errno, std::memory_order_release);
          return;
        }
        online_sent = true;
      }
      if (!control && replied && !command_sent &&
          command_ready_.load(std::memory_order_acquire)) {
        if (::send(connection, command_frame_.data(), command_frame_.size(),
                   MSG_NOSIGNAL) !=
            static_cast<ssize_t>(command_frame_.size())) {
          error_.store(errno == 0 ? EIO : errno, std::memory_order_release);
          return;
        }
        command_sent = true;
      }
      if (!control || replied || !export_ready_) continue;
      if (request.find("LVPARENT") != std::string::npos) {
        saw_follow_scope_.store(true, std::memory_order_release);
        const std::string response = "-LVPARENTFULL " + source_node_id_ + " " +
                                     source_boot_id_ + " " +
                                     source_history_id_ + "\r\n";
        if (::send(connection, response.data(), response.size(),
                   MSG_NOSIGNAL) != static_cast<ssize_t>(response.size())) {
          error_.store(errno == 0 ? EIO : errno, std::memory_order_release);
        }
        replied = true;
        continue;
      }
      constexpr std::string_view kFollow = "$6\r\nFOLLOW\r\n";
      if (request.find(kFollow) == std::string::npos) continue;
      saw_follow_scope_.store(true, std::memory_order_release);
      if (request.find(RespBulk(group_token_)) != std::string::npos &&
          request.find(RespBulk(source_history_id_)) != std::string::npos) {
        saw_resume_proof_.store(true, std::memory_order_release);
      }
      if (full_busy_.load()) {
        const std::string response = "-LVFULLBUSY 0 " + source_node_id_ + " " +
                                     group_token_ + " " + source_boot_id_ +
                                     " " + source_history_id_ + " 1 ?\r\n";
        if (::send(connection, response.data(), response.size(),
                   MSG_NOSIGNAL) != static_cast<ssize_t>(response.size())) {
          error_.store(errno == 0 ? EIO : errno);
          return;
        }
        busy_replies_.fetch_add(1);
        replied = true;
        continue;
      }
      const std::string response = "+LVFULLRESYNC 1 " + source_node_id_ + " " +
                                   group_token_ + " " + source_boot_id_ + " " +
                                   source_history_id_ + " 1 " +
                                   std::string(40, 'f') + "\r\n";
      const ssize_t sent =
          ::send(connection, response.data(), response.size(), MSG_NOSIGNAL);
      if (sent != static_cast<ssize_t>(response.size())) {
        error_.store(errno == 0 ? EIO : errno, std::memory_order_release);
        return;
      }
      replied = true;
    }
  }

  int listener_ = -1;
  std::uint16_t port_ = 0;
  std::string source_node_id_;
  std::string source_boot_id_;
  std::string source_history_id_;
  std::string group_token_;
  bool export_ready_ = false;
  std::atomic<bool> full_busy_{false};
  std::atomic<unsigned> busy_replies_{0};
  std::string flow_mode_;
  std::string command_frame_;
  std::atomic<bool> command_ready_{false};
  std::jthread thread_;
  std::vector<std::jthread> handlers_;
  std::mutex connections_mutex_;
  std::vector<int> connections_;
  std::atomic<unsigned> controls_{0};
  std::atomic<unsigned> flows_{0};
  std::atomic<unsigned> closed_{0};
  std::atomic<bool> saw_follow_scope_{false};
  std::atomic<bool> saw_resume_proof_{false};
  std::atomic<bool> sent_continue_{false};
  std::atomic<bool> cursor_acknowledged_{false};
  std::atomic<int> error_{0};
};

lavik::RebuildDirective TargetDirective(
    const lavik::ClusterPopulationStatus& target,
    const lavik::PopulationManifest& manifest) {
  return lavik::RebuildDirective{
      .identity_ =
          {
              .group_id_ = std::string(40, 'd'),
              .assignment_id_ = "assignment-a",
              .term_ = 7,
              .directive_revision_ = 1,
              .authority_id_ = "authority-a",
              .source_node_id_ = std::string(40, 'a'),
              .source_assignment_id_ = "source-assignment-a",
              .source_boot_id_ = std::string(40, 'b'),
              .source_history_id_ = std::string(40, 'c'),
              .target_node_id_ = target.local_node_id_,
              .target_boot_id_ = target.local_boot_id_,
              .operation_id_ = "operation-a",
              .directive_id_ = "directive-a",
              .attempt_id_ = "attempt-1",
              .manifest_revision_ = 1,
              .manifest_id_ = manifest.id(),
              .partition_replication_epoch_ = kPartitionReplicationEpoch,
          },
      .flow_count_ = 1,
      .safe_source_active_ = true,
  };
}

bycorf::Task<absl::Status> WaitForPeerCount(bycorf::Worker& worker,
                                            const StallingNativeSource& source,
                                            bool closed, unsigned expected,
                                            std::string_view description) {
  const auto count = [&] {
    return closed ? source.closed() : source.accepted();
  };
  const auto deadline = std::chrono::steady_clock::now() + 5s;
  while (count() < expected && std::chrono::steady_clock::now() < deadline) {
    absl::Status waited = co_await bycorf::SleepFor(worker, 1ms);
    if (!waited.ok()) co_return waited;
  }
  if (count() < expected) {
    co_return absl::DeadlineExceededError(std::string(description));
  }
  co_return absl::OkStatus();
}

class ReplicationManagerService final : public bycorf::Service {
 public:
  ReplicationManagerService(lavik::storage::StorageEngine* storage,
                            lavik::ReplicationManager* replication,
                            StallingNativeSource* source,
                            std::string expected_node_id)
      : storage_(storage),
        replication_(replication),
        source_(source),
        expected_node_id_(std::move(expected_node_id)) {}

  void Prepare(unsigned thread_count) override {
    if (thread_count != 1) {
      result_ = TestFailure("replication manager test requires one worker");
    }
  }

  bycorf::Task<absl::Status> Run(bycorf::Worker& worker,
                                 bycorf::ServiceContext) override {
    lavik::BindMemoryAccountingShard(worker.id());
    lavik::tx::TxRuntime::Get()->shard(worker.id()).Bind(worker);
    if (result_.ok()) result_ = co_await storage_->InitializeWorker(worker);
    if (result_.ok()) {
      replication_->StorageReady(worker);
      result_ = co_await Exercise(worker);
    }
    worker.RequestStop();
    co_return result_;
  }

  void Stop() noexcept override {}

  const absl::Status& result() const noexcept { return result_; }

 private:
  bycorf::Task<absl::Status> Exercise(bycorf::Worker& worker) {
    if (source_->port() == 0 || source_->error() != 0) {
      co_return TestFailure("stalling native source failed to start");
    }

    const lavik::ClusterPopulationStatus initial =
        co_await CheckedPopulation(*replication_);
    if (initial.local_node_id_ != expected_node_id_ ||
        !IsCanonicalReplicationId(initial.local_boot_id_) ||
        initial.state_ != lavik::ReplicationGroupState::kNotReady ||
        initial.ready_token_.has_value()) {
      co_return TestFailure(
          "cluster population did not use the configured node identity");
    }
    if (const absl::Status query = co_await CheckLightweightQueries(
            *replication_, std::nullopt, "cluster startup");
        !query.ok()) {
      co_return query;
    }
    absl::Status startup_wait = co_await bycorf::SleepFor(worker, 50ms);
    if (!startup_wait.ok()) co_return startup_wait;
    if (source_->accepted() != 0) {
      co_return TestFailure(
          "Meta-managed manager used an external initial upstream");
    }

    auto manifest = lavik::PopulationManifest::Create({{42, 9}, {16'383, 11}});
    if (!manifest.ok()) co_return manifest.status();
    lavik::RebuildDirective directive = TargetDirective(initial, *manifest);
    const lavik::ReplicaOfConfig upstream{"127.0.0.1", source_->port()};

    lavik::RebuildDirective wrong_boot = directive;
    wrong_boot.identity_.target_boot_id_ = std::string(40, 'd');
    absl::Status applied = co_await replication_->ApplyClusterRebuildDirective(
        upstream, wrong_boot, *manifest);
    if (applied.code() != absl::StatusCode::kFailedPrecondition) {
      co_return TestFailure("cluster rebuild accepted the wrong target boot");
    }

    auto other_manifest = lavik::PopulationManifest::Create({{7, 1}});
    if (!other_manifest.ok()) co_return other_manifest.status();
    applied = co_await replication_->ApplyClusterRebuildDirective(
        upstream, directive, *other_manifest);
    if (applied.code() != absl::StatusCode::kFailedPrecondition) {
      co_return TestFailure("cluster rebuild accepted a mismatched manifest");
    }

    applied = co_await replication_->ApplyClusterRebuildDirective(
        lavik::ReplicaOfConfig{}, directive, *manifest);
    if (applied.code() != absl::StatusCode::kInvalidArgument) {
      co_return TestFailure(
          "cluster rebuild accepted an empty source endpoint");
    }
    const lavik::ClusterPopulationStatus after_invalid =
        co_await CheckedPopulation(*replication_);
    if (after_invalid.state_ != lavik::ReplicationGroupState::kNotReady ||
        after_invalid.ready_token_.has_value()) {
      co_return TestFailure("an invalid directive changed population state");
    }

    const lavik::ReplicationStatus replication_status =
        co_await replication_->Observe();
    if (replication_status.local_node_id_ != expected_node_id_ ||
        replication_status.boot_id_ != initial.local_boot_id_) {
      co_return TestFailure(
          "replication status did not preserve the configured node identity");
    }
    lavik::RebuildDirective source_authorization = directive;
    source_authorization.identity_.source_node_id_ = initial.local_node_id_;
    source_authorization.identity_.source_boot_id_ = initial.local_boot_id_;
    source_authorization.identity_.source_history_id_ =
        replication_status.local_history_id_;
    source_authorization.identity_.target_node_id_ = std::string(40, 'e');
    source_authorization.identity_.target_boot_id_ = std::string(40, 'f');
    absl::Status authorized =
        co_await replication_->AuthorizeClusterRebuildSource(
            std::move(source_authorization));
    if (authorized.code() != absl::StatusCode::kFailedPrecondition) {
      co_return TestFailure(
          "cold cluster node authorized itself as an active primary source");
    }
    absl::Status revoked =
        co_await replication_->RevokeClusterRebuildSourceAuthorizations();
    if (!revoked.ok()) {
      co_return TestFailure(
          "empty cluster source revocation was not idempotent");
    }

    applied = co_await replication_->ApplyClusterRebuildDirective(
        upstream, directive, *manifest);
    if (applied.code() != absl::StatusCode::kFailedPrecondition) {
      co_return TestFailure(
          "rebuild admission was reported as terminal success before the "
          "source identity failure");
    }
    absl::Status peer = co_await WaitForPeerCount(
        worker, *source_, false, 1,
        "native source did not receive the mismatched-group connection");
    if (!peer.ok()) co_return peer;
    peer = co_await WaitForPeerCount(
        worker, *source_, true, 1,
        "target did not reject the mismatched source group");
    if (!peer.ok()) co_return peer;
    if (!source_->saw_directive_identity()) {
      co_return TestFailure(
          "native POPULATION handshake omitted the directive identity");
    }
    if (!source_->saw_source_assignment()) {
      co_return TestFailure(
          "native POPULATION handshake omitted the source assignment");
    }
    if (!source_->saw_population_epoch()) {
      co_return TestFailure(
          "native POPULATION handshake omitted the partition replication "
          "epoch");
    }
    if (!source_->saw_configured_node_identity()) {
      co_return TestFailure(
          "native POPULATION handshake did not use the configured node id");
    }

    lavik::ClusterPopulationStatus after_mismatch;
    const auto mismatch_deadline = std::chrono::steady_clock::now() + 5s;
    do {
      after_mismatch = co_await CheckedPopulation(*replication_);
      if (after_mismatch.state_ == lavik::ReplicationGroupState::kNotReady)
        break;
      absl::Status waited = co_await bycorf::SleepFor(worker, 1ms);
      if (!waited.ok()) co_return waited;
    } while (std::chrono::steady_clock::now() < mismatch_deadline);
    if (after_mismatch.state_ != lavik::ReplicationGroupState::kNotReady ||
        after_mismatch.ready_token_.has_value()) {
      co_return TestFailure(
          "mismatched source group did not retire the rebuild attempt");
    }

    directive.identity_.directive_revision_ = 2;
    directive.identity_.attempt_id_ = "attempt-2";
    auto started = co_await replication_->StartClusterRebuildDirective(
        upstream, directive, *manifest);
    if (!started.ok()) co_return started.status();
    lavik::ClusterRebuildCompletion in_progress = std::move(*started);
    const lavik::ClusterPopulationStatus rebuilding =
        co_await CheckedPopulation(*replication_);
    if (rebuilding.state_ != lavik::ReplicationGroupState::kRebuilding ||
        rebuilding.ready_token_.has_value()) {
      co_return TestFailure("accepted cluster directive was not REBUILDING");
    }
    peer = co_await WaitForPeerCount(
        worker, *source_, false, 2,
        "native source did not receive the replacement rebuild connection");
    if (!peer.ok()) co_return peer;

    if (const absl::Status query = co_await CheckLightweightQueries(
            *replication_, upstream, "native rebuild connected");
        !query.ok()) {
      co_return query;
    }
    auto replay = co_await replication_->StartClusterRebuildDirective(
        upstream, directive, *manifest);
    if (!replay.ok()) {
      co_return TestFailure(
          "exact in-progress directive replay was not idempotent");
    }

    const std::uint16_t conflicting_port =
        source_->port() == std::numeric_limits<std::uint16_t>::max()
            ? static_cast<std::uint16_t>(source_->port() - 1)
            : static_cast<std::uint16_t>(source_->port() + 1);
    auto conflicting = co_await replication_->StartClusterRebuildDirective(
        lavik::ReplicaOfConfig{"127.0.0.1", conflicting_port}, directive,
        *manifest);
    if (conflicting.status().code() != absl::StatusCode::kFailedPrecondition) {
      co_return TestFailure(
          "exact directive replay accepted a conflicting source endpoint");
    }
    if (source_->accepted() != 2 || source_->closed() != 1) {
      co_return TestFailure(
          "conflicting endpoint replay disturbed the accepted session");
    }

    lavik::RebuildDirective replacement = directive;
    replacement.identity_.directive_revision_ = 3;
    replacement.identity_.attempt_id_ = "attempt-3";
    auto replacement_started =
        co_await replication_->StartClusterRebuildDirective(
            upstream, replacement, *manifest);
    if (!replacement_started.ok()) co_return replacement_started.status();
    if ((co_await in_progress.Await()).code() != absl::StatusCode::kCancelled ||
        (co_await replay->Await()).code() != absl::StatusCode::kCancelled) {
      co_return TestFailure(
          "superseded rebuild did not resolve every exact-attempt waiter");
    }

    peer = co_await WaitForPeerCount(
        worker, *source_, true, 2,
        "superseded cluster rebuild did not close its old control socket");
    if (!peer.ok()) co_return peer;
    peer = co_await WaitForPeerCount(
        worker, *source_, false, 3,
        "replacement cluster rebuild did not open a new control connection");
    if (!peer.ok()) co_return peer;
    if (source_->error() != 0) {
      co_return TestFailure("stalling native source encountered an I/O error");
    }

    const lavik::ClusterPopulationStatus replaced =
        co_await CheckedPopulation(*replication_);
    if (replaced.state_ != lavik::ReplicationGroupState::kRebuilding ||
        replaced.ready_token_.has_value()) {
      co_return TestFailure(
          "replacement directive did not remain fail-closed while rebuilding");
    }

    auto stale = co_await replication_->StartClusterRebuildDirective(
        upstream, directive, *manifest);
    if (stale.status().code() != absl::StatusCode::kFailedPrecondition) {
      co_return TestFailure("supersession did not reject the stale directive");
    }

    lavik::DesiredClusterPopulation desired{
        .group_id_ = replacement.identity_.group_id_,
        .assignment_id_ = replacement.identity_.assignment_id_,
        .term_ = replacement.identity_.term_,
        .manifest_revision_ = replacement.identity_.manifest_revision_,
        .manifest_id_ = replacement.identity_.manifest_id_,
        .partition_replication_epoch_ =
            replacement.identity_.partition_replication_epoch_,
        .population_transition_expected_ = true,
    };
    absl::Status reconciled =
        co_await replication_->ReconcileClusterPopulation(desired);
    if (!reconciled.ok() || replacement_started->result().has_value()) {
      co_return TestFailure(
          "matching FDS reconciliation retired its live rebuild successor");
    }

    ++desired.partition_replication_epoch_;
    reconciled = co_await replication_->ReconcileClusterPopulation(desired);
    if (!reconciled.ok() || (co_await replacement_started->Await()).code() !=
                                absl::StatusCode::kCancelled) {
      co_return TestFailure(
          "FDS population epoch change did not retire the stale rebuild");
    }
    if (const absl::Status query = co_await CheckLightweightQueries(
            *replication_, std::nullopt, "population epoch reset");
        !query.ok()) {
      co_return query;
    }

    lavik::RebuildDirective after_reconcile = replacement;
    after_reconcile.identity_.directive_revision_ = 4;
    after_reconcile.identity_.attempt_id_ = "attempt-4";
    after_reconcile.identity_.partition_replication_epoch_ =
        desired.partition_replication_epoch_;
    auto restarted = co_await replication_->StartClusterRebuildDirective(
        upstream, after_reconcile, *manifest);
    if (!restarted.ok()) {
      co_return TestFailure(
          "FDS reconciliation permanently closed rebuild admission");
    }
    if (const absl::Status query = co_await CheckLightweightQueries(
            *replication_, upstream, "rebuild after reset");
        !query.ok()) {
      co_return query;
    }

    desired.population_transition_expected_ = false;
    reconciled = co_await replication_->ReconcileClusterPopulation(desired);
    if (!reconciled.ok() ||
        (co_await restarted->Await()).code() != absl::StatusCode::kCancelled) {
      co_return TestFailure(
          "FDS directive removal did not retire the orphan rebuild");
    }

    lavik::RebuildDirective after_directive_removal = after_reconcile;
    after_directive_removal.identity_.directive_revision_ = 5;
    after_directive_removal.identity_.attempt_id_ = "attempt-5";
    auto after_removal = co_await replication_->StartClusterRebuildDirective(
        upstream, after_directive_removal, *manifest);
    if (!after_removal.ok()) {
      co_return TestFailure(
          "directive removal reconciliation permanently closed admission");
    }
    absl::Status session_cancelled =
        co_await replication_->CancelInProgressClusterPopulation(
            /*preserve_current_follow_attempt=*/false);
    if (!session_cancelled.ok() || (co_await after_removal->Await()).code() !=
                                       absl::StatusCode::kCancelled) {
      co_return TestFailure(
          "control loss did not cancel and retire an in-progress rebuild");
    }
    if (const absl::Status query = co_await CheckLightweightQueries(
            *replication_, std::nullopt, "control session cancellation");
        !query.ok()) {
      co_return query;
    }

    lavik::RebuildDirective at_shutdown = after_directive_removal;
    at_shutdown.identity_.directive_revision_ = 6;
    at_shutdown.identity_.attempt_id_ = "attempt-6";
    const unsigned accepted_before_shutdown = source_->accepted();
    auto shutdown_attempt = co_await replication_->StartClusterRebuildDirective(
        upstream, at_shutdown, *manifest);
    if (!shutdown_attempt.ok()) co_return shutdown_attempt.status();
    peer = co_await WaitForPeerCount(
        worker, *source_, false, accepted_before_shutdown + 1,
        "shutdown test did not enter its outbound control handshake");
    if (!peer.ok()) co_return peer;

    replication_->RequestShutdown();
    absl::Status cancelled = co_await replication_->QuiesceForShutdown();
    if (!cancelled.ok()) co_return cancelled;
    if ((co_await shutdown_attempt->Await()).code() !=
        absl::StatusCode::kCancelled) {
      co_return TestFailure(
          "process shutdown did not cancel the active rebuild completion");
    }
    peer = co_await WaitForPeerCount(
        worker, *source_, true, accepted_before_shutdown + 1,
        "process shutdown did not close the outbound control handshake");
    if (!peer.ok()) co_return peer;

    co_return absl::OkStatus();
  }

  lavik::storage::StorageEngine* storage_ = nullptr;
  lavik::ReplicationManager* replication_ = nullptr;
  StallingNativeSource* source_ = nullptr;
  std::string expected_node_id_;
  absl::Status result_ = absl::OkStatus();
};

enum class TargetAdmissionExpectation {
  kSourceRejected,
  kLeaseRetryLimit,
  kCancelled,
  kAdmittedFull,
};

class TargetLeaseAdmissionRetryService final : public bycorf::Service {
 public:
  TargetLeaseAdmissionRetryService(lavik::storage::StorageEngine* storage,
                                   lavik::ReplicationManager* replication,
                                   StallingNativeSource* source,
                                   unsigned expected_connections,
                                   TargetAdmissionExpectation expectation,
                                   bool full_busy = false,
                                   bool cancel_busy = false,
                                   std::filesystem::path transition_hold = {})
      : storage_(storage),
        replication_(replication),
        source_(source),
        expected_connections_(expected_connections),
        expectation_(expectation),
        full_busy_(full_busy),
        cancel_busy_(cancel_busy),
        transition_hold_(std::move(transition_hold)) {}

  void Prepare(unsigned thread_count) override {
    if (thread_count != 1) {
      result_ = TestFailure("target lease retry test requires one worker");
    }
  }

  bycorf::Task<absl::Status> Run(bycorf::Worker& worker,
                                 bycorf::ServiceContext) override {
    lavik::BindMemoryAccountingShard(worker.id());
    lavik::tx::TxRuntime::Get()->shard(worker.id()).Bind(worker);
    if (result_.ok()) result_ = co_await storage_->InitializeWorker(worker);
    if (result_.ok()) {
      replication_->StorageReady(worker);
      result_ = co_await Exercise(worker);
    }
    if (!transition_hold_.empty()) {
      std::filesystem::remove(transition_hold_);
      std::filesystem::remove(transition_hold_.string() + ".cancel");
    }
    replication_->RequestShutdown();
    while (tasks_running_ != 0) {
      (co_await bycorf::SleepFor(worker, 1ms)).IgnoreError();
    }
    const absl::Status quiesced = co_await replication_->QuiesceForShutdown();
    if (result_.ok() && !quiesced.ok()) result_ = quiesced;
    worker.RequestStop();
    co_return result_;
  }

  void Stop() noexcept override {}
  const absl::Status& result() const noexcept { return result_; }

 private:
  bycorf::Task<absl::Status> StartReplacement(
      lavik::ReplicaOfConfig upstream, lavik::RebuildDirective directive,
      lavik::PopulationManifest manifest) {
    replacement_.emplace(co_await replication_->StartClusterRebuildDirective(
        std::move(upstream), std::move(directive), std::move(manifest)));
    --tasks_running_;
    co_return absl::OkStatus();
  }
  bycorf::Task<absl::Status> FenceReplacement() {
    fence_.emplace(
        co_await replication_->CancelInProgressClusterPopulation(false));
    --tasks_running_;
    co_return absl::OkStatus();
  }
  bycorf::Task<absl::Status> Exercise(bycorf::Worker& worker) {
    if (source_->port() == 0 || source_->error() != 0) {
      co_return TestFailure("scripted native source failed to start");
    }
    const lavik::ClusterPopulationStatus initial =
        co_await CheckedPopulation(*replication_);
    auto manifest = lavik::PopulationManifest::Create({{42, 9}, {16'383, 11}});
    if (!manifest.ok()) co_return manifest.status();
    lavik::RebuildDirective directive = TargetDirective(initial, *manifest);
    std::optional<lavik::ReadyToken> previous_ready;
    std::uint64_t previous_serving_generation = 0;
    if (full_busy_) {
      auto seed = directive.identity_;
      seed.source_node_id_.clear();
      seed.source_assignment_id_.clear();
      seed.source_boot_id_.clear();
      seed.source_history_id_.clear();
      seed.target_history_id_ =
          (co_await replication_->ObserveIdentity()).local_history_id_;
      seed.operation_id_ = "seed-operation";
      seed.attempt_id_ = "seed-attempt";
      auto initialized =
          co_await replication_->StartEmptyPopulationInitialization(seed,
                                                                    *manifest);
      if (!initialized.ok()) co_return initialized.status();
      const auto ready = co_await initialized->Await();
      if (!ready.ok()) co_return ready;
      previous_ready = (co_await CheckedPopulation(*replication_)).ready_token_;
      ++directive.identity_.directive_revision_;
    }
    const lavik::ReplicaOfConfig upstream{"127.0.0.1", source_->port()};
    const auto started_at = std::chrono::steady_clock::now();
    auto started = co_await replication_->StartClusterRebuildDirective(
        upstream, directive, *manifest);
    if (!started.ok()) co_return started.status();
    if (full_busy_) {
      // Starting also changes the seed's master role to replica. Capture after
      // that role boundary; busy retries must preserve this complete root.
      previous_serving_generation = replication_->CaptureServingGeneration();
      if (previous_serving_generation == 0)
        co_return TestFailure("pending rebuild closed the retained population");
      auto reached = co_await WaitForPeerCount(
          worker, *source_, false, 2, "explicit FULL busy was not retried");
      if (!reached.ok()) co_return reached;
      const auto waiting = co_await CheckedPopulation(*replication_);
      if (!waiting.ready_token_.has_value() ||
          waiting.ready_token_->identity() != previous_ready->identity() ||
          storage_->ReplicaRecoveryFenced() || started->result().has_value() ||
          !replication_->ServingGenerationMatches(
              previous_serving_generation)) {
        co_return TestFailure(
            "explicit busy withdrew trusted evidence or completed early");
      }
      auto replay = co_await replication_->StartClusterRebuildDirective(
          upstream, directive, *manifest);
      if (!replay.ok() || replay->result().has_value())
        co_return TestFailure(
            "exact busy directive replay did not retain its attempt");
      if (expectation_ == TargetAdmissionExpectation::kAdmittedFull) {
        // A valid source hello admits destructive replacement, while the peer
        // holds data flows. Client tokens must already be fenced at this cut.
        const auto deadline = std::chrono::steady_clock::now() + 5s;
        while (!storage_->ReplicaRecoveryFenced() &&
               !started->result().has_value() &&
               std::chrono::steady_clock::now() < deadline) {
          auto waited = co_await bycorf::SleepFor(worker, 1ms);
          if (!waited.ok()) co_return waited;
        }
        const auto admitted = co_await CheckedPopulation(*replication_);
        if (!storage_->ReplicaRecoveryFenced() ||
            admitted.state_ != lavik::ReplicationGroupState::kRebuilding ||
            admitted.ready_token_.has_value() || started->result().has_value())
          co_return TestFailure("source acceptance did not admit FULL");
        if (replication_->CaptureServingGeneration() != 0 ||
            replication_->ServingGenerationMatches(previous_serving_generation))
          co_return TestFailure(
              "admitted FULL retained the previous client serving token");
        co_return absl::OkStatus();
      }
      if (cancel_busy_) {
        if (transition_hold_.empty()) {
          const auto cancelled =
              co_await replication_->CancelInProgressClusterPopulation(false);
          if (!cancelled.ok()) co_return cancelled;
        } else {
          // Hold a superseding start across its teardown suspension. A second
          // start must be excluded, and a strong fence must join publication.
          {
            std::ofstream hold(transition_hold_);
          }
          auto replacement = directive;
          ++replacement.identity_.directive_revision_;
          replacement.identity_.attempt_id_ = "replacement-attempt";
          ++tasks_running_;
          worker.Spawn(StartReplacement(upstream, replacement, *manifest));
          const auto deadline = std::chrono::steady_clock::now() + 5s;
          while (!std::filesystem::exists(transition_hold_.string() + ".ack")) {
            if (std::chrono::steady_clock::now() >= deadline)
              co_return TestFailure("replacement did not reach start barrier");
            (co_await bycorf::SleepFor(worker, 1ms)).IgnoreError();
          }
          auto newer = replacement;
          ++newer.identity_.directive_revision_;
          newer.identity_.attempt_id_ = "overlapping-attempt";
          auto overlap = co_await replication_->StartClusterRebuildDirective(
              upstream, newer, *manifest);
          if (overlap.ok())
            co_return TestFailure("concurrent rebuild starts overlapped");
          ++tasks_running_;
          worker.Spawn(FenceReplacement());
          (co_await bycorf::SleepFor(worker, 20ms)).IgnoreError();
          if (fence_.has_value())
            co_return TestFailure("strong fence escaped unpublished rebuild");
          std::filesystem::remove(transition_hold_);
          while (tasks_running_ != 0) {
            (co_await bycorf::SleepFor(worker, 1ms)).IgnoreError();
          }
          if (!replacement_->ok()) co_return replacement_->status();
          if (!fence_->ok()) co_return *fence_;
          if ((co_await (**replacement_).Await()).code() !=
              absl::StatusCode::kCancelled)
            co_return TestFailure("strong fence left replacement alive");
          auto stale = co_await replication_->StartClusterRebuildDirective(
              upstream, replacement, *manifest);
          if (stale.ok())
            co_return TestFailure("fenced replacement was resurrected");

          // Reverse the interleaving: cancellation owns the old coordinator
          // while a newer start tries to publish. It must reject, not revive
          // the coordinator that the fence is still joining.
          const auto before = source_->accepted();
          auto pending = co_await replication_->StartClusterRebuildDirective(
              upstream, newer, *manifest);
          if (!pending.ok()) co_return pending.status();
          auto reached = co_await WaitForPeerCount(
              worker, *source_, false, before + 1, "replacement did not dial");
          if (!reached.ok()) co_return reached;
          {
            std::ofstream hold(transition_hold_.string() + ".cancel");
          }
          fence_.reset();
          ++tasks_running_;
          worker.Spawn(FenceReplacement());
          const auto cancel_deadline = std::chrono::steady_clock::now() + 5s;
          while (!std::filesystem::exists(transition_hold_.string() +
                                          ".cancel.ack")) {
            if (std::chrono::steady_clock::now() >= cancel_deadline)
              co_return TestFailure("fence did not reach cancellation barrier");
            (co_await bycorf::SleepFor(worker, 1ms)).IgnoreError();
          }
          ++newer.identity_.directive_revision_;
          newer.identity_.attempt_id_ = "start-during-fence";
          auto raced = co_await replication_->StartClusterRebuildDirective(
              upstream, newer, *manifest);
          if (raced.ok())
            co_return TestFailure(
                "start entered cancellation-owned transition");
          std::filesystem::remove(transition_hold_.string() + ".cancel");
          while (tasks_running_ != 0) {
            (co_await bycorf::SleepFor(worker, 1ms)).IgnoreError();
          }
          if (!fence_->ok()) co_return *fence_;
          if ((co_await pending->Await()).code() !=
              absl::StatusCode::kCancelled)
            co_return TestFailure("reverse fence left pending request alive");
        }
      }
    }
    const absl::Status terminal = co_await started->Await();
    const auto elapsed = std::chrono::steady_clock::now() - started_at;
    absl::StatusCode expected_terminal = absl::StatusCode::kUnknown;
    switch (expectation_) {
      case TargetAdmissionExpectation::kSourceRejected:
        expected_terminal = absl::StatusCode::kFailedPrecondition;
        break;
      case TargetAdmissionExpectation::kLeaseRetryLimit:
        expected_terminal = absl::StatusCode::kUnavailable;
        break;
      case TargetAdmissionExpectation::kCancelled:
        expected_terminal = absl::StatusCode::kCancelled;
        break;
      case TargetAdmissionExpectation::kAdmittedFull:
        co_return TestFailure(
            "FULL admission expectation reached a terminal result");
    }
    if (terminal.code() != expected_terminal) {
      co_return TestFailure(absl::StrCat("target lease retry returned ",
                                         terminal, " instead of status code ",
                                         static_cast<int>(expected_terminal)));
    }
    absl::Status reached = co_await WaitForPeerCount(
        worker, *source_, false, expected_connections_,
        "target did not perform the expected bounded lease retries");
    if (!reached.ok()) co_return reached;
    const auto minimum = std::chrono::milliseconds((full_busy_ ? 80 : 800) *
                                                   (expected_connections_ - 1));
    if (elapsed < minimum) {
      co_return TestFailure("lease admission retries did not use fixed delay");
    }
    const unsigned accepted_at_terminal = source_->accepted();
    absl::Status waited = co_await bycorf::SleepFor(worker, 1200ms);
    if (!waited.ok()) co_return waited;
    if (source_->accepted() != accepted_at_terminal) {
      co_return TestFailure(
          "terminal non-lease/protocol failure started another retry");
    }
    const lavik::ClusterPopulationStatus population =
        co_await CheckedPopulation(*replication_);
    if (full_busy_) {
      if (!population.ready_token_.has_value() ||
          population.ready_token_->identity() != previous_ready->identity() ||
          storage_->ReplicaRecoveryFenced() ||
          !replication_->ServingGenerationMatches(previous_serving_generation))
        co_return TestFailure(
            "pre-admission failure retired the previous Ready root");
      auto stale = co_await replication_->StartClusterRebuildDirective(
          upstream, directive, *manifest);
      if (stale.ok())
        co_return TestFailure("retired admission attempt was resurrected");
    } else if (population.state_ != lavik::ReplicationGroupState::kNotReady ||
               population.ready_token_.has_value()) {
      co_return TestFailure("terminal retry outcome retained a rebuild proof");
    }
    co_return absl::OkStatus();
  }

  lavik::storage::StorageEngine* storage_ = nullptr;
  lavik::ReplicationManager* replication_ = nullptr;
  StallingNativeSource* source_ = nullptr;
  unsigned expected_connections_ = 0;
  TargetAdmissionExpectation expectation_;
  std::filesystem::path transition_hold_;
  unsigned tasks_running_ = 0;
  std::optional<absl::StatusOr<lavik::ClusterRebuildCompletion>> replacement_;
  std::optional<absl::Status> fence_;
  bool full_busy_ = false;
  bool cancel_busy_ = false;
  absl::Status result_ = absl::OkStatus();
};

enum class EmptyPopulationExpectation {
  kReady,
  kRecoverableFailure,
  kFailedStopped,
};

class EmptyPopulationService final : public bycorf::Service {
 public:
  EmptyPopulationService(lavik::storage::StorageEngine* storage,
                         lavik::ReplicationManager* replication,
                         EmptyPopulationExpectation expectation =
                             EmptyPopulationExpectation::kReady)
      : storage_(storage),
        replication_(replication),
        expectation_(expectation) {}

  void Prepare(unsigned thread_count) override {
    if (thread_count != 1) {
      result_ = TestFailure("empty population test requires one worker");
    }
  }

  bycorf::Task<absl::Status> Run(bycorf::Worker& worker,
                                 bycorf::ServiceContext) override {
    lavik::BindMemoryAccountingShard(worker.id());
    lavik::tx::TxRuntime::Get()->shard(worker.id()).Bind(worker);
    if (result_.ok()) result_ = co_await storage_->InitializeWorker(worker);
    if (result_.ok()) {
      replication_->StorageReady(worker);
      result_ = co_await storage_->CompleteStorageStartup();
      if (result_.ok()) result_ = co_await Exercise();
    }
    worker.RequestStop();
    co_return result_;
  }

  void Stop() noexcept override {}

  const absl::Status& result() const noexcept { return result_; }

 private:
  bycorf::Task<absl::Status> Exercise() {
    const lavik::ReplicationIdentity local =
        co_await replication_->ObserveIdentity();
    const lavik::ClusterPopulationStatus cold =
        co_await CheckedPopulation(*replication_);
    if (cold.state_ != lavik::ReplicationGroupState::kNotReady ||
        cold.ready_token_.has_value() || !replication_->is_loading() ||
        !replication_->reject_writes()) {
      co_return TestFailure(
          "Meta-managed Data did not start fenced before initialization");
    }

    std::vector<lavik::PopulationManifestEntry> entries;
    entries.reserve(lavik::kReplicationPartitionCount);
    for (std::uint32_t partition = 0;
         partition < lavik::kReplicationPartitionCount; ++partition) {
      entries.push_back({partition, 1});
    }
    auto manifest = lavik::PopulationManifest::Create(std::move(entries));
    if (!manifest.ok()) co_return manifest.status();

    lavik::RebuildIdentity identity{
        .group_id_ = "group-1",
        .assignment_id_ = "assignment-a",
        .term_ = 1,
        .directive_revision_ = 1,
        .authority_id_ = "authority-1",
        .target_node_id_ = local.local_node_id_,
        .target_boot_id_ = local.boot_id_,
        .target_history_id_ = local.local_history_id_,
        .operation_id_ = "operation-a",
        .directive_id_ = "directive-a",
        .attempt_id_ = "attempt-a",
        .manifest_revision_ = 1,
        .manifest_id_ = manifest->id(),
        .partition_replication_epoch_ = 1,
    };
    for (const lavik::RebuildIdentity& stale : {
             [&] {
               auto value = identity;
               value.target_boot_id_ = std::string(40, 'f');
               return value;
             }(),
             [&] {
               auto value = identity;
               value.target_history_id_ = std::string(40, 'e');
               return value;
             }(),
         }) {
      auto rejected = co_await replication_->StartEmptyPopulationInitialization(
          stale, *manifest);
      if (rejected.ok() ||
          rejected.status().code() != absl::StatusCode::kFailedPrecondition) {
        co_return TestFailure(
            "empty population accepted stale boot or history identity");
      }
    }
    auto started = co_await replication_->StartEmptyPopulationInitialization(
        identity, *manifest);
    if (!started.ok()) co_return started.status();
    std::optional<lavik::ClusterRebuildCompletion> in_progress_replay;
    if (expectation_ == EmptyPopulationExpectation::kReady) {
      auto replay = co_await replication_->StartEmptyPopulationInitialization(
          identity, *manifest);
      if (!replay.ok()) co_return replay.status();
      in_progress_replay = std::move(*replay);
    }
    const absl::Status completed = co_await started->Await();
    if (expectation_ != EmptyPopulationExpectation::kReady) {
      if (completed.ok()) {
        co_return TestFailure(
            "injected empty-population failure unexpectedly completed");
      }
      const lavik::ClusterPopulationStatus failed =
          co_await CheckedPopulation(*replication_);
      const lavik::ReplicationStatus observed =
          co_await replication_->Observe();
      const bool expect_fail_stop =
          expectation_ == EmptyPopulationExpectation::kFailedStopped;
      const lavik::ReplicationGroupState expected_state =
          expect_fail_stop ? lavik::ReplicationGroupState::kFailedStopped
                           : lavik::ReplicationGroupState::kNotReady;
      if (failed.state_ != expected_state || failed.ready_token_.has_value() ||
          observed.failed_stopped_ != expect_fail_stop ||
          (expect_fail_stop && (failed.failure_reason_.empty() ||
                                observed.failure_reason_.empty() ||
                                !storage_->ReplicaRecoveryFenced())) ||
          !replication_->is_loading() || !replication_->reject_writes()) {
        co_return TestFailure(
            "failed empty population did not retain its serving fence");
      }
      if (storage_->TombRaiderStats().eligible_) {
        co_return TestFailure(
            "failed destructive initialization reopened Tomb Raider");
      }
      auto retry = co_await replication_->StartEmptyPopulationInitialization(
          identity, *manifest);
      if (retry.ok() ||
          retry.status().code() != absl::StatusCode::kFailedPrecondition) {
        co_return TestFailure(
            "failed-stopped empty population accepted an exact retry");
      }
      co_return absl::OkStatus();
    }

    if (!completed.ok()) {
      co_return completed;
    }
    if (!in_progress_replay.has_value()) {
      co_return TestFailure("empty population replay lost the original result");
    }
    // GCC 13 ICEs if these suspension results remain inside the surrounding
    // compound conditions after the worker-owner regression enlarged this TU.
    const absl::Status in_progress_result =
        co_await in_progress_replay->Await();
    if (in_progress_result != completed)
      co_return TestFailure("empty population replay lost the original result");

    const lavik::ClusterPopulationStatus ready =
        co_await CheckedPopulation(*replication_);
    if (ready.state_ != lavik::ReplicationGroupState::kReady ||
        !ready.ready_token_.has_value() ||
        ready.ready_token_->identity() != identity ||
        !ready.ready_token_->cut_vector().empty() ||
        replication_->is_loading() || replication_->reject_writes()) {
      co_return TestFailure(
          "empty population did not publish the source-less ReadyToken");
    }

    if (!storage_->TombRaiderStats().enabled_ ||
        !storage_->TombRaiderStats().eligible_) {
      co_return TestFailure(
          "complete managed population did not permit Tomb Raider without a "
          "lease");
    }

    // Ready is only a population fact. Before NodeControl installs a finite
    // write lease, an expired read must not acquire background mutation
    // authority. Queueing the same key after a finite grant proves the test is
    // observing expiration admission rather than a dormant worker.
    constexpr std::string_view kLeaseProbeKey = "empty-lease-probe-{foo}";
    absl::Status configured = storage_->ConfigureActiveExpiration(
        lavik::storage::ActiveExpirationConfigKey::kIntervalMs, 1);
    if (!configured.ok()) co_return configured;
    configured = storage_->ConfigureActiveExpiration(
        lavik::storage::ActiveExpirationConfigKey::kDeletesPerCycle, 1);
    if (!configured.ok()) co_return configured;
    auto lease_probe =
        co_await storage_->Set(0, kLeaseProbeKey, "expired",
                               lavik::storage::SetOptions{.expire_at_ms_ = 1});
    if (!lease_probe.ok()) co_return lease_probe.status();
    auto absent = co_await storage_->Get(0, kLeaseProbeKey);
    if (absent.ok() || absent.status().code() != absl::StatusCode::kNotFound) {
      co_return TestFailure("expiration lease probe was not logically absent");
    }
    absl::Status waited = co_await bycorf::SleepFor(
        *bycorf::ThisWorker().self_, std::chrono::milliseconds(50));
    if (!waited.ok()) co_return waited;
    if (storage_->LocalSize(0) != 1) {
      co_return TestFailure(
          "empty population installed expiration authority without a lease");
    }
    absl::Status expiration =
        co_await replication_->EnableClusterExpirationAuthorityUntil(
            std::chrono::nanoseconds::max() - std::chrono::nanoseconds(1));
    if (!expiration.ok()) co_return expiration;
    absent = co_await storage_->Get(0, kLeaseProbeKey);
    if (absent.ok() || absent.status().code() != absl::StatusCode::kNotFound) {
      co_return TestFailure("finite expiration lease revived an expired key");
    }
    for (std::size_t attempt = 0; attempt < 1000 && storage_->LocalSize(0) != 0;
         ++attempt) {
      waited = co_await bycorf::SleepFor(*bycorf::ThisWorker().self_,
                                         std::chrono::milliseconds(1));
      if (!waited.ok()) co_return waited;
    }
    expiration = co_await replication_->RevokeClusterExpirationAuthority();
    if (!expiration.ok()) co_return expiration;
    if (!storage_->TombRaiderStats().eligible_) {
      co_return TestFailure("lease revocation disabled local Tomb Raider");
    }
    if (storage_->LocalSize(0) != 0) {
      co_return TestFailure(
          "finite expiration lease did not admit queued cleanup");
    }

    // A completed replay must reuse the original result, not start another
    // destructive reset. Keep post-initialization data and its DB epoch as
    // observable evidence that neither replay nor a rejected mismatch resets.
    constexpr std::string_view kReplayKey = "after-empty-initialization";
    constexpr std::string_view kReplayValue = "must-survive-replay";
    auto written = co_await storage_->Set(0, kReplayKey, kReplayValue);
    if (!written.ok()) co_return written.status();
    const std::uint64_t db_epoch = storage_->DbEpoch(0);
    auto lookup = replication_->FindCompletedClusterPopulation(
        lavik::RebuildDirective{.identity_ = identity});
    if (!lookup.has_value() ||
        lookup->result() != std::optional<absl::Status>(completed)) {
      co_return TestFailure("non-mutating replay lookup lost completed result");
    }
    auto replay = co_await replication_->StartEmptyPopulationInitialization(
        identity, *manifest);
    if (!replay.ok()) co_return replay.status();
    const absl::Status replay_result = co_await replay->Await();
    if (replay->result() != std::optional<absl::Status>(completed) ||
        replay_result != completed) {
      co_return TestFailure(
          "completed empty population did not replay its result");
    }

    for (auto field : {&lavik::RebuildIdentity::group_id_,
                       &lavik::RebuildIdentity::assignment_id_,
                       &lavik::RebuildIdentity::target_node_id_,
                       &lavik::RebuildIdentity::target_boot_id_,
                       &lavik::RebuildIdentity::target_history_id_,
                       &lavik::RebuildIdentity::operation_id_,
                       &lavik::RebuildIdentity::directive_id_,
                       &lavik::RebuildIdentity::attempt_id_}) {
      auto mismatched = identity;
      mismatched.*field += "-other";
      if (replication_
              ->FindCompletedClusterPopulation(
                  lavik::RebuildDirective{.identity_ = mismatched})
              .has_value()) {
        co_return TestFailure("completed lookup accepted mismatched identity");
      }
      auto rejected = co_await replication_->StartEmptyPopulationInitialization(
          mismatched, *manifest);
      if (rejected.ok() ||
          rejected.status().code() != absl::StatusCode::kFailedPrecondition) {
        co_return TestFailure(
            "empty population replay accepted another identity");
      }
    }
    auto different_manifest = lavik::PopulationManifest::Create({{0, 2}});
    if (!different_manifest.ok()) co_return different_manifest.status();
    auto wrong_manifest =
        co_await replication_->StartEmptyPopulationInitialization(
            identity, *different_manifest);
    if (wrong_manifest.ok() || wrong_manifest.status().code() !=
                                   absl::StatusCode::kFailedPrecondition) {
      co_return TestFailure(
          "empty population replay accepted another manifest");
    }

    lavik::DesiredClusterPopulation desired{
        .group_id_ = identity.group_id_,
        .assignment_id_ = identity.assignment_id_,
        .term_ = identity.term_,
        .manifest_revision_ = identity.manifest_revision_,
        .manifest_id_ = identity.manifest_id_,
        .partition_replication_epoch_ = identity.partition_replication_epoch_,
        .population_transition_expected_ = false,
    };
    if (absl::Status reconciled =
            co_await replication_->ReconcileClusterPopulation(desired);
        !reconciled.ok()) {
      co_return reconciled;
    }
    const lavik::ClusterPopulationStatus after_removal =
        co_await CheckedPopulation(*replication_);
    if (after_removal.state_ != lavik::ReplicationGroupState::kReady ||
        !after_removal.ready_token_.has_value() ||
        after_removal.ready_token_->identity() != identity) {
      co_return TestFailure(
          "matching FDS without the directive retired the ReadyToken");
    }
    auto retained_replay =
        co_await replication_->StartEmptyPopulationInitialization(identity,
                                                                  *manifest);
    if (!retained_replay.ok()) co_return retained_replay.status();
    if (retained_replay->result() != std::optional<absl::Status>(completed) ||
        storage_->DbEpoch(0) != db_epoch || replication_->is_loading() ||
        replication_->reject_writes()) {
      co_return TestFailure(
          "empty population replay disturbed the ready dataset");
    }
    {
      auto preserved = co_await storage_->Get(0, kReplayKey);
      if (!preserved.ok()) co_return preserved.status();
      const auto bytes = preserved->value_bytes();
      if (std::string_view(reinterpret_cast<const char*>(bytes.data()),
                           bytes.size()) != kReplayValue) {
        co_return TestFailure("empty population replay erased subsequent data");
      }
    }

    // An old completion handle remains historical evidence, not permission to
    // reuse a READY proof after the desired population has changed.
    ++desired.partition_replication_epoch_;
    if (absl::Status reconciled =
            co_await replication_->ReconcileClusterPopulation(desired);
        !reconciled.ok()) {
      co_return reconciled;
    }
    auto invalidated_replay =
        co_await replication_->StartEmptyPopulationInitialization(identity,
                                                                  *manifest);
    if (replication_
            ->FindCompletedClusterPopulation(
                lavik::RebuildDirective{.identity_ = identity})
            .has_value()) {
      co_return TestFailure("completed lookup revived an invalidated proof");
    }
    if (invalidated_replay.ok() || invalidated_replay.status().code() !=
                                       absl::StatusCode::kFailedPrecondition) {
      co_return TestFailure(
          "empty population replay revived an invalidated proof");
    }
    const auto invalidated = co_await CheckedPopulation(*replication_);
    if (invalidated.state_ != lavik::ReplicationGroupState::kNotReady ||
        invalidated.ready_token_.has_value() || !replication_->is_loading() ||
        !replication_->reject_writes()) {
      co_return TestFailure(
          "invalidated empty population lost its serving fence");
    }
    co_return absl::OkStatus();
  }

  lavik::storage::StorageEngine* storage_ = nullptr;
  lavik::ReplicationManager* replication_ = nullptr;
  EmptyPopulationExpectation expectation_ = EmptyPopulationExpectation::kReady;
  absl::Status result_ = absl::OkStatus();
};

class StandaloneIdentityService final : public bycorf::Service {
 public:
  StandaloneIdentityService(lavik::ReplicationManager* first,
                            lavik::ReplicationManager* second)
      : first_(first), second_(second) {}

  void Prepare(unsigned) override {}

  bycorf::Task<absl::Status> Run(bycorf::Worker& worker,
                                 bycorf::ServiceContext) override {
    result_ = co_await CheckLightweightQueries(*first_, std::nullopt,
                                               "standalone primary");
    if (result_.ok()) {
      result_ = co_await CheckLightweightQueries(
          *second_, lavik::ReplicaOfConfig{"127.0.0.1", 1},
          "configured standalone replica");
    }
    if (!result_.ok()) {
      worker.RequestStop();
      co_return result_;
    }
    const lavik::ReplicationStatus first_status = co_await first_->Observe();
    const lavik::ReplicationStatus second_status = co_await second_->Observe();
    const lavik::ClusterPopulationStatus first_population =
        co_await first_->cluster_population_status();
    const lavik::ClusterPopulationStatus second_population =
        co_await second_->cluster_population_status();
    if (!IsCanonicalReplicationId(first_status.local_node_id_) ||
        !IsCanonicalReplicationId(second_status.local_node_id_) ||
        first_status.local_node_id_ == second_status.local_node_id_ ||
        first_population.local_node_id_ != first_status.local_node_id_ ||
        second_population.local_node_id_ != second_status.local_node_id_) {
      result_ = TestFailure(
          "default replication node identities were not unique canonical ids");
      worker.RequestStop();
      co_return result_;
    }

    result_ =
        co_await first_
            ->ClearClusterRebuildSourceAuthorizationsForSessionReplacement();
    if (result_.code() != absl::StatusCode::kFailedPrecondition) {
      result_ = TestFailure(
          "standalone manager accepted cluster session authorization cleanup");
      worker.RequestStop();
      co_return result_;
    }
    result_ = co_await first_->RevokeClusterRebuildSourceAuthorizations();
    if (result_.code() != absl::StatusCode::kFailedPrecondition) {
      result_ =
          TestFailure("standalone manager accepted cluster source revocation");
    } else {
      result_ = absl::OkStatus();
    }
    worker.RequestStop();
    co_return result_;
  }

  void Stop() noexcept override {}

  const absl::Status& result() const noexcept { return result_; }

 private:
  lavik::ReplicationManager* first_ = nullptr;
  lavik::ReplicationManager* second_ = nullptr;
  absl::Status result_ = absl::OkStatus();
};

// No storage recovery is started: accepted rebuilds retain their control
// state without dialing a source or mutating a device. This isolates owner
// routing and snapshot publication from transfer timing and TxRuntime's
// process-global one-worker fixture used by the storage tests above.
class CrossWorkerControlService final : public bycorf::Service {
 public:
  explicit CrossWorkerControlService(lavik::ReplicationManager& replication)
      : replication_(replication) {}

  void Prepare(unsigned) override {}
  void Stop() noexcept override {}

  bycorf::Task<absl::Status> Run(bycorf::Worker& worker,
                                 bycorf::ServiceContext) override {
    if (worker.id() == 1) {
      result_ = co_await Exercise();
      finished_.store(true, std::memory_order_release);
    } else {
      while (!finished_.load(std::memory_order_acquire)) {
        if (stall_requested_.load(std::memory_order_acquire)) {
          owner_stalled_.store(true, std::memory_order_release);
          const auto deadline = std::chrono::steady_clock::now() + 2s;
          while (!release_owner_.load(std::memory_order_acquire) &&
                 std::chrono::steady_clock::now() < deadline)
            std::this_thread::yield();
          owner_stalled_.store(false, std::memory_order_release);
        }
        auto waited = co_await bycorf::SleepFor(worker, 1ms);
        if (!waited.ok()) co_return waited;
      }
    }
    worker.RequestStop();
    co_return absl::OkStatus();
  }

  bool ready_for_shutdown() const { return ready_for_shutdown_.load(); }
  bool finished() const { return finished_.load(); }
  void ShutdownRequested() { shutdown_requested_.store(true); }
  const absl::Status& result() const { return result_; }

 private:
  bycorf::Task<absl::Status> CheckEveryWorker(
      std::optional<lavik::ReplicaOfConfig> expected) {
    for (unsigned owner = 0; owner < 2; ++owner) {
      auto checked = co_await bycorf::SubmitTaskTo(owner, [this, expected] {
        return CheckLightweightQueries(replication_, expected,
                                       "cross-worker control");
      });
      if (!checked.ok()) co_return checked;
    }
    // A remote observation must return to its originating worker; both this
    // loop and subsequent directive admission intentionally run off-owner.
    if (bycorf::ThisWorker().id_ != 1)
      co_return TestFailure("control query migrated its caller");
    co_return absl::OkStatus();
  }

  bycorf::Task<absl::Status> Exercise() {
    auto checked = co_await CheckEveryWorker(std::nullopt);
    if (!checked.ok()) co_return checked;
    const auto initial = co_await CheckedPopulation(replication_);
    auto manifest = lavik::PopulationManifest::Create({{42, 9}});
    if (!manifest.ok()) co_return manifest.status();
    auto directive = TargetDirective(initial, *manifest);
    std::optional<lavik::ClusterRebuildCompletion> previous;
    for (unsigned revision = 1; revision <= 8; ++revision) {
      directive.identity_.directive_revision_ = revision;
      directive.identity_.attempt_id_ = "attempt-" + std::to_string(revision);
      directive.identity_.directive_id_ =
          "directive-" + std::to_string(revision);
      lavik::ReplicaOfConfig upstream{
          "127.0.0.1", static_cast<std::uint16_t>(6400 + revision)};
      auto started = co_await replication_.StartClusterRebuildDirective(
          upstream, directive, *manifest);
      if (!started.ok()) co_return started.status();
      if (previous.has_value() && (!previous->result().has_value() ||
                                   !absl::IsCancelled(*previous->result()))) {
        co_return TestFailure("supersession did not retire the old attempt");
      }
      previous = std::move(*started);
      checked = co_await CheckEveryWorker(upstream);
      if (!checked.ok()) co_return checked;
      const auto population = co_await CheckedPopulation(replication_);
      if (population.state_ != lavik::ReplicationGroupState::kRebuilding ||
          population.ready_token_.has_value()) {
        co_return TestFailure("remote heartbeat observed an incoherent proof");
      }
      const bool completed = co_await bycorf::SubmitTo(0, [this, directive] {
        return replication_.FindCompletedClusterPopulation(directive)
            .has_value();
      });
      if (completed)
        co_return TestFailure("unfinished rebuild replayed as ready");
    }

    stall_requested_.store(true, std::memory_order_release);
    while (!owner_stalled_.load(std::memory_order_acquire)) {
      auto waited = co_await bycorf::SleepFor(*bycorf::ThisWorker().self_, 1ms);
      if (!waited.ok()) co_return waited;
    }
    const auto stable = replication_.ObserveHeartbeat();
    for (unsigned read = 0; read < 1000; ++read) {
      const auto observed = replication_.ObserveHeartbeat();
      if (observed.version_ != stable.version_ ||
          observed.population_.state_ !=
              lavik::ReplicationGroupState::kRebuilding)
        co_return TestFailure(
            "heartbeat snapshot changed while owner was stalled");
    }
    const bool owner_still_stalled =
        owner_stalled_.load(std::memory_order_acquire);
    release_owner_.store(true, std::memory_order_release);
    if (!owner_still_stalled)
      co_return TestFailure("heartbeat reads waited for data owner progress");
    ready_for_shutdown_.store(true, std::memory_order_release);
    while (!shutdown_requested_.load(std::memory_order_acquire)) {
      (void)co_await replication_.Observe();
      auto waited = co_await bycorf::SleepFor(*bycorf::ThisWorker().self_, 1ms);
      if (!waited.ok()) co_return waited;
    }
    auto cancelled = co_await replication_.CancelClusterRebuildForShutdown();
    if (!cancelled.ok()) co_return cancelled;
    if (!previous->result().has_value() ||
        !absl::IsCancelled(*previous->result())) {
      co_return TestFailure("shutdown did not retire the accepted attempt");
    }
    const auto population = co_await CheckedPopulation(replication_);
    if (population.state_ != lavik::ReplicationGroupState::kNotReady ||
        population.ready_token_.has_value()) {
      co_return TestFailure("shutdown retained population readiness");
    }
    co_return co_await CheckEveryWorker(std::nullopt);
  }

  lavik::ReplicationManager& replication_;
  std::atomic<bool> stall_requested_{false};
  std::atomic<bool> owner_stalled_{false};
  std::atomic<bool> release_owner_{false};
  std::atomic<bool> ready_for_shutdown_{false};
  std::atomic<bool> shutdown_requested_{false};
  std::atomic<bool> finished_{false};
  absl::Status result_ =
      absl::UnknownError("cross-worker exercise did not run");
};

TEST(ReplicationManagerIntegrationTest,
     CrossWorkerControlQueriesSupersessionAndMainThreadShutdown) {
  lavik::test::TempDirectory directory("owner-local-replication");
  const auto data = directory.path() / "node.data";
  lavik::test::CreateDataFile(data, 256 * kMiB);
  lavik::storage::StorageEngineOptions storage_options;
  storage_options.data_files_ = {data.string()};
  storage_options.expiration_authority_ = false;
  lavik::storage::StorageEngine storage(std::move(storage_options));
  ASSERT_TRUE(storage.Prepare(2).ok());
  lavik::ReplicationOptions options;
  options.meta_managed_ = true;
  lavik::ReplicationManager replication(&storage, options, std::nullopt);
  CrossWorkerControlService service(replication);
  bycorf::Server server;
  server.AddService(&service);
  bycorf::ServerOptions runtime;
  runtime.thread_count_ = 2;
  runtime.pin_workers_ = false;
  runtime.recv_buffer_count_ = 0;
  ASSERT_TRUE(server.Start(runtime).ok());
  const auto deadline = std::chrono::steady_clock::now() + 10s;
  while (!service.ready_for_shutdown() && !service.finished() &&
         std::chrono::steady_clock::now() < deadline) {
    std::this_thread::sleep_for(1ms);
  }
  const bool ready = service.ready_for_shutdown();
  replication.RequestShutdown();
  service.ShutdownRequested();
  server.WaitUntilStopped();
  EXPECT_TRUE(ready) << service.result();
  EXPECT_TRUE(service.result().ok()) << service.result();
}

class PromotionPrepareService final : public bycorf::Service {
 public:
  PromotionPrepareService(lavik::storage::StorageEngine* storage,
                          lavik::ReplicationManager* replication,
                          std::string fault_stage)
      : storage_(storage),
        replication_(replication),
        fault_stage_(std::move(fault_stage)) {}

  void Prepare(unsigned thread_count) override {
    if (thread_count != 1) {
      result_ = TestFailure("promotion prepare test requires one worker");
    }
  }

  bycorf::Task<absl::Status> Run(bycorf::Worker& worker,
                                 bycorf::ServiceContext) override {
    lavik::BindMemoryAccountingShard(worker.id());
    lavik::tx::TxRuntime::Get()->shard(worker.id()).Bind(worker);
    if (result_.ok()) result_ = co_await storage_->InitializeWorker(worker);
    if (result_.ok()) {
      replication_->StorageReady(worker);
      result_ = co_await Exercise();
    }
    replication_->RequestShutdown();
    (void)co_await replication_->QuiesceForShutdown();
    worker.RequestStop();
    co_return result_;
  }

  void Stop() noexcept override {}

  const absl::Status& result() const noexcept { return result_; }

 private:
  bycorf::Task<absl::Status> Exercise() {
    auto manifest = lavik::PopulationManifest::Create({});
    if (!manifest.ok()) co_return manifest.status();
    const lavik::ClusterPopulationStatus initial =
        co_await CheckedPopulation(*replication_);
    lavik::RebuildIdentity identity{
        .group_id_ = std::string(40, 'd'),
        .assignment_id_ = "candidate-assignment",
        .term_ = 7,
        .directive_revision_ = 1,
        .authority_id_ = "excluded-authority",
        .source_node_id_ = std::string(40, 'a'),
        .source_assignment_id_ = "source-assignment",
        .source_boot_id_ = std::string(40, 'b'),
        .source_history_id_ = std::string(40, 'c'),
        .target_node_id_ = initial.local_node_id_,
        .target_boot_id_ = initial.local_boot_id_,
        .operation_id_ = "failover-operation",
        .directive_id_ = "promotion-prepare",
        .attempt_id_ = "promotion-attempt",
        .manifest_revision_ = 1,
        .manifest_id_ = manifest->id(),
        .partition_replication_epoch_ = kPartitionReplicationEpoch,
    };
    lavik::ClusterPromotionPrepareDirective directive{
        .identity_ = identity,
        .parent_history_id_ = identity.source_history_id_,
        // Exercise a two-flow source on this one-worker target. Promotion
        // freezes the source-flow domain published by ReplicaAppliedFrontier,
        // not the target worker layout.
        .required_applied_next_lsns_ = {1, 3},
        .excluded_group_term_ = identity.term_,
    };

    auto started =
        co_await replication_->StartClusterPromotionPrepareDirective(directive);
    if (!started.ok()) co_return started.status();
    auto prepared = co_await started->Await();
    if (!fault_stage_.empty()) {
      if (prepared.ok()) {
        co_return TestFailure("injected promotion prepare unexpectedly passed");
      }
      const lavik::ReplicationStatus status = co_await replication_->Observe();
      if (!status.failed_stopped_ || !replication_->is_loading() ||
          !replication_->reject_writes()) {
        co_return TestFailure(
            "uncertain promotion prepare did not fail-stop the node");
      }
      auto replay =
          co_await replication_->StartClusterPromotionPrepareDirective(
              directive);
      if (!replay.ok() || (co_await replay->Await()).ok()) {
        co_return TestFailure(
            "failed promotion prepare replay changed its terminal result");
      }
      auto base = storage_->RecoverPromotionBase();
      if (!base.ok()) co_return base.status();
      const bool base_expected = fault_stage_ == "child-history" ||
                                 fault_stage_ == "evidence-publication";
      if (base->has_value() != base_expected) {
        co_return TestFailure(
            "promotion fault crossed an unexpected durability boundary");
      }
      co_return absl::OkStatus();
    }

    if (!prepared.ok()) co_return prepared.status();
    if (prepared->parent_history_id_ != directive.parent_history_id_ ||
        prepared->frozen_applied_next_lsns_ !=
            directive.required_applied_next_lsns_ ||
        prepared->population_generation_ == 0 ||
        prepared->catalog_generation_ == 0 ||
        !IsCanonicalReplicationId(prepared->child_history_id_) ||
        prepared->child_history_id_ == prepared->parent_history_id_) {
      co_return TestFailure("promotion prepare returned incomplete evidence");
    }
    auto base = storage_->RecoverPromotionBase();
    if (!base.ok() || !base->has_value() ||
        (**base).group_id_ != identity.group_id_ ||
        (**base).parent_history_id_ != directive.parent_history_id_ ||
        (**base).parent_frontier_.flow_cursors_ !=
            directive.required_applied_next_lsns_) {
      co_return TestFailure("promotion prepare did not persist its base");
    }
    const lavik::ReplicationStatus status = co_await replication_->Observe();
    const lavik::ClusterPopulationStatus population =
        co_await CheckedPopulation(*replication_);
    if (status.role_ != lavik::ReplicationRole::kSyncing ||
        status.failed_stopped_ || !replication_->is_loading() ||
        !replication_->reject_writes() ||
        population.state_ != lavik::ReplicationGroupState::kReady ||
        !population.ready_token_.has_value() ||
        population.applied_next_lsns_.has_value()) {
      co_return TestFailure(
          "prepared cluster promotion exposed serving or candidate authority");
    }
    auto watermark = co_await replication_->CaptureNativeReplicationWatermark();
    if (!watermark.ok() || !watermark->has_value()) {
      co_return TestFailure(
          "prepared promotion did not create a child history");
    }

    auto replay =
        co_await replication_->StartClusterPromotionPrepareDirective(directive);
    if (!replay.ok()) co_return replay.status();
    auto replayed = co_await replay->Await();
    if (!replayed.ok() || *replayed != *prepared) {
      co_return TestFailure("exact promotion prepare replay changed evidence");
    }
    lavik::ClusterPromotionPrepareDirective conflict = directive;
    conflict.identity_.attempt_id_ = "conflicting-attempt";
    auto conflicting =
        co_await replication_->StartClusterPromotionPrepareDirective(conflict);
    if (conflicting.status().code() != absl::StatusCode::kFailedPrecondition) {
      co_return TestFailure("promotion prepare accepted conflicting anchors");
    }

    std::vector<lavik::ClusterPromotionPrepareDirective> stale_directives;
    conflict = directive;
    conflict.identity_.assignment_id_ = "stale-assignment";
    stale_directives.push_back(conflict);
    conflict = directive;
    conflict.identity_.target_boot_id_ = std::string(40, '8');
    stale_directives.push_back(conflict);
    conflict = directive;
    ++conflict.identity_.term_;
    ++conflict.excluded_group_term_;
    stale_directives.push_back(conflict);
    conflict = directive;
    ++conflict.identity_.manifest_revision_;
    stale_directives.push_back(conflict);
    conflict = directive;
    ++conflict.identity_.partition_replication_epoch_;
    stale_directives.push_back(conflict);
    conflict = directive;
    conflict.identity_.source_history_id_ = std::string(40, '7');
    conflict.parent_history_id_ = conflict.identity_.source_history_id_;
    stale_directives.push_back(conflict);
    conflict = directive;
    ++conflict.required_applied_next_lsns_.front();
    stale_directives.push_back(conflict);
    for (auto& stale : stale_directives) {
      auto rejected =
          co_await replication_->StartClusterPromotionPrepareDirective(stale);
      if (rejected.ok()) {
        co_return TestFailure(
            "promotion prepare accepted a changed identity anchor");
      }
    }

    lavik::RebuildDirective unauthorized_export{
        .identity_ =
            {
                .group_id_ = identity.group_id_,
                .assignment_id_ = "downstream-assignment",
                .term_ = identity.term_,
                .directive_revision_ = 2,
                .authority_id_ = "future-authority",
                .source_node_id_ = initial.local_node_id_,
                .source_assignment_id_ = identity.assignment_id_,
                .source_boot_id_ = initial.local_boot_id_,
                .source_history_id_ = prepared->child_history_id_,
                .target_node_id_ = std::string(40, 'e'),
                .target_boot_id_ = std::string(40, 'f'),
                .operation_id_ = "downstream-operation",
                .directive_id_ = "downstream-rebuild",
                .attempt_id_ = "downstream-attempt",
                .manifest_revision_ = identity.manifest_revision_,
                .manifest_id_ = identity.manifest_id_,
                .partition_replication_epoch_ =
                    identity.partition_replication_epoch_,
            },
        .flow_count_ = 1,
        .safe_source_active_ = true,
    };
    const absl::Status authorized =
        co_await replication_->AuthorizeClusterRebuildSource(
            std::move(unauthorized_export));
    if (authorized.code() != absl::StatusCode::kFailedPrecondition) {
      co_return TestFailure(
          "prepared cluster promotion authorized downstream export");
    }
    co_return absl::OkStatus();
  }

  lavik::storage::StorageEngine* storage_ = nullptr;
  lavik::ReplicationManager* replication_ = nullptr;
  std::string fault_stage_;
  absl::Status result_ = absl::OkStatus();
};

class ScopedPromotionFaults {
 public:
  explicit ScopedPromotionFaults(std::string_view stage) {
    EXPECT_EQ(::setenv("LAVIK_REPLICATION_SEED_READY_PROMOTION_CANDIDATE",
                       "promotion-attempt", 1),
              0);
    if (!stage.empty()) {
      EXPECT_EQ(::setenv("LAVIK_REPLICATION_FAIL_PROMOTION_PREPARE_AT",
                         std::string(stage).c_str(), 1),
                0);
    }
  }
  ~ScopedPromotionFaults() {
    (void)::unsetenv("LAVIK_REPLICATION_SEED_READY_PROMOTION_CANDIDATE");
    (void)::unsetenv("LAVIK_REPLICATION_FAIL_PROMOTION_PREPARE_AT");
  }
};

void RunPromotionPrepareCase(std::string_view fault_stage) {
#if !LAVIK_TEST_FAULTS_AVAILABLE
  GTEST_SKIP() << "requires a Debug/fault build for candidate seeding";
#endif
  ScopedPromotionFaults faults(fault_stage);
  lavik::test::TempDirectory directory(
      fault_stage.empty() ? "cluster-promotion-prepare"
                          : "cluster-promotion-" + std::string(fault_stage));
  const std::filesystem::path data = directory.path() / "node.data";
  lavik::test::CreateDataFile(data, 128 * kMiB);

  lavik::storage::StorageEngineOptions storage_options;
  storage_options.data_files_ = {data.string()};
  storage_options.expiration_authority_ = false;
  storage_options.buffers_.registered_bytes_ = 64 * kMiB;
  storage_options.replication_publish_queue_bytes_ = 16 * kMiB;
  lavik::storage::StorageEngine storage(std::move(storage_options));
  lavik::InitWorkerMetrics(1);
  ASSERT_TRUE(lavik::InitMemoryLimit(1024 * kMiB, 1).ok());
  ASSERT_TRUE(storage.Prepare(1).ok());

  lavik::ReplicationOptions replication_options;
  replication_options.meta_managed_ = true;
  replication_options.node_id_override_ = std::string(40, '9');
  lavik::ReplicationManager replication(
      &storage, std::move(replication_options), std::nullopt);
  lavik::InitStorage(&storage, &replication);
  if (lavik::tx::TxRuntime::Get() == nullptr) {
    lavik::tx::TxRuntime::Create(1);
  }

  PromotionPrepareService service(&storage, &replication,
                                  std::string(fault_stage));
  bycorf::Server server;
  server.AddService(&service);
  bycorf::ServerOptions runtime;
  runtime.thread_count_ = 1;
  runtime.pin_workers_ = false;
  runtime.recv_buffer_count_ = 0;
  ASSERT_TRUE(server.Start(runtime).ok());
  server.WaitUntilStopped();
  EXPECT_TRUE(service.result().ok()) << service.result();
}

class PromotionPrepareFailureIntegrationTest
    : public testing::TestWithParam<const char*> {};

enum class PreparedActionDisposition {
  kRetainForActivation,
  kRemove,
  kReplace,
  kRemoveWhilePreparing,
  kRemoveWhilePreparingThenResumeFollow,
  kRemoveWhilePreparingThenFailFollowApply,
  kReplaceWhilePreparing,
  kRemoveAfterDurabilityBoundary,
  kRemoveAfterDurabilityBoundaryWithPublicationFailure,
};

struct PromotionFaultBarrierPaths {
  std::filesystem::path prepare_entered_;
  std::filesystem::path runner_waiting_;
  std::filesystem::path runner_terminal_;
};

class FailoverActionReconcileService final : public bycorf::Service {
 public:
  FailoverActionReconcileService(
      lavik::storage::StorageEngine* storage,
      lavik::ReplicationManager* replication, bool expect_watchdog = false,
      PreparedActionDisposition disposition =
          PreparedActionDisposition::kRetainForActivation,
      PromotionFaultBarrierPaths fault_barriers = {},
      FollowOwnerSource* continuation_source = nullptr,
      const std::atomic<bool>* apply_paused = nullptr)
      : storage_(storage),
        replication_(replication),
        expect_watchdog_(expect_watchdog),
        disposition_(disposition),
        fault_barriers_(std::move(fault_barriers)),
        continuation_source_(continuation_source),
        apply_paused_(apply_paused) {}

  void Prepare(unsigned thread_count) override {
    if (thread_count != 1) {
      result_ = TestFailure("failover action test requires one worker");
    }
  }

  bycorf::Task<absl::Status> Run(bycorf::Worker& worker,
                                 bycorf::ServiceContext) override {
    lavik::BindMemoryAccountingShard(worker.id());
    lavik::tx::TxRuntime::Get()->shard(worker.id()).Bind(worker);
    if (result_.ok()) result_ = co_await storage_->InitializeWorker(worker);
    if (result_.ok()) {
      replication_->StorageReady(worker);
      result_ = co_await Exercise();
    }
    replication_->RequestShutdown();
    absl::Status quiesced = co_await replication_->QuiesceForShutdown();
    const bool expected_prepare_fail_stop =
        disposition_ ==
        PreparedActionDisposition::
            kRemoveAfterDurabilityBoundaryWithPublicationFailure;
    if (result_.ok() && expected_prepare_fail_stop) {
      constexpr std::string_view kExpectedShutdownFailure =
          "replication is failed-stopped until restart: cluster "
          "promotion-prepare evidence publication outcome is uncertain: "
          "injected promotion-prepare evidence publication failure";
      if (quiesced.code() != absl::StatusCode::kFailedPrecondition ||
          quiesced.message() != kExpectedShutdownFailure) {
        result_ = TestFailure(absl::StrCat(
            "post-durability fail-stop returned an unexpected shutdown "
            "result: ",
            quiesced.ToString()));
      }
    } else if (result_.ok() && !quiesced.ok()) {
      result_ = quiesced;
    }
    if (result_.ok()) {
      const lavik::ClusterFailoverActionStatus status =
          co_await CheckedFailover(*replication_);
      if (status.state_ != lavik::ClusterFailoverActionState::kNone ||
          status.action_.has_value()) {
        result_ = TestFailure(
            "shutdown retained a committed failover action observation");
      }
    }
    worker.RequestStop();
    co_return result_;
  }

  void Stop() noexcept override {}

  const absl::Status& result() const noexcept { return result_; }

 private:
  bycorf::Task<bool> EveryReplicationLogIs(
      lavik::storage::ReplicationLogState expected) {
    for (unsigned worker = 0; worker < storage_->worker_count(); ++worker) {
      const auto state = co_await bycorf::SubmitTo(worker, [this] {
        return storage_->LocalReplicationLogInfo().state_;
      });
      if (state != expected) co_return false;
    }
    co_return true;
  }

  // Removes the Owner while one of its writes is being applied. The write fails
  // after the session was taken from the node, so only the join can notice it.
  bycorf::Task<absl::Status> RemoveOwnerDuringFailingApply() {
    // The key holds a string that is not a number.
    const std::vector<std::string> args{"INCR", "cancelled-candidate-continue"};
    auto source = lavik::ReplicationCommandPayloadSource::Create(0, args);
    if (!source.ok()) co_return source.status();
    std::string encoded(source->size(), '\0');
    absl::Status read = co_await source->Read(
        0, std::as_writable_bytes(std::span(encoded.data(), encoded.size())));
    if (!read.ok()) co_return read;
    continuation_source_->SendCommand(encoded);
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (!apply_paused_->load(std::memory_order_acquire) &&
           std::chrono::steady_clock::now() < deadline) {
      absl::Status waited = co_await bycorf::SleepFor(
          *bycorf::ThisWorker().self_, std::chrono::milliseconds(1));
      if (!waited.ok()) co_return waited;
    }
    if (!apply_paused_->load(std::memory_order_acquire)) {
      co_return TestFailure(
          absl::StrCat("the replicated write did not reach its apply: error=",
                       continuation_source_->error()));
    }
    absl::Status removed =
        co_await replication_->ReconcileClusterFollowOwner(std::nullopt);
    if (!removed.ok()) co_return removed;
    const auto population = co_await CheckedPopulation(*replication_);
    if (population.state_ != lavik::ReplicationGroupState::kNotReady ||
        population.ready_token_.has_value() ||
        population.applied_next_lsns_.has_value()) {
      co_return TestFailure(
          "a write that failed while its session was closing left the "
          "population ready");
    }
    co_return absl::OkStatus();
  }

  bycorf::Task<absl::Status> Exercise() {
    const lavik::ClusterPopulationStatus population =
        co_await CheckedPopulation(*replication_);
    lavik::DesiredClusterFailoverAction action;
    action.transition_id_.fill(1);
    action.action_id_.fill(2);
    action.transition_revision_ = 7;
    action.mode_ = lavik::ClusterFailoverMode::kControlled;
    action.target_term_ = 2;
    action.committed_group_term_ = 1;
    action.committed_grant_active_ = true;
    action.group_id_ = std::string(40, 'd');
    action.candidate_node_id_ = population.local_node_id_;
    action.candidate_assignment_id_ = "candidate-assignment";
    action.candidate_boot_id_ = population.local_boot_id_;
    action.domain_ = lavik::ClusterFailoverCompatibilityDomain{
        .source_group_term_ = 1,
        .source_node_id_ = std::string(40, 'a'),
        .source_assignment_id_ = "source-assignment",
        .source_boot_id_ = std::string(40, 'b'),
        .source_history_id_ = std::string(40, 'c'),
        .flow_count_ = 1,
    };
    action.manifest_revision_ = 1;
    auto manifest = lavik::PopulationManifest::Create({});
    if (!manifest.ok()) co_return manifest.status();
    action.manifest_id_ = manifest->id();
    action.partition_replication_epoch_ = kPartitionReplicationEpoch;

    absl::Status reconciled =
        co_await replication_->ReconcileClusterFailoverAction(action);
    if (!reconciled.ok()) co_return reconciled;
    lavik::ClusterFailoverActionStatus status =
        co_await CheckedFailover(*replication_);
    if (!status.action_.has_value() || *status.action_ != action ||
        status.state_ !=
            lavik::ClusterFailoverActionState::kWaitingForAuthorization) {
      co_return TestFailure(
          "unauthorized action was not retained at the authorization gate");
    }

    reconciled = co_await replication_->ReconcileClusterFailoverAction(action);
    if (!reconciled.ok()) co_return reconciled;
    status = co_await CheckedFailover(*replication_);
    if (!status.action_.has_value() || *status.action_ != action ||
        status.state_ !=
            lavik::ClusterFailoverActionState::kWaitingForAuthorization) {
      co_return TestFailure("exact unauthorized action replay was not a no-op");
    }
    if (expect_watchdog_) {
      // The short fault watchdog belongs to an installed authorization, not
      // to the earlier desired action. Waiting here longer than that budget
      // must leave the candidate at its one-way authorization gate.
      absl::Status waited = co_await bycorf::SleepFor(
          *bycorf::ThisWorker().self_, std::chrono::milliseconds(50));
      if (!waited.ok()) co_return waited;
      status = co_await CheckedFailover(*replication_);
      if (status.state_ !=
              lavik::ClusterFailoverActionState::kWaitingForAuthorization ||
          status.failure_class_ == "watchdog") {
        co_return TestFailure(
            "failover watchdog started before local authorization install");
      }
    }

    ++action.transition_revision_;
    action.authorized_revision_ = action.transition_revision_;
    reconciled = co_await replication_->ReconcileClusterFailoverAction(action);
    if (!reconciled.ok()) co_return reconciled;
    if (expect_watchdog_) {
      reconciled =
          co_await replication_->ReconcileClusterFailoverAction(action);
      if (!reconciled.ok()) co_return reconciled;
    }
    const bool remove_while_preparing =
        disposition_ == PreparedActionDisposition::kRemoveWhilePreparing ||
        disposition_ ==
            PreparedActionDisposition::kRemoveWhilePreparingThenResumeFollow ||
        disposition_ == PreparedActionDisposition::
                            kRemoveWhilePreparingThenFailFollowApply ||
        disposition_ ==
            PreparedActionDisposition::kRemoveAfterDurabilityBoundary ||
        disposition_ ==
            PreparedActionDisposition::
                kRemoveAfterDurabilityBoundaryWithPublicationFailure;
    const bool replace_while_preparing =
        disposition_ == PreparedActionDisposition::kReplaceWhilePreparing;
    const bool remove_after_durability =
        disposition_ ==
            PreparedActionDisposition::kRemoveAfterDurabilityBoundary ||
        disposition_ ==
            PreparedActionDisposition::
                kRemoveAfterDurabilityBoundaryWithPublicationFailure;
    if (remove_while_preparing || replace_while_preparing) {
      const auto preparing_deadline =
          std::chrono::steady_clock::now() + std::chrono::seconds(5);
      do {
        status = co_await CheckedFailover(*replication_);
        if (status.state_ == lavik::ClusterFailoverActionState::kPreparing) {
          break;
        }
        absl::Status waited = co_await bycorf::SleepFor(
            *bycorf::ThisWorker().self_, std::chrono::milliseconds(1));
        if (!waited.ok()) co_return waited;
      } while (std::chrono::steady_clock::now() < preparing_deadline);
      if (status.state_ != lavik::ClusterFailoverActionState::kPreparing) {
        co_return TestFailure(
            "failover action did not enter the in-flight prepare cut");
      }
      absl::Status barrier = co_await AwaitFaultBarrier(
          fault_barriers_.prepare_entered_,
          remove_after_durability ? "post-durability promotion barrier"
                                  : "pre-durability promotion barrier");
      if (!barrier.ok()) co_return barrier;
      barrier =
          co_await AwaitFaultBarrier(fault_barriers_.runner_waiting_,
                                     "failover runner completion-wait barrier");
      if (!barrier.ok()) co_return barrier;

      lavik::ClusterFailoverActionId replacement_action_id{};
      replacement_action_id.fill(3);
      std::optional<lavik::DesiredClusterFailoverAction> replacement;
      if (replace_while_preparing) {
        replacement = action;
        replacement->action_id_ = replacement_action_id;
        ++replacement->transition_revision_;
        replacement->authorized_revision_.reset();
      }
      reconciled = co_await replication_->ReconcileClusterFailoverAction(
          std::move(replacement));
      if (!reconciled.ok()) co_return reconciled;
      barrier = co_await AwaitFaultBarrier(
          fault_barriers_.runner_terminal_,
          "superseded failover runner terminal barrier");
      if (!barrier.ok()) co_return barrier;
      status = co_await CheckedFailover(*replication_);
      if (replace_while_preparing) {
        if (!status.action_.has_value() ||
            status.action_->action_id_ != replacement_action_id ||
            status.state_ !=
                lavik::ClusterFailoverActionState::kWaitingForAuthorization ||
            !status.failure_class_.empty() || !status.failure_detail_.empty() ||
            status.prepared_.has_value()) {
          co_return TestFailure(
              "cancelled action published a terminal observation into its "
              "replacement");
        }
      } else if (status.action_.has_value() ||
                 status.state_ != lavik::ClusterFailoverActionState::kNone ||
                 !status.failure_class_.empty() ||
                 !status.failure_detail_.empty() ||
                 status.prepared_.has_value()) {
        co_return TestFailure(
            "cancelled action retained or published boot-local progress");
      }
      if (!co_await EveryReplicationLogIs(
              lavik::storage::ReplicationLogState::kDisabled)) {
        co_return TestFailure(
            "in-flight action cleanup left an obsolete replication log");
      }
      if (disposition_ ==
          PreparedActionDisposition::
              kRemoveAfterDurabilityBoundaryWithPublicationFailure) {
        if (!(co_await replication_->Observe()).failed_stopped_) {
          co_return TestFailure(
              "injected post-durability failure did not fail-stop the node");
        }
        if ((co_await CheckedPopulation(*replication_)).applied_next_lsns_) {
          co_return TestFailure("failed prepare restored candidate progress");
        }
        co_return absl::OkStatus();
      }

      if (continuation_source_ != nullptr) {
        lavik::DesiredClusterUpstream follow{
            .group_id_ = action.group_id_,
            .group_term_ = action.domain_.source_group_term_,
            .local_node_id_ = action.candidate_node_id_,
            .local_assignment_id_ = action.candidate_assignment_id_,
            .local_boot_id_ = action.candidate_boot_id_,
            .owner_node_id_ = action.domain_.source_node_id_,
            .owner_assignment_id_ = action.domain_.source_assignment_id_,
            .owner_endpoint_ =
                lavik::ReplicaOfConfig{"127.0.0.1",
                                       continuation_source_->port()},
            .manifest_revision_ = action.manifest_revision_,
            .manifest_id_ = action.manifest_id_,
            .partition_replication_epoch_ = action.partition_replication_epoch_,
            .members_ =
                {
                    {action.candidate_node_id_,
                     action.candidate_assignment_id_},
                    {action.domain_.source_node_id_,
                     action.domain_.source_assignment_id_},
                },
        };
        reconciled = co_await replication_->ReconcileClusterFollowOwner(follow);
        if (!reconciled.ok()) co_return reconciled;
        const auto follow_deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(5);
        while ((!continuation_source_->saw_resume_proof() ||
                !continuation_source_->sent_continue() ||
                replication_->CaptureServingGeneration() == 0) &&
               std::chrono::steady_clock::now() < follow_deadline) {
          absl::Status waited = co_await bycorf::SleepFor(
              *bycorf::ThisWorker().self_, std::chrono::milliseconds(1));
          if (!waited.ok()) co_return waited;
        }
        const auto serving_generation =
            replication_->CaptureServingGeneration();
        if (!continuation_source_->saw_resume_proof() ||
            !continuation_source_->sent_continue() || serving_generation == 0) {
          co_return TestFailure(absl::StrCat(
              "cancelled replica Candidate did not enter FollowOwner "
              "CONTINUE from its retained proof: resume=",
              continuation_source_->saw_resume_proof(),
              " continue=", continuation_source_->sent_continue(),
              " generation=", serving_generation,
              " source_error=", continuation_source_->error(),
              " flows=", continuation_source_->flows(),
              " ack=", continuation_source_->cursor_acknowledged()));
        }
        const lavik::ClusterPopulationStatus retained =
            co_await CheckedPopulation(*replication_);
        if (retained.state_ != lavik::ReplicationGroupState::kReady ||
            !retained.ready_token_.has_value()) {
          co_return TestFailure(
              "matching FollowOwner replaced the cancelled Candidate's "
              "Ready population");
        }
        auto continued_write = co_await storage_->Set(
            0, "cancelled-candidate-continue", "applied");
        if (!continued_write.ok()) {
          co_return TestFailure(absl::StrCat(
              "cancelled Candidate retained a destructive FULL write fence: ",
              continued_write.status().ToString()));
        }
        if (disposition_ == PreparedActionDisposition::
                                kRemoveWhilePreparingThenFailFollowApply) {
          co_return co_await RemoveOwnerDuringFailingApply();
        }
        reconciled =
            co_await replication_->ReconcileClusterFollowOwner(std::nullopt);
        if (!reconciled.ok()) co_return reconciled;
        const auto disconnected = co_await CheckedPopulation(*replication_);
        const auto disconnected_generation =
            replication_->CaptureServingGeneration();
        if (disconnected_generation != 0 ||
            !disconnected.ready_token_.has_value()) {
          co_return TestFailure(absl::StrCat(
              "disconnected Cluster replica did not close admission while "
              "retaining its complete population: generation=",
              disconnected_generation,
              " ready=", disconnected.ready_token_.has_value()));
        }

        // Retire the population while its open bit is already clear, then
        // install a new complete one. The token captured before disconnect
        // must not become valid again when that replacement opens serving.
        reconciled =
            co_await replication_->ReconcileClusterPopulation(std::nullopt);
        if (!reconciled.ok()) co_return reconciled;
        const auto invalidated = co_await CheckedPopulation(*replication_);
        if (invalidated.ready_token_.has_value()) {
          co_return TestFailure("population invalidation retained Ready");
        }
        const auto local = co_await replication_->ObserveIdentity();
        lavik::RebuildIdentity replacement_population{
            .group_id_ = action.group_id_,
            .assignment_id_ = action.candidate_assignment_id_,
            .term_ = action.target_term_,
            .directive_revision_ =
                retained.ready_token_->identity().directive_revision_ + 1,
            .authority_id_ = "replacement-authority",
            .target_node_id_ = local.local_node_id_,
            .target_boot_id_ = local.boot_id_,
            .target_history_id_ = local.local_history_id_,
            .operation_id_ = "replacement-initialization",
            .directive_id_ = "replacement-initialization",
            .attempt_id_ = "replacement-attempt",
            .manifest_revision_ = action.manifest_revision_,
            .manifest_id_ = action.manifest_id_,
            .partition_replication_epoch_ = action.partition_replication_epoch_,
        };
        auto initialized =
            co_await replication_->StartEmptyPopulationInitialization(
                replacement_population, *manifest);
        if (!initialized.ok()) co_return initialized.status();
        const auto ready = co_await initialized->Await();
        if (!ready.ok()) co_return ready;
        if (replication_->CaptureServingGeneration() == 0 ||
            replication_->ServingGenerationMatches(serving_generation)) {
          co_return TestFailure(
              "replacement revived the pre-disconnect serving token");
        }
        co_return absl::OkStatus();
      }

      // The successor must be able to prepare on both sides of the durability
      // boundary, even if cancellation raced the first result publication.
      lavik::DesiredClusterFailoverAction successor = action;
      successor.action_id_ = replacement_action_id;
      ++successor.transition_revision_;
      successor.authorized_revision_.reset();
      if (remove_while_preparing) {
        reconciled =
            co_await replication_->ReconcileClusterFailoverAction(successor);
        if (!reconciled.ok()) co_return reconciled;
      }
      ++successor.transition_revision_;
      successor.authorized_revision_ = successor.transition_revision_;
      reconciled =
          co_await replication_->ReconcileClusterFailoverAction(successor);
      if (!reconciled.ok()) co_return reconciled;

      const auto successor_deadline =
          std::chrono::steady_clock::now() + std::chrono::seconds(5);
      do {
        status = co_await CheckedFailover(*replication_);
        if (status.state_ == lavik::ClusterFailoverActionState::kPrepared ||
            status.state_ == lavik::ClusterFailoverActionState::kFailed) {
          break;
        }
        absl::Status waited = co_await bycorf::SleepFor(
            *bycorf::ThisWorker().self_, std::chrono::milliseconds(1));
        if (!waited.ok()) co_return waited;
      } while (std::chrono::steady_clock::now() < successor_deadline);
      if (!status.action_.has_value() || *status.action_ != successor ||
          status.state_ != lavik::ClusterFailoverActionState::kPrepared ||
          !status.prepared_.has_value()) {
        co_return TestFailure(absl::StrCat(
            "in-flight action cleanup did not release the Ready population "
            "for its successor: state=",
            static_cast<int>(status.state_), " failure-class=",
            status.failure_class_, " detail=", status.failure_detail_));
      }
      reconciled =
          co_await replication_->ReconcileClusterFailoverAction(std::nullopt);
      if (!reconciled.ok()) co_return reconciled;
      co_return absl::OkStatus();
    }
    const auto deadline = std::chrono::steady_clock::now() + 10s;
    do {
      status = co_await CheckedFailover(*replication_);
      if (status.state_ == lavik::ClusterFailoverActionState::kPrepared ||
          status.state_ == lavik::ClusterFailoverActionState::kFailed) {
        break;
      }
      absl::Status waited = co_await bycorf::SleepFor(
          *bycorf::ThisWorker().self_, std::chrono::milliseconds(10));
      if (!waited.ok()) co_return waited;
    } while (std::chrono::steady_clock::now() < deadline);
    if (expect_watchdog_) {
      if (status.state_ != lavik::ClusterFailoverActionState::kFailed ||
          status.failure_class_ != "watchdog" || !status.action_.has_value() ||
          *status.action_ != action) {
        co_return TestFailure(
            "watchdog did not publish the exact terminal ActionFailed");
      }
      lavik::ClusterPopulationStatus failed_population =
          co_await CheckedPopulation(*replication_);
      if (failed_population.ready_token_.has_value() &&
          failed_population.failover_candidate_eligible_) {
        co_return TestFailure(
            "terminal action failure did not suppress the same population");
      }

      lavik::DesiredClusterFailoverAction replacement = action;
      replacement.action_id_.fill(3);
      ++replacement.transition_revision_;
      replacement.authorized_revision_.reset();
      reconciled =
          co_await replication_->ReconcileClusterFailoverAction(replacement);
      if (!reconciled.ok()) co_return reconciled;
      status = co_await CheckedFailover(*replication_);
      failed_population = co_await CheckedPopulation(*replication_);
      if (!status.action_.has_value() || *status.action_ != replacement ||
          status.state_ !=
              lavik::ClusterFailoverActionState::kWaitingForAuthorization ||
          (failed_population.ready_token_.has_value() &&
           failed_population.failover_candidate_eligible_)) {
        co_return TestFailure(
            "replacement action re-enabled a terminally failed population");
      }

      reconciled =
          co_await replication_->ReconcileClusterFailoverAction(std::nullopt);
      if (!reconciled.ok()) co_return reconciled;
      reconciled =
          co_await replication_->ReconcileClusterPopulation(std::nullopt);
      if (!reconciled.ok()) co_return reconciled;

      // The failure latch names one exact boot-local population/domain. A
      // destructive replacement in the same boot must be eligible again;
      // otherwise the latch would permanently remove this node from election.
      const lavik::ReplicationIdentity refreshed =
          co_await replication_->ObserveIdentity();
      lavik::RebuildIdentity replacement_population{
          .group_id_ = action.group_id_,
          .assignment_id_ = action.candidate_assignment_id_,
          .term_ = action.target_term_,
          .directive_revision_ = action.transition_revision_ + 1,
          .authority_id_ = "replacement-population-authority",
          .target_node_id_ = refreshed.local_node_id_,
          .target_boot_id_ = refreshed.boot_id_,
          .target_history_id_ = refreshed.local_history_id_,
          .operation_id_ = "replacement-population-operation",
          .directive_id_ = "replacement-population-directive",
          .attempt_id_ = "replacement-population-attempt",
          .manifest_revision_ = action.manifest_revision_,
          .manifest_id_ = action.manifest_id_,
          .partition_replication_epoch_ =
              action.partition_replication_epoch_ + 1,
      };
      auto initialized =
          co_await replication_->StartEmptyPopulationInitialization(
              replacement_population, *manifest);
      if (!initialized.ok()) co_return initialized.status();
      absl::Status ready = co_await initialized->Await();
      if (!ready.ok()) co_return ready;
      failed_population = co_await CheckedPopulation(*replication_);
      if (!failed_population.failover_candidate_eligible_) {
        co_return TestFailure(
            "a replacement population remained suppressed by an old action");
      }

      // Leave an authorized action polling for the retired population. The
      // service shutdown path below must cancel and join that runner before it
      // retires the replacement population.
      lavik::DesiredClusterFailoverAction shutdown_action = action;
      shutdown_action.action_id_.fill(4);
      ++shutdown_action.transition_revision_;
      shutdown_action.authorized_revision_ =
          shutdown_action.transition_revision_;
      reconciled = co_await replication_->ReconcileClusterFailoverAction(
          shutdown_action);
      if (!reconciled.ok()) co_return reconciled;
      co_return absl::OkStatus();
    }

    if (status.state_ != lavik::ClusterFailoverActionState::kPrepared ||
        !status.prepared_.has_value() ||
        status.prepared_->transition_id_ != action.transition_id_ ||
        status.prepared_->action_id_ != action.action_id_ ||
        std::all_of(status.prepared_->context_id_.begin(),
                    status.prepared_->context_id_.end(),
                    [](std::uint8_t byte) { return byte == 0; })) {
      co_return TestFailure(
          "authorized action did not publish action-bound prepared context");
    }
    if (!co_await EveryReplicationLogIs(
            lavik::storage::ReplicationLogState::kActive)) {
      co_return TestFailure(
          "prepared action did not leave every child replication log active");
    }
    const lavik::ClusterFailoverPreparedContext prepared = *status.prepared_;
    reconciled = co_await replication_->ReconcileClusterFailoverAction(action);
    if (!reconciled.ok()) co_return reconciled;
    status = co_await CheckedFailover(*replication_);
    if (status.state_ != lavik::ClusterFailoverActionState::kPrepared ||
        status.prepared_ != prepared) {
      co_return TestFailure("prepared action replay repeated local effects");
    }

    // A controlled transition may retain this exact authorized action while
    // fencing the source and advancing to its target term. That committed
    // downgrade changes authority context, not the candidate attempt: tearing
    // it down here would discard the already-prepared child history before
    // Meta can commit the uncontrolled cutover.
    lavik::DesiredClusterFailoverAction degraded = action;
    ++degraded.transition_revision_;
    degraded.mode_ = lavik::ClusterFailoverMode::kUncontrolled;
    degraded.committed_group_term_ = degraded.target_term_;
    degraded.committed_grant_active_ = false;
    reconciled =
        co_await replication_->ReconcileClusterFailoverAction(degraded);
    if (!reconciled.ok()) co_return reconciled;
    status = co_await CheckedFailover(*replication_);
    if (!status.action_.has_value() || *status.action_ != degraded ||
        status.state_ != lavik::ClusterFailoverActionState::kPrepared ||
        status.prepared_ != prepared) {
      co_return TestFailure(
          "retained controlled downgrade restarted the prepared action");
    }
    if (!co_await EveryReplicationLogIs(
            lavik::storage::ReplicationLogState::kActive)) {
      co_return TestFailure(
          "retained controlled downgrade retired prepared child backlog");
    }

    if (disposition_ != PreparedActionDisposition::kRetainForActivation) {
      if (disposition_ == PreparedActionDisposition::kReplace) {
        lavik::DesiredClusterFailoverAction replacement = action;
        replacement.action_id_.fill(3);
        ++replacement.transition_revision_;
        replacement.authorized_revision_.reset();
        reconciled =
            co_await replication_->ReconcileClusterFailoverAction(replacement);
        if (!reconciled.ok()) co_return reconciled;
        status = co_await CheckedFailover(*replication_);
        if (!status.action_.has_value() || *status.action_ != replacement ||
            status.state_ !=
                lavik::ClusterFailoverActionState::kWaitingForAuthorization) {
          co_return TestFailure(
              "replacement action was not installed after retiring prepare");
        }
      } else {
        reconciled =
            co_await replication_->ReconcileClusterFailoverAction(std::nullopt);
        if (!reconciled.ok()) co_return reconciled;
      }
      if (!co_await EveryReplicationLogIs(
              lavik::storage::ReplicationLogState::kDisabled)) {
        co_return TestFailure(
            "removed or replaced prepared action retained child backlog");
      }
      const lavik::ReplicationIdentity retired =
          co_await replication_->ObserveIdentity();
      if (retired.local_history_id_ == prepared.promotion_.child_history_id_) {
        co_return TestFailure(
            "removed or replaced action retained its child history identity");
      }
      const auto restored = co_await CheckedPopulation(*replication_);
      const auto replica = co_await replication_->Observe();
      if (restored.applied_next_lsns_ !=
              prepared.promotion_.frozen_applied_next_lsns_ ||
          replica.upstream_history_id_ !=
              prepared.promotion_.parent_history_id_ ||
          replica.upstream_node_id_ != action.domain_.source_node_id_ ||
          !replication_->is_loading() ||
          (co_await replication_->FindClusterFailoverPreparedContext(
              action.action_id_))) {
        co_return TestFailure(
            "retiring the child must restore only the fenced replica progress");
      }
      co_return absl::OkStatus();
    }

    reconciled = co_await replication_->ReconcileClusterFailoverAction(
        std::nullopt, action.action_id_);
    if (!reconciled.ok()) co_return reconciled;
    status = co_await CheckedFailover(*replication_);
    if (status.action_.has_value() ||
        status.state_ != lavik::ClusterFailoverActionState::kNone) {
      co_return TestFailure("action removal retained boot-local progress");
    }
    auto retained = co_await replication_->FindClusterFailoverPreparedContext(
        action.action_id_);
    if (retained != prepared) {
      co_return TestFailure(
          "matching cutover action did not retain its prepared context");
    }
    if (!co_await EveryReplicationLogIs(
            lavik::storage::ReplicationLogState::kActive)) {
      co_return TestFailure(
          "pending activation retired the cutover winner child backlog");
    }
    const lavik::ReplicationIdentity pending_activation_identity =
        co_await replication_->ObserveIdentity();
    if (pending_activation_identity.local_history_id_ !=
        prepared.promotion_.child_history_id_) {
      co_return TestFailure(
          "pending activation replaced the cutover winner child history");
    }

    lavik::ClusterFailoverActivation activation{
        .action_id_ = action.action_id_,
        .group_id_ = action.group_id_,
        .candidate_node_id_ = action.candidate_node_id_,
        .candidate_assignment_id_ = action.candidate_assignment_id_,
        .candidate_boot_id_ = action.candidate_boot_id_,
        .target_term_ = action.target_term_,
        .manifest_revision_ = action.manifest_revision_,
        .manifest_id_ = action.manifest_id_,
        .partition_replication_epoch_ = action.partition_replication_epoch_,
    };
    absl::Status paused = co_await storage_->QuiesceExpiration();
    if (!paused.ok()) co_return paused;
    struct ExpirationResume {
      lavik::storage::StorageEngine* storage_;
      ~ExpirationResume() { storage_->ResumeExpiration(); }
    } expiration_resume{storage_};
    if (storage_->ExpirationPauseCount() != 1) {
      co_return TestFailure("activation fixture did not own one expiry pause");
    }

    lavik::ClusterFailoverActivation mismatched = activation;
    mismatched.action_id_.fill(9);
    absl::Status activated =
        co_await replication_->ActivateClusterPreparedPromotion(mismatched);
    if (activated.code() != absl::StatusCode::kFailedPrecondition ||
        !replication_->is_loading() || !replication_->reject_writes() ||
        storage_->ExpirationPauseCount() != 1) {
      co_return TestFailure(
          "mismatched action activated or resumed a fenced promotion");
    }
    mismatched = activation;
    ++mismatched.partition_replication_epoch_;
    activated =
        co_await replication_->ActivateClusterPreparedPromotion(mismatched);
    if (activated.code() != absl::StatusCode::kFailedPrecondition ||
        !replication_->is_loading() || storage_->ExpirationPauseCount() != 1) {
      co_return TestFailure("stale population activated prepared promotion");
    }

    activated =
        co_await replication_->ActivateClusterPreparedPromotion(activation);
    if (!activated.ok() || replication_->is_loading() ||
        replication_->reject_writes() || replication_->is_replica() ||
        storage_->ExpirationPauseCount() != 1) {
      co_return activated.ok()
          ? TestFailure("matching activation did not open only the role")
          : activated;
    }
    activated =
        co_await replication_->ActivateClusterPreparedPromotion(activation);
    if (!activated.ok() || storage_->ExpirationPauseCount() != 1) {
      co_return TestFailure(
          "exact activation replay repeated promotion or resumed expiration");
    }

    absl::Status expiration =
        co_await replication_->EnableClusterExpirationAuthorityUntil(
            std::chrono::nanoseconds::zero());
    if (expiration.code() != absl::StatusCode::kDeadlineExceeded) {
      co_return TestFailure("elapsed expiration lease was accepted");
    }
    expiration = co_await replication_->EnableClusterExpirationAuthorityUntil(
        std::chrono::nanoseconds::max() - std::chrono::nanoseconds(1));
    if (!expiration.ok()) co_return expiration;
    expiration = co_await replication_->RevokeClusterExpirationAuthority();
    if (!expiration.ok() || storage_->ExpirationPauseCount() != 1) {
      co_return TestFailure(
          "expiration revocation failed to preserve an outer pause");
    }

    reconciled = co_await replication_->ReconcileClusterFailoverAction(
        std::nullopt, action.action_id_);
    if (!reconciled.ok()) co_return reconciled;
    retained = co_await replication_->FindClusterFailoverPreparedContext(
        action.action_id_);
    if (retained != prepared) {
      co_return TestFailure("matching cutover replay cleared prepared context");
    }
    lavik::ClusterFailoverActionId different_action;
    different_action.fill(3);
    reconciled = co_await replication_->ReconcileClusterFailoverAction(
        std::nullopt, different_action);
    if (!reconciled.ok()) co_return reconciled;
    retained = co_await replication_->FindClusterFailoverPreparedContext(
        action.action_id_);
    if (retained.has_value()) {
      co_return TestFailure(
          "mismatched activation id retained a stale prepared context");
    }
    if (!co_await EveryReplicationLogIs(
            lavik::storage::ReplicationLogState::kActive)) {
      co_return TestFailure(
          "post-activation cleanup retired the winner replication log");
    }
    reconciled =
        co_await replication_->ReconcileClusterFailoverAction(std::nullopt);
    if (!reconciled.ok()) co_return reconciled;
    if (!co_await EveryReplicationLogIs(
            lavik::storage::ReplicationLogState::kActive)) {
      co_return TestFailure(
          "ordinary reconciliation retired the activated winner backlog");
    }
    co_return absl::OkStatus();
  }

  lavik::storage::StorageEngine* storage_ = nullptr;
  lavik::ReplicationManager* replication_ = nullptr;
  bool expect_watchdog_ = false;
  PreparedActionDisposition disposition_ =
      PreparedActionDisposition::kRetainForActivation;
  PromotionFaultBarrierPaths fault_barriers_;
  FollowOwnerSource* continuation_source_ = nullptr;
  const std::atomic<bool>* apply_paused_ = nullptr;
  absl::Status result_ = absl::OkStatus();
};

enum class NativeActionDisposition {
  kPrepare,
  kCancelWhilePreparing,
  kShutdownWhilePreparing,
};

// A real TCP boundary peer exports canonical records. Faults interrupt only
// transport; candidate storage, replay, FDS reconciliation and prepare are
// real.
class RecoveryBoundaryDonor {
 public:
  enum class Fault { kNone, kStallDiscovery, kStallPayload, kPartialPayload };
  RecoveryBoundaryDonor(
      lavik::detail::NativeRecoveryAdvertisement report,
      std::vector<std::vector<lavik::NativeHistoryRecord>> effects,
      Fault fault = Fault::kNone, unsigned parent_mode = 0)
      : report_(std::move(report)),
        effects_(std::move(effects)),
        fault_(fault),
        parent_mode_(parent_mode) {
    listener_ = ::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
    if (listener_ < 0) return;
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    if (::bind(listener_, reinterpret_cast<sockaddr*>(&address),
               sizeof(address)) != 0 ||
        ::listen(listener_, 8) != 0)
      return;
    socklen_t size = sizeof(address);
    if (::getsockname(listener_, reinterpret_cast<sockaddr*>(&address),
                      &size) != 0)
      return;
    port_ = ntohs(address.sin_port);
    thread_ = std::jthread([this](std::stop_token stop) { Run(stop); });
  }
  ~RecoveryBoundaryDonor() {
    thread_.request_stop();

    if (listener_ >= 0) (void)::shutdown(listener_, SHUT_RDWR);
    if (thread_.joinable()) thread_.join();
    {
      std::lock_guard lock(connections_mutex_);
      for (int fd : connections_) (void)::shutdown(fd, SHUT_RDWR);
    }
    for (auto& handler : handlers_) handler.request_stop();
    for (auto& handler : handlers_)
      if (handler.joinable()) handler.join();
    if (listener_ >= 0) (void)::close(listener_);
  }
  std::uint16_t port() const { return port_; }
  unsigned requests() const { return requests_.load(); }
  bool continued() const { return continued_.load(); }
  bool proved_origin() const { return proved_origin_.load(); }
  bool requested_full() const { return requested_full_.load(); }

 private:
  bool Write(int fd, std::string_view value) {
    while (!value.empty()) {
      const auto size = ::send(fd, value.data(), value.size(), MSG_NOSIGNAL);
      if (size <= 0) return false;
      value.remove_prefix(size);
    }
    return true;
  }
  bool Read(int fd, std::string& value, std::size_t bytes) {
    value.resize(bytes);
    for (std::size_t offset = 0; offset < bytes;) {
      const auto size = ::recv(fd, value.data() + offset, bytes - offset, 0);
      if (size <= 0) return false;
      offset += size;
    }
    return true;
  }
  bool Line(int fd, std::string& value) {
    value.clear();
    while (value.size() < 65536) {
      char byte;
      if (::recv(fd, &byte, 1, 0) != 1) return false;
      value.push_back(byte);
      if (value.ends_with("\r\n")) {
        value.resize(value.size() - 2);
        return true;
      }
    }
    return false;
  }
  bool Frame(int fd, std::string_view value) {
    return Write(fd, absl::StrCat(
                         "+LVR ", value.size(), " ",
                         static_cast<std::uint32_t>(absl::ComputeCrc32c(value)),
                         "\r\n")) &&
           Write(fd, value);
  }
  void Stall(int fd, std::stop_token stop) {
    while (!stop.stop_requested()) {
      pollfd event{fd, POLLIN, 0};
      if (::poll(&event, 1, 10) > 0) {
        char byte;
        if (::recv(fd, &byte, 1, 0) <= 0) return;
      }
    }
  }
  void Serve(int fd, std::stop_token stop) {
    std::string line;
    if (!Line(fd, line) || !line.starts_with('*')) return;
    const unsigned count = std::stoul(line.substr(1));
    if (count > 32) return;
    std::vector<std::string> args;
    for (unsigned i = 0; i < count; ++i) {
      if (!Line(fd, line) || !line.starts_with('$')) return;
      const auto size = std::stoul(line.substr(1));
      if (size > 65536 || !Read(fd, line, size + 2)) return;
      line.resize(size);
      args.push_back(line);
    }
    if (args[0] == "REPLCONF") {
      if (Write(fd, kNoExplicitExpiry)) Serve(fd, stop);
      return;
    }
    if (parent_mode_ != 0) {
      if (args[0] == "LVPSYNC") {
        requested_full_.store(args.size() == 17 && args[4] == "?" &&
                              args[7] == "?");
        if (parent_mode_ >= 4 && parent_mode_ <= 6) {
          // Partial has selected FULL, but an unavailable source has not yet
          // admitted destructive replacement. Old Ready must still survive.
          Stall(fd, stop);
          return;
        }
        proved_origin_.store(args.size() == 19 &&
                             args[4] == std::string(40, 'f') &&
                             args[7] == "1" && args[17] == "ORIGIN" &&
                             args[18] == std::string(40, '7'));
        const bool unchanged_owner = parent_mode_ == 7;
        if (!Write(fd, "+LVFULLRESYNC 1 " +
                           std::string(40, unchanged_owner ? 'a' : '1') + " " +
                           HexString(std::string(40, 'd')) + " " +
                           (unchanged_owner ? std::string(40, 'b')
                                            : report_.boot_id_) +
                           " " + std::string(40, unchanged_owner ? 'c' : 'f') +
                           (unchanged_owner ? " 2 " : " 1 ") +
                           std::string(40, '8') + "\r\n"))
          return;
        Stall(fd, stop);
        return;
      }
      if (args[0] == "LVFLOW") {
        if (parent_mode_ == 7) {
          Write(fd, "+LVFLOW 1 " + args[3] + " FULL ACKRANGE\r\n");
          Stall(fd, stop);
          return;
        }
        if (args.size() >= 6 && args[4] == "1" &&
            Write(fd, "+LVFLOW 1 0 CONTINUE ACKRANGE\r\n"))
          continued_.store(true);
        Stall(fd, stop);
        return;
      }
      if (args[0] != "LVPARENT" || args.size() != 19) return;
      std::string cut;
      for (auto lsn : report_.applied_) {
        if (!cut.empty()) cut += ',';
        cut += std::to_string(lsn);
      }
      if (!Write(fd, "+LVPARENT " + std::string(40, '6') + " " +
                         std::string(40, '1') + " " + report_.boot_id_ + " " +
                         std::string(40, 'f') + " " + args[16] + " " + cut +
                         " 1\r\n"))
        return;
    } else if (args.size() != 21 || args[0] != "LVRECOVER")
      return;
    if (fault_ == Fault::kStallDiscovery) {
      Stall(fd, stop);
      return;
    }
    auto encoded = lavik::detail::EncodeRecoveryAdvertisement(report_);
    if (!encoded.ok() || !Frame(fd, *encoded)) return;
    while (!stop.stop_requested() && Line(fd, line)) {
      if (parent_mode_ != 0 && line.starts_with("SWITCH ")) {
        if (parent_mode_ == 4) return;
        if (!Write(fd, "+LVSWITCH " + std::string(40, '7') + "\r\n")) return;
        if (parent_mode_ == 3)
          return;  // Close without ever consuming the final ACK.
        (void)Line(fd, line);
        return;
      }
      unsigned flow = 0;
      unsigned long long lsn = 0;
      if (std::sscanf(line.c_str(), "%u %llu", &flow, &lsn) != 2) return;
      ++requests_;
      auto found = std::ranges::find_if(effects_, [&](const auto& effect) {
        return std::ranges::any_of(effect, [&](const auto& record) {
          return record.flow_id_ == flow && record.lsn_ == lsn;
        });
      });
      if (found == effects_.end()) return;
      std::vector<lavik::NativeHistoryRecordInfo> manifest;
      for (const auto& record : *found)
        manifest.push_back(
            {record.flow_id_, record.lsn_, record.canonical_.size()});
      auto wire = lavik::detail::EncodeRecoveryEffectManifest(manifest);
      if (!wire.ok() || !Frame(fd, *wire)) return;
      if (fault_ == Fault::kStallPayload) {
        Stall(fd, stop);
        return;
      }
      for (std::size_t i = 0; i < found->size(); ++i) {
        const auto& bytes = (*found)[i].canonical_;
        if (fault_ == Fault::kPartialPayload && i + 1 == found->size()) {
          (void)Write(fd, absl::StrCat("+LVR ", bytes.size(), " ",
                                       static_cast<std::uint32_t>(
                                           absl::ComputeCrc32c(bytes)),
                                       "\r\n"));
          (void)Write(fd, std::string_view(bytes).substr(0, bytes.size() / 2));
          return;
        }
        if (!Frame(fd, bytes)) return;
      }
    }
  }
  void Run(std::stop_token stop) {
    while (!stop.stop_requested()) {
      pollfd event{listener_, POLLIN, 0};
      if (::poll(&event, 1, 10) <= 0) continue;
      const int fd = ::accept4(listener_, nullptr, nullptr, SOCK_CLOEXEC);
      if (fd < 0) continue;
      {
        std::lock_guard lock(connections_mutex_);
        connections_.push_back(fd);
      }
      handlers_.emplace_back([this, fd](std::stop_token handler_stop) {
        timeval timeout{2, 0};
        (void)::setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &timeout,
                           sizeof(timeout));
        (void)::setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &timeout,
                           sizeof(timeout));
        Serve(fd, handler_stop);
        {
          std::lock_guard lock(connections_mutex_);
          std::erase(connections_, fd);
        }
        (void)::close(fd);
      });
    }
  }
  lavik::detail::NativeRecoveryAdvertisement report_;
  std::vector<std::vector<lavik::NativeHistoryRecord>> effects_;
  Fault fault_;
  int listener_ = -1;
  std::uint16_t port_ = 0;
  unsigned parent_mode_ = 0;
  std::atomic<bool> continued_{false}, proved_origin_{false};
  std::atomic<bool> requested_full_{false};
  std::mutex connections_mutex_;
  std::vector<int> connections_;
  std::vector<std::jthread> handlers_;
  std::atomic<unsigned> requests_{0};
  std::jthread thread_;
};

std::string RecoveryCommand(std::initializer_list<std::string> args) {
  std::string raw = "LRC1";
  raw.push_back(1);
  raw.push_back(0);
  raw.push_back(static_cast<char>(args.size()));
  raw.push_back(0);
  for (const auto& arg : args)
    for (unsigned shift = 0; shift < 32; shift += 8)
      raw.push_back(static_cast<char>(arg.size() >> shift));
  for (const auto& arg : args) raw.append(arg);
  return raw;
}

struct NativeProtocolProbe {
  std::shared_ptr<bycorf::TcpStream> stream_;
  int peer_fd_ = -1;
  bool done_ = false;
  absl::Status status_;
  ~NativeProtocolProbe() {
    if (peer_fd_ >= 0) (void)::close(peer_fd_);
  }
};

absl::StatusOr<std::shared_ptr<NativeProtocolProbe>> OpenNativeProbe(
    bycorf::Worker& worker) {
  const int listener = ::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
  if (listener < 0) return absl::ErrnoToStatus(errno, "socket");
  struct ListenerGuard {
    int fd_;
    ~ListenerGuard() { (void)::close(fd_); }
  } listener_guard{listener};
  sockaddr_in address{};
  address.sin_family = AF_INET;
  address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  address.sin_port = 0;
  if (::bind(listener, reinterpret_cast<const sockaddr*>(&address),
             sizeof(address)) != 0 ||
      ::listen(listener, 1) != 0) {
    return absl::ErrnoToStatus(errno, "bind/listen");
  }
  socklen_t size = sizeof(address);
  if (::getsockname(listener, reinterpret_cast<sockaddr*>(&address), &size) !=
      0) {
    return absl::ErrnoToStatus(errno, "getsockname");
  }
  const int peer = ::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
  if (peer < 0) return absl::ErrnoToStatus(errno, "peer socket");
  if (::connect(peer, reinterpret_cast<const sockaddr*>(&address),
                sizeof(address)) != 0) {
    const absl::Status failure = absl::ErrnoToStatus(errno, "connect");
    (void)::close(peer);
    return failure;
  }
  const int accepted =
      ::accept4(listener, nullptr, nullptr, SOCK_CLOEXEC | SOCK_NONBLOCK);
  if (accepted < 0) {
    const absl::Status failure = absl::ErrnoToStatus(errno, "accept");
    (void)::close(peer);
    return failure;
  }
  const int flags = ::fcntl(peer, F_GETFL, 0);
  if (flags < 0 || ::fcntl(peer, F_SETFL, flags | O_NONBLOCK) != 0) {
    const absl::Status failure = absl::ErrnoToStatus(errno, "fcntl");
    (void)::close(peer);
    (void)::close(accepted);
    return failure;
  }
  bycorf::Connection connection;
  connection.worker_ = &worker;
  connection.file_.fd_ = accepted;
  connection.closed_ = false;
  bycorf::Connection* registered = worker.AddConnection(std::move(connection));
  if (registered == nullptr) {
    (void)::close(peer);
    (void)::close(accepted);
    return absl::InternalError("could not register native test connection");
  }
  auto probe = std::make_shared<NativeProtocolProbe>();
  probe->stream_ = std::make_shared<bycorf::TcpStream>(registered);
  probe->peer_fd_ = peer;
  return probe;
}

bycorf::Task<absl::Status> ServeNativeProbe(
    lavik::ReplicationManager* replication,
    std::shared_ptr<NativeProtocolProbe> probe, std::vector<std::string> args) {
  static std::atomic<std::uint64_t> client_id{1234};
  probe->status_ = co_await replication->ServeNativeConnection(
      *probe->stream_, std::move(args), client_id.fetch_add(1), "127.0.0.1",
      false);
  probe->stream_->Close().IgnoreError();
  probe->done_ = true;
  co_return absl::OkStatus();
}

bycorf::Task<absl::StatusOr<std::string>> ReadNativeProbe(
    const std::shared_ptr<NativeProtocolProbe>& probe, std::size_t bytes = 0) {
  std::string value;
  const auto deadline = std::chrono::steady_clock::now() + 5s;
  while (bytes == 0 ? !value.ends_with("\r\n") : value.size() < bytes) {
    char buffer[4096];
    const auto count = ::recv(
        probe->peer_fd_, buffer,
        bytes == 0 ? 1 : std::min(sizeof(buffer), bytes - value.size()), 0);
    if (count > 0) {
      value.append(buffer, count);
      continue;
    }
    if (count == 0)
      co_return absl::UnavailableError("native protocol probe closed");
    if (errno != EINTR && errno != EAGAIN && errno != EWOULDBLOCK)
      co_return absl::ErrnoToStatus(errno, "native probe recv");
    if (std::chrono::steady_clock::now() >= deadline)
      co_return absl::DeadlineExceededError("native protocol probe stalled");
    auto status = co_await bycorf::SleepFor(*bycorf::ThisWorker().self_, 1ms);
    if (!status.ok()) co_return status;
  }
  if (bytes == 0) value.resize(value.size() - 2);
  co_return value;
}

bycorf::Task<absl::StatusOr<std::string>> ReadNativeProbeFrame(
    const std::shared_ptr<NativeProtocolProbe>& probe) {
  auto header = co_await ReadNativeProbe(probe);
  if (!header.ok()) co_return header.status();
  unsigned long long bytes = 0;
  unsigned crc = 0;
  if (std::sscanf(header->c_str(), "+LVR %llu %u", &bytes, &crc) != 2 ||
      bytes == 0 || bytes > 256 * 1024)
    co_return TestFailure("invalid native probe frame");
  auto payload = co_await ReadNativeProbe(probe, bytes);
  if (!payload.ok()) co_return payload.status();
  if (static_cast<std::uint32_t>(absl::ComputeCrc32c(*payload)) != crc)
    co_return TestFailure("native probe frame CRC mismatch");
  co_return *payload;
}

bycorf::Task<absl::Status> JoinNativeProbe(
    const std::shared_ptr<NativeProtocolProbe>& probe) {
  const auto deadline = std::chrono::steady_clock::now() + 5s;
  while (!probe->done_) {
    if (std::chrono::steady_clock::now() >= deadline)
      co_return absl::DeadlineExceededError(
          "native protocol probe did not join");
    auto waited = co_await bycorf::SleepFor(*bycorf::ThisWorker().self_, 1ms);
    if (!waited.ok()) co_return waited;
  }
  co_return absl::OkStatus();
}

class CandidateRecoveryService final : public bycorf::Service {
 public:
  CandidateRecoveryService(lavik::storage::StorageEngine* storage,
                           lavik::ReplicationManager* replication,
                           std::vector<lavik::ClusterRecoveryPeer> donors,
                           std::vector<std::uint64_t> expected, bool replace,
                           bool expired, bool stall,
                           RecoveryBoundaryDonor* parent = nullptr,
                           unsigned parent_mode = 0, unsigned protocol_mode = 0)
      : storage_(storage),
        replication_(replication),
        donors_(std::move(donors)),
        expected_(std::move(expected)),
        replace_(replace),
        expired_(expired),
        stall_(stall),
        parent_(parent),
        parent_mode_(parent_mode),
        protocol_mode_(protocol_mode) {}
  void Prepare(unsigned) override {}
  void Stop() noexcept override {}
  const absl::Status& result() const { return result_; }
  bycorf::Task<absl::Status> Run(bycorf::Worker& worker,
                                 bycorf::ServiceContext) override {
    lavik::BindMemoryAccountingShard(worker.id());
    lavik::tx::TxRuntime::Get()->shard(worker.id()).Bind(worker);
    result_ = co_await storage_->InitializeWorker(worker);
    if (result_.ok()) {
      replication_->StorageReady(worker);
      result_ = co_await Exercise();
    }
    replication_->RequestShutdown();
    auto joined = co_await replication_->QuiesceForShutdown();
    if (result_.ok()) result_ = joined;
    worker.RequestStop();
    co_return result_;
  }

 private:
  bycorf::Task<absl::Status> Exercise() {
    const auto local = co_await replication_->ObserveIdentity();
    const auto manifest = lavik::PopulationManifest::Create({});
    if (!manifest.ok()) co_return manifest.status();
    lavik::DesiredClusterFailoverAction action;
    action.transition_id_.fill(1);
    action.action_id_.fill(2);
    action.transition_revision_ = 7;
    action.mode_ = lavik::ClusterFailoverMode::kUncontrolled;
    action.target_term_ = action.committed_group_term_ = 2;
    action.group_id_ = std::string(40, 'd');
    action.candidate_node_id_ = local.local_node_id_;
    action.candidate_assignment_id_ = "candidate-assignment";
    action.candidate_boot_id_ = local.boot_id_;
    action.domain_ = {1,
                      std::string(40, 'a'),
                      "source-assignment",
                      std::string(40, 'b'),
                      std::string(40, 'c'),
                      2};
    action.manifest_revision_ = 1;
    action.manifest_id_ = manifest->id();
    action.partition_replication_epoch_ = 23;
    const auto now = std::chrono::duration_cast<std::chrono::milliseconds>(
                         std::chrono::system_clock::now().time_since_epoch())
                         .count();
    action.recovery_deadline_unix_ms_ =
        now + (expired_ ? 0 : (stall_ ? 300 : 1500));
    auto members = donors_;
    members.push_back(
        {{local.local_node_id_, action.candidate_assignment_id_}, {}});
    lavik::DesiredClusterRecovery scope{action, local.local_node_id_,
                                        action.candidate_assignment_id_,
                                        local.boot_id_, members};
    auto status = co_await replication_->ReconcileClusterRecovery(scope);
    if (!status.ok()) co_return status;
    status = co_await replication_->ReconcileClusterFailoverAction(action);
    if (!status.ok()) co_return status;
    if (replace_) {
      status = co_await bycorf::SleepFor(*bycorf::ThisWorker().self_, 70ms);
      if (!status.ok()) co_return status;
      action.action_id_.fill(3);
      ++action.transition_revision_;
      scope.action_ = action;
      status = co_await replication_->ReconcileClusterRecovery(scope);
      if (!status.ok()) co_return status;
      status = co_await replication_->ReconcileClusterFailoverAction(action);
      if (!status.ok()) co_return status;
    }
    const auto wait_until = std::chrono::steady_clock::now() + 5s;
    lavik::ClusterFailoverActionStatus observed;
    do {
      observed = co_await CheckedFailover(*replication_);
      if (observed.state_ ==
          lavik::ClusterFailoverActionState::kRecoveryComplete)
        break;
      if (observed.state_ == lavik::ClusterFailoverActionState::kFailed)
        co_return TestFailure(observed.failure_detail_);
      status = co_await bycorf::SleepFor(*bycorf::ThisWorker().self_, 1ms);
      if (!status.ok()) co_return status;
    } while (std::chrono::steady_clock::now() < wait_until);
    if (observed.state_ !=
            lavik::ClusterFailoverActionState::kRecoveryComplete ||
        !observed.recovery_.has_value())
      co_return TestFailure("candidate did not finish bounded recovery");
    if (observed.action_->action_id_ != action.action_id_ ||
        observed.action_->recovery_deadline_unix_ms_ !=
            action.recovery_deadline_unix_ms_)
      co_return TestFailure(
          "replacement changed cutoff or retained the old action report");
    if (stall_) {
      // The shared deadline includes cold population preparation and DNS.
      // It may expire before even the first complete donor effect is applied.
      // Check the report against stored effects, rather than assuming that
      // effect always wins a 300 ms race on a loaded test host. The second
      // donor never sends its payload, so it must remain absent in either cut.
      auto first = co_await storage_->Get(0, "recovery-a");
      if (!first.ok() && !absl::IsNotFound(first.status()))
        co_return first.status();
      if (first.ok()) {
        const auto bytes = first->value_bytes();
        if (std::string_view(reinterpret_cast<const char*>(bytes.data()),
                             bytes.size()) != "value")
          co_return TestFailure("recovery stored an incomplete donor effect");
      }
      auto second = co_await storage_->Get(0, "recovery-b");
      if (second.ok())
        co_return TestFailure("stalled donor advanced without a payload");
      if (!absl::IsNotFound(second.status())) co_return second.status();
      expected_ = {first.ok() ? 2U : 1U, 1U};
    }
    if (observed.recovery_->applied_next_lsns_ != expected_)
      co_return TestFailure(
          absl::StrCat("candidate reported wrong complete cut: ",
                       observed.recovery_->applied_next_lsns_[0], ",",
                       observed.recovery_->applied_next_lsns_[1]));
    if ((stall_ || expired_) &&
        observed.recovery_->completion_reason_ != "deadline")
      co_return TestFailure("stalled recovery did not use its shared deadline");

    if (protocol_mode_ == 8) {
      status = co_await ExerciseDonor(action);
      if (!status.ok()) co_return status;
    }
    // Meta authorization is modeled only after the actual terminal recovery
    // report. The real durability kernel must freeze A_final, including when
    // E was unreachable, and create a child with a different local flow count.
    status = co_await replication_->ReconcileClusterRecovery(std::nullopt);
    if (!status.ok()) co_return status;
    if (parent_ != nullptr) co_return co_await ExercisePartial(action);
    action.authorized_revision_ = 9;
    action.transition_revision_ = 9;
    status = co_await replication_->ReconcileClusterFailoverAction(action);
    if (!status.ok()) co_return status;
    do {
      observed = co_await CheckedFailover(*replication_);
      if (observed.state_ == lavik::ClusterFailoverActionState::kPrepared)
        break;
      if (observed.state_ == lavik::ClusterFailoverActionState::kFailed)
        co_return TestFailure(observed.failure_detail_);
      status = co_await bycorf::SleepFor(*bycorf::ThisWorker().self_, 1ms);
      if (!status.ok()) co_return status;
    } while (std::chrono::steady_clock::now() < wait_until);
    if (!observed.prepared_.has_value() ||
        observed.prepared_->promotion_.frozen_applied_next_lsns_ != expected_)
      co_return TestFailure("promotion did not freeze actual recovery Applied");
    if (protocol_mode_ == 9) co_return co_await ExerciseParentSource(action);
    co_return absl::OkStatus();
  }
  bycorf::Task<absl::Status> ExerciseDonor(
      const lavik::DesiredClusterFailoverAction& candidate) {
    auto action = candidate;
    action.candidate_node_id_ = std::string(40, '1');
    action.candidate_assignment_id_ = "donor-a";
    action.candidate_boot_id_ = std::string(40, '4');
    action.action_id_.fill(7);
    action.recovery_deadline_unix_ms_ =
        std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::system_clock::now().time_since_epoch())
            .count() +
        2000;
    auto members = donors_;
    members.push_back(
        {{candidate.candidate_node_id_, candidate.candidate_assignment_id_},
         {}});
    lavik::DesiredClusterRecovery scope{action, candidate.candidate_node_id_,
                                        candidate.candidate_assignment_id_,
                                        candidate.candidate_boot_id_, members};
    auto status = co_await replication_->ReconcileClusterRecovery(scope);
    if (!status.ok()) co_return status;
    const auto args = std::vector<std::string>{
        "LVRECOVER",
        "1",
        action.group_id_,
        "2",
        "01010101010101010101010101010101",
        "07070707070707070707070707070707",
        action.candidate_node_id_,
        action.candidate_assignment_id_,
        action.candidate_boot_id_,
        candidate.candidate_node_id_,
        candidate.candidate_assignment_id_,
        "1",
        action.domain_.source_node_id_,
        action.domain_.source_assignment_id_,
        action.domain_.source_boot_id_,
        action.domain_.source_history_id_,
        "2",
        "1",
        action.manifest_id_.Hex(),
        "23",
        std::to_string(*action.recovery_deadline_unix_ms_)};
    auto& worker = *bycorf::ThisWorker().self_;
    auto denied = OpenNativeProbe(worker);
    if (!denied.ok()) co_return denied.status();
    auto stale = args;
    stale[5] = "08080808080808080808080808080808";
    worker.Spawn(ServeNativeProbe(replication_, *denied, stale));
    status = co_await JoinNativeProbe(*denied);
    if (!status.ok()) co_return status;
    if ((*denied)->status_.code() != absl::StatusCode::kPermissionDenied)
      co_return TestFailure("donor accepted a stale recovery action");
    auto probe = OpenNativeProbe(worker);
    if (!probe.ok()) co_return probe.status();
    worker.Spawn(ServeNativeProbe(replication_, *probe, args));
    auto frame = co_await ReadNativeProbeFrame(*probe);
    if (!frame.ok()) co_return frame.status();
    auto report = lavik::detail::DecodeRecoveryAdvertisement(*frame);
    if (!report.ok() || report->applied_ != expected_ ||
        report->boot_id_ != candidate.candidate_boot_id_ ||
        !lavik::detail::RecoveryCovers(*report, 0, 1))
      co_return TestFailure(
          "real donor did not advertise its complete applied retained history");
    if (::send((*probe)->peer_fd_, "0 1\r\n", 5, MSG_NOSIGNAL) != 5)
      co_return TestFailure("donor request failed");
    frame = co_await ReadNativeProbeFrame(*probe);
    if (!frame.ok()) co_return frame.status();
    auto effect = lavik::detail::DecodeRecoveryEffectManifest(*frame);
    if (!effect.ok() || effect->size() != 1 || effect->front().lsn_ != 1 ||
        effect->front().flow_id_ != 0)
      co_return TestFailure(
          "real donor returned the wrong complete effect manifest");
    frame = co_await ReadNativeProbeFrame(*probe);
    if (!frame.ok()) co_return frame.status();
    if (*frame != RecoveryCommand({"SET", "recovery-a", "value"}))
      co_return TestFailure("real donor changed original canonical bytes");
    // No serving lease was granted: ordinary native cascading remains closed.
    auto ordinary = OpenNativeProbe(worker);
    if (!ordinary.ok()) co_return ordinary.status();
    worker.Spawn(
        ServeNativeProbe(replication_, *ordinary,
                         {"LVPSYNC", "1", "?", "?", "?", "?", "?", "?"}));
    status = co_await JoinNativeProbe(*ordinary);
    if (!status.ok()) co_return status;
    if ((*ordinary)->status_.ok())
      co_return TestFailure(
          "read-only donor capability opened ordinary source export");
    status = co_await replication_->ReconcileClusterRecovery(std::nullopt);
    if (!status.ok()) co_return status;
    status = co_await JoinNativeProbe(*probe);
    if (!status.ok()) co_return status;
    const auto population = co_await CheckedPopulation(*replication_);
    if (!population.failover_candidate_eligible_ ||
        population.applied_next_lsns_ != expected_)
      co_return TestFailure("donor revocation changed its candidate proof");
    co_return absl::OkStatus();
  }

  bycorf::Task<absl::Status> ExerciseParentSource(
      const lavik::DesiredClusterFailoverAction& action) {
    auto status = co_await replication_->ReconcileClusterFailoverAction(
        std::nullopt, action.action_id_);
    if (!status.ok()) co_return status;
    lavik::ClusterFailoverActivation activation{
        .action_id_ = action.action_id_,
        .group_id_ = action.group_id_,
        .candidate_node_id_ = action.candidate_node_id_,
        .candidate_assignment_id_ = action.candidate_assignment_id_,
        .candidate_boot_id_ = action.candidate_boot_id_,
        .target_term_ = 2,
        .manifest_revision_ = 1,
        .manifest_id_ = action.manifest_id_,
        .partition_replication_epoch_ = 23,
    };
    status =
        co_await replication_->ActivateClusterPreparedPromotion(activation);
    if (!status.ok()) co_return status;
    lavik::DesiredClusterUpstream follow{
        .group_id_ = action.group_id_,
        .group_term_ = 2,
        .local_node_id_ = action.candidate_node_id_,
        .local_assignment_id_ = action.candidate_assignment_id_,
        .local_boot_id_ = action.candidate_boot_id_,
        .owner_node_id_ = action.candidate_node_id_,
        .owner_assignment_id_ = action.candidate_assignment_id_,
        .manifest_revision_ = 1,
        .manifest_id_ = action.manifest_id_,
        .partition_replication_epoch_ = 23,
        .members_ = {{action.candidate_node_id_,
                      action.candidate_assignment_id_},
                     {std::string(40, '1'), "target-assignment"}},
    };
    status = co_await replication_->ReconcileClusterFollowOwner(follow);
    if (!status.ok()) co_return status;
    auto& worker = *bycorf::ThisWorker().self_;
    auto args = std::vector<std::string>{"LVPARENT",
                                         "1",
                                         action.group_id_,
                                         "2",
                                         std::string(40, '1'),
                                         "target-assignment",
                                         std::string(40, '4'),
                                         action.candidate_node_id_,
                                         action.candidate_assignment_id_,
                                         "1",
                                         action.manifest_id_.Hex(),
                                         "23",
                                         "1",
                                         action.domain_.source_node_id_,
                                         action.domain_.source_assignment_id_,
                                         action.domain_.source_boot_id_,
                                         action.domain_.source_history_id_,
                                         "2",
                                         "1,1"};
    auto denied = OpenNativeProbe(worker);
    if (!denied.ok()) co_return denied.status();
    worker.Spawn(ServeNativeProbe(replication_, *denied, args));
    status = co_await JoinNativeProbe(*denied);
    if (!status.ok()) co_return status;
    if ((*denied)->status_.code() != absl::StatusCode::kPermissionDenied)
      co_return TestFailure(
          "parent export ignored its finite source lease gate");
    status = co_await replication_->EnableClusterRebuildSourceAdmissionUntil(
        (lavik::cluster::LeaseClockNow() + 5s).time_since_epoch());
    if (!status.ok()) co_return status;
    auto probe = OpenNativeProbe(worker);
    if (!probe.ok()) co_return probe.status();
    worker.Spawn(ServeNativeProbe(replication_, *probe, args));
    auto hello = co_await ReadNativeProbe(*probe);
    if (!hello.ok()) co_return hello.status();
    if (!hello->starts_with("+LVPARENT ") || !hello->ends_with(" 2,2 1"))
      co_return TestFailure(
          absl::StrCat("promoted Owner did not expose actual parent boundary "
                       "and independent child layout: ",
                       *hello));
    auto frame = co_await ReadNativeProbeFrame(*probe);
    if (!frame.ok()) co_return frame.status();
    auto report = lavik::detail::DecodeRecoveryAdvertisement(*frame);
    if (!report.ok() || !lavik::detail::RecoveryCovers(*report, 0, 1))
      co_return TestFailure(
          "promotion discarded usable parent effects before child activation");
    if (::send((*probe)->peer_fd_, "0 1\r\n", 5, MSG_NOSIGNAL) != 5)
      co_return TestFailure("parent replay request failed");
    frame = co_await ReadNativeProbeFrame(*probe);
    if (!frame.ok()) co_return frame.status();
    frame = co_await ReadNativeProbeFrame(*probe);
    if (!frame.ok()) co_return frame.status();
    if (*frame != RecoveryCommand({"SET", "recovery-a", "value"}))
      co_return TestFailure("parent replay changed original canonical bytes");
    if (::send((*probe)->peer_fd_, "SWITCH 2,2\r\n", 12, MSG_NOSIGNAL) != 12)
      co_return TestFailure("switch request failed");
    auto switched = co_await ReadNativeProbe(*probe);
    if (!switched.ok()) co_return switched.status();
    if (!switched->starts_with("+LVSWITCH "))
      co_return TestFailure("parent switch was not accepted");
    const auto capability = switched->substr(10);
    // Drop the final ACK. The same boot can still prove the untouched child
    // origin through the ordinary native control and flow handshake.
    (void)::shutdown((*probe)->peer_fd_, SHUT_RDWR);
    status = co_await JoinNativeProbe(*probe);
    if (!status.ok()) co_return status;
    const auto local = co_await replication_->ObserveIdentity();
    auto control = OpenNativeProbe(worker);
    if (!control.ok()) co_return control.status();
    worker.Spawn(ServeNativeProbe(
        replication_, *control,
        {"LVPSYNC", "1", "?" + std::string(40, '1') + ":6380",
         HexString(action.group_id_), local.local_history_id_,
         std::string(40, '5'), std::string(40, '4'), "1", "FOLLOW",
         action.group_id_, "target-assignment", action.candidate_assignment_id_,
         "2", action.candidate_node_id_, "1", action.manifest_id_.Hex(), "23",
         "ORIGIN", capability}));
    hello = co_await ReadNativeProbe(*control);
    if (!hello.ok()) co_return hello.status();
    std::vector<std::string> words;
    std::istringstream parsed(*hello);
    for (std::string word; parsed >> word;) words.push_back(word);
    if (words.size() != 8)
      co_return TestFailure("child control handshake failed");
    auto flow = OpenNativeProbe(worker);
    if (!flow.ok()) co_return flow.status();
    worker.Spawn(ServeNativeProbe(
        replication_, *flow,
        {"LVFLOW", "1", words[1], "0", "1", "0", words[7], "ACKRANGE"}));
    auto selected = co_await ReadNativeProbe(*flow);
    if (!selected.ok()) co_return selected.status();
    if (!selected->ends_with(" CONTINUE ACKRANGE"))
      co_return TestFailure(
          "proved child origin fell back to FULL after ACK loss");
    status = co_await replication_->RevokeClusterRebuildSourceAuthorizations();
    if (!status.ok()) co_return status;
    status = co_await JoinNativeProbe(*control);
    if (!status.ok()) co_return status;
    status = co_await JoinNativeProbe(*flow);
    if (!status.ok()) co_return status;
    co_return absl::OkStatus();
  }

  bycorf::Task<absl::Status> ExercisePartial(
      const lavik::DesiredClusterFailoverAction& action) {
    auto status =
        co_await replication_->ReconcileClusterFailoverAction(std::nullopt);
    if (!status.ok()) co_return status;
    lavik::DesiredClusterUpstream follow{
        .group_id_ = action.group_id_,
        .group_term_ = 2,
        .local_node_id_ = action.candidate_node_id_,
        .local_assignment_id_ = action.candidate_assignment_id_,
        .local_boot_id_ = action.candidate_boot_id_,
        .owner_node_id_ = std::string(40, '1'),
        .owner_assignment_id_ = "new-owner",
        .owner_endpoint_ = lavik::ReplicaOfConfig{"localhost", parent_->port()},
        .manifest_revision_ = action.manifest_revision_,
        .manifest_id_ = action.manifest_id_,
        .partition_replication_epoch_ = action.partition_replication_epoch_,
        .members_ = {{action.candidate_node_id_,
                      action.candidate_assignment_id_},
                     {std::string(40, '1'), "new-owner"}},
    };
    if (parent_mode_ == 7) {
      follow.group_term_ = 1;
      follow.owner_node_id_ = action.domain_.source_node_id_;
      follow.owner_assignment_id_ = action.domain_.source_assignment_id_;
      follow.members_.back() = {follow.owner_node_id_,
                                follow.owner_assignment_id_};
    }
    status = co_await replication_->ReconcileClusterFollowOwner(follow);
    if (!status.ok()) co_return status;
    const bool switched = parent_mode_ <= 3;
    const auto deadline = std::chrono::steady_clock::now() + 5s;
    lavik::ClusterPopulationStatus population;
    do {
      population = co_await CheckedPopulation(*replication_);
      if (switched ? parent_->continued()
          : parent_mode_ == 7
              ? (storage_->ReplicaRecoveryFenced() &&
                 population.state_ == lavik::ReplicationGroupState::kRebuilding)
              : parent_->requested_full())
        break;
      status = co_await bycorf::SleepFor(*bycorf::ThisWorker().self_, 1ms);
      if (!status.ok()) co_return status;
    } while (std::chrono::steady_clock::now() < deadline);
    if (switched && (!parent_->continued() || !parent_->proved_origin()))
      co_return TestFailure(
          "HistorySwitch did not continue at its proved initial child cursor");
    if (!switched && !parent_->requested_full())
      co_return TestFailure(
          "FULL fallback advertised an old resume or origin proof");
    if (parent_mode_ == 7 &&
        (!storage_->ReplicaRecoveryFenced() ||
         population.state_ != lavik::ReplicationGroupState::kRebuilding ||
         population.ready_token_.has_value()))
      co_return TestFailure("recovered Active did not admit destructive FULL");
    status = co_await replication_->ReconcileClusterFollowOwner(std::nullopt);
    if (!status.ok()) co_return status;
    population = co_await CheckedPopulation(*replication_);
    if (parent_mode_ == 7) {
      if (population.ready_token_.has_value() ||
          population.applied_next_lsns_.has_value() ||
          !storage_->ReplicaRecoveryFenced())
        co_return TestFailure("cancelled FULL revived recovered Active proof");
      co_return absl::OkStatus();
    }
    const auto expected = switched ? std::vector<std::uint64_t>{1}
                          : parent_mode_ == 4
                              ? std::vector<std::uint64_t>{2, 2}
                              : std::vector<std::uint64_t>{1, 1};
    const auto history =
        switched ? std::string(40, 'f') : action.domain_.source_history_id_;
    if (!population.ready_token_.has_value() ||
        population.state_ != lavik::ReplicationGroupState::kReady ||
        population.ready_token_->identity().source_history_id_ != history ||
        population.applied_next_lsns_ != expected ||
        !population.failover_candidate_eligible_ ||
        storage_->ReplicaRecoveryFenced()) {
      co_return TestFailure(
          "Owner loss during reparent did not retain the exact complete domain "
          "and cursor");
    }
    if (switched) {
      if (population.recovered_)
        co_return TestFailure(
            "completed HistorySwitch retained old recovery state");
      // The next canonical child event uses the live population, never a
      // stale FULL staging apply context left by clean recovery.
      lavik::ReplicatedCommand child;
      child.args_ = {"SET", "child-after-switch", "value"};
      status = co_await lavik::ApplyReplicatedCommand(child, 0);
      if (!status.ok()) co_return status;
    }
    co_return absl::OkStatus();
  }
  lavik::storage::StorageEngine* storage_;
  lavik::ReplicationManager* replication_;
  std::vector<lavik::ClusterRecoveryPeer> donors_;
  std::vector<std::uint64_t> expected_;
  bool replace_, expired_, stall_;
  RecoveryBoundaryDonor* parent_ = nullptr;
  unsigned parent_mode_ = 0;
  unsigned protocol_mode_ = 0;
  absl::Status result_;
};

void RunCandidateRecoveryCase(unsigned mode, unsigned parent_mode = 0,
                              bool recovered = false) {
#if !LAVIK_TEST_FAULTS_AVAILABLE
  GTEST_SKIP() << "requires the complete-population seed fault seam";
#endif
  ASSERT_EQ(::setenv("LAVIK_REPLICATION_SEED_READY_RECOVERY_CANDIDATE",
                     "02020202020202020202020202020202", 1),
            0);
  if (recovered)
    ASSERT_EQ(::setenv("LAVIK_REPLICATION_SEED_CLEAN_RECOVERED_CANDIDATE",
                       "02020202020202020202020202020202", 1),
              0);
  struct Reset {
    ~Reset() {
      (void)::unsetenv("LAVIK_REPLICATION_SEED_CLEAN_RECOVERED_CANDIDATE");
      (void)::unsetenv("LAVIK_REPLICATION_SEED_READY_RECOVERY_CANDIDATE");
    }
  } reset;
  using Fault = RecoveryBoundaryDonor::Fault;
  const bool tx = mode == 6 || mode == 7;
  auto envelope = lavik::EncodeReplicationTransactionEnvelope({17, 0, {0, 1}});
  ASSERT_TRUE(envelope.ok());
  std::vector<std::vector<lavik::NativeHistoryRecord>> first_effects;
  if (tx)
    first_effects = {
        {{0, 1, RecoveryCommand({*envelope, "SET", "recovery-tx", "value"})},
         {1, 1, RecoveryCommand({*envelope})}}};
  else
    first_effects = {{{0, 1, RecoveryCommand({"SET", "recovery-a", "value"})}}};
  lavik::detail::NativeRecoveryAdvertisement first_report{
      std::string(40, '4'),
      tx ? std::vector<std::uint64_t>{2, 2} : std::vector<std::uint64_t>{2, 1},
      {{{1, 2}},
       tx ? std::vector<lavik::NativeHistoryRange>{{1, 2}}
          : std::vector<lavik::NativeHistoryRange>{}}};
  RecoveryBoundaryDonor first(
      first_report, first_effects,
      mode == 7 ? Fault::kPartialPayload : Fault::kNone);
  const auto second_fault = mode == 1 || mode == 4 ? Fault::kStallPayload
                            : mode == 2            ? Fault::kPartialPayload
                                                   : Fault::kNone;
  RecoveryBoundaryDonor second(
      {std::string(40, '5'),
       {1, tx ? 1U : 2U},
       {{},
        tx ? std::vector<lavik::NativeHistoryRange>{}
           : std::vector<lavik::NativeHistoryRange>{{1, 2}}}},
      {{{1, 1, RecoveryCommand({"SET", "recovery-b", "value"})}}},
      second_fault);
  RecoveryBoundaryDonor silent({std::string(40, '6'), {9, 9}, {{}, {}}}, {},
                               Fault::kStallDiscovery);
  ASSERT_NE(first.port(), 0);
  ASSERT_NE(second.port(), 0);
  ASSERT_NE(silent.port(), 0);
  std::vector<lavik::ClusterRecoveryPeer> donors{
      {{std::string(40, '1'), "donor-a"}, {"localhost", first.port()}},
      {{std::string(40, '2'), "donor-b"}, {"127.0.0.1", second.port()}}};
  if (mode == 3)
    donors.push_back(
        {{std::string(40, '3'), "silent"}, {"127.0.0.1", silent.port()}});
  lavik::test::TempDirectory directory("candidate-recovery");
  const auto data = directory.path() / "node.data";
  lavik::test::CreateDataFile(data, 128 * kMiB);
  lavik::storage::StorageEngineOptions storage_options;
  storage_options.data_files_ = {data.string()};
  storage_options.expiration_authority_ = false;
  storage_options.buffers_.registered_bytes_ = 64 * kMiB;
  storage_options.replication_publish_queue_bytes_ = 16 * kMiB;
  lavik::storage::StorageEngine storage(std::move(storage_options));
  lavik::InitWorkerMetrics(1);
  ASSERT_TRUE(lavik::InitMemoryLimit(1024 * kMiB, 1).ok());
  ASSERT_TRUE(storage.Prepare(1).ok());
  lavik::ReplicationOptions options;
  options.meta_managed_ = true;
  options.node_id_override_ = std::string(40, '9');
  lavik::ReplicationManager replication(&storage, std::move(options),
                                        std::nullopt);
  lavik::InitStorage(&storage, &replication);
  EnsureTxRuntime();
  std::vector<std::uint64_t> expected =
      mode == 5 || mode == 7                ? std::vector<std::uint64_t>{1, 1}
      : mode == 1 || mode == 2 || mode == 4 ? std::vector<std::uint64_t>{2, 1}
                                            : std::vector<std::uint64_t>{2, 2};
  std::unique_ptr<RecoveryBoundaryDonor> parent;
  if (parent_mode != 0) {
    lavik::detail::NativeRecoveryAdvertisement report{
        std::string(40, '4'),
        parent_mode == 1 ? std::vector<std::uint64_t>{1, 1}
                         : std::vector<std::uint64_t>{2, 2},
        {{}, {}}};
    std::vector<std::vector<lavik::NativeHistoryRecord>> effects;
    if (parent_mode != 1 && parent_mode != 6) {
      report.coverage_ = {{{1, 2}}, {{1, 2}}};
      effects = {
          {{0, 1, RecoveryCommand({*envelope, "SET", "partial-tx", "value"})},
           {1, 1, RecoveryCommand({*envelope})}}};
    }
    parent = std::make_unique<RecoveryBoundaryDonor>(
        report, effects,
        parent_mode == 5 ? Fault::kPartialPayload : Fault::kNone, parent_mode);
  }
  CandidateRecoveryService service(
      &storage, &replication, std::move(donors), expected, mode == 4, mode == 5,
      mode == 1 || mode == 4, parent.get(), parent_mode, mode);
  bycorf::Server server;
  server.AddService(&service);
  bycorf::ServerOptions runtime;
  runtime.thread_count_ = 1;
  runtime.pin_workers_ = false;
  runtime.recv_buffer_count_ = 0;
  ASSERT_TRUE(server.Start(runtime).ok());
  server.WaitUntilStopped();
  EXPECT_TRUE(service.result().ok()) << service.result();
}

TEST(ReplicationManagerIntegrationTest,
     RecoveredCandidateAppliesAndRetainsDonorEvents) {
  RunCandidateRecoveryCase(8, 0, true);
}
TEST(ReplicationManagerIntegrationTest,
     RecoveredCandidateReplaysParentAndAppliesChild) {
  RunCandidateRecoveryCase(5, 2, true);
}
TEST(ReplicationManagerIntegrationTest,
     RecoveredCandidateSwitchesExactParentAndAppliesChild) {
  RunCandidateRecoveryCase(5, 1, true);
}
TEST(ReplicationManagerIntegrationTest,
     RecoveredCandidateFullAdmissionWithdrawsReady) {
  RunCandidateRecoveryCase(5, 7, true);
}

TEST(ReplicationManagerIntegrationTest,
     CandidateRecoveryCombinesIncomparableDonors) {
  RunCandidateRecoveryCase(0);
}
TEST(ReplicationManagerIntegrationTest,
     CandidateRecoveryDeadlineFreezesActualCompleteApplied) {
  RunCandidateRecoveryCase(1);
}
TEST(ReplicationManagerIntegrationTest,
     CandidateRecoveryPartialDonorPayloadDoesNotAdvance) {
  RunCandidateRecoveryCase(2);
}
TEST(ReplicationManagerIntegrationTest,
     CandidateRecoveryDoesNotWaitForEveryDonor) {
  RunCandidateRecoveryCase(3);
}
TEST(ReplicationManagerIntegrationTest,
     CandidateRecoveryReplacementSharesDeadlineAndPreservesApplied) {
  RunCandidateRecoveryCase(4);
}
TEST(ReplicationManagerIntegrationTest,
     CandidateRecoveryExpiredBudgetStillPreparesCompletePopulation) {
  RunCandidateRecoveryCase(5);
}
TEST(ReplicationManagerIntegrationTest,
     CandidateRecoveryAppliesCompleteCrossFlowTransaction) {
  RunCandidateRecoveryCase(6);
}
TEST(ReplicationManagerIntegrationTest,
     CandidateRecoveryPartialTransactionKeepsBothCursors) {
  RunCandidateRecoveryCase(7);
}

TEST(ReplicationManagerIntegrationTest,
     RecoveryDonorExportsOnlyCurrentActionAndRetainedEffects) {
  RunCandidateRecoveryCase(8);
}
TEST(ReplicationManagerIntegrationTest,
     PartialOwnerExportsParentAndContinuesChildAfterAckLoss) {
  RunCandidateRecoveryCase(9);
}
TEST(ReplicationManagerIntegrationTest,
     PartialReparentExactBoundaryChangesFlowLayout) {
  RunCandidateRecoveryCase(5, 1);
}
TEST(ReplicationManagerIntegrationTest,
     PartialReparentReplaysWholeTransactionBeforeSwitch) {
  RunCandidateRecoveryCase(5, 2);
}
TEST(ReplicationManagerIntegrationTest,
     PartialReparentAckLossContinuesAtChildOrigin) {
  RunCandidateRecoveryCase(5, 3);
}
TEST(ReplicationManagerIntegrationTest,
     PartialReparentSwitchLossPreservesAppliedParent) {
  RunCandidateRecoveryCase(5, 4);
}
TEST(ReplicationManagerIntegrationTest,
     PartialReparentIncompleteTransactionPreservesBothParentCursors) {
  RunCandidateRecoveryCase(5, 5);
}
TEST(ReplicationManagerIntegrationTest,
     PartialReparentParentGapPreservesReadyUntilFullAdmission) {
  RunCandidateRecoveryCase(5, 6);
}

class NativeFailoverActionService final : public bycorf::Service {
 public:
  NativeFailoverActionService(
      lavik::storage::StorageEngine* storage,
      lavik::ReplicationManager* replication,
      NativeActionDisposition disposition = NativeActionDisposition::kPrepare,
      PromotionFaultBarrierPaths fault_barriers = {})
      : storage_(storage),
        replication_(replication),
        disposition_(disposition),
        fault_barriers_(std::move(fault_barriers)) {}

  void Prepare(unsigned thread_count) override {
    if (thread_count != 1) {
      result_ = TestFailure("native failover action test requires one worker");
    }
  }

  bycorf::Task<absl::Status> Run(bycorf::Worker& worker,
                                 bycorf::ServiceContext) override {
    lavik::BindMemoryAccountingShard(worker.id());
    lavik::tx::TxRuntime::Get()->shard(worker.id()).Bind(worker);
    if (result_.ok()) result_ = co_await storage_->InitializeWorker(worker);
    if (result_.ok()) {
      replication_->StorageReady(worker);
      result_ = co_await Exercise();
    }
    replication_->RequestShutdown();
    (void)co_await replication_->QuiesceForShutdown();
    worker.RequestStop();
    co_return result_;
  }

  void Stop() noexcept override {}
  const absl::Status& result() const noexcept { return result_; }

 private:
  bycorf::Task<bool> EveryReplicationLogIs(
      lavik::storage::ReplicationLogState expected) {
    for (unsigned worker = 0; worker < storage_->worker_count(); ++worker) {
      const auto state = co_await bycorf::SubmitTo(worker, [this] {
        return storage_->LocalReplicationLogInfo().state_;
      });
      if (state != expected) co_return false;
    }
    co_return true;
  }

  bycorf::Task<absl::Status> Exercise() {
    lavik::ReplicationIdentity local = co_await replication_->ObserveIdentity();
    auto manifest = lavik::PopulationManifest::Create({});
    if (!manifest.ok()) co_return manifest.status();
    lavik::RebuildIdentity identity{
        .group_id_ = "native-group",
        .assignment_id_ = "native-assignment",
        .term_ = 1,
        .directive_revision_ = 1,
        .authority_id_ = "initial-authority",
        .target_node_id_ = local.local_node_id_,
        .target_boot_id_ = local.boot_id_,
        .target_history_id_ = local.local_history_id_,
        .operation_id_ = "initial-operation",
        .directive_id_ = "initial-directive",
        .attempt_id_ = "initial-attempt",
        .manifest_revision_ = 1,
        .manifest_id_ = manifest->id(),
        .partition_replication_epoch_ = 1,
    };
    auto initialized =
        co_await replication_->StartEmptyPopulationInitialization(identity,
                                                                  *manifest);
    if (!initialized.ok()) co_return initialized.status();
    absl::Status ready = co_await initialized->Await();
    if (!ready.ok()) co_return ready;

    // The heartbeat of an Owner carries no applied frontier. Its source logs
    // provide one when an uncontrolled transition has fenced it.
    const auto sampled = co_await replication_->SampleFencedOwnerFrontier();
    if (replication_->ObserveHeartbeat()
            .population_.applied_next_lsns_.has_value() ||
        !sampled.has_value() || sampled->size() != storage_->worker_count()) {
      co_return TestFailure("fenced Owner frontier was not sampled");
    }

    // A history that lost an event is replaced before it is offered.
    const absl::Status broken = storage_->PublishLateAdmittedReplicationCommand(
        {.log_epoch_ = storage_->LocalReplicationLogInfo().log_epoch_},
        lavik::storage::ReplicationEventKind::kCatalogMutation, 0, {});
    if (broken.ok() || !co_await EveryReplicationLogIs(
                           lavik::storage::ReplicationLogState::kInvalid)) {
      co_return TestFailure("the source history was not broken");
    }
    const std::string broken_history = local.local_history_id_;
    if ((co_await replication_->SampleFencedOwnerFrontier()).has_value()) {
      co_return TestFailure("a broken source history was offered");
    }
    local = co_await replication_->ObserveIdentity();
    if (local.local_history_id_ == broken_history ||
        !(co_await replication_->SampleFencedOwnerFrontier()).has_value()) {
      co_return TestFailure("a broken source history was not replaced");
    }
    // Candidate recovery starts the log of the new history. The actions below
    // are authorized without it.
    absl::Status enabled = co_await storage_->EnableReplicationLog(
        2, lavik::storage::kStorageBlockBytes);
    if (!enabled.ok()) co_return enabled;

    lavik::DesiredClusterFailoverAction action;
    action.transition_id_.fill(4);
    action.action_id_.fill(5);
    action.transition_revision_ = 9;
    action.mode_ = lavik::ClusterFailoverMode::kUncontrolled;
    action.target_term_ = 2;
    action.committed_group_term_ = 2;
    action.authorized_revision_ = 9;
    action.group_id_ = identity.group_id_;
    action.candidate_node_id_ = local.local_node_id_;
    action.candidate_assignment_id_ = identity.assignment_id_;
    action.candidate_boot_id_ = local.boot_id_;
    action.domain_ = lavik::ClusterFailoverCompatibilityDomain{
        .source_group_term_ = 1,
        .source_node_id_ = local.local_node_id_,
        .source_assignment_id_ = identity.assignment_id_,
        .source_boot_id_ = local.boot_id_,
        .source_history_id_ = local.local_history_id_,
        .flow_count_ = 1,
    };
    action.manifest_revision_ = identity.manifest_revision_;
    action.manifest_id_ = identity.manifest_id_;
    action.partition_replication_epoch_ = identity.partition_replication_epoch_;

    lavik::DesiredClusterFailoverAction unfenced = action;
    unfenced.committed_grant_active_ = true;
    absl::Status rejected =
        co_await replication_->ReconcileClusterFailoverAction(unfenced);
    if (rejected.code() != absl::StatusCode::kFailedPrecondition) {
      co_return TestFailure(
          "uncontrolled action started before target-term fencing");
    }

    absl::Status reconciled =
        co_await replication_->ReconcileClusterFailoverAction(action);
    if (!reconciled.ok()) co_return reconciled;
    lavik::ClusterFailoverActionStatus status;
    if (disposition_ != NativeActionDisposition::kPrepare) {
      const auto preparing_deadline =
          std::chrono::steady_clock::now() + std::chrono::seconds(5);
      do {
        status = co_await CheckedFailover(*replication_);
        if (status.state_ == lavik::ClusterFailoverActionState::kPreparing) {
          break;
        }
        absl::Status waited = co_await bycorf::SleepFor(
            *bycorf::ThisWorker().self_, std::chrono::milliseconds(1));
        if (!waited.ok()) co_return waited;
      } while (std::chrono::steady_clock::now() < preparing_deadline);
      if (status.state_ != lavik::ClusterFailoverActionState::kPreparing) {
        co_return TestFailure(
            "self-origin action did not enter the in-flight prepare cut");
      }
      absl::Status barrier = co_await AwaitFaultBarrier(
          fault_barriers_.prepare_entered_,
          "self-origin pre-durability promotion barrier");
      if (!barrier.ok()) co_return barrier;
      barrier = co_await AwaitFaultBarrier(
          fault_barriers_.runner_waiting_,
          "self-origin failover runner completion-wait barrier");
      if (!barrier.ok()) co_return barrier;

      if (disposition_ == NativeActionDisposition::kShutdownWhilePreparing) {
        reconciled = co_await replication_->CancelClusterRebuildForShutdown();
      } else {
        reconciled =
            co_await replication_->ReconcileClusterFailoverAction(std::nullopt);
      }
      if (!reconciled.ok()) co_return reconciled;
      barrier = co_await AwaitFaultBarrier(
          fault_barriers_.runner_terminal_,
          "self-origin superseded failover runner terminal barrier");
      if (!barrier.ok()) co_return barrier;
      status = co_await CheckedFailover(*replication_);
      if (status.state_ != lavik::ClusterFailoverActionState::kNone ||
          status.action_.has_value() || !status.failure_class_.empty() ||
          !status.failure_detail_.empty() || status.prepared_.has_value()) {
        co_return TestFailure(
            "cancelled self-origin action published a terminal observation");
      }
      if (disposition_ == NativeActionDisposition::kShutdownWhilePreparing) {
        auto promotion_base = storage_->RecoverPromotionBase();
        if (!promotion_base.ok()) co_return promotion_base.status();
        const lavik::ReplicationStatus stopped =
            co_await replication_->Observe();
        if (promotion_base->has_value()) {
          co_return TestFailure(
              "shutdown let a superseded self-origin prepare cross the "
              "durability boundary");
        }
        if (stopped.role_ == lavik::ReplicationRole::kMaster ||
            !replication_->is_loading()) {
          co_return TestFailure(
              "shutdown reopened a cancelled self-origin primary role");
        }
        co_return absl::OkStatus();
      }

      const lavik::ReplicationStatus restored =
          co_await replication_->Observe();
      if (restored.role_ != lavik::ReplicationRole::kMaster ||
          restored.local_history_id_ != local.local_history_id_ ||
          replication_->is_loading() ||
          !co_await EveryReplicationLogIs(
              lavik::storage::ReplicationLogState::kActive)) {
        co_return TestFailure(
            "safe self-origin cancellation did not restore its original "
            "fenced primary population");
      }

      action.action_id_.fill(6);
      ++action.transition_revision_;
      action.authorized_revision_ = action.transition_revision_;
      reconciled =
          co_await replication_->ReconcileClusterFailoverAction(action);
      if (!reconciled.ok()) co_return reconciled;
    }
    const auto deadline = std::chrono::steady_clock::now() + 10s;
    do {
      status = co_await CheckedFailover(*replication_);
      if (status.state_ == lavik::ClusterFailoverActionState::kPrepared ||
          status.state_ == lavik::ClusterFailoverActionState::kFailed) {
        break;
      }
      absl::Status waited = co_await bycorf::SleepFor(
          *bycorf::ThisWorker().self_, std::chrono::milliseconds(10));
      if (!waited.ok()) co_return waited;
    } while (std::chrono::steady_clock::now() < deadline);
    if (status.state_ != lavik::ClusterFailoverActionState::kPrepared ||
        !status.prepared_.has_value() ||
        status.prepared_->promotion_.parent_history_id_ !=
            local.local_history_id_ ||
        status.prepared_->promotion_.frozen_applied_next_lsns_.size() != 1 ||
        !replication_->is_loading() || !replication_->reject_writes()) {
      co_return TestFailure(
          "former Owner native population was not prepared while fenced");
    }
    if ((co_await replication_->SampleFencedOwnerFrontier()).has_value()) {
      co_return TestFailure("a prepared promotion was sampled as an Owner");
    }
    co_return co_await replication_->ReconcileClusterFailoverAction(
        std::nullopt);
  }

  lavik::storage::StorageEngine* storage_ = nullptr;
  lavik::ReplicationManager* replication_ = nullptr;
  NativeActionDisposition disposition_ = NativeActionDisposition::kPrepare;
  PromotionFaultBarrierPaths fault_barriers_;
  absl::Status result_ = absl::OkStatus();
};

class ClusterSourcePauseService final : public bycorf::Service {
 public:
  ClusterSourcePauseService(lavik::storage::StorageEngine* storage,
                            lavik::ReplicationManager* replication)
      : storage_(storage), replication_(replication) {}

  void Prepare(unsigned thread_count) override {
    if (thread_count != 1) {
      result_ = TestFailure("source pause test requires one worker");
    }
  }

  bycorf::Task<absl::Status> Run(bycorf::Worker& worker,
                                 bycorf::ServiceContext) override {
    lavik::BindMemoryAccountingShard(worker.id());
    lavik::tx::TxRuntime::Get()->shard(worker.id()).Bind(worker);
    if (result_.ok()) result_ = co_await storage_->InitializeWorker(worker);
    if (result_.ok()) {
      replication_->StorageReady(worker);
      result_ = co_await Exercise();
    }
    replication_->RequestShutdown();
    const absl::Status quiesced = co_await replication_->QuiesceForShutdown();
    if (result_.ok() && !quiesced.ok()) result_ = quiesced;
    if (result_.ok() && storage_->ExpirationPauseCount() != 0) {
      result_ = TestFailure("shutdown leaked the controlled source pause");
    }
    worker.RequestStop();
    co_return result_;
  }

  void Stop() noexcept override {}
  const absl::Status& result() const noexcept { return result_; }

 private:
  bycorf::Task<absl::Status> Exercise() {
    const lavik::ReplicationIdentity local =
        co_await replication_->ObserveIdentity();
    auto manifest = lavik::PopulationManifest::Create({});
    if (!manifest.ok()) co_return manifest.status();
    lavik::RebuildIdentity identity{
        .group_id_ = "source-pause-group",
        .assignment_id_ = "source-pause-assignment",
        .term_ = 1,
        .directive_revision_ = 1,
        .authority_id_ = "source-pause-authority",
        .target_node_id_ = local.local_node_id_,
        .target_boot_id_ = local.boot_id_,
        .target_history_id_ = local.local_history_id_,
        .operation_id_ = "source-pause-population-operation",
        .directive_id_ = "source-pause-population-directive",
        .attempt_id_ = "source-pause-population-attempt",
        .manifest_revision_ = 1,
        .manifest_id_ = manifest->id(),
        .partition_replication_epoch_ = 1,
    };
    auto initialized =
        co_await replication_->StartEmptyPopulationInitialization(identity,
                                                                  *manifest);
    if (!initialized.ok()) co_return initialized.status();
    if (absl::Status ready = co_await initialized->Await(); !ready.ok()) {
      co_return ready;
    }

    lavik::DesiredClusterSourcePause pause{
        .transition_revision_ = 11,
        .group_id_ = identity.group_id_,
        .source_node_id_ = local.local_node_id_,
        .source_assignment_id_ = identity.assignment_id_,
        .source_boot_id_ = local.boot_id_,
        .source_history_id_ = std::string(40, 'e'),
        .source_group_term_ = identity.term_,
        .flow_count_ = 1,
        .manifest_revision_ = identity.manifest_revision_,
        .manifest_id_ = identity.manifest_id_,
        .partition_replication_epoch_ = identity.partition_replication_epoch_,
    };
    pause.transition_id_.fill(6);

    // A capture/domain failure keeps the single pause so exact replay or an
    // FDS replacement cannot create an expiry-mutation window. It must not
    // expose SourcePaused until every captured anchor is exact.
    absl::Status reconciled =
        co_await replication_->ReconcileClusterSourcePause(pause);
    if (reconciled.code() != absl::StatusCode::kFailedPrecondition ||
        storage_->ExpirationPauseCount() != 1) {
      co_return TestFailure(
          "failed source pause did not retain exactly one expiration pause");
    }
    lavik::ClusterSourcePauseStatus status =
        co_await CheckedSourcePause(*replication_);
    if (!status.desired_.has_value() || *status.desired_ != pause ||
        status.stable_next_lsns_.has_value() ||
        status.failure_detail_.empty()) {
      co_return TestFailure("failed capture published SourcePaused evidence");
    }
    reconciled = co_await replication_->ReconcileClusterSourcePause(pause);
    if (reconciled.code() != absl::StatusCode::kFailedPrecondition ||
        storage_->ExpirationPauseCount() != 1) {
      co_return TestFailure("failed source pause replay leaked a pause count");
    }

    lavik::DesiredClusterSourcePause replacement = pause;
    replacement.transition_id_.fill(7);
    ++replacement.transition_revision_;
    replacement.source_history_id_ = local.local_history_id_;
    reconciled =
        co_await replication_->ReconcileClusterSourcePause(replacement);
    if (!reconciled.ok() || storage_->ExpirationPauseCount() != 1) {
      co_return reconciled.ok()
          ? TestFailure("source pause replacement opened expiry")
          : reconciled;
    }
    status = co_await CheckedSourcePause(*replication_);
    if (!status.desired_.has_value() || *status.desired_ != replacement ||
        !status.stable_next_lsns_.has_value() ||
        status.stable_next_lsns_->size() != 1 ||
        !status.failure_detail_.empty()) {
      co_return TestFailure(
          "matching source pause did not publish a stable exact frontier");
    }
    const std::vector<std::uint64_t> stable = *status.stable_next_lsns_;

    reconciled =
        co_await replication_->ReconcileClusterSourcePause(replacement);
    status = co_await CheckedSourcePause(*replication_);
    if (!reconciled.ok() || status.stable_next_lsns_ != stable ||
        storage_->ExpirationPauseCount() != 1) {
      co_return TestFailure("exact source pause replay repeated local effects");
    }

    reconciled =
        co_await replication_->ReconcileClusterSourcePause(std::nullopt);
    if (!reconciled.ok() || storage_->ExpirationPauseCount() != 0) {
      co_return TestFailure("source pause removal did not resume expiration");
    }
    status = co_await CheckedSourcePause(*replication_);
    if (status.desired_.has_value() || status.stable_next_lsns_.has_value()) {
      co_return TestFailure("source pause removal retained an observation");
    }
    reconciled =
        co_await replication_->ReconcileClusterSourcePause(std::nullopt);
    if (!reconciled.ok() || storage_->ExpirationPauseCount() != 0) {
      co_return TestFailure("source pause removal replay underflowed pairing");
    }
    reconciled =
        co_await replication_->ReconcileClusterSourcePause(replacement);
    if (!reconciled.ok() || storage_->ExpirationPauseCount() != 1) {
      co_return TestFailure(
          "source pause could not be reinstalled for shutdown");
    }
    co_return absl::OkStatus();
  }

  lavik::storage::StorageEngine* storage_ = nullptr;
  lavik::ReplicationManager* replication_ = nullptr;
  absl::Status result_ = absl::OkStatus();
};

class FollowOwnerReconcileService final : public bycorf::Service {
 public:
  FollowOwnerReconcileService(lavik::storage::StorageEngine* storage,
                              lavik::ReplicationManager* replication,
                              FollowOwnerSource* unavailable,
                              FollowOwnerSource* replacement)
      : storage_(storage),
        replication_(replication),
        unavailable_(unavailable),
        replacement_(replacement) {}

  void Prepare(unsigned thread_count) override {
    if (thread_count != 1) {
      result_ = TestFailure("follow-owner test requires one worker");
    }
  }

  bycorf::Task<absl::Status> Run(bycorf::Worker& worker,
                                 bycorf::ServiceContext) override {
    lavik::BindMemoryAccountingShard(worker.id());
    lavik::tx::TxRuntime::Get()->shard(worker.id()).Bind(worker);
    if (result_.ok()) result_ = co_await storage_->InitializeWorker(worker);
    if (result_.ok()) {
      replication_->StorageReady(worker);
      result_ = co_await Exercise(worker);
    }
    replication_->RequestShutdown();
    const absl::Status quiesced = co_await replication_->QuiesceForShutdown();
    if (result_.ok() && !quiesced.ok()) result_ = quiesced;
    worker.RequestStop();
    co_return result_;
  }

  void Stop() noexcept override {}
  const absl::Status& result() const noexcept { return result_; }

 private:
  bycorf::Task<absl::Status> WaitUntil(bycorf::Worker& worker,
                                       const std::function<bool()>& predicate,
                                       std::string_view failure) {
    const auto deadline = std::chrono::steady_clock::now() + 5s;
    while (!predicate() && std::chrono::steady_clock::now() < deadline) {
      absl::Status waited = co_await bycorf::SleepFor(worker, 1ms);
      if (!waited.ok()) co_return waited;
    }
    co_return predicate() ? absl::OkStatus()
                          : absl::DeadlineExceededError(std::string(failure));
  }

  bycorf::Task<absl::Status> RestartSteadyFollowFull(
      bycorf::Worker& worker, const lavik::DesiredClusterUpstream& desired) {
    const unsigned controls_before = replacement_->controls();
    absl::Status reconciled =
        co_await replication_->ReconcileClusterFollowOwner(desired);
    if (!reconciled.ok()) co_return reconciled;
    absl::Status waited = co_await WaitUntil(
        worker, [&] { return replacement_->controls() > controls_before; },
        "replacement population did not restart its control handshake");
    if (!waited.ok()) co_return waited;

    const auto deadline = std::chrono::steady_clock::now() + 5s;
    do {
      const lavik::ClusterPopulationStatus population =
          co_await CheckedPopulation(*replication_);
      if (population.state_ == lavik::ReplicationGroupState::kRebuilding &&
          !population.ready_token_.has_value() &&
          replication_->upstream().has_value()) {
        co_return absl::OkStatus();
      }
      waited = co_await bycorf::SleepFor(worker, 1ms);
      if (!waited.ok()) co_return waited;
    } while (std::chrono::steady_clock::now() < deadline);
    co_return absl::DeadlineExceededError(
        "replacement population did not restart steady FollowOwner FULL");
  }

  bycorf::Task<absl::Status> VerifyPopulationReplacementRetiresFull(
      bycorf::Worker& worker,
      const lavik::DesiredClusterUpstream& follow_desired,
      lavik::DesiredClusterPopulation population_replacement,
      std::string_view replacement_kind) {
    const unsigned closed_before = replacement_->closed();
    absl::Status reconciled = co_await replication_->ReconcileClusterPopulation(
        std::move(population_replacement));
    if (!reconciled.ok()) co_return reconciled;
    absl::Status waited = co_await WaitUntil(
        worker, [&] { return replacement_->closed() > closed_before; },
        "population replacement did not close steady FollowOwner ingress");
    if (!waited.ok()) co_return waited;

    const lavik::ClusterPopulationStatus population =
        co_await CheckedPopulation(*replication_);
    if (population.state_ != lavik::ReplicationGroupState::kNotReady ||
        population.ready_token_.has_value() ||
        replication_->upstream().has_value()) {
      co_return TestFailure(absl::StrCat(
          replacement_kind,
          " replacement preserved a stale steady FollowOwner FULL"));
    }
    co_return co_await RestartSteadyFollowFull(worker, follow_desired);
  }

  bycorf::Task<absl::Status> Exercise(bycorf::Worker& worker) {
    const lavik::ReplicationIdentity local =
        co_await replication_->ObserveIdentity();
    auto manifest = lavik::PopulationManifest::Create({});
    if (!manifest.ok()) co_return manifest.status();
    lavik::RebuildIdentity identity{
        .group_id_ = "follow-group",
        .assignment_id_ = "follower-assignment",
        .term_ = 1,
        .directive_revision_ = 1,
        .authority_id_ = "follow-initial-authority",
        .target_node_id_ = local.local_node_id_,
        .target_boot_id_ = local.boot_id_,
        .target_history_id_ = local.local_history_id_,
        .operation_id_ = "follow-initial-operation",
        .directive_id_ = "follow-initial-directive",
        .attempt_id_ = "follow-initial-attempt",
        .manifest_revision_ = 1,
        .manifest_id_ = manifest->id(),
        .partition_replication_epoch_ = 1,
    };
    auto initialized =
        co_await replication_->StartEmptyPopulationInitialization(identity,
                                                                  *manifest);
    if (!initialized.ok()) co_return initialized.status();
    if (absl::Status ready = co_await initialized->Await(); !ready.ok()) {
      co_return ready;
    }

    lavik::DesiredClusterUpstream desired{
        .group_id_ = identity.group_id_,
        .group_term_ = 2,
        .local_node_id_ = local.local_node_id_,
        .local_assignment_id_ = identity.assignment_id_,
        .local_boot_id_ = local.boot_id_,
        .owner_node_id_ = std::string(40, 'a'),
        .owner_assignment_id_ = "owner-assignment-a",
        .owner_endpoint_ =
            lavik::ReplicaOfConfig{"127.0.0.1", unavailable_->port()},
        .manifest_revision_ = identity.manifest_revision_,
        .manifest_id_ = identity.manifest_id_,
        .partition_replication_epoch_ = identity.partition_replication_epoch_,
        .members_ =
            {
                {local.local_node_id_, identity.assignment_id_},
                {std::string(40, 'a'), "owner-assignment-a"},
            },
    };
    absl::Status reconciled =
        co_await replication_->ReconcileClusterFollowOwner(desired);
    if (!reconciled.ok()) co_return reconciled;
    absl::Status waited = co_await WaitUntil(
        worker, [&] { return unavailable_->controls() == 1; },
        "follow owner did not start its control handshake");
    if (!waited.ok()) co_return waited;

    const lavik::ClusterPopulationStatus before_export_ready =
        co_await CheckedPopulation(*replication_);
    const lavik::ReplicationIdentity after_fence =
        co_await replication_->ObserveIdentity();
    if (before_export_ready.state_ != lavik::ReplicationGroupState::kReady ||
        !before_export_ready.ready_token_.has_value() ||
        after_fence.local_history_id_ == local.local_history_id_ ||
        !replication_->is_loading() || !replication_->is_replica()) {
      co_return TestFailure(
          "follow fence did not preserve Ready while retiring former Owner "
          "history");
    }

    reconciled = co_await replication_->ReconcileClusterFollowOwner(desired);
    if (!reconciled.ok()) co_return reconciled;
    waited = co_await bycorf::SleepFor(worker, 50ms);
    if (!waited.ok()) co_return waited;
    if (unavailable_->controls() != 1) {
      co_return TestFailure("exact follow desired replay restarted ingress");
    }

    lavik::DesiredClusterUpstream replacement = desired;
    replacement.owner_node_id_ = std::string(40, 'b');
    replacement.owner_assignment_id_ = "owner-assignment-b";
    replacement.owner_endpoint_ =
        lavik::ReplicaOfConfig{"127.0.0.1", replacement_->port()};
    replacement.members_.back() = {replacement.owner_node_id_,
                                   replacement.owner_assignment_id_};
    replacement_->SetFullBusy(true);
    reconciled =
        co_await replication_->ReconcileClusterFollowOwner(replacement);
    if (!reconciled.ok()) co_return reconciled;
    waited = co_await WaitUntil(
        worker,
        [&] {
          return unavailable_->closed() >= 1 && replacement_->controls() >= 1;
        },
        "owner replacement did not join old ingress before reconnecting");
    if (!waited.ok()) co_return waited;
    waited = co_await WaitUntil(
        worker, [&] { return replacement_->saw_follow_scope(); },
        "replacement source did not receive steady FOLLOW scope");
    if (!waited.ok()) co_return waited;

    waited = co_await WaitUntil(
        worker, [&] { return replacement_->busy_replies() >= 3; },
        "busy FULL did not retry the current follow relationship");
    if (!waited.ok()) co_return waited;
    const auto busy_population = co_await CheckedPopulation(*replication_);
    if (!busy_population.ready_token_.has_value() ||
        busy_population.ready_token_->identity() !=
            before_export_ready.ready_token_->identity() ||
        busy_population.applied_next_lsns_ !=
            before_export_ready.applied_next_lsns_ ||
        storage_->ReplicaRecoveryFenced() || replacement_->flows() != 0) {
      co_return TestFailure("busy FULL withdrew trusted population evidence");
    }
    reconciled = co_await replication_->CancelInProgressClusterPopulation(true);
    if (!reconciled.ok()) co_return reconciled;
    reconciled =
        co_await replication_->ReconcileClusterFollowOwner(replacement);
    if (!reconciled.ok()) co_return reconciled;
    replacement_->SetFullBusy(false);

    // Once the source admits FULL, the old Active proof must be withdrawn
    // before the destructive replacement can expose any incomplete data.
    const auto admission_deadline = std::chrono::steady_clock::now() + 5s;
    lavik::ClusterPopulationStatus after_export_ready;
    do {
      after_export_ready = co_await CheckedPopulation(*replication_);
      if (after_export_ready.state_ ==
              lavik::ReplicationGroupState::kRebuilding &&
          storage_->ReplicaRecoveryFenced())
        break;
      waited = co_await bycorf::SleepFor(worker, 1ms);
      if (!waited.ok()) co_return waited;
    } while (std::chrono::steady_clock::now() < admission_deadline);
    if (after_export_ready.state_ !=
            lavik::ReplicationGroupState::kRebuilding ||
        after_export_ready.ready_token_.has_value() ||
        after_export_ready.applied_next_lsns_.has_value() ||
        !storage_->ReplicaRecoveryFenced()) {
      co_return TestFailure(
          "FULL admission did not withdraw the old Active candidate");
    }
    const auto parent_identity = before_export_ready.ready_token_->identity();
    const auto parent_cursor = before_export_ready.applied_next_lsns_;
    if (parent_identity.source_node_id_ != local.local_node_id_ ||
        parent_identity.source_boot_id_ != local.boot_id_ ||
        parent_identity.term_ != 1 ||
        parent_identity.source_history_id_.empty() ||
        !parent_cursor.has_value() || parent_cursor->size() != 1) {
      co_return TestFailure(
          "former Owner did not freeze its own source domain before retiring "
          "history");
    }
    reconciled = co_await replication_->CancelInProgressClusterPopulation(
        /*preserve_current_follow_attempt=*/true);
    if (!reconciled.ok()) co_return reconciled;
    lavik::DesiredClusterPopulation desired_population{
        .group_id_ = desired.group_id_,
        .assignment_id_ = desired.local_assignment_id_,
        .term_ = desired.group_term_ + 1,
        .manifest_revision_ = desired.manifest_revision_,
        .manifest_id_ = desired.manifest_id_,
        .partition_replication_epoch_ = desired.partition_replication_epoch_,
        .population_transition_expected_ = false,
    };
    reconciled =
        co_await replication_->ReconcileClusterPopulation(desired_population);
    if (!reconciled.ok()) co_return reconciled;
    // Losing the new Owner during destructive FULL cannot resurrect the old
    // population's Ready or candidate evidence.
    reconciled =
        co_await replication_->ReconcileClusterFollowOwner(std::nullopt);
    if (!reconciled.ok()) co_return reconciled;
    const auto interrupted = co_await CheckedPopulation(*replication_);
    if (interrupted.ready_token_.has_value() ||
        interrupted.applied_next_lsns_.has_value() ||
        !storage_->ReplicaRecoveryFenced() ||
        replication_->upstream().has_value()) {
      co_return TestFailure(
          "Owner loss during FULL resurrected an incomplete candidate");
    }

    reconciled = co_await RestartSteadyFollowFull(worker, replacement);
    if (!reconciled.ok()) co_return reconciled;

    lavik::DesiredClusterPopulation population_replacement = desired_population;
    population_replacement.assignment_id_ = "replacement-assignment";
    reconciled = co_await VerifyPopulationReplacementRetiresFull(
        worker, replacement, std::move(population_replacement), "assignment");
    if (!reconciled.ok()) co_return reconciled;

    auto replacement_manifest = lavik::PopulationManifest::Create({{0, 2}});
    if (!replacement_manifest.ok()) co_return replacement_manifest.status();
    population_replacement = desired_population;
    ++population_replacement.manifest_revision_;
    population_replacement.manifest_id_ = replacement_manifest->id();
    reconciled = co_await VerifyPopulationReplacementRetiresFull(
        worker, replacement, std::move(population_replacement), "manifest");
    if (!reconciled.ok()) co_return reconciled;

    population_replacement = desired_population;
    ++population_replacement.partition_replication_epoch_;
    reconciled = co_await VerifyPopulationReplacementRetiresFull(
        worker, replacement, std::move(population_replacement),
        "partition epoch");
    if (!reconciled.ok()) co_return reconciled;

    reconciled =
        co_await replication_->ReconcileClusterFollowOwner(std::nullopt);
    if (!reconciled.ok() || replication_->upstream().has_value() ||
        !replication_->is_replica() || !replication_->is_loading()) {
      co_return TestFailure(
          "follow desired removal did not clean and fence ingress");
    }
    co_return absl::OkStatus();
  }

  lavik::storage::StorageEngine* storage_ = nullptr;
  lavik::ReplicationManager* replication_ = nullptr;
  FollowOwnerSource* unavailable_ = nullptr;
  FollowOwnerSource* replacement_ = nullptr;
  absl::Status result_ = absl::OkStatus();
};

class FollowOwnerSourceAuthorizationService final : public bycorf::Service {
 public:
  FollowOwnerSourceAuthorizationService(
      lavik::storage::StorageEngine* storage,
      lavik::ReplicationManager* replication,
      std::filesystem::path admission_entered = {},
      std::filesystem::path revocation_closed = {}, bool verify_db15 = false)
      : storage_(storage),
        replication_(replication),
        admission_entered_(std::move(admission_entered)),
        revocation_closed_(std::move(revocation_closed)),
        verify_db15_(verify_db15) {}

  void Prepare(unsigned thread_count) override {
    if (thread_count != 1) {
      result_ = TestFailure("follow source test requires one worker");
    }
  }

  bycorf::Task<absl::Status> Run(bycorf::Worker& worker,
                                 bycorf::ServiceContext) override {
    lavik::BindMemoryAccountingShard(worker.id());
    lavik::tx::TxRuntime::Get()->shard(worker.id()).Bind(worker);
    if (result_.ok()) result_ = co_await storage_->InitializeWorker(worker);
    if (result_.ok()) {
      replication_->StorageReady(worker);
      result_ = co_await Exercise(worker);
    }
    replication_->RequestShutdown();
    const absl::Status quiesced = co_await replication_->QuiesceForShutdown();
    if (result_.ok() && !quiesced.ok()) result_ = quiesced;
    for (int peer : peer_fds_) {
      if (peer >= 0) (void)::close(peer);
    }
    worker.RequestStop();
    co_return result_;
  }

  void Stop() noexcept override {}
  const absl::Status& result() const noexcept { return result_; }

 private:
  struct RequestResult {
    absl::Status status_ = absl::UnknownError("native request did not finish");
    bool done_ = false;
  };

  struct Peer {
    std::shared_ptr<bycorf::TcpStream> stream_;
    int peer_fd_ = -1;
  };

  absl::StatusOr<Peer> OpenPeer(bycorf::Worker& worker) {
    const int listener = ::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
    if (listener < 0) return absl::ErrnoToStatus(errno, "socket");
    struct ListenerGuard {
      int fd_;
      ~ListenerGuard() { (void)::close(fd_); }
    } listener_guard{listener};
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    address.sin_port = 0;
    if (::bind(listener, reinterpret_cast<const sockaddr*>(&address),
               sizeof(address)) != 0 ||
        ::listen(listener, 1) != 0) {
      return absl::ErrnoToStatus(errno, "bind/listen");
    }
    socklen_t size = sizeof(address);
    if (::getsockname(listener, reinterpret_cast<sockaddr*>(&address), &size) !=
        0) {
      return absl::ErrnoToStatus(errno, "getsockname");
    }
    const int peer = ::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
    if (peer < 0) return absl::ErrnoToStatus(errno, "peer socket");
    if (::connect(peer, reinterpret_cast<const sockaddr*>(&address),
                  sizeof(address)) != 0) {
      const absl::Status failure = absl::ErrnoToStatus(errno, "connect");
      (void)::close(peer);
      return failure;
    }
    const int accepted =
        ::accept4(listener, nullptr, nullptr, SOCK_CLOEXEC | SOCK_NONBLOCK);
    if (accepted < 0) {
      const absl::Status failure = absl::ErrnoToStatus(errno, "accept");
      (void)::close(peer);
      return failure;
    }
    const int flags = ::fcntl(peer, F_GETFL, 0);
    if (flags < 0 || ::fcntl(peer, F_SETFL, flags | O_NONBLOCK) != 0) {
      const absl::Status failure = absl::ErrnoToStatus(errno, "fcntl");
      (void)::close(peer);
      (void)::close(accepted);
      return failure;
    }
    bycorf::Connection connection;
    connection.worker_ = &worker;
    connection.file_.fd_ = accepted;
    connection.closed_ = false;
    bycorf::Connection* registered =
        worker.AddConnection(std::move(connection));
    if (registered == nullptr) {
      (void)::close(peer);
      (void)::close(accepted);
      return absl::InternalError("could not register native test connection");
    }
    peer_fds_.push_back(peer);
    return Peer{.stream_ = std::make_shared<bycorf::TcpStream>(registered),
                .peer_fd_ = peer};
  }

  bycorf::Task<absl::Status> RunNativeRequest(
      std::shared_ptr<bycorf::TcpStream> stream, std::vector<std::string> args,
      std::uint64_t client_id, RequestResult* result) {
    result->status_ = co_await replication_->ServeNativeConnection(
        *stream, std::move(args), client_id, "127.0.0.1", false);
    stream->Close().IgnoreError();
    result->done_ = true;
    co_return absl::OkStatus();
  }

  bycorf::Task<absl::Status> RunSourceRevocation(RequestResult* result) {
    result->status_ =
        co_await replication_->RevokeClusterRebuildSourceAuthorizations();
    result->done_ = true;
    co_return absl::OkStatus();
  }

  bycorf::Task<absl::StatusOr<std::string>> ReadPeerLine(
      bycorf::Worker& worker, int peer, std::string_view description) {
    std::string response;
    const auto deadline = std::chrono::steady_clock::now() + 5s;
    while (response.find("\r\n") == std::string::npos &&
           std::chrono::steady_clock::now() < deadline) {
      char buffer[1];
      const ssize_t received = ::recv(peer, buffer, sizeof(buffer), 0);
      if (received > 0) {
        response.append(buffer, static_cast<std::size_t>(received));
        continue;
      }
      if (received == 0) {
        co_return absl::UnavailableError(std::string(description) +
                                         " closed before a response");
      }
      if (errno != EINTR && errno != EAGAIN && errno != EWOULDBLOCK) {
        co_return absl::ErrnoToStatus(errno, description);
      }
      absl::Status waited = co_await bycorf::SleepFor(worker, 1ms);
      if (!waited.ok()) co_return waited;
    }
    if (response.find("\r\n") == std::string::npos) {
      co_return absl::DeadlineExceededError(std::string(description));
    }
    response.resize(response.find("\r\n"));
    co_return response;
  }

  bycorf::Task<absl::Status> WaitDone(bycorf::Worker& worker,
                                      const RequestResult& result,
                                      std::string_view description) {
    const auto deadline = std::chrono::steady_clock::now() + 5s;
    while (!result.done_ && std::chrono::steady_clock::now() < deadline) {
      absl::Status waited = co_await bycorf::SleepFor(worker, 1ms);
      if (!waited.ok()) co_return waited;
    }
    co_return result.done_
        ? absl::OkStatus()
        : absl::DeadlineExceededError(std::string(description));
  }

  static std::vector<std::string_view> Words(const std::string& line) {
    std::vector<std::string_view> result;
    std::string_view remaining(line);
    while (!remaining.empty()) {
      const std::size_t separator = remaining.find(' ');
      result.push_back(remaining.substr(0, separator));
      if (separator == std::string_view::npos) break;
      remaining.remove_prefix(separator + 1);
    }
    return result;
  }

  bycorf::Task<absl::StatusOr<std::string>> ReadPeerBytes(
      bycorf::Worker& worker, int peer, std::size_t size) {
    std::string bytes(size, '\0');
    std::size_t offset = 0;
    const auto deadline = std::chrono::steady_clock::now() + 5s;
    while (offset < size && std::chrono::steady_clock::now() < deadline) {
      const auto received =
          ::recv(peer, bytes.data() + offset, size - offset, 0);
      if (received > 0) {
        offset += static_cast<std::size_t>(received);
      } else if (received == 0) {
        co_return TestFailure("FULL probe closed before DB15 record");
      } else if (errno != EINTR && errno != EAGAIN && errno != EWOULDBLOCK) {
        co_return absl::ErrnoToStatus(errno, "FULL probe");
      } else {
        auto waited = co_await bycorf::SleepFor(worker, 1ms);
        if (!waited.ok()) co_return waited;
      }
    }
    if (offset != size) co_return TestFailure("FULL probe timed out");
    co_return bytes;
  }

  bycorf::Task<absl::Status> CheckFullDb15(bycorf::Worker& worker, int peer,
                                           std::string_view key) {
    const auto u32 = [](std::string_view value, unsigned offset) {
      std::uint32_t result = 0;
      for (unsigned i = 0; i < 4; ++i)
        result |= std::uint32_t(static_cast<unsigned char>(value[offset + i]))
                  << (8 * i);
      return result;
    };
    // The authorized source's first reset covers partition zero. ACK that
    // reset, then require an actual DB15 snapshot record before its handoff.
    // This pins the manager's effective FULL range, beyond storage-only tests.
    for (unsigned frame = 0; frame < 4; ++frame) {
      auto header = co_await ReadPeerBytes(worker, peer, 16);
      if (!header.ok()) co_return header.status();
      if (header->substr(0, 4) != "LVF1" || u32(*header, 8) > 1024 * 1024)
        co_return TestFailure("invalid FULL probe header");
      auto payload = co_await ReadPeerBytes(worker, peer, u32(*header, 8));
      if (!payload.ok()) co_return payload.status();
      if (static_cast<std::uint32_t>(absl::ComputeCrc32c(*payload)) !=
          u32(*header, 12))
        co_return TestFailure("invalid FULL probe checksum");
      if ((*header)[5] == 2 && payload->find(key) != std::string::npos &&
          payload->find("managed-db15") != std::string::npos)
        co_return absl::OkStatus();
      if ((*header)[5] != 1)
        co_return TestFailure("managed FULL omitted its DB15 record");
      std::string ack_payload(10, '\0');
      ack_payload[0] = ack_payload[1] = static_cast<char>(0xff);
      std::string ack("LVF1\x01\x03\x10\x00", 8);
      const auto append_u32 = [&](std::uint32_t value) {
        for (unsigned i = 0; i < 4; ++i)
          ack.push_back(static_cast<char>(value >> (8 * i)));
      };
      append_u32(10);
      append_u32(static_cast<std::uint32_t>(absl::ComputeCrc32c(ack_payload)));
      ack += ack_payload;
      if (::send(peer, ack.data(), ack.size(), MSG_NOSIGNAL) !=
          static_cast<ssize_t>(ack.size()))
        co_return TestFailure("could not ACK FULL reset");
    }
    co_return TestFailure("managed FULL omitted its DB15 record");
  }

  bycorf::Task<absl::Status> Exercise(bycorf::Worker& worker) {
    const lavik::ReplicationIdentity local =
        co_await replication_->ObserveIdentity();
    auto manifest = lavik::PopulationManifest::Create({{0, 1}});
    if (!manifest.ok()) co_return manifest.status();
    lavik::RebuildIdentity identity{
        .group_id_ = "source-follow-group",
        .assignment_id_ = "source-assignment",
        .term_ = 1,
        .directive_revision_ = 1,
        .authority_id_ = "source-follow-authority",
        .target_node_id_ = local.local_node_id_,
        .target_boot_id_ = local.boot_id_,
        .target_history_id_ = local.local_history_id_,
        .operation_id_ = "source-follow-operation",
        .directive_id_ = "source-follow-directive",
        .attempt_id_ = "source-follow-attempt",
        .manifest_revision_ = 1,
        .manifest_id_ = manifest->id(),
        .partition_replication_epoch_ = 1,
    };
    auto initialized =
        co_await replication_->StartEmptyPopulationInitialization(identity,
                                                                  *manifest);
    if (!initialized.ok()) co_return initialized.status();
    if (absl::Status ready = co_await initialized->Await(); !ready.ok()) {
      co_return ready;
    }
    std::string db15_key = "managed-single-db15";
    if (verify_db15_) {
      for (unsigned candidate = 0; lavik::storage::RedisSlot(db15_key) != 0;
           ++candidate)
        db15_key = "managed-single-db15-" + std::to_string(candidate);
      auto stored = co_await storage_->Set(15, db15_key, "managed-db15", {});
      if (!stored.ok()) co_return stored.status();
    }
    auto watermark = co_await replication_->CaptureNativeReplicationWatermark();
    if (!watermark.ok() || !watermark->has_value() ||
        (*watermark)->next_lsns_.size() != 1) {
      co_return watermark.ok()
          ? TestFailure("source history was not export-ready")
          : watermark.status();
    }

    // POPULATION capability currentness and finite lease admission are
    // independent. Expiry closes only new handshakes; it neither scans the FDS
    // ledger nor cancels a session already published under the exact
    // capability. The wire marker lets a target distinguish this transient
    // edge from arbitrary peer/protocol failure.
    const std::string population_target_node(40, 'a');
    const std::string population_target_boot(40, 'b');
    lavik::RebuildDirective source_authorization{
        .identity_ =
            {
                .group_id_ = identity.group_id_,
                .assignment_id_ = "population-target-assignment",
                .term_ = 2,
                .directive_revision_ = 10,
                .authority_id_ = "population-source-authority",
                .source_node_id_ = local.local_node_id_,
                .source_assignment_id_ = identity.assignment_id_,
                .source_boot_id_ = local.boot_id_,
                .source_history_id_ = (*watermark)->history_id_,
                .target_node_id_ = population_target_node,
                .target_boot_id_ = population_target_boot,
                .operation_id_ = "population-operation",
                .directive_id_ = "population-authorize-directive",
                .attempt_id_ = "population-authorize-attempt",
                .manifest_revision_ = identity.manifest_revision_,
                .manifest_id_ = identity.manifest_id_,
                .partition_replication_epoch_ =
                    identity.partition_replication_epoch_,
            },
        .flow_count_ = 1,
        .safe_source_active_ = true,
    };
    absl::Status authorized =
        co_await replication_->AuthorizeClusterRebuildSource(
            source_authorization);
    if (!authorized.ok()) co_return authorized;
    const auto population_control_args = [&] {
      return std::vector<std::string>{
          "LVPSYNC",
          "1",
          "?" + population_target_node + ":6380",
          "?",
          "?",
          std::string(40, 'c'),
          population_target_boot,
          "?",
          "POPULATION",
          identity.group_id_,
          "population-target-assignment",
          identity.assignment_id_,
          "2",
          "11",
          "population-source-authority",
          local.local_node_id_,
          local.boot_id_,
          (*watermark)->history_id_,
          population_target_node,
          population_target_boot,
          "population-operation",
          "population-rebuild-directive",
          "population-rebuild-attempt",
          "1",
          manifest->id().Hex(),
          "1",
      };
    };
    if (!admission_entered_.empty()) {
      // Hold one authorized LVPSYNC after its optimistic gate check but before
      // registry publication. Strong revoke must close the shared gate, wait
      // for that unpublished control, and force its second check to return the
      // typed pre-mutation retry marker instead of publishing stale authority.
      const auto crossing_deadline =
          lavik::cluster::LeaseClockNow() + std::chrono::seconds(30);
      absl::Status enabled =
          co_await replication_->EnableClusterRebuildSourceAdmissionUntil(
              crossing_deadline.time_since_epoch());
      if (!enabled.ok()) co_return enabled;
      auto crossing = OpenPeer(worker);
      if (!crossing.ok()) co_return crossing.status();
      auto crossing_result = std::make_shared<RequestResult>();
      retained_requests_.push_back(crossing_result);
      worker.Spawn(RunNativeRequest(crossing->stream_,
                                    population_control_args(), 96,
                                    crossing_result.get()));
      absl::Status barrier = co_await AwaitFaultBarrier(
          admission_entered_,
          "population source admission publication barrier");
      if (!barrier.ok()) {
        (void)::shutdown(crossing->peer_fd_, SHUT_RDWR);
        (void)co_await WaitDone(worker, *crossing_result,
                                "failed admission barrier cleanup");
        co_return barrier;
      }

      // Population bootstrap may itself execute an empty strong retirement.
      // Discard any earlier acknowledgement so the next file creation proves
      // that this exact concurrently spawned revoker closed the gate.
      std::error_code stale_ack_error;
      (void)std::filesystem::remove(revocation_closed_, stale_ack_error);
      if (stale_ack_error) {
        co_return absl::InternalError(absl::StrCat(
            "could not reset population source revocation barrier: ",
            stale_ack_error.message()));
      }
      auto revocation_result = std::make_shared<RequestResult>();
      retained_requests_.push_back(revocation_result);
      worker.Spawn(RunSourceRevocation(revocation_result.get()));
      barrier = co_await AwaitFaultBarrier(
          revocation_closed_, "population source revocation gate barrier");
      if (!barrier.ok()) co_return barrier;
      if (revocation_result->done_) {
        co_return TestFailure(
            "source revocation did not join the unpublished LVPSYNC");
      }
      std::error_code release_error;
      const bool released =
          std::filesystem::remove(admission_entered_, release_error);
      if (!released || release_error) {
        co_return absl::InternalError(absl::StrCat(
            "could not release population source admission barrier: ",
            release_error.message()));
      }

      auto crossing_reply = co_await ReadPeerLine(
          worker, crossing->peer_fd_, "revoked population source response");
      if (!crossing_reply.ok()) co_return crossing_reply.status();
      if (*crossing_reply != "-LVLEASESUSPENDED") {
        co_return TestFailure(
            "revocation crossing did not return the lease-suspended marker");
      }
      absl::Status waited = co_await WaitDone(
          worker, *crossing_result, "revoked population source completion");
      if (!waited.ok()) co_return waited;
      if (crossing_result->status_.code() != absl::StatusCode::kUnavailable) {
        co_return TestFailure(
            "revocation crossing returned an unsafe terminal status");
      }
      waited = co_await WaitDone(worker, *revocation_result,
                                 "population source revocation completion");
      if (!waited.ok()) co_return waited;
      if (!revocation_result->status_.ok()) {
        co_return revocation_result->status_;
      }
      co_return absl::OkStatus();
    }
    auto suspended = OpenPeer(worker);
    if (!suspended.ok()) co_return suspended.status();
    RequestResult suspended_result;
    worker.Spawn(RunNativeRequest(suspended->stream_, population_control_args(),
                                  91, &suspended_result));
    auto suspended_reply = co_await ReadPeerLine(
        worker, suspended->peer_fd_, "suspended population source response");
    if (!suspended_reply.ok()) co_return suspended_reply.status();
    if (*suspended_reply != "-LVLEASESUSPENDED") {
      co_return TestFailure(
          "lease-suspended population source did not return its wire marker");
    }
    absl::Status waited = co_await WaitDone(
        worker, suspended_result, "suspended population source completion");
    if (!waited.ok()) co_return waited;
    if (suspended_result.status_.code() != absl::StatusCode::kUnavailable) {
      co_return TestFailure(
          "lease-suspended population source returned the wrong status");
    }

    // Meta may renew the lease only after the first target attempt observes
    // the suspended admission gate. The still-current capability must retain
    // the history it names across that gap; otherwise renewal reopens an
    // authorization that no target can satisfy.
    waited = co_await bycorf::SleepFor(worker, 100ms);
    if (!waited.ok()) co_return waited;
    const lavik::ReplicationIdentity retained =
        co_await replication_->ObserveIdentity();
    if (retained.local_history_id_ != (*watermark)->history_id_) {
      co_return TestFailure(
          "current population source capability did not retain its history");
    }

    const auto live_deadline =
        lavik::cluster::LeaseClockNow() + std::chrono::seconds(5);
    absl::Status enabled =
        co_await replication_->EnableClusterRebuildSourceAdmissionUntil(
            live_deadline.time_since_epoch());
    if (!enabled.ok()) co_return enabled;

    // FDS installation clears the old capability before its authorize-source
    // directive replays. A target that independently received its rebuild may
    // race into this exact gap: native admission must expose the typed retry
    // marker, while the replay reservation keeps the named source history
    // alive even though no export session exists yet.
    absl::Status refreshed =
        co_await replication_
            ->RefreshClusterRebuildSourceAuthorizationsForFdsReplacement(
                /*preserve_established_exports=*/true,
                /*expected_authorization_replays=*/1);
    if (!refreshed.ok()) co_return refreshed;
    auto replay_gap = OpenPeer(worker);
    if (!replay_gap.ok()) co_return replay_gap.status();
    RequestResult replay_gap_result;
    worker.Spawn(RunNativeRequest(replay_gap->stream_,
                                  population_control_args(), 95,
                                  &replay_gap_result));
    auto replay_gap_reply = co_await ReadPeerLine(
        worker, replay_gap->peer_fd_, "FDS replay-gap population response");
    if (!replay_gap_reply.ok()) co_return replay_gap_reply.status();
    if (*replay_gap_reply != "-LVLEASESUSPENDED") {
      co_return TestFailure(
          "FDS replay gap did not return the lease-suspended marker");
    }
    waited = co_await WaitDone(worker, replay_gap_result,
                               "FDS replay-gap population completion");
    if (!waited.ok()) co_return waited;
    if (replay_gap_result.status_.code() != absl::StatusCode::kUnavailable) {
      co_return TestFailure("FDS replay gap returned the wrong status");
    }
    waited = co_await bycorf::SleepFor(worker, 20ms);
    if (!waited.ok()) co_return waited;
    const lavik::ReplicationIdentity replay_gap_identity =
        co_await replication_->ObserveIdentity();
    if (replay_gap_identity.local_history_id_ != (*watermark)->history_id_) {
      co_return TestFailure(
          "FDS replay reservation did not retain source history");
    }
    authorized = co_await replication_->AuthorizeClusterRebuildSource(
        source_authorization);
    if (!authorized.ok()) co_return authorized;

    auto established = OpenPeer(worker);
    if (!established.ok()) co_return established.status();
    RequestResult established_result;
    worker.Spawn(RunNativeRequest(established->stream_,
                                  population_control_args(), 92,
                                  &established_result));
    auto established_reply = co_await ReadPeerLine(
        worker, established->peer_fd_, "admitted population source response");
    if (!established_reply.ok()) co_return established_reply.status();
    if (!established_reply->starts_with("+LVFULLRESYNC ")) {
      co_return TestFailure("valid lease did not admit the population source");
    }
    auto explicit_competitor = OpenPeer(worker);
    if (!explicit_competitor.ok()) co_return explicit_competitor.status();
    RequestResult explicit_result;
    worker.Spawn(RunNativeRequest(explicit_competitor->stream_,
                                  population_control_args(), 109,
                                  &explicit_result));
    auto explicit_reply = co_await ReadPeerLine(
        worker, explicit_competitor->peer_fd_, "competing explicit FULL");
    if (!explicit_reply.ok()) co_return explicit_reply.status();
    const bool explicit_rejected =
        explicit_reply->starts_with("-LVFULLBUSY 0 ");
    (void)::shutdown(explicit_competitor->peer_fd_, SHUT_RDWR);
    waited = co_await WaitDone(worker, explicit_result,
                               "explicit competitor cleanup");
    if (!waited.ok()) co_return waited;
    // A later FDS may retain this exact authorization while adding the target
    // rebuild directive. The target can already have received LVFULLRESYNC but
    // not yet published every flow/ONLINE marker when the source installs that
    // FDS. Exact-scope replacement must grandfather that published POPULATION
    // session; otherwise the target observes an unclassified peer-close after
    // admission and cannot safely retry it as a lease edge.
    refreshed =
        co_await replication_
            ->RefreshClusterRebuildSourceAuthorizationsForFdsReplacement(
                /*preserve_established_exports=*/true,
                /*expected_authorization_replays=*/1);
    if (!refreshed.ok()) co_return refreshed;
    waited = co_await bycorf::SleepFor(worker, 20ms);
    if (!waited.ok()) co_return waited;
    if (established_result.done_) {
      co_return TestFailure(
          "exact FDS refresh cancelled an admitted pre-ONLINE population "
          "session");
    }
    authorized = co_await replication_->AuthorizeClusterRebuildSource(
        source_authorization);
    if (!authorized.ok()) co_return authorized;
    absl::Status expiration =
        co_await replication_->RevokeClusterExpirationAuthority();
    if (!expiration.ok()) co_return expiration;
    waited = co_await bycorf::SleepFor(worker, 20ms);
    if (!waited.ok()) co_return waited;
    if (established_result.done_) {
      co_return TestFailure(
          "lease expiry cancelled an already-published population session");
    }
    auto after_expiry = OpenPeer(worker);
    if (!after_expiry.ok()) co_return after_expiry.status();
    RequestResult after_expiry_result;
    worker.Spawn(RunNativeRequest(after_expiry->stream_,
                                  population_control_args(), 93,
                                  &after_expiry_result));
    auto after_expiry_reply = co_await ReadPeerLine(
        worker, after_expiry->peer_fd_, "post-expiry population response");
    if (!after_expiry_reply.ok()) co_return after_expiry_reply.status();
    if (*after_expiry_reply != "-LVLEASESUSPENDED") {
      co_return TestFailure("lease expiry did not close new source admission");
    }
    // Native admission checks the absolute deadline synchronously. This stays
    // closed after the cut even when no expiry timer invokes the cleanup API.
    const auto short_deadline =
        lavik::cluster::LeaseClockNow() + std::chrono::milliseconds(5);
    enabled = co_await replication_->EnableClusterRebuildSourceAdmissionUntil(
        short_deadline.time_since_epoch());
    if (!enabled.ok()) co_return enabled;
    waited = co_await bycorf::SleepFor(worker, 10ms);
    if (!waited.ok()) co_return waited;
    auto deadline_expired = OpenPeer(worker);
    if (!deadline_expired.ok()) co_return deadline_expired.status();
    RequestResult deadline_expired_result;
    worker.Spawn(RunNativeRequest(deadline_expired->stream_,
                                  population_control_args(), 94,
                                  &deadline_expired_result));
    auto deadline_expired_reply = co_await ReadPeerLine(
        worker, deadline_expired->peer_fd_, "deadline-expired source response");
    if (!deadline_expired_reply.ok()) co_return deadline_expired_reply.status();
    if (*deadline_expired_reply != "-LVLEASESUSPENDED") {
      co_return TestFailure(
          "native admission ignored an elapsed source lease deadline");
    }
    absl::Status cleared =
        co_await replication_
            ->ClearClusterRebuildSourceAuthorizationsForSessionReplacement(
                /*preserve_established_exports=*/true);
    if (!cleared.ok()) co_return cleared;
    waited = co_await WaitDone(worker, established_result,
                               "strong population source cleanup");
    if (!waited.ok()) co_return waited;
    if (!explicit_rejected)
      co_return TestFailure("source admitted concurrent explicit FULL");

    lavik::DesiredClusterUpstream desired{
        .group_id_ = identity.group_id_,
        .group_term_ = 2,
        .local_node_id_ = local.local_node_id_,
        .local_assignment_id_ = identity.assignment_id_,
        .local_boot_id_ = local.boot_id_,
        .owner_node_id_ = local.local_node_id_,
        .owner_assignment_id_ = identity.assignment_id_,
        .manifest_revision_ = identity.manifest_revision_,
        .manifest_id_ = identity.manifest_id_,
        .manifest_entries_ = {{0, 1}},
        .partition_replication_epoch_ = identity.partition_replication_epoch_,
        .members_ =
            {
                {local.local_node_id_, identity.assignment_id_},
                {std::string(40, '1'), "target-assignment-1"},
                {std::string(40, '2'), "target-assignment-2"},
            },
    };
    absl::Status reconciled =
        co_await replication_->ReconcileClusterFollowOwner(desired);
    if (!reconciled.ok()) co_return reconciled;
    const std::string group_token = HexString(identity.group_id_);
    const auto control_args = [&](std::string node, std::string assignment,
                                  std::string incarnation, std::string boot,
                                  bool matching_history) {
      return std::vector<std::string>{
          "LVPSYNC",
          "1",
          "?" + node + ":6380",
          matching_history ? group_token : "?",
          matching_history ? (*watermark)->history_id_ : "?",
          std::move(incarnation),
          std::move(boot),
          matching_history ? std::to_string((*watermark)->next_lsns_.front())
                           : "?",
          "FOLLOW",
          identity.group_id_,
          std::move(assignment),
          identity.assignment_id_,
          "2",
          local.local_node_id_,
          "1",
          manifest->id().Hex(),
          "1",
      };
    };

    // Closing control before any flow connects must retire its FULL owner
    // promptly, rather than waiting for the ten-minute flow-stall timeout.
    auto abandoned = OpenPeer(worker);
    if (!abandoned.ok()) co_return abandoned.status();
    RequestResult abandoned_control;
    worker.Spawn(RunNativeRequest(
        abandoned->stream_,
        control_args(std::string(40, '1'), "target-assignment-1",
                     std::string(40, '5'), std::string(40, '3'), false),
        100, &abandoned_control));
    auto abandoned_reply = co_await ReadPeerLine(
        worker, abandoned->peer_fd_, "abandoned FULL control response");
    if (!abandoned_reply.ok()) co_return abandoned_reply.status();
    if (!abandoned_reply->starts_with("+LVFULLRESYNC ") ||
        (co_await replication_->Observe()).full_sync_sessions_ != 1) {
      co_return TestFailure("control did not own FULL before flow startup");
    }
    (void)::shutdown(abandoned->peer_fd_, SHUT_RDWR);
    waited = co_await WaitDone(worker, abandoned_control,
                               "abandoned FULL control cleanup");
    if (!waited.ok()) co_return waited;
    if ((co_await replication_->Observe()).full_sync_sessions_ != 0) {
      co_return TestFailure("abandoned control retained FULL after drain");
    }

    auto first = OpenPeer(worker);
    auto second = OpenPeer(worker);
    if (!first.ok()) co_return first.status();
    if (!second.ok()) co_return second.status();
    RequestResult first_control;
    RequestResult second_control;
    worker.Spawn(RunNativeRequest(
        first->stream_,
        control_args(std::string(40, '1'), "target-assignment-1",
                     std::string(40, '5'), std::string(40, '3'), true),
        101, &first_control));
    worker.Spawn(RunNativeRequest(
        second->stream_,
        control_args(std::string(40, '2'), "target-assignment-2",
                     std::string(40, '6'), std::string(40, '4'), false),
        102, &second_control));
    auto first_reply = co_await ReadPeerLine(worker, first->peer_fd_,
                                             "first steady source response");
    auto second_reply = co_await ReadPeerLine(worker, second->peer_fd_,
                                              "second steady source response");
    if (!first_reply.ok()) co_return first_reply.status();
    if (!second_reply.ok()) co_return second_reply.status();
    const std::vector<std::string_view> first_words = Words(*first_reply);
    const std::vector<std::string_view> second_words = Words(*second_reply);
    if (first_words.size() != 8 || second_words.size() != 8 ||
        first_words[0] != "+LVFULLRESYNC" ||
        second_words[0] != "+LVFULLRESYNC" || first_words[3] != group_token ||
        second_words[3] != group_token) {
      co_return TestFailure(
          "concurrent followers did not receive the exact steady export");
    }

    auto busy = OpenPeer(worker);
    if (!busy.ok()) co_return busy.status();
    RequestResult busy_control;
    worker.Spawn(RunNativeRequest(
        busy->stream_,
        control_args(std::string(40, '1'), "target-assignment-1",
                     std::string(40, '5'), std::string(40, '3'), false),
        106, &busy_control));
    auto busy_reply = co_await ReadPeerLine(worker, busy->peer_fd_,
                                            "competing FULL source response");
    if (!busy_reply.ok()) co_return busy_reply.status();
    const bool competing_full_rejected =
        busy_reply->starts_with("-LVFULLBUSY 0 ") &&
        (co_await replication_->Observe()).full_sync_sessions_ == 1;

    enabled = co_await replication_->EnableClusterRebuildSourceAdmissionUntil(
        (lavik::cluster::LeaseClockNow() + 5s).time_since_epoch());
    if (!enabled.ok()) co_return enabled;
    authorized = co_await replication_->AuthorizeClusterRebuildSource(
        source_authorization);
    if (!authorized.ok()) co_return authorized;
    auto mixed = OpenPeer(worker);
    if (!mixed.ok()) co_return mixed.status();
    RequestResult mixed_control;
    worker.Spawn(RunNativeRequest(mixed->stream_, population_control_args(),
                                  110, &mixed_control));
    auto mixed_reply = co_await ReadPeerLine(
        worker, mixed->peer_fd_, "explicit FULL against FollowOwner");
    if (!mixed_reply.ok()) co_return mixed_reply.status();
    const bool shared_quota =
        mixed_reply->starts_with("-LVFULLBUSY 0 ") &&
        (co_await replication_->Observe()).full_sync_sessions_ == 1;

    auto miss = OpenPeer(worker);
    if (!miss.ok()) co_return miss.status();
    RequestResult miss_control;
    worker.Spawn(RunNativeRequest(
        miss->stream_,
        control_args(std::string(40, '1'), "target-assignment-1",
                     std::string(40, '5'), std::string(40, '3'), true),
        107, &miss_control));
    auto miss_reply = co_await ReadPeerLine(worker, miss->peer_fd_,
                                            "coverage-miss control response");
    if (!miss_reply.ok()) co_return miss_reply.status();
    const auto miss_words = Words(*miss_reply);
    if (miss_words.size() != 8)
      co_return TestFailure("invalid continuation response");
    auto miss_flow = OpenPeer(worker);
    if (!miss_flow.ok()) co_return miss_flow.status();
    RequestResult miss_flow_result;
    worker.Spawn(RunNativeRequest(
        miss_flow->stream_,
        {"LVFLOW", "1", std::string(miss_words[1]), "0", "999999", "0",
         std::string(miss_words[7]), "ACKRANGE"},
        108, &miss_flow_result));
    auto miss_mode = co_await ReadPeerLine(worker, miss_flow->peer_fd_,
                                           "coverage-miss flow response");
    if (!miss_mode.ok()) co_return miss_mode.status();
    const bool miss_requires_admission =
        miss_mode->ends_with(" FULL ACKRANGE") &&
        (co_await replication_->Observe()).full_sync_sessions_ == 1;

    reconciled = co_await replication_->ReconcileClusterFollowOwner(desired);
    if (!reconciled.ok()) co_return reconciled;
    waited = co_await bycorf::SleepFor(worker, 20ms);
    if (!waited.ok()) co_return waited;
    if (first_control.done_ || second_control.done_) {
      co_return TestFailure(
          "exact source desired replay restarted established exports");
    }

    auto unauthorized = OpenPeer(worker);
    if (!unauthorized.ok()) co_return unauthorized.status();
    RequestResult unauthorized_result;
    worker.Spawn(RunNativeRequest(
        unauthorized->stream_,
        control_args(std::string(40, '7'), "target-assignment-7",
                     std::string(40, '8'), std::string(40, '9'), false),
        103, &unauthorized_result));
    waited = co_await WaitDone(worker, unauthorized_result,
                               "unauthorized steady source request");
    if (!waited.ok()) co_return waited;
    if (unauthorized_result.status_.code() !=
        absl::StatusCode::kPermissionDenied) {
      co_return TestFailure(
          "steady source accepted a target outside the desired membership");
    }

    auto first_flow = OpenPeer(worker);
    auto second_flow = OpenPeer(worker);
    if (!first_flow.ok()) co_return first_flow.status();
    if (!second_flow.ok()) co_return second_flow.status();
    RequestResult first_flow_result;
    RequestResult second_flow_result;
    worker.Spawn(
        RunNativeRequest(first_flow->stream_,
                         {"LVFLOW", "1", std::string(first_words[1]), "0",
                          std::to_string((*watermark)->next_lsns_.front()), "1",
                          std::string(first_words[7]), "ACKRANGE"},
                         104, &first_flow_result));
    worker.Spawn(
        RunNativeRequest(second_flow->stream_,
                         {"LVFLOW", "1", std::string(second_words[1]), "0", "1",
                          "0", std::string(second_words[7]), "ACKRANGE"},
                         105, &second_flow_result));
    auto first_mode = co_await ReadPeerLine(worker, first_flow->peer_fd_,
                                            "same-history flow mode");
    auto second_mode = co_await ReadPeerLine(worker, second_flow->peer_fd_,
                                             "mismatched-history flow mode");
    if (!first_mode.ok()) co_return first_mode.status();
    if (!second_mode.ok()) co_return second_mode.status();
    if (!first_mode->ends_with(" CONTINUE ACKRANGE") ||
        !second_mode->ends_with(" FULL ACKRANGE")) {
      co_return TestFailure(
          "steady source did not reuse native CONTINUE/FULL selection");
    }

    if (verify_db15_) {
      auto checked =
          co_await CheckFullDb15(worker, second_flow->peer_fd_, db15_key);
      if (!checked.ok()) co_return checked;
    }

    reconciled =
        co_await replication_->ReconcileClusterFollowOwner(std::nullopt);
    if (!reconciled.ok()) co_return reconciled;
    waited =
        co_await WaitDone(worker, first_control, "first steady export cleanup");
    if (!waited.ok()) co_return waited;
    waited = co_await WaitDone(worker, second_control,
                               "second steady export cleanup");
    if (!waited.ok()) co_return waited;
    waited = co_await WaitDone(worker, busy_control,
                               "competing FULL control cleanup");
    if (!waited.ok()) co_return waited;
    waited = co_await WaitDone(worker, miss_control,
                               "coverage-miss control cleanup");
    if (!waited.ok()) co_return waited;
    waited = co_await WaitDone(worker, miss_flow_result,
                               "coverage-miss flow cleanup");
    if (!waited.ok()) co_return waited;
    waited =
        co_await WaitDone(worker, mixed_control, "mixed FULL control cleanup");
    if (!waited.ok()) co_return waited;
    if (!shared_quota || !competing_full_rejected || !miss_requires_admission) {
      co_return TestFailure(
          "source admitted competing FULL sessions or bypassed fresh "
          "admission");
    }
    // Both probes have ended without an online downstream. Let the standalone
    // idle-history monitor's 10 ms tick run: Meta still owns this population
    // and its advertised history even while no replica is connected.
    waited = co_await bycorf::SleepFor(worker, 50ms);
    if (!waited.ok()) co_return waited;
    const auto retained_history =
        co_await replication_->CaptureNativeReplicationWatermark();
    const auto retained_identity = co_await replication_->ObserveIdentity();
    if (!retained_history.ok() || !retained_history->has_value() ||
        (*retained_history)->history_id_ != (*watermark)->history_id_ ||
        retained_identity.local_history_id_ != (*watermark)->history_id_) {
      co_return TestFailure(
          "idle source cleanup retired Meta's owned replication history");
    }
    const lavik::ClusterPopulationStatus population =
        co_await CheckedPopulation(*replication_);
    if (population.state_ != lavik::ReplicationGroupState::kReady ||
        !population.ready_token_.has_value() || replication_->is_replica()) {
      co_return TestFailure(
          "steady source cleanup retired the Owner population or role");
    }
    co_return absl::OkStatus();
  }

  lavik::storage::StorageEngine* storage_ = nullptr;
  lavik::ReplicationManager* replication_ = nullptr;
  std::filesystem::path admission_entered_;
  std::filesystem::path revocation_closed_;
  std::vector<std::shared_ptr<RequestResult>> retained_requests_;
  std::vector<int> peer_fds_;
  bool verify_db15_ = false;
  absl::Status result_ = absl::OkStatus();
};

TEST(ReplicationManagerIntegrationTest,
     ClusterControlApiStaysFailClosedAndSupersedesWholeSession) {
  const std::string expected_node_id(40, '9');
  constexpr std::uint16_t kReplicationPort = 6380;
  lavik::test::TempDirectory directory("cluster-manager-api");
  const std::filesystem::path data = directory.path() / "node.data";
  lavik::test::CreateDataFile(data, 128 * kMiB);

  StallingNativeSource source(expected_node_id, kReplicationPort);
  ASSERT_NE(source.port(), 0);
  ASSERT_EQ(source.error(), 0) << std::strerror(source.error());

  lavik::storage::StorageEngineOptions storage_options;
  storage_options.data_files_ = {data.string()};
  storage_options.expiration_authority_ = false;
  storage_options.buffers_.registered_bytes_ = 64 * kMiB;
  storage_options.replication_publish_queue_bytes_ = 16 * kMiB;
  lavik::storage::StorageEngine storage(std::move(storage_options));
  lavik::InitWorkerMetrics(1);
  ASSERT_TRUE(lavik::InitMemoryLimit(1024 * kMiB, 1).ok());
  ASSERT_TRUE(storage.Prepare(1).ok());

  lavik::ReplicationOptions replication_options;
  replication_options.meta_managed_ = true;
  replication_options.node_id_override_ = expected_node_id;
  replication_options.listen_port_ = kReplicationPort;
  lavik::ReplicationManager replication(
      &storage, std::move(replication_options),
      lavik::ReplicaOfConfig{"127.0.0.1", source.port()});
  lavik::InitStorage(&storage, &replication);
  EnsureTxRuntime();

  ReplicationManagerService service(&storage, &replication, &source,
                                    expected_node_id);
  bycorf::Server server;
  server.AddService(&service);
  bycorf::ServerOptions runtime;
  runtime.thread_count_ = 1;
  runtime.pin_workers_ = false;
  runtime.recv_buffer_count_ = 0;
  ASSERT_TRUE(server.Start(runtime).ok());
  server.WaitUntilStopped();
  EXPECT_TRUE(service.result().ok()) << service.result();
}

void RunTargetLeaseAdmissionRetryCase(unsigned suspended_responses,
                                      unsigned expected_connections,
                                      TargetAdmissionExpectation expectation,
                                      std::string_view directory_name,
                                      bool full_busy = false,
                                      bool cancel_busy = false,
                                      bool concurrent_start = false) {
  const std::string expected_node_id(40, '9');
  constexpr std::uint16_t kReplicationPort = 6380;
  lavik::test::TempDirectory directory{std::string(directory_name)};
  const std::filesystem::path data = directory.path() / "node.data";
  lavik::test::CreateDataFile(data, 128 * kMiB);

  std::filesystem::path transition_hold;
  struct FaultReset {
    ~FaultReset() {
      ::unsetenv("LAVIK_REBUILD_START_HOLD_FILE");
      ::unsetenv("LAVIK_REBUILD_START_ACK_FILE");
      ::unsetenv("LAVIK_REBUILD_CANCEL_HOLD_FILE");
      ::unsetenv("LAVIK_REBUILD_CANCEL_ACK_FILE");
    }
  } fault_reset;
  if (concurrent_start) {
    transition_hold = directory.path() / "transition.hold";
    ::setenv("LAVIK_REBUILD_START_HOLD_FILE", transition_hold.c_str(), 1);
    ::setenv("LAVIK_REBUILD_START_ACK_FILE",
             (transition_hold.string() + ".ack").c_str(), 1);
    ::setenv("LAVIK_REBUILD_CANCEL_HOLD_FILE",
             (transition_hold.string() + ".cancel").c_str(), 1);
    ::setenv("LAVIK_REBUILD_CANCEL_ACK_FILE",
             (transition_hold.string() + ".cancel.ack").c_str(), 1);
  }
  std::string busy_reply;
  if (full_busy) {
    std::string group;
    for (unsigned i = 0; i < 40; ++i) group += "64";
    busy_reply = "-LVFULLBUSY 0 " + std::string(40, 'a') + " " + group + " " +
                 std::string(40, 'b') + " " + std::string(40, 'c') + " 1 ?\r\n";
  }
  StallingNativeSource source(
      expected_node_id, kReplicationPort, suspended_responses, busy_reply,
      expectation == TargetAdmissionExpectation::kAdmittedFull
          ? HexString(std::string(40, 'd'))
          : std::string(40, 'e'));
  ASSERT_NE(source.port(), 0);
  ASSERT_EQ(source.error(), 0) << std::strerror(source.error());
  lavik::storage::StorageEngineOptions storage_options;
  storage_options.data_files_ = {data.string()};
  storage_options.expiration_authority_ = false;
  storage_options.buffers_.registered_bytes_ = 64 * kMiB;
  storage_options.replication_publish_queue_bytes_ = 16 * kMiB;
  lavik::storage::StorageEngine storage(std::move(storage_options));
  lavik::InitWorkerMetrics(1);
  ASSERT_TRUE(lavik::InitMemoryLimit(1024 * kMiB, 1).ok());
  ASSERT_TRUE(storage.Prepare(1).ok());

  lavik::ReplicationOptions replication_options;
  replication_options.meta_managed_ = true;
  replication_options.node_id_override_ = expected_node_id;
  replication_options.listen_port_ = kReplicationPort;
  lavik::ReplicationManager replication(
      &storage, std::move(replication_options), std::nullopt);
  lavik::InitStorage(&storage, &replication);
  EnsureTxRuntime();

  TargetLeaseAdmissionRetryService service(
      &storage, &replication, &source, expected_connections, expectation,
      full_busy, cancel_busy, transition_hold);
  bycorf::Server server;
  server.AddService(&service);
  bycorf::ServerOptions runtime;
  runtime.thread_count_ = 1;
  runtime.pin_workers_ = false;
  runtime.recv_buffer_count_ = 0;
  ASSERT_TRUE(server.Start(runtime).ok());
  server.WaitUntilStopped();
  EXPECT_TRUE(service.result().ok()) << service.result();
  EXPECT_EQ(source.error(), 0) << std::strerror(source.error());
}

TEST(ReplicationManagerIntegrationTest,
     PopulationTargetRetriesOnlyExplicitLeaseMarkerBeforeMutation) {
  RunTargetLeaseAdmissionRetryCase(
      /*suspended_responses=*/1, /*expected_connections=*/2,
      TargetAdmissionExpectation::kSourceRejected, "target-lease-marker-retry");
}

TEST(ReplicationManagerIntegrationTest,
     PopulationTargetBoundsLeaseMarkerRetriesBeforeMutation) {
  RunTargetLeaseAdmissionRetryCase(
      /*suspended_responses=*/4, /*expected_connections=*/4,
      TargetAdmissionExpectation::kLeaseRetryLimit,
      "target-lease-marker-retry-limit");
}

TEST(ReplicationManagerIntegrationTest,
     PopulationTargetFullBusyPreservesReadyBeyondLeaseRetryBudget) {
  RunTargetLeaseAdmissionRetryCase(4, 5,
                                   TargetAdmissionExpectation::kSourceRejected,
                                   "target-full-busy", true);
}

TEST(ReplicationManagerIntegrationTest,
     PopulationTargetFullAdmissionRetiresServingGeneration) {
  RunTargetLeaseAdmissionRetryCase(2, 3,
                                   TargetAdmissionExpectation::kAdmittedFull,
                                   "target-full-admission-generation", true);
}

TEST(ReplicationManagerIntegrationTest,
     PopulationTargetFullBusyCancellationPreservesReady) {
  RunTargetLeaseAdmissionRetryCase(100, 2,
                                   TargetAdmissionExpectation::kCancelled,
                                   "target-full-busy-cancel", true, true);
}

TEST(ReplicationManagerIntegrationTest,
     PopulationFenceJoinsUnpublishedBusyReplacement) {
#if !LAVIK_TEST_FAULTS_AVAILABLE
  GTEST_SKIP() << "requires rebuild transition barriers";
#endif
  RunTargetLeaseAdmissionRetryCase(100, 2,
                                   TargetAdmissionExpectation::kCancelled,
                                   "target-full-busy-race", true, true, true);
}

TEST(ReplicationManagerIntegrationTest,
     InitializesAndRetainsSourceLessEmptyPopulation) {
  const std::string expected_node_id(40, '8');
  lavik::test::TempDirectory directory("empty-population");
  const std::filesystem::path data = directory.path() / "node.data";
  lavik::test::CreateDataFile(data, 128 * kMiB);

  lavik::storage::StorageEngineOptions storage_options;
  storage_options.data_files_ = {data.string()};
  storage_options.expiration_authority_ = false;
  storage_options.buffers_.registered_bytes_ = 64 * kMiB;
  storage_options.replication_publish_queue_bytes_ = 16 * kMiB;
  lavik::storage::StorageEngine storage(std::move(storage_options));
  lavik::InitWorkerMetrics(1);
  ASSERT_TRUE(lavik::InitMemoryLimit(1024 * kMiB, 1).ok());
  ASSERT_TRUE(storage.Prepare(1).ok());

  lavik::ReplicationOptions replication_options;
  replication_options.meta_managed_ = true;
  replication_options.node_id_override_ = expected_node_id;
  lavik::ReplicationManager replication(
      &storage, std::move(replication_options), std::nullopt);
  lavik::InitStorage(&storage, &replication);
  EnsureTxRuntime();

  EmptyPopulationService service(&storage, &replication);
  bycorf::Server server;
  server.AddService(&service);
  bycorf::ServerOptions runtime;
  runtime.thread_count_ = 1;
  runtime.pin_workers_ = false;
  runtime.recv_buffer_count_ = 0;
  ASSERT_TRUE(server.Start(runtime).ok());
  server.WaitUntilStopped();
  EXPECT_TRUE(service.result().ok()) << service.result();
}

#if LAVIK_FAULTS_ENABLED
TEST(ReplicationManagerIntegrationTest,
     EmptyPopulationPromotionFailureRemainsFailedStopped) {
  ASSERT_EQ(::setenv("LAVIK_REPLICATION_FAIL_PROMOTE_ONCE", "1", 1), 0);
  struct FaultReset {
    ~FaultReset() { (void)::unsetenv("LAVIK_REPLICATION_FAIL_PROMOTE_ONCE"); }
  } fault_reset;

  const std::string expected_node_id(40, '9');
  lavik::test::TempDirectory directory("empty-population-promote-failure");
  const std::filesystem::path data = directory.path() / "node.data";
  lavik::test::CreateDataFile(data, 128 * kMiB);

  lavik::storage::StorageEngineOptions storage_options;
  storage_options.data_files_ = {data.string()};
  storage_options.expiration_authority_ = false;
  storage_options.buffers_.registered_bytes_ = 64 * kMiB;
  storage_options.replication_publish_queue_bytes_ = 16 * kMiB;
  lavik::storage::StorageEngine storage(std::move(storage_options));
  lavik::InitWorkerMetrics(1);
  ASSERT_TRUE(lavik::InitMemoryLimit(1024 * kMiB, 1).ok());
  ASSERT_TRUE(storage.Prepare(1).ok());

  lavik::ReplicationOptions replication_options;
  replication_options.meta_managed_ = true;
  replication_options.node_id_override_ = expected_node_id;
  lavik::ReplicationManager replication(
      &storage, std::move(replication_options), std::nullopt);
  lavik::InitStorage(&storage, &replication);
  EnsureTxRuntime();

  EmptyPopulationService service(&storage, &replication,
                                 EmptyPopulationExpectation::kFailedStopped);
  bycorf::Server server;
  server.AddService(&service);
  bycorf::ServerOptions runtime;
  runtime.thread_count_ = 1;
  runtime.pin_workers_ = false;
  runtime.recv_buffer_count_ = 0;
  ASSERT_TRUE(server.Start(runtime).ok());
  server.WaitUntilStopped();
  EXPECT_TRUE(service.result().ok()) << service.result();
}

void RunRecoverableEmptyPopulationFault(const char* environment_name,
                                        char node_id_digit,
                                        std::string_view directory_name) {
  ASSERT_EQ(::setenv(environment_name, "1", 1), 0);
  struct FaultReset {
    const char* name_;
    ~FaultReset() { (void)::unsetenv(name_); }
  } fault_reset{environment_name};

  const std::string expected_node_id(40, node_id_digit);
  lavik::test::TempDirectory directory(directory_name);
  const std::filesystem::path data = directory.path() / "node.data";
  lavik::test::CreateDataFile(data, 128 * kMiB);

  lavik::storage::StorageEngineOptions storage_options;
  storage_options.data_files_ = {data.string()};
  storage_options.expiration_authority_ = false;
  storage_options.buffers_.registered_bytes_ = 64 * kMiB;
  storage_options.replication_publish_queue_bytes_ = 16 * kMiB;
  lavik::storage::StorageEngine storage(std::move(storage_options));
  lavik::InitWorkerMetrics(1);
  ASSERT_TRUE(lavik::InitMemoryLimit(1024 * kMiB, 1).ok());
  ASSERT_TRUE(storage.Prepare(1).ok());

  lavik::ReplicationOptions replication_options;
  replication_options.meta_managed_ = true;
  replication_options.node_id_override_ = expected_node_id;
  lavik::ReplicationManager replication(
      &storage, std::move(replication_options), std::nullopt);
  lavik::InitStorage(&storage, &replication);
  EnsureTxRuntime();

  EmptyPopulationService service(
      &storage, &replication, EmptyPopulationExpectation::kRecoverableFailure);
  bycorf::Server server;
  server.AddService(&service);
  bycorf::ServerOptions runtime;
  runtime.thread_count_ = 1;
  runtime.pin_workers_ = false;
  runtime.recv_buffer_count_ = 0;
  ASSERT_TRUE(server.Start(runtime).ok());
  server.WaitUntilStopped();
  EXPECT_TRUE(service.result().ok()) << service.result();
}

TEST(ReplicationManagerIntegrationTest,
     EmptyPopulationResetFailureRemainsLoading) {
  RunRecoverableEmptyPopulationFault("LAVIK_REPLICATION_FAIL_EMPTY_RESET_ONCE",
                                     'a', "empty-population-reset-failure");
}

TEST(ReplicationManagerIntegrationTest,
     EmptyPopulationCatalogFailureRemainsLoading) {
  RunRecoverableEmptyPopulationFault(
      "LAVIK_REPLICATION_FAIL_EMPTY_CATALOG_ONCE", 'b',
      "empty-population-catalog-failure");
}
#endif

TEST(ReplicationManagerIntegrationTest,
     StandaloneManagersGenerateDistinctCanonicalNodeIdentities) {
  lavik::test::TempDirectory directory("standalone-manager-revoke");
  const std::filesystem::path data = directory.path() / "node.data";
  lavik::test::CreateDataFile(data, 128 * kMiB);

  lavik::storage::StorageEngineOptions storage_options;
  storage_options.data_files_ = {data.string()};
  lavik::storage::StorageEngine storage(std::move(storage_options));
  ASSERT_TRUE(storage.Prepare(1).ok());

  lavik::ReplicationManager first(&storage, lavik::ReplicationOptions{},
                                  std::nullopt);
  lavik::ReplicationManager second(&storage, lavik::ReplicationOptions{},
                                   lavik::ReplicaOfConfig{"127.0.0.1", 1});
  StandaloneIdentityService service(&first, &second);
  bycorf::Server server;
  server.AddService(&service);
  bycorf::ServerOptions runtime;
  runtime.thread_count_ = 1;
  runtime.pin_workers_ = false;
  runtime.recv_buffer_count_ = 0;
  ASSERT_TRUE(server.Start(runtime).ok());
  server.WaitUntilStopped();
  EXPECT_TRUE(service.result().ok()) << service.result();
}

TEST(ReplicationManagerIntegrationTest,
     MetaManagedPromotionAcceptsPriorTermReadyPopulationAndStaysFenced) {
  RunPromotionPrepareCase({});
}

void RunFailoverActionDispositionCase(PreparedActionDisposition disposition,
                                      std::string_view fixture_name) {
#if !LAVIK_TEST_FAULTS_AVAILABLE
  GTEST_SKIP() << "requires a Debug/fault build for candidate seeding";
#endif
  const bool replace_while_preparing =
      disposition == PreparedActionDisposition::kReplaceWhilePreparing;
  const bool remove_while_preparing =
      disposition == PreparedActionDisposition::kRemoveWhilePreparing ||
      disposition ==
          PreparedActionDisposition::kRemoveWhilePreparingThenResumeFollow ||
      disposition ==
          PreparedActionDisposition::kRemoveWhilePreparingThenFailFollowApply;
  const bool remove_after_durability =
      disposition ==
          PreparedActionDisposition::kRemoveAfterDurabilityBoundary ||
      disposition == PreparedActionDisposition::
                         kRemoveAfterDurabilityBoundaryWithPublicationFailure;
  const bool fail_after_child_history =
      disposition == PreparedActionDisposition::
                         kRemoveAfterDurabilityBoundaryWithPublicationFailure;
  const bool stall_before_durability =
      replace_while_preparing || remove_while_preparing;
  const bool stall_promotion =
      stall_before_durability || remove_after_durability;
  lavik::test::TempDirectory directory(fixture_name);
  PromotionFaultBarrierPaths fault_barriers{
      .prepare_entered_ = directory.path() / "promotion-prepare-entered",
      .runner_waiting_ = directory.path() / "failover-runner-waiting",
      .runner_terminal_ = directory.path() / "failover-runner-terminal",
  };
  ASSERT_EQ(::setenv("LAVIK_REPLICATION_SEED_READY_PROMOTION_CANDIDATE",
                     "02020202020202020202020202020202", 1),
            0);
  const bool fail_follow_apply =
      disposition ==
      PreparedActionDisposition::kRemoveWhilePreparingThenFailFollowApply;
  const bool resume_follow =
      fail_follow_apply ||
      disposition ==
          PreparedActionDisposition::kRemoveWhilePreparingThenResumeFollow;
  if (resume_follow) {
    ASSERT_EQ(::setenv("LAVIK_REPLICATION_SEED_CONTINUATION_PROOF",
                       "02020202020202020202020202020202", 1),
              0);
  }
  if (fail_follow_apply) {
    ASSERT_EQ(::setenv("LAVIK_REPLICATION_WAIT_FOR_OWNER_DETACH", "1", 1), 0);
  }
  if (stall_before_durability) {
    ASSERT_EQ(::setenv("LAVIK_REPLICATION_STALL_PROMOTION_ACTION",
                       "02020202020202020202020202020202", 1),
              0);
    ASSERT_EQ(::setenv("LAVIK_REPLICATION_PROMOTION_PRE_DURABILITY_BARRIER_ACK_"
                       "PATH",
                       fault_barriers.prepare_entered_.c_str(), 1),
              0);
  }
  if (remove_after_durability) {
    ASSERT_EQ(::setenv("LAVIK_REPLICATION_STALL_PROMOTION_AFTER_DURABILITY_"
                       "BOUNDARY",
                       "02020202020202020202020202020202", 1),
              0);
    ASSERT_EQ(
        ::setenv("LAVIK_REPLICATION_PROMOTION_POST_DURABILITY_BARRIER_ACK_"
                 "PATH",
                 fault_barriers.prepare_entered_.c_str(), 1),
        0);
  }
  if (stall_promotion) {
    ASSERT_EQ(::setenv("LAVIK_REPLICATION_FAILOVER_RUNNER_WAITING_ACK_PATH",
                       fault_barriers.runner_waiting_.c_str(), 1),
              0);
    ASSERT_EQ(::setenv("LAVIK_REPLICATION_FAILOVER_RUNNER_TERMINAL_ACK_PATH",
                       fault_barriers.runner_terminal_.c_str(), 1),
              0);
  }
  if (fail_after_child_history) {
    ASSERT_EQ(::setenv("LAVIK_REPLICATION_FAIL_PROMOTION_PREPARE_AT",
                       "evidence-publication", 1),
              0);
  }
  struct SeedReset {
    bool stall_before_durability_;
    bool stall_after_durability_;
    bool fail_after_child_history_;
    bool promotion_barriers_;
    bool resume_follow_;
    ~SeedReset() {
      (void)::unsetenv("LAVIK_REPLICATION_SEED_READY_PROMOTION_CANDIDATE");
      if (resume_follow_) {
        (void)::unsetenv("LAVIK_REPLICATION_SEED_CONTINUATION_PROOF");
        (void)::unsetenv("LAVIK_REPLICATION_WAIT_FOR_OWNER_DETACH");
      }
      if (stall_before_durability_) {
        (void)::unsetenv("LAVIK_REPLICATION_STALL_PROMOTION_ACTION");
        (void)::unsetenv(
            "LAVIK_REPLICATION_PROMOTION_PRE_DURABILITY_BARRIER_ACK_PATH");
      }
      if (stall_after_durability_) {
        (void)::unsetenv(
            "LAVIK_REPLICATION_STALL_PROMOTION_AFTER_DURABILITY_BOUNDARY");
        (void)::unsetenv(
            "LAVIK_REPLICATION_PROMOTION_POST_DURABILITY_BARRIER_ACK_PATH");
      }
      if (fail_after_child_history_) {
        (void)::unsetenv("LAVIK_REPLICATION_FAIL_PROMOTION_PREPARE_AT");
      }
      if (promotion_barriers_) {
        (void)::unsetenv("LAVIK_REPLICATION_FAILOVER_RUNNER_WAITING_ACK_PATH");
        (void)::unsetenv("LAVIK_REPLICATION_FAILOVER_RUNNER_TERMINAL_ACK_PATH");
      }
    }
  } seed_reset{stall_before_durability, remove_after_durability,
               fail_after_child_history, stall_promotion, resume_follow};
  const std::filesystem::path data = directory.path() / "node.data";
  lavik::test::CreateDataFile(data, 128 * kMiB);

  lavik::storage::StorageEngineOptions storage_options;
  storage_options.data_files_ = {data.string()};
  storage_options.expiration_authority_ = false;
  storage_options.buffers_.registered_bytes_ = 64 * kMiB;
  storage_options.replication_publish_queue_bytes_ = 16 * kMiB;
  lavik::storage::StorageEngine storage(std::move(storage_options));
  lavik::InitWorkerMetrics(1);
  ASSERT_TRUE(lavik::InitMemoryLimit(1024 * kMiB, 1).ok());
  ASSERT_TRUE(storage.Prepare(1).ok());

  lavik::ReplicationOptions options;
  options.meta_managed_ = true;
  if (resume_follow) {
    options.client_mode_ = lavik::ClientMode::kCluster;
  }
  options.node_id_override_ = std::string(40, '9');
  lavik::ReplicationManager replication(&storage, std::move(options),
                                        std::nullopt);
  lavik::InitStorage(&storage, &replication);
  EnsureTxRuntime();

  std::unique_ptr<FollowOwnerSource> continuation_source;
  if (resume_follow) {
    continuation_source = std::make_unique<FollowOwnerSource>(
        std::string(40, 'a'), std::string(40, 'b'), std::string(40, 'c'),
        HexString(std::string(40, 'd')), /*export_ready=*/true, "CONTINUE");
    ASSERT_NE(continuation_source->port(), 0);
    ASSERT_EQ(continuation_source->error(), 0)
        << std::strerror(continuation_source->error());
  }
  // The server is not running yet, so no thread uses the logger.
  std::atomic<bool> apply_paused{false};
  std::atomic<bool> resumed_after_detach{false};
  auto& log_sinks = spdlog::default_logger()->sinks();
  if (fail_follow_apply) {
    log_sinks.push_back(std::make_shared<spdlog::sinks::callback_sink_mt>(
        [&apply_paused,
         &resumed_after_detach](const spdlog::details::log_msg& message) {
          const std::string_view text(message.payload.data(),
                                      message.payload.size());
          if (text.find("replication command waiting for Owner detach") !=
              std::string_view::npos) {
            apply_paused.store(true, std::memory_order_release);
          } else if (text.find(
                         "replication command resumed after Owner detach") !=
                     std::string_view::npos) {
            resumed_after_detach.store(true, std::memory_order_release);
          }
        }));
  }
  struct SinkReset {
    std::vector<spdlog::sink_ptr>& sinks_;
    std::size_t size_;
    ~SinkReset() { sinks_.resize(size_); }
  } sink_reset{log_sinks, log_sinks.size() - (fail_follow_apply ? 1 : 0)};
  FailoverActionReconcileService service(
      &storage, &replication, /*expect_watchdog=*/false, disposition,
      std::move(fault_barriers), continuation_source.get(), &apply_paused);
  bycorf::Server server;
  server.AddService(&service);
  bycorf::ServerOptions runtime;
  runtime.thread_count_ = 1;
  runtime.pin_workers_ = false;
  runtime.recv_buffer_count_ = 0;
  ASSERT_TRUE(server.Start(runtime).ok());
  server.WaitUntilStopped();
  if (fail_follow_apply)
    EXPECT_TRUE(resumed_after_detach.load(std::memory_order_acquire));
  EXPECT_TRUE(service.result().ok()) << service.result();
}

TEST(ReplicationManagerIntegrationTest,
     FailoverActionWaitsForCommittedAuthorizationAndCleansUpByDesiredState) {
  RunFailoverActionDispositionCase(
      PreparedActionDisposition::kRetainForActivation,
      "cluster-failover-action-gate");
}

TEST(ReplicationManagerIntegrationTest,
     PreparedFailoverActionRemovalRetiresEveryChildReplicationLog) {
  RunFailoverActionDispositionCase(PreparedActionDisposition::kRemove,
                                   "cluster-failover-action-remove");
}

TEST(ReplicationManagerIntegrationTest,
     PreparedFailoverActionReplacementRetiresEveryChildReplicationLog) {
  RunFailoverActionDispositionCase(PreparedActionDisposition::kReplace,
                                   "cluster-failover-action-replace");
}

TEST(ReplicationManagerIntegrationTest,
     InFlightFailoverActionRemovalBeforeDurabilityPreservesPopulation) {
  RunFailoverActionDispositionCase(
      PreparedActionDisposition::kRemoveWhilePreparing,
      "cluster-failover-inflight-remove");
}

TEST(ReplicationManagerIntegrationTest,
     CancelledReplicaContinuationFencesReplacementAfterDisconnect) {
  RunFailoverActionDispositionCase(
      PreparedActionDisposition::kRemoveWhilePreparingThenResumeFollow,
      "cluster-failover-inflight-cancel-follow");
}

TEST(ReplicationManagerIntegrationTest,
     ApplyFailureDuringOwnerRemovalInvalidatesPopulation) {
  RunFailoverActionDispositionCase(
      PreparedActionDisposition::kRemoveWhilePreparingThenFailFollowApply,
      "cluster-follow-failed-apply");
}

TEST(ReplicationManagerIntegrationTest,
     InFlightFailoverActionReplacementBeforeDurabilityPreservesPopulation) {
  RunFailoverActionDispositionCase(
      PreparedActionDisposition::kReplaceWhilePreparing,
      "cluster-failover-inflight-replace");
}

TEST(ReplicationManagerIntegrationTest,
     InFlightFailoverActionRemovalAfterDurabilityJoinsAndRetiresChild) {
  RunFailoverActionDispositionCase(
      PreparedActionDisposition::kRemoveAfterDurabilityBoundary,
      "cluster-failover-inflight-post-durability-remove");
}

TEST(ReplicationManagerIntegrationTest,
     InFlightFailoverActionFailureAfterDurabilityRetiresChild) {
  RunFailoverActionDispositionCase(
      PreparedActionDisposition::
          kRemoveAfterDurabilityBoundaryWithPublicationFailure,
      "cluster-failover-inflight-post-durability-failure");
}

void RunFailoverActionWatchdogCase(std::string_view fault_variable,
                                   std::string_view fixture_name,
                                   bool seed_population = true) {
#if !LAVIK_TEST_FAULTS_AVAILABLE
  GTEST_SKIP() << "requires a Debug/fault build for candidate seeding";
#endif
  const std::string fault_name(fault_variable);
  if (seed_population) {
    ASSERT_EQ(::setenv("LAVIK_REPLICATION_SEED_READY_PROMOTION_CANDIDATE",
                       "02020202020202020202020202020202", 1),
              0);
  }
  if (!fault_name.empty()) {
    ASSERT_EQ(
        ::setenv(fault_name.c_str(), "02020202020202020202020202020202", 1), 0);
  }
  ASSERT_EQ(::setenv("LAVIK_REPLICATION_ACTION_WATCHDOG_MS", "20", 1), 0);
  struct FaultReset {
    std::string fault_name_;
    bool seeded_;
    ~FaultReset() {
      if (seeded_) {
        (void)::unsetenv("LAVIK_REPLICATION_SEED_READY_PROMOTION_CANDIDATE");
      }
      if (!fault_name_.empty()) (void)::unsetenv(fault_name_.c_str());
      (void)::unsetenv("LAVIK_REPLICATION_ACTION_WATCHDOG_MS");
    }
  } fault_reset{fault_name, seed_population};

  lavik::test::TempDirectory directory{std::string(fixture_name)};
  const std::filesystem::path data = directory.path() / "node.data";
  lavik::test::CreateDataFile(data, 128 * kMiB);
  lavik::storage::StorageEngineOptions storage_options;
  storage_options.data_files_ = {data.string()};
  storage_options.expiration_authority_ = false;
  storage_options.buffers_.registered_bytes_ = 64 * kMiB;
  storage_options.replication_publish_queue_bytes_ = 16 * kMiB;
  lavik::storage::StorageEngine storage(std::move(storage_options));
  lavik::InitWorkerMetrics(1);
  ASSERT_TRUE(lavik::InitMemoryLimit(1024 * kMiB, 1).ok());
  ASSERT_TRUE(storage.Prepare(1).ok());

  lavik::ReplicationOptions options;
  options.meta_managed_ = true;
  options.node_id_override_ = std::string(40, '9');
  lavik::ReplicationManager replication(&storage, std::move(options),
                                        std::nullopt);
  lavik::InitStorage(&storage, &replication);
  EnsureTxRuntime();

  FailoverActionReconcileService service(&storage, &replication,
                                         /*expect_watchdog=*/true);
  bycorf::Server server;
  server.AddService(&service);
  bycorf::ServerOptions runtime;
  runtime.thread_count_ = 1;
  runtime.pin_workers_ = false;
  runtime.recv_buffer_count_ = 0;
  ASSERT_TRUE(server.Start(runtime).ok());
  server.WaitUntilStopped();
  EXPECT_TRUE(service.result().ok()) << service.result();
}

TEST(ReplicationManagerIntegrationTest,
     TerminalFailoverActionFailureSuppressesSamePopulationAcrossReplacement) {
  RunFailoverActionWatchdogCase("LAVIK_REPLICATION_STALL_PROMOTION_ACTION",
                                "cluster-failover-action-watchdog");
}

TEST(ReplicationManagerIntegrationTest,
     FailoverActionWatchdogBoundsRetryablePromotionAdmission) {
  RunFailoverActionWatchdogCase(
      "LAVIK_REPLICATION_RETRY_FAILOVER_PROMOTION_ADMISSION",
      "cluster-failover-admission-watchdog");
}

TEST(ReplicationManagerIntegrationTest,
     AuthorizedFailoverActionWithoutReadyPopulationTimesOut) {
  RunFailoverActionWatchdogCase(
      /*fault_variable=*/{}, "cluster-failover-population-watchdog",
      /*seed_population=*/false);
}

TEST(ReplicationManagerIntegrationTest,
     UncontrolledActionPreparesFormerOwnerNativePopulationAfterFence) {
  lavik::test::TempDirectory directory("cluster-native-failover-action");
  const std::filesystem::path data = directory.path() / "node.data";
  lavik::test::CreateDataFile(data, 128 * kMiB);
  lavik::storage::StorageEngineOptions storage_options;
  storage_options.data_files_ = {data.string()};
  storage_options.expiration_authority_ = false;
  storage_options.buffers_.registered_bytes_ = 64 * kMiB;
  storage_options.replication_publish_queue_bytes_ = 16 * kMiB;
  lavik::storage::StorageEngine storage(std::move(storage_options));
  lavik::InitWorkerMetrics(1);
  ASSERT_TRUE(lavik::InitMemoryLimit(1024 * kMiB, 1).ok());
  ASSERT_TRUE(storage.Prepare(1).ok());

  lavik::ReplicationOptions options;
  options.meta_managed_ = true;
  options.node_id_override_ = std::string(40, '9');
  lavik::ReplicationManager replication(&storage, std::move(options),
                                        std::nullopt);
  lavik::InitStorage(&storage, &replication);
  EnsureTxRuntime();

  NativeFailoverActionService service(&storage, &replication);
  bycorf::Server server;
  server.AddService(&service);
  bycorf::ServerOptions runtime;
  runtime.thread_count_ = 1;
  runtime.pin_workers_ = false;
  runtime.recv_buffer_count_ = 0;
  ASSERT_TRUE(server.Start(runtime).ok());
  server.WaitUntilStopped();
  EXPECT_TRUE(service.result().ok()) << service.result();
}

void RunInFlightSelfOriginActionCase(NativeActionDisposition disposition,
                                     std::string_view fixture_name) {
#if !LAVIK_TEST_FAULTS_AVAILABLE
  GTEST_SKIP() << "requires a Debug/fault build for the prepare stall";
#endif
  lavik::test::TempDirectory directory(fixture_name);
  PromotionFaultBarrierPaths fault_barriers{
      .prepare_entered_ = directory.path() / "promotion-prepare-entered",
      .runner_waiting_ = directory.path() / "failover-runner-waiting",
      .runner_terminal_ = directory.path() / "failover-runner-terminal",
  };
  ASSERT_EQ(::setenv("LAVIK_REPLICATION_STALL_PROMOTION_ACTION",
                     "05050505050505050505050505050505", 1),
            0);
  ASSERT_EQ(::setenv("LAVIK_REPLICATION_PROMOTION_PRE_DURABILITY_BARRIER_ACK_"
                     "PATH",
                     fault_barriers.prepare_entered_.c_str(), 1),
            0);
  ASSERT_EQ(::setenv("LAVIK_REPLICATION_FAILOVER_RUNNER_WAITING_ACK_PATH",
                     fault_barriers.runner_waiting_.c_str(), 1),
            0);
  ASSERT_EQ(::setenv("LAVIK_REPLICATION_FAILOVER_RUNNER_TERMINAL_ACK_PATH",
                     fault_barriers.runner_terminal_.c_str(), 1),
            0);
  struct StallReset {
    ~StallReset() {
      (void)::unsetenv("LAVIK_REPLICATION_STALL_PROMOTION_ACTION");
      (void)::unsetenv(
          "LAVIK_REPLICATION_PROMOTION_PRE_DURABILITY_BARRIER_ACK_PATH");
      (void)::unsetenv("LAVIK_REPLICATION_FAILOVER_RUNNER_WAITING_ACK_PATH");
      (void)::unsetenv("LAVIK_REPLICATION_FAILOVER_RUNNER_TERMINAL_ACK_PATH");
    }
  } stall_reset;

  const std::filesystem::path data = directory.path() / "node.data";
  lavik::test::CreateDataFile(data, 128 * kMiB);
  lavik::storage::StorageEngineOptions storage_options;
  storage_options.data_files_ = {data.string()};
  storage_options.expiration_authority_ = false;
  storage_options.buffers_.registered_bytes_ = 64 * kMiB;
  storage_options.replication_publish_queue_bytes_ = 16 * kMiB;
  lavik::storage::StorageEngine storage(std::move(storage_options));
  lavik::InitWorkerMetrics(1);
  ASSERT_TRUE(lavik::InitMemoryLimit(1024 * kMiB, 1).ok());
  ASSERT_TRUE(storage.Prepare(1).ok());

  lavik::ReplicationOptions options;
  options.meta_managed_ = true;
  options.node_id_override_ = std::string(40, '9');
  lavik::ReplicationManager replication(&storage, std::move(options),
                                        std::nullopt);
  lavik::InitStorage(&storage, &replication);
  EnsureTxRuntime();

  NativeFailoverActionService service(&storage, &replication, disposition,
                                      std::move(fault_barriers));
  bycorf::Server server;
  server.AddService(&service);
  bycorf::ServerOptions runtime;
  runtime.thread_count_ = 1;
  runtime.pin_workers_ = false;
  runtime.recv_buffer_count_ = 0;
  ASSERT_TRUE(server.Start(runtime).ok());
  server.WaitUntilStopped();
  EXPECT_TRUE(service.result().ok()) << service.result();
}

TEST(ReplicationManagerIntegrationTest,
     InFlightSelfOriginActionRemovalPreservesPopulationForSuccessor) {
  RunInFlightSelfOriginActionCase(
      NativeActionDisposition::kCancelWhilePreparing,
      "cluster-native-failover-action-cancel");
}

TEST(ReplicationManagerIntegrationTest,
     ShutdownCancelsSelfOriginActionBeforeDurability) {
  RunInFlightSelfOriginActionCase(
      NativeActionDisposition::kShutdownWhilePreparing,
      "cluster-native-failover-action-shutdown");
}

TEST(ReplicationManagerIntegrationTest,
     ControlledSourcePauseIsStableAndExactlyPaired) {
  lavik::test::TempDirectory directory("cluster-source-pause");
  const std::filesystem::path data = directory.path() / "node.data";
  lavik::test::CreateDataFile(data, 128 * kMiB);
  lavik::storage::StorageEngineOptions storage_options;
  storage_options.data_files_ = {data.string()};
  storage_options.expiration_authority_ = false;
  storage_options.buffers_.registered_bytes_ = 64 * kMiB;
  storage_options.replication_publish_queue_bytes_ = 16 * kMiB;
  lavik::storage::StorageEngine storage(std::move(storage_options));
  lavik::InitWorkerMetrics(1);
  ASSERT_TRUE(lavik::InitMemoryLimit(1024 * kMiB, 1).ok());
  ASSERT_TRUE(storage.Prepare(1).ok());

  lavik::ReplicationOptions options;
  options.meta_managed_ = true;
  options.node_id_override_ = std::string(40, '9');
  lavik::ReplicationManager replication(&storage, std::move(options),
                                        std::nullopt);
  lavik::InitStorage(&storage, &replication);
  EnsureTxRuntime();

  ClusterSourcePauseService service(&storage, &replication);
  bycorf::Server server;
  server.AddService(&service);
  bycorf::ServerOptions runtime;
  runtime.thread_count_ = 1;
  runtime.pin_workers_ = false;
  runtime.recv_buffer_count_ = 0;
  ASSERT_TRUE(server.Start(runtime).ok());
  server.WaitUntilStopped();
  EXPECT_TRUE(service.result().ok()) << service.result();
}

TEST(ReplicationManagerIntegrationTest,
     FollowOwnerFullAdmissionWithdrawsFormerOwnerAcrossSecondFailure) {
  const std::string local_node_id(40, '9');
  constexpr std::uint16_t kReplicationPort = 6381;
  FollowOwnerSource unavailable(std::string(40, 'a'), std::string(40, 'c'),
                                std::string(40, 'd'), HexString("follow-group"),
                                /*export_ready=*/false);
  FollowOwnerSource replacement(std::string(40, 'b'), std::string(40, 'e'),
                                std::string(40, 'f'), HexString("follow-group"),
                                /*export_ready=*/true);
  ASSERT_NE(unavailable.port(), 0);
  ASSERT_NE(replacement.port(), 0);
  ASSERT_EQ(unavailable.error(), 0) << std::strerror(unavailable.error());
  ASSERT_EQ(replacement.error(), 0) << std::strerror(replacement.error());

  lavik::test::TempDirectory directory("cluster-follow-owner");
  const std::filesystem::path data = directory.path() / "node.data";
  lavik::test::CreateDataFile(data, 128 * kMiB);
  lavik::storage::StorageEngineOptions storage_options;
  storage_options.data_files_ = {data.string()};
  storage_options.expiration_authority_ = false;
  storage_options.buffers_.registered_bytes_ = 64 * kMiB;
  storage_options.replication_publish_queue_bytes_ = 16 * kMiB;
  lavik::storage::StorageEngine storage(std::move(storage_options));
  lavik::InitWorkerMetrics(1);
  ASSERT_TRUE(lavik::InitMemoryLimit(1024 * kMiB, 1).ok());
  ASSERT_TRUE(storage.Prepare(1).ok());

  lavik::ReplicationOptions options;
  options.meta_managed_ = true;
  options.node_id_override_ = local_node_id;
  options.listen_port_ = kReplicationPort;
  lavik::ReplicationManager replication(&storage, std::move(options),
                                        std::nullopt);
  lavik::InitStorage(&storage, &replication);
  EnsureTxRuntime();

  FollowOwnerReconcileService service(&storage, &replication, &unavailable,
                                      &replacement);
  bycorf::Server server;
  server.AddService(&service);
  bycorf::ServerOptions runtime;
  runtime.thread_count_ = 1;
  runtime.pin_workers_ = false;
  runtime.recv_buffer_count_ = 0;
  ASSERT_TRUE(server.Start(runtime).ok());
  server.WaitUntilStopped();
  EXPECT_TRUE(service.result().ok()) << service.result();
  EXPECT_EQ(unavailable.error(), 0) << std::strerror(unavailable.error());
  EXPECT_EQ(replacement.error(), 0) << std::strerror(replacement.error());
}

TEST(ReplicationManagerIntegrationTest,
     FollowOwnerSourceAuthorizesMembersAndReusesNativeModes) {
  const std::string local_node_id(40, '9');
  lavik::test::TempDirectory directory("cluster-follow-owner-source");
  const std::filesystem::path data = directory.path() / "node.data";
  lavik::test::CreateDataFile(data, 128 * kMiB);
  lavik::storage::StorageEngineOptions storage_options;
  storage_options.data_files_ = {data.string()};
  storage_options.expiration_authority_ = false;
  storage_options.buffers_.registered_bytes_ = 64 * kMiB;
  storage_options.replication_publish_queue_bytes_ = 16 * kMiB;
  lavik::storage::StorageEngine storage(std::move(storage_options));
  lavik::InitWorkerMetrics(1);
  ASSERT_TRUE(lavik::InitMemoryLimit(1024 * kMiB, 1).ok());
  ASSERT_TRUE(storage.Prepare(1).ok());

  lavik::ReplicationOptions options;
  options.meta_managed_ = true;
  options.node_id_override_ = local_node_id;
  lavik::ReplicationManager replication(&storage, std::move(options),
                                        std::nullopt);
  lavik::InitStorage(&storage, &replication);
  EnsureTxRuntime();

  FollowOwnerSourceAuthorizationService service(&storage, &replication, {}, {},
                                                true);
  bycorf::Server server;
  server.AddService(&service);
  bycorf::ServerOptions runtime;
  runtime.thread_count_ = 1;
  runtime.pin_workers_ = false;
  runtime.recv_buffer_count_ = 0;
  ASSERT_TRUE(server.Start(runtime).ok());
  server.WaitUntilStopped();
  EXPECT_TRUE(service.result().ok()) << service.result();
}

TEST(ReplicationManagerIntegrationTest,
     PopulationSourceRevokeWinsAdmissionPublicationCrossing) {
#if !LAVIK_TEST_FAULTS_AVAILABLE
  GTEST_SKIP() << "requires a Debug/fault build for the admission barrier";
#endif
  lavik::test::TempDirectory directory(
      "population-source-revoke-admission-crossing");
  const std::filesystem::path admission_entered =
      directory.path() / "admission-entered";
  const std::filesystem::path revocation_closed =
      directory.path() / "revocation-closed";
  ASSERT_EQ(::setenv("LAVIK_REPLICATION_SOURCE_ADMISSION_BARRIER_PATH",
                     admission_entered.c_str(), 1),
            0);
  ASSERT_EQ(::setenv("LAVIK_REPLICATION_SOURCE_REVOCATION_BARRIER_ACK_PATH",
                     revocation_closed.c_str(), 1),
            0);
  struct FaultReset {
    ~FaultReset() {
      (void)::unsetenv("LAVIK_REPLICATION_SOURCE_ADMISSION_BARRIER_PATH");
      (void)::unsetenv("LAVIK_REPLICATION_SOURCE_REVOCATION_BARRIER_ACK_PATH");
    }
  } fault_reset;

  const std::filesystem::path data = directory.path() / "node.data";
  lavik::test::CreateDataFile(data, 128 * kMiB);
  lavik::storage::StorageEngineOptions storage_options;
  storage_options.data_files_ = {data.string()};
  storage_options.expiration_authority_ = false;
  storage_options.buffers_.registered_bytes_ = 64 * kMiB;
  storage_options.replication_publish_queue_bytes_ = 16 * kMiB;
  lavik::storage::StorageEngine storage(std::move(storage_options));
  lavik::InitWorkerMetrics(1);
  ASSERT_TRUE(lavik::InitMemoryLimit(1024 * kMiB, 1).ok());
  ASSERT_TRUE(storage.Prepare(1).ok());

  lavik::ReplicationOptions options;
  options.meta_managed_ = true;
  options.node_id_override_ = std::string(40, '9');
  lavik::ReplicationManager replication(&storage, std::move(options),
                                        std::nullopt);
  lavik::InitStorage(&storage, &replication);
  EnsureTxRuntime();

  FollowOwnerSourceAuthorizationService service(
      &storage, &replication, admission_entered, revocation_closed);
  bycorf::Server server;
  server.AddService(&service);
  bycorf::ServerOptions runtime;
  runtime.thread_count_ = 1;
  runtime.pin_workers_ = false;
  runtime.recv_buffer_count_ = 0;
  ASSERT_TRUE(server.Start(runtime).ok());
  server.WaitUntilStopped();
  EXPECT_TRUE(service.result().ok()) << service.result();
}

TEST_P(PromotionPrepareFailureIntegrationTest,
       UncertainStageFailStopsWithoutPublishingAuthority) {
  RunPromotionPrepareCase(GetParam());
}

INSTANTIATE_TEST_SUITE_P(PromotionPrepareBoundaries,
                         PromotionPrepareFailureIntegrationTest,
                         testing::Values("storage-barrier", "promotion-base",
                                         "child-history",
                                         "evidence-publication"));

}  // namespace
