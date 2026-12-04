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

#include "lavik/server.h"

#include <mimalloc.h>
#include <poll.h>
#include <sys/eventfd.h>
#include <sys/resource.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/uio.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <cassert>
#include <cctype>
#include <cerrno>
#include <chrono>
#include <csignal>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <iterator>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>

#include "absl/container/inlined_vector.h"
#include "absl/strings/match.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/str_join.h"
#include "backup.h"
#include "blocking_wait.h"
#include "bycorf/io/backend_options.h"
#if BYCORF_KERNEL_BYPASS
#include "bycorf/io/dpdk_backend.h"
#endif
#include "absl/cleanup/cleanup.h"
#include "bycorf/io/spdk_storage.h"
#include "bycorf/net/server.h"
#include "bycorf/net/tcp_service.h"
#include "bycorf/net/tcp_stream.h"
#include "bycorf/net/tls.h"
#include "bycorf/runtime/cycle_clock.h"
#include "bycorf/runtime/sync.h"
#include "client_limit.h"
#include "function_catalog.h"
#include "lavik/cluster/bootstrap.h"
#include "lavik/cluster/meta_client.h"
#include "lavik/cluster/runtime.h"
#include "lavik/command.h"
#include "lavik/command_table.h"
#include "lavik/config.h"
#include "lavik/latency_diagnostics.h"
#include "lavik/memory.h"
#include "lavik/metrics.h"
#include "lavik/monitor.h"
#include "lavik/object_store/database_archive.h"
#include "lavik/password_authenticator.h"
#include "lavik/pubsub.h"
#include "lavik/rdb.h"
#include "lavik/replication.h"
#include "lavik/resp.h"
#include "lavik/resp_buffer_budget.h"
#include "lavik/session.h"
#include "lavik/slowlog.h"
#include "lavik/storage/engine.h"
#include "lavik/tx/tx_shard.h"
#include "lavik/version.h"
#include "lua_eval.h"
#include "request_gate.h"
#include "spdlog/spdlog.h"

namespace lavik {
using namespace bycorf;

namespace {

// Client sockets must never consume the descriptors needed by listeners,
// io_uring, storage, replication, metrics, logging, and transient maintenance
// work. This is deliberately larger than Redis's reserve because Lavik has
// several multi-worker subsystems that keep descriptors open.
constexpr std::uint64_t kMaxClientsFileDescriptorReserve = 256;

CommandRequest BuildParsedCommandRequest(RespCommand command,
                                         std::uint8_t db_id) {
  // RespCommandParser reports kOk only after producing at least the command
  // name. Keep the checked builder for synthesized and wire-replay commands,
  // but do not wrap every client request in StatusOr merely to recheck this
  // parser invariant in the hottest coroutine frame.
  assert(!command.args_.empty());
  CommandRequest request;
  request.spec_ = FindCommand(CommandArgsView(command.args_));
  request.kind_ =
      request.spec_ != nullptr ? request.spec_->kind_ : CommandKind::kUnknown;
  request.db_id_ = db_id;
  request.args_ = std::move(command.args_);
  return request;
}

absl::StatusOr<std::uint64_t> MaxClientsAllowedByFileLimit(
    std::uint64_t requested) {
  rlimit limit{};
  if (::getrlimit(RLIMIT_NOFILE, &limit) != 0) {
    return absl::InternalError(
        absl::StrCat("unable to read RLIMIT_NOFILE: ", std::strerror(errno)));
  }
  if (limit.rlim_cur == RLIM_INFINITY) return requested;

  const rlim_t rlim_max = std::numeric_limits<rlim_t>::max();
  const bool wanted_is_infinite =
      requested > rlim_max - kMaxClientsFileDescriptorReserve;
  const rlim_t wanted =
      wanted_is_infinite
          ? RLIM_INFINITY
          : static_cast<rlim_t>(requested + kMaxClientsFileDescriptorReserve);
  if (limit.rlim_cur < wanted) {
    const rlim_t target = limit.rlim_max == RLIM_INFINITY
                              ? wanted
                              : std::min(wanted, limit.rlim_max);
    if (target > limit.rlim_cur) {
      rlimit raised = limit;
      raised.rlim_cur = target;
      if (::setrlimit(RLIMIT_NOFILE, &raised) == 0) {
        limit.rlim_cur = target;
      } else {
        spdlog::warn("unable to raise RLIMIT_NOFILE from {} to {}: {}",
                     limit.rlim_cur, target, std::strerror(errno));
      }
    }
  }

  if (limit.rlim_cur == RLIM_INFINITY) return requested;
  if (limit.rlim_cur <= kMaxClientsFileDescriptorReserve) return 0;
  return std::min<std::uint64_t>(
      requested, limit.rlim_cur - kMaxClientsFileDescriptorReserve);
}

std::atomic<bool> g_shutdown_requested = false;
volatile sig_atomic_t g_last_shutdown_signal = 0;
int g_signal_event_fd = -1;

void ShutdownSignalHandler(int signal) {
  g_last_shutdown_signal = signal;
  if (g_signal_event_fd < 0) {
    return;
  }
  const std::uint64_t wake = 1;
  const ssize_t result = write(g_signal_event_fd, &wake, sizeof(wake));
  (void)result;
}

absl::Status InstallShutdownSignalHandler() {
  g_shutdown_requested.store(false, std::memory_order_release);
  g_last_shutdown_signal = 0;
  g_signal_event_fd = eventfd(0, EFD_CLOEXEC | EFD_NONBLOCK);
  if (g_signal_event_fd < 0) {
    return absl::Status(absl::StatusCode::kInternal, "eventfd setup failed");
  }

  struct sigaction action{};
  sigemptyset(&action.sa_mask);
  action.sa_handler = ShutdownSignalHandler;
  if (sigaction(SIGINT, &action, nullptr) != 0 ||
      sigaction(SIGTERM, &action, nullptr) != 0) {
    close(g_signal_event_fd);
    g_signal_event_fd = -1;
    return absl::Status(absl::StatusCode::kInternal, "sigaction setup failed");
  }
  // OpenSSL's synchronous socket BIO cannot use MSG_NOSIGNAL. Bootstrap must
  // observe EPIPE/TLS status and retry a peer restart, rather than terminate
  // before the worker runtime exists. Other socket writers also handle EPIPE.
  action.sa_handler = SIG_IGN;
  if (sigaction(SIGPIPE, &action, nullptr) != 0) {
    close(g_signal_event_fd);
    g_signal_event_fd = -1;
    return absl::InternalError("SIGPIPE setup failed");
  }
  return absl::OkStatus();
}

void CleanupShutdownSignalHandler() noexcept {
  struct sigaction action{};
  sigemptyset(&action.sa_mask);
  action.sa_handler = SIG_DFL;
  (void)sigaction(SIGINT, &action, nullptr);
  (void)sigaction(SIGTERM, &action, nullptr);
  (void)sigaction(SIGPIPE, &action, nullptr);
  if (g_signal_event_fd >= 0) {
    close(g_signal_event_fd);
    g_signal_event_fd = -1;
  }
}

enum class WaitResult {
  kSignal,
  kStopped,
};

bool ValidClientName(std::string_view name) {
  return std::none_of(name.begin(), name.end(), [](unsigned char c) {
    return c == 0 || std::isspace(c);
  });
}

std::string_view ExecuteHello(const PasswordAuthenticator& authenticator,
                              ReplicationManager* replication,
                              ConnectionContext& ctx, CommandArgsView args,
                              ReplyBuilder& reply) {
  RespVersion requested = ctx.resp_version();
  std::optional<std::pair<std::string_view, std::string_view>> credentials;
  std::optional<std::string_view> client_name;

  if (args.size() > 1) {
    if (args[1] == "2") {
      requested = RespVersion::k2;
    } else if (args[1] == "3") {
      requested = RespVersion::k3;
    } else {
      return reply.AppendError("NOPROTO unsupported protocol version");
    }
    for (std::size_t i = 2; i < args.size();) {
      if (absl::EqualsIgnoreCase(args[i], "AUTH")) {
        if (credentials.has_value() || i + 2 >= args.size()) {
          return reply.AppendError(CommandErrorReason::kSyntax,
                                   "ERR syntax error");
        }
        credentials.emplace(args[i + 1], args[i + 2]);
        i += 3;
      } else if (absl::EqualsIgnoreCase(args[i], "SETNAME")) {
        if (client_name.has_value() || i + 1 >= args.size()) {
          return reply.AppendError(CommandErrorReason::kSyntax,
                                   "ERR syntax error");
        }
        client_name = args[i + 1];
        i += 2;
      } else {
        return reply.AppendError(CommandErrorReason::kSyntax,
                                 "ERR syntax error");
      }
    }
  }

  if (client_name.has_value() && !ValidClientName(*client_name)) {
    return reply.AppendError(
        "ERR Client names cannot contain spaces, newlines or special "
        "characters.");
  }
  if (credentials.has_value() &&
      !authenticator.Authenticate(credentials->first, credentials->second)) {
    return reply.AppendError(
        CommandErrorReason::kAuth,
        "WRONGPASS invalid username-password pair or user is disabled.");
  }
  if (!ctx.authenticated_ && !credentials.has_value()) {
    return reply.AppendError(
        CommandErrorReason::kNoAuth,
        "NOAUTH HELLO must be called with the client already authenticated, "
        "otherwise the HELLO AUTH <user> <pass> option can be used to "
        "authenticate the client and select the RESP protocol version at the "
        "same time");
  }

  // Nothing above this point mutates connection state. A failed HELLO leaves
  // authentication, name and protocol exactly as they were.
  if (credentials.has_value()) ctx.authenticated_ = true;
  if (client_name.has_value()) {
    ctx.client_name_ = *client_name;
    SetClientName(ctx.conn_id_, ctx.client_name_);
  }
  ctx.SetRespVersion(requested);
  SetClientRespVersion(ctx.conn_id_, requested);

  reply.SetVersion(requested);
  reply.AppendMapHeader(7);
  reply.AppendBulkString("server");
  reply.AppendBulkString("lavik");
  reply.AppendBulkString("version");
  reply.AppendBulkString(kVersion);
  reply.AppendBulkString("proto");
  reply.AppendInteger(static_cast<unsigned>(requested));
  reply.AppendBulkString("id");
  reply.AppendInteger(static_cast<long long>(std::min<std::uint64_t>(
      ctx.conn_id_, std::numeric_limits<long long>::max())));
  reply.AppendBulkString("mode");
  reply.AppendBulkString(cluster::IsClusterClientMode() ? "cluster"
                                                        : "standalone");
  reply.AppendBulkString("role");
  reply.AppendBulkString(
      replication != nullptr && replication->is_replica() ? "slave" : "master");
  reply.AppendBulkString("modules");
  reply.AppendArrayHeader(0);
  return reply.View();
}

std::string_view ExecuteHelloFromContext(const void* authenticator,
                                         void* replication,
                                         ConnectionContext& ctx,
                                         CommandArgsView args,
                                         ReplyBuilder& reply) {
  return ExecuteHello(*static_cast<const PasswordAuthenticator*>(authenticator),
                      static_cast<ReplicationManager*>(replication), ctx, args,
                      reply);
}

template <typename Server>
WaitResult WaitForSignalOrServerStop(const Server& server) {
  pollfd fds[2] = {
      {.fd = g_signal_event_fd, .events = POLLIN, .revents = 0},
      {.fd = server.completion_fd(), .events = POLLIN, .revents = 0},
  };

  while (true) {
    const int rc = poll(fds, 2, -1);
    if (rc < 0) [[unlikely]] {
      if (errno == EINTR) {
        continue;
      }
      spdlog::warn("poll failed errno={}", errno);
      return WaitResult::kStopped;
    }

    if ((fds[0].revents & POLLIN) != 0) {
      std::uint64_t wake = 0;
      const ssize_t result = read(g_signal_event_fd, &wake, sizeof(wake));
      if (result < 0 && errno != EAGAIN) {
        spdlog::warn("signal eventfd read failed errno={}", errno);
      }
      g_shutdown_requested.store(true, std::memory_order_release);
      return WaitResult::kSignal;
    }
    if ((fds[1].revents & POLLIN) != 0) {
      std::uint64_t wake = 0;
      const ssize_t result = read(server.completion_fd(), &wake, sizeof(wake));
      if (result < 0 && errno != EAGAIN) {
        spdlog::warn("server completion eventfd read failed errno={}", errno);
      }
      return WaitResult::kStopped;
    }
  }
}

std::string_view ExecuteAuth(const PasswordAuthenticator& authenticator,
                             ConnectionContext& ctx, CommandArgsView args) {
  std::shared_ptr<const std::string> monitor_message;
  if (HasMonitorSessions()) [[unlikely]] {
    if (args.size() == 2 || args.size() == 3) {
      monitor_message =
          PrepareMonitorMessage(ctx.selected_db_, ctx.peer_address_, args);
    }
  }
  std::string_view encoded;
  if (args.size() != 2 && args.size() != 3) {
    encoded = ctx.reply_builder_.AppendRejectedError(
        CommandErrorReason::kArity,
        "ERR wrong number of arguments for 'auth' command");
  } else if (!authenticator.required()) {
    encoded = ctx.reply_builder_.AppendError(
        CommandErrorReason::kAuth,
        "ERR AUTH called without any password configured for the default "
        "user. Are you sure your configuration is correct?");
  } else {
    const std::string_view username =
        args.size() == 2 ? std::string_view("default") : args[1];
    const std::string_view password = args.back();
    if (authenticator.Authenticate(username, password)) {
      ctx.authenticated_ = true;
      encoded = ctx.reply_builder_.AppendSimpleString("OK");
    } else {
      encoded = ctx.reply_builder_.AppendError(
          CommandErrorReason::kAuth,
          "WRONGPASS invalid username-password pair or user is "
          "disabled.");
    }
  }
  if (monitor_message != nullptr) [[unlikely]] {
    PublishMonitorMessage(std::move(monitor_message));
  }
  return encoded;
}

enum class ReplicationHandshake {
  kNone,
  kRedisConfig,
  kRedisSync,
  kNative,
};

// These transport commands deliberately remain outside CommandSpecs(), which
// also defines the ordinary execution and Redis COMMAND surface. Only a miss
// in that table needs this second classification.
ReplicationHandshake ClassifyReplicationHandshake(CommandArgsView args) {
  if (args.empty()) return ReplicationHandshake::kNone;
  if (absl::EqualsIgnoreCase(args.front(), "REPLCONF")) {
    return ReplicationHandshake::kRedisConfig;
  }
  if (absl::EqualsIgnoreCase(args.front(), "PSYNC")) {
    return ReplicationHandshake::kRedisSync;
  }
  return ReplicationManager::IsNativeHandshake(args)
             ? ReplicationHandshake::kNative
             : ReplicationHandshake::kNone;
}

// A reply keeps the socket in ordinary command mode; no reply means the
// recognized handshake is ready for transport handoff. Native handshakes keep
// their existing admission rules in the replication manager.
std::optional<std::string_view> PrepareReplicationHandshake(
    ReplicationHandshake kind, ConnectionContext& ctx, CommandArgsView args) {
  assert(kind != ReplicationHandshake::kNone);
  if (kind != ReplicationHandshake::kNative && ctx.in_multi_) {
    // Redis handshakes cannot overtake queued transaction commands. Mark the
    // queue dirty so EXEC observes this as a queue-time error.
    ctx.multi_dirty_ = true;
    return ctx.reply_builder_.AppendError(
        "ERR replication handshake not allowed inside MULTI");
  }
  if (kind != ReplicationHandshake::kRedisConfig) return std::nullopt;
  if (args.size() < 3 || (args.size() & 1U) == 0) {
    return ctx.reply_builder_.AppendError(
        CommandErrorReason::kArity,
        "ERR wrong number of arguments for 'replconf' command");
  }
  for (std::size_t index = 1; index + 1 < args.size(); index += 2) {
    if (absl::EqualsIgnoreCase(args[index], "capa") &&
        absl::EqualsIgnoreCase(args[index + 1], "eof")) {
      ctx.redis_replica_eof_ = true;
    }
  }
  return ctx.reply_builder_.AppendSimpleString("OK");
}

class RequestInputBuffer;
class CommandBatch;
class CommandBufferGuard;
struct PendingReplyBatch;

class RedisService final : public TcpService, public ClientLimit {
 public:
  RedisService(std::uint16_t port, storage::StorageEngine* storage,
               ReplicationManager* replication,
               RecoveryMemoryBudget* recovery_memory,
               long online_mimalloc_purge_delay_ms,
               std::string_view requirepass, std::string load_rdb_file,
               std::uint64_t max_clients,
               std::size_t client_query_buffer_limit_bytes,
               ClientBufferLimit resp_buffer_cache_limit)
      : TcpService(port),
        storage_(storage),
        replication_(replication),
        recovery_memory_(recovery_memory),
        online_mimalloc_purge_delay_ms_(online_mimalloc_purge_delay_ms),
        authenticator_(requirepass),
        load_rdb_file_(std::move(load_rdb_file)),
        max_clients_(max_clients),
        client_query_buffer_limit_bytes_(client_query_buffer_limit_bytes),
        resp_buffer_cache_limit_(resp_buffer_cache_limit) {}

  void Prepare(unsigned thread_count) override;
  Task<absl::Status> Run(Worker& worker, ServiceContext ctx) override;
  void FinalizeWorker(Worker& worker) noexcept override {
    storage_->FinalizeWorker(worker);
  }
  bool startup_failed() const noexcept {
    return startup_failed_.load(std::memory_order_acquire);
  }
  bool runtime_failure_cleanup_failed() const noexcept {
    return runtime_failure_cleanup_failed_.load(std::memory_order_acquire);
  }
  bool ready() const noexcept { return ready_.load(std::memory_order_acquire); }
  void BindServer(Server* server) noexcept { server_ = server; }
  void StopAcceptingRequests() noexcept;
  void WaitForRequestsDrained() const noexcept;
  absl::Status WaitForReplicationQuiesced();
  std::uint64_t max_clients() const noexcept override {
    return max_clients_.load(std::memory_order_acquire);
  }
  absl::Status SetMaxClients(std::uint64_t value) override;
  std::size_t client_query_buffer_limit() const noexcept override {
    return client_query_buffer_limit_bytes_.load(std::memory_order_acquire);
  }
  absl::Status SetClientQueryBufferLimit(std::size_t value) override;

 protected:
  bool AdmitConnection(int fd, bool tls_endpoint) noexcept override;
  void OnConnectionClosed() noexcept override;
  Task<absl::Status> Serve(TcpStream stream) override;

 private:
  Task<absl::Status> Serve(TcpStream& stream, ConnectionContext& ctx);
  // Terminal handoff takes the argument handle. The caller's connection,
  // parser and buffers must outlive this await.
  Task<absl::Status> HandoffReplicationConnection(
      TcpStream& stream, ConnectionContext& ctx, CommandArgsHandle args,
      ReplicationHandshake kind, bool isolated, PendingReplyBatch& pending,
      CommandBufferGuard& command_memory);
  Task<absl::Status> ReadSubscribedCommands(
      TcpStream& stream, ConnectionContext& ctx, RequestInputBuffer* input,
      RespCommandParser* parser, CommandBatch* ready,
      ClientBufferReservation* client_buffers,
      std::size_t* unassigned_input_bytes, std::size_t* multi_input_bytes,
      std::optional<absl::Status>* deferred_read_error,
      std::shared_ptr<PubSubSession> session);
  Task<absl::Status> ServeSubscribed(
      TcpStream& stream, ConnectionContext& ctx, RequestInputBuffer* input,
      RespCommandParser* parser, CommandBatch* ready,
      ClientBufferReservation* client_buffers,
      std::size_t* unassigned_input_bytes, std::size_t* multi_input_bytes,
      std::optional<absl::Status>* deferred_read_error);
  Task<absl::Status> ImportRdb();
  Task<absl::Status> MonitorRuntimeHealth(Worker& worker);
  Task<absl::Status> TrimRespBuffers(Worker& worker, RespBufferBudget& budget);

  class RequestGuard {
   public:
    explicit RequestGuard(RedisService* service) : service_(service) {}
    RequestGuard(const RequestGuard&) = delete;
    RequestGuard& operator=(const RequestGuard&) = delete;
    ~RequestGuard() {
      if (service_ != nullptr) service_->EndRequest();
    }

    void Release() noexcept {
      if (service_ == nullptr) return;
      service_->EndRequest();
      service_ = nullptr;
    }

   private:
    RedisService* service_;
  };

  bool TryBeginRequest() noexcept;
  void EndRequest() noexcept;

  storage::StorageEngine* storage_;
  ReplicationManager* replication_;
  RecoveryMemoryBudget* recovery_memory_;
  long online_mimalloc_purge_delay_ms_;
  PasswordAuthenticator authenticator_;
  std::string load_rdb_file_;
  // Only RedisService owns these counters. Other TcpService users, including
  // the metrics HTTP service, never participate in maxclients admission.
  std::atomic<std::uint64_t> max_clients_;
  // Loaded once per socket-read parsing round, not once per RESP token.
  std::atomic<std::size_t> client_query_buffer_limit_bytes_;
  const ClientBufferLimit resp_buffer_cache_limit_;
  std::atomic<std::uint64_t> active_clients_{0};
  std::unique_ptr<CoroutineBarrier> recovery_ready_barrier_;
  std::unique_ptr<CoroutineBarrier> recovery_collect_barrier_;
  std::unique_ptr<CoroutineBarrier> online_allocator_barrier_;
  std::unique_ptr<CoroutineBarrier> rdb_import_barrier_;
  std::mutex rdb_import_status_mutex_;
  absl::Status rdb_import_status_;
  std::atomic<bool> startup_failed_{false};
  std::atomic<bool> runtime_failure_cleanup_failed_{false};
  std::atomic<bool> ready_{false};
  // The process main thread requests this barrier only after closing client
  // admission. Worker zero performs the coroutine-affine cancellation and
  // joins every native/Redis target root before the main thread may checkpoint
  // storage.
  std::atomic<bool> replication_quiesce_requested_{false};
  std::atomic<bool> replication_quiesce_monitor_available_{false};
  std::atomic<bool> replication_quiesce_complete_{false};
  // Worker zero writes the result once, then release-publishes completion.
  // Only the process main thread waits; its acquire observes the immutable
  // result without making a worker take a mutex. Neither flag is reset.
  absl::Status replication_quiesce_status_;
  RequestGate request_gate_;
  std::unique_ptr<RespBufferBudget[]> resp_buffer_budgets_;
  Server* server_ = nullptr;
};

bool RedisService::AdmitConnection(int fd, bool tls_endpoint) noexcept {
  std::uint64_t active = active_clients_.load(std::memory_order_relaxed);
  while (active < max_clients_.load(std::memory_order_acquire)) {
    if (active_clients_.compare_exchange_weak(active, active + 1,
                                              std::memory_order_acq_rel,
                                              std::memory_order_relaxed)) {
      return true;
    }
  }

  if (tls_endpoint) return false;

  constexpr std::string_view kMaxClientsError =
      "-ERR max number of clients reached\r\n";
  std::string_view remaining = kMaxClientsError;
  while (!remaining.empty()) {
    const ssize_t sent = ::send(fd, remaining.data(), remaining.size(),
                                MSG_DONTWAIT | MSG_NOSIGNAL);
    if (sent > 0) {
      remaining.remove_prefix(static_cast<std::size_t>(sent));
      continue;
    }
    if (sent < 0 && errno == EINTR) continue;
    return false;
  }
  return false;
}

absl::Status RedisService::SetMaxClients(std::uint64_t value) {
  auto allowed = MaxClientsAllowedByFileLimit(value);
  if (!allowed.ok()) return allowed.status();
  if (*allowed < value) {
    return absl::ResourceExhaustedError(absl::StrCat(
        "maxclients ", value, " cannot preserve ",
        kMaxClientsFileDescriptorReserve,
        " file descriptors with the current RLIMIT_NOFILE; maximum is ",
        *allowed));
  }
  max_clients_.store(value, std::memory_order_release);
  return absl::OkStatus();
}

absl::Status RedisService::SetClientQueryBufferLimit(std::size_t value) {
  if (value < kMinimumClientQueryBufferLimit ||
      value > static_cast<std::size_t>(std::numeric_limits<long>::max())) {
    return absl::InvalidArgumentError(
        "client-query-buffer-limit must be between 1mb and LONG_MAX bytes");
  }
  client_query_buffer_limit_bytes_.store(value, std::memory_order_release);
  return absl::OkStatus();
}

void RedisService::OnConnectionClosed() noexcept {
  const std::uint64_t previous =
      active_clients_.fetch_sub(1, std::memory_order_acq_rel);
  assert(previous != 0);
  (void)previous;
}

void RedisService::Prepare(unsigned thread_count) {
  active_clients_.store(0, std::memory_order_relaxed);
  TcpService::Prepare(thread_count);
  // The final runtime worker belongs to Meta, never to storage or a recovery
  // barrier. Global data-worker IDs remain the contiguous prefix [0, N).
  thread_count = storage_->worker_count();
  request_gate_.Prepare(thread_count);
  resp_buffer_budgets_ = std::make_unique<RespBufferBudget[]>(thread_count);
  const auto maximum = GetMemoryStats().max_bytes_;
  for (unsigned worker = 0; worker < thread_count; ++worker) {
    resp_buffer_budgets_[worker].SetLimit(
        resp_buffer_cache_limit_.WorkerShare(maximum, worker, thread_count));
  }
  PrepareMonitor(thread_count);
  PreparePubSub(thread_count);
  recovery_ready_barrier_ = std::make_unique<CoroutineBarrier>(thread_count);
  recovery_collect_barrier_ = std::make_unique<CoroutineBarrier>(thread_count);
  online_allocator_barrier_ = std::make_unique<CoroutineBarrier>(thread_count);
  rdb_import_barrier_ = std::make_unique<CoroutineBarrier>(thread_count);
}

void RedisService::StopAcceptingRequests() noexcept {
  storage_->BeginShutdown();
  request_gate_.Close();
}

void RedisService::WaitForRequestsDrained() const noexcept {
  request_gate_.WaitUntilEmpty();
}

absl::Status RedisService::WaitForReplicationQuiesced() {
  // This idempotent synchronous half is safe from the process main thread and
  // wakes any transport that appeared before the earlier request-drain fence.
  // The monitor performs coroutine-affine joins and storage-root retirement.
  replication_->RequestShutdown();
  replication_quiesce_requested_.store(true, std::memory_order_release);
  if (!replication_quiesce_monitor_available_.load(std::memory_order_acquire)) {
    return absl::FailedPreconditionError(
        "replication shutdown monitor did not finish startup");
  }
  // Atomic wait checks the value before sleeping, so completion published
  // before this call cannot lose its wakeup.
  replication_quiesce_complete_.wait(false, std::memory_order_acquire);
  return replication_quiesce_status_;
}

bool RedisService::TryBeginRequest() noexcept {
  return request_gate_.TryEnter(ThisWorker().id_);
}

void RedisService::EndRequest() noexcept {
  request_gate_.Leave(ThisWorker().id_);
}

Task<absl::Status> RedisService::ImportRdb() {
  for (std::uint8_t db_id = 0; db_id < storage::kLogicalDatabaseCount;
       ++db_id) {
    for (unsigned worker = 0; worker < storage_->worker_count(); ++worker) {
      const std::size_t keys = co_await SubmitTo(
          worker, [this, db_id] { return storage_->LocalSize(db_id); });
      if (keys != 0) {
        co_return absl::FailedPreconditionError(
            "load-rdb requires an empty Lavik dataset");
      }
    }
  }

  auto reader = rdb::FileReader::Open(load_rdb_file_);
  if (!reader.ok()) co_return reader.status();

  // Validate every object before mutating storage. The open file is then
  // rewound and decoded a second time through bounded reads during application.
  std::uint64_t entry_count = 0;
  std::uint64_t skipped_count = 0;
  std::vector<std::string> function_libraries;
  while (true) {
    auto entry = reader->NextStreaming();
    if (!entry.ok()) co_return entry.status();
    if (!entry->has_value()) break;
    auto drained = reader->DrainCollection();
    if (!drained.ok()) co_return drained;
    if ((**entry).kind_ == rdb::FileEntryKind::kValue) {
      ++entry_count;
    } else if ((**entry).kind_ == rdb::FileEntryKind::kFunctionLibrary) {
      function_libraries.push_back((**entry).function_code_);
    } else {
      ++skipped_count;
    }
  }
  absl::Status functions_validated =
      co_await ValidateLuaFunctionCatalog(function_libraries);
  if (!functions_validated.ok()) co_return functions_validated;
  reader->Rewind();

  std::uint64_t imported = 0;
  std::uint64_t expired = 0;
  while (true) {
    auto next = reader->NextStreaming();
    if (!next.ok()) co_return next.status();
    if (!next->has_value()) break;
    rdb::FileEntry entry = std::move(**next);
    if (entry.kind_ != rdb::FileEntryKind::kValue) {
      if (entry.kind_ == rdb::FileEntryKind::kFunctionLibrary) {
        continue;
      } else if (entry.kind_ == rdb::FileEntryKind::kSkippedModuleValue) {
        spdlog::warn(
            "skipping unsupported Redis Module value from RDB db={} "
            "key-bytes={}",
            entry.db_id_, entry.key_.size());
      } else if (entry.kind_ == rdb::FileEntryKind::kSkippedModuleAux) {
        spdlog::warn(
            "skipping unsupported Redis Module auxiliary data from "
            "RDB");
      }
      continue;
    }
    auto result = co_await rdb::RestoreFileEntry(storage_, &*reader, entry);
    if (!result.ok() || result->busy_) {
      absl::Status failure =
          result.ok() ? absl::AlreadyExistsError("duplicate key in RDB file")
                      : result.status();
      // Advancing all DB epochs makes any records written by this failed
      // attempt unreachable and keeps a retry from recovering half an import.
      absl::Status discarded = co_await storage_->FlushAllDetach();
      if (!discarded.ok()) {
        co_return absl::InternalError(absl::StrCat(
            "RDB import failed: ", failure.message(),
            "; failed to discard partial import: ", discarded.message()));
      }
      co_return failure;
    }
    if (result->changed_) {
      ++imported;
    } else {
      ++expired;
    }
  }

  absl::Status functions_installed =
      co_await ReplaceLuaFunctionCatalog(function_libraries);
  if (!functions_installed.ok()) {
    absl::Status discarded = co_await storage_->FlushAllDetach();
    if (!discarded.ok()) {
      co_return absl::InternalError(absl::StrCat(
          "RDB Function import failed: ", functions_installed.message(),
          "; failed to discard imported keys: ", discarded.message()));
    }
    co_return functions_installed;
  }

  spdlog::info(
      "loaded RDB file '{}' version={} entries={} imported={} expired={} "
      "unsupported-skipped={}",
      load_rdb_file_, reader->version(), entry_count, imported, expired,
      skipped_count);
  // A large String restore can acknowledge its grouped root while the
  // transaction commit remains queued. Wait before recording the imported
  // baseline, or that later commit will appear as a post-import dirty write.
  // No client requests are admitted until startup import finishes.
  while (true) {
    if (storage_->RuntimeFailureLatched()) {
      co_return absl::InternalError("storage failed during RDB import commit");
    }
    const auto durability = co_await storage_->DurabilityStats();
    if (durability.tx_commits_pending_ == 0) break;
    absl::Status slept = co_await bycorf::SleepFor(
        *ThisWorker().self_, std::chrono::milliseconds(1));
    if (!slept.ok()) co_return slept;
  }
  if (storage_->RuntimeFailureLatched()) {
    co_return absl::InternalError("storage failed during RDB import commit");
  }
  // Startup import establishes the persisted baseline; loading the snapshot
  // itself must not make INFO report unsaved changes.
  for (unsigned worker = 0; worker < storage_->worker_count(); ++worker) {
    co_await SubmitTo(worker, [] {
      MarkLocalDatasetChangesSaved(LocalDatasetChangesTotal());
      return true;
    });
  }
  co_return absl::OkStatus();
}

Task<absl::Status> RedisService::Run(Worker& worker, ServiceContext ctx) {
  BindMemoryAccountingShard(worker.id());
  tx::TxRuntime::Get()->shard(worker.id()).Bind(worker);
  absl::Status status = co_await storage_->InitializeWorker(worker);
  if (!status.ok()) [[unlikely]] {
    startup_failed_.store(true, std::memory_order_release);
    spdlog::error("worker[{}] storage initialization failed: {}", worker.id(),
                  status.message());
    // Teardown joins every runtime worker, including the control worker which
    // does not participate in storage recovery. A local stop strands peers at
    // that barrier after a fatal startup error.
    server_->RequestStop();
    co_return status;
  }

  // mi_collect is local to the calling thread's heap. First wait until every
  // recovery coroutine (and its temporary allocations) has been destroyed,
  // then collect on every worker while mimalloc still uses its native purge
  // delay. Switch the process-wide option only after all collectors finish.
  status = co_await recovery_ready_barrier_->Wait(worker);
  if (!status.ok()) [[unlikely]] {
    co_return status;
  }
  mi_collect(true);
  status = co_await recovery_collect_barrier_->Wait(worker);
  if (!status.ok()) [[unlikely]] {
    co_return status;
  }
  if (worker.id() == 0) {
    status = recovery_memory_->Finish();
    if (!status.ok()) {
      startup_failed_.store(true, std::memory_order_release);
      spdlog::error("storage recovery memory transition failed: {}",
                    status.message());
      online_allocator_barrier_->Abort(status);
      server_->RequestStop();
      co_return status;
    }
    mi_option_set(mi_option_purge_delay, online_mimalloc_purge_delay_ms_);
    spdlog::info("mimalloc recovery collection complete; online purge_delay={}",
                 mi_option_get(mi_option_purge_delay));
  }
  status = co_await online_allocator_barrier_->Wait(worker);
  if (!status.ok()) [[unlikely]] {
    co_return status;
  }

  if (worker.id() == 0) {
    absl::Status imported = co_await GlobalFunctionCatalog().RecoverAtStartup();
    if (imported.ok())
      imported = co_await replication_->RecoverClusterPopulation();
    if (imported.ok() && !load_rdb_file_.empty()) {
      imported = co_await ImportRdb();
    }
#if BYCORF_KERNEL_BYPASS
    if (imported.ok()) {
      // All storage workers and startup imports have finished allocating.
      // Check the actual shared EAL remainder after SPDK (if selected), before
      // releasing maintenance, listener, replication, or cluster readiness.
      // The existing startup barrier propagates failure to every data worker.
      imported = bycorf::DpdkBackend::CheckMemoryBudget();
    }
#endif
    if (imported.ok()) {
      // Physical reclamation needs all recovered indexes and the complete
      // startup catalog/import. It does not need a serving role or lease;
      // storage retains the gate if recovery found an unfinished FULL.
      imported = co_await storage_->CompleteStorageStartup();
    }
    std::lock_guard lock(rdb_import_status_mutex_);
    rdb_import_status_ = std::move(imported);
  }
  status = co_await rdb_import_barrier_->Wait(worker);
  if (!status.ok()) [[unlikely]] {
    co_return status;
  }
  {
    std::lock_guard lock(rdb_import_status_mutex_);
    status = rdb_import_status_;
  }
  if (!status.ok()) [[unlikely]] {
    startup_failed_.store(true, std::memory_order_release);
    if (worker.id() == 0) {
      spdlog::error("storage startup failed: {}", status.message());
    }
    server_->RequestStop();
    co_return status;
  }

  if (worker.id() == 0) {
    // Every worker has completed recovery and online allocator setup before
    // this boundary. Publish readiness only after an optional startup RDB
    // import has also completed successfully on every worker.
    ready_.store(true, std::memory_order_release);
    if (cluster::GetClusterRuntime() != nullptr) {
      // This releases the Meta client's startup wait. The installer folds
      // this process-local readiness bit into the first complete FDS; it is
      // never persisted as authority.
      auto* runtime = cluster::GetClusterRuntime();
      const absl::Status published =
          co_await SubmitTo(runtime->control_worker_id_, [runtime] {
            return runtime->node_control_installer_.SetStorageReady(true);
          });
      if (!published.ok()) {
        spdlog::error("cluster storage-ready publication failed: {}",
                      published.message());
      }
    }
  }

  spdlog::info("worker[{}] direct-IO storage initialized", worker.id());
  if (worker.id() == 0) {
    // Publish only after the awaited control-worker readiness notification.
    // No suspension occurs before spawning the monitor, so a main-thread
    // shutdown waiter can rely on its quiescence barrier becoming available.
    replication_quiesce_monitor_available_.store(true,
                                                 std::memory_order_release);
    // Keep this periodic maintenance tree in the same background task class as
    // the memory sampler it replaced. The synchronous storage-failure latch
    // already closes request and replication gates, so asynchronous cluster
    // cleanup need not compete with request processing for foreground budget.
    worker.SpawnBackground(MonitorRuntimeHealth(worker));
    if (AutomaticRdbBackupsConfigured()) {
      worker.SpawnBackground(RunRdbBackupScheduler(worker));
    }
  }
  replication_->StorageReady(worker);
  co_return co_await TcpService::Run(worker, ctx);
}

class RequestInputBuffer {
 public:
  explicit RequestInputBuffer(const TcpStream& stream)
      : plaintext_(stream.GetPlaintextView()) {}

  // TcpService finishes TLS negotiation before RESP serving starts. The
  // ordinary and Pub/Sub readers share this input until close or handoff.
  const std::optional<TcpStream::PlaintextView> plaintext_;

  std::string_view View() const noexcept {
    if (begin_ == end_) return {};
    return std::string_view(
        reinterpret_cast<const char*>(storage_.get() + begin_), end_ - begin_);
  }

  std::span<std::byte> AppendBuffer(std::size_t minimum = 4096) {
    if (capacity_ - end_ < minimum && begin_ != 0) Compact();
    if (capacity_ - end_ < minimum) {
      const std::size_t wanted = end_ + minimum;
      std::size_t capacity = capacity_ == 0 ? minimum : capacity_;
      while (capacity < wanted) capacity *= 2;
      auto storage = std::make_unique_for_overwrite<std::byte[]>(capacity);
      if (end_ != begin_) {
        std::memcpy(storage.get(), storage_.get() + begin_, end_ - begin_);
      }
      end_ -= begin_;
      begin_ = 0;
      storage_ = std::move(storage);
      capacity_ = capacity;
    }
    return std::span<std::byte>(storage_.get() + end_, capacity_ - end_);
  }

  void Commit(std::size_t bytes) noexcept {
    assert(bytes <= capacity_ - end_);
    end_ += bytes;
  }

  void Consume(std::size_t bytes) noexcept {
    assert(bytes <= end_ - begin_);
    begin_ += bytes;
    if (begin_ == end_) begin_ = end_ = 0;
  }

 private:
  void Compact() noexcept {
    if (begin_ == 0) return;
    if (begin_ != end_) {
      std::memmove(storage_.get(), storage_.get() + begin_, end_ - begin_);
    }
    end_ -= begin_;
    begin_ = 0;
  }

  std::unique_ptr<std::byte[]> storage_;
  std::size_t capacity_ = 0;
  std::size_t begin_ = 0;
  std::size_t end_ = 0;
};

class CommandBatch {
 public:
  static constexpr std::size_t kMaxCommands = 128;

  struct BufferedCommand {
    RespCommand command_;
    std::size_t input_bytes_ = 0;
    OnlineTraceHandle trace_;
  };

  ~CommandBatch() { AdjustRequestQueue(-static_cast<std::int64_t>(size())); }
  bool empty() const noexcept { return next_ == commands_.size(); }
  std::size_t size() const noexcept { return commands_.size() - next_; }

  void Push(RespCommand command, std::size_t input_bytes) {
    assert(commands_.size() < kMaxCommands);
    auto trace = SelectOnlineTrace(command.args_);
    commands_.push_back(
        BufferedCommand{std::move(command), input_bytes, std::move(trace)});
    AdjustRequestQueue(1);
  }

  BufferedCommand PopFront() {
    assert(!empty());
    BufferedCommand command = std::move(commands_[next_++]);
    AdjustRequestQueue(-1);
    if (next_ == commands_.size()) {
      // Keep the bounded handle-array allocation for the next batch. clear()
      // on InlinedVector would free it and make every large pipeline allocate.
      commands_.resize(0);
      next_ = 0;
    }
    return command;
  }

 private:
  // Batch growth moves handles only; every command keeps its fixed-address
  // argument storage. Short batches need no separate handle-array allocation.
  absl::InlinedVector<BufferedCommand, 4> commands_;
  std::size_t next_ = 0;
};

class CommandBufferGuard {
 public:
  CommandBufferGuard(ClientBufferReservation* reservation,
                     std::size_t bytes) noexcept
      : reservation_(reservation), bytes_(bytes) {}
  CommandBufferGuard(const CommandBufferGuard&) = delete;
  CommandBufferGuard& operator=(const CommandBufferGuard&) = delete;
  ~CommandBufferGuard() { Release(); }

  std::size_t Detach() noexcept { return std::exchange(bytes_, 0); }

  void Release() noexcept {
    if (bytes_ == 0) return;
    reservation_->Release(bytes_);
    bytes_ = 0;
  }

 private:
  ClientBufferReservation* reservation_;
  std::size_t bytes_;
};

Task<absl::Status> ReadCommandBatch(
    TcpStream& stream, RequestInputBuffer* input, RespCommandParser* parser,
    CommandBatch* ready, ClientBufferReservation* client_buffers,
    const std::atomic<std::size_t>* query_buffer_limit,
    std::size_t* unassigned_input_bytes,
    std::optional<absl::Status>* deferred_error) {
  constexpr std::size_t kBulkBytesPerYield = 256 * 1024;
  std::size_t bulk_bytes_since_yield = 0;
  auto parse = [&](std::string_view& bytes) -> absl::Status {
    // A socket read can suspend across CONFIG SET on another worker.
    parser->SetQueryBufferLimit(
        query_buffer_limit->load(std::memory_order_acquire));
    while (!bytes.empty() && ready->size() < CommandBatch::kMaxCommands) {
      RespParseResult parsed = parser->Parse(bytes);
      bytes.remove_prefix(parsed.consumed_);
      assert(parsed.consumed_ <=
             std::numeric_limits<std::size_t>::max() - *unassigned_input_bytes);
      *unassigned_input_bytes += parsed.consumed_;
      if (parsed.state_ == RespParseState::kError) {
        RecordRequestInputError(absl::IsResourceExhausted(parsed.status_)
                                    ? RequestInputError::kQueryBuffer
                                    : RequestInputError::kProtocol);
        if (!ready->empty()) {
          deferred_error->emplace(std::move(parsed.status_));
          return absl::OkStatus();
        }
        return parsed.status_;
      }
      if (parsed.state_ == RespParseState::kOk) {
        ready->Push(std::move(parsed.command_), *unassigned_input_bytes);
        *unassigned_input_bytes = 0;
        continue;
      }
      if (parser->idle()) {
        // Blank lines and empty arrays retain no parser state. Retire them
        // immediately instead of letting meaningless traffic consume the
        // worker's client-buffer quota until disconnect.
        client_buffers->Release(*unassigned_input_bytes);
        *unassigned_input_bytes = 0;
      }
      // A trailing CR is deliberately left unread until its LF arrives.
      // Everything before it is now parser-owned and already consumed.
      break;
    }
    return absl::OkStatus();
  };
  auto admit = [&](std::size_t bytes) {
    if (client_buffers->TryAcquire(bytes)) return absl::OkStatus();
    RecordRequestInputError(RequestInputError::kClientMemory);
    RecordMemoryRejection();
    return absl::ResourceExhaustedError(
        "client request buffers exceed the memory limit");
  };
  while (ready->empty()) {
    auto bytes = input->View();
    const auto before = bytes.size();
    auto status = parse(bytes);
    input->Consume(before - bytes.size());
    if (!status.ok()) co_return status;
    if (!ready->empty()) co_return absl::OkStatus();

    const std::size_t bulk_reservation = parser->BulkReadReservationSize();
    if (bulk_reservation != 0) {
      // A direct destination includes bytes the peer has not sent yet. Charge
      // that bounded window before allocation, then let received bytes inherit
      // its allowance instead of charging them again. The connection owns any
      // unread remainder until teardown; completed commands retain the usual
      // wire-byte charge through execution (or MULTI).
      if (!client_buffers->TryAcquire(bulk_reservation)) [[unlikely]] {
        RecordRequestInputError(RequestInputError::kClientMemory);
        RecordMemoryRejection();
        co_return absl::ResourceExhaustedError(
            "client request buffers exceed the memory limit");
      }
      const auto prepared = parser->PrepareBulkRead(bulk_reservation);
      if (!prepared.ok()) [[unlikely]] {
        client_buffers->Release(bulk_reservation);
        RecordRequestInputError(RequestInputError::kQueryBuffer);
        co_return prepared;
      }
    }
    if (auto body = parser->BulkReadBuffer(); !body.empty()) {
      body = body.first(
          std::min(body.size(), kBulkBytesPerYield - bulk_bytes_since_yield));
      auto read_result =
          co_await stream.ReadSomeBuffered(std::as_writable_bytes(body));
      if (!read_result.ok()) [[unlikely]]
        co_return read_result.status();
      if (*read_result == 0) [[unlikely]] {
        co_return absl::UnavailableError("peer closed connection");
      }
      // The limit may have shrunk while the direct read was suspended. Never
      // dispatch a command using a stale guard merely because its destination
      // was admitted before CONFIG SET ran.
      parser->SetQueryBufferLimit(
          query_buffer_limit->load(std::memory_order_acquire));
      const auto committed = parser->CommitBulkRead(*read_result);
      if (!committed.ok()) [[unlikely]] {
        RecordRequestInputError(RequestInputError::kQueryBuffer);
        co_return committed;
      }
      assert(*read_result <=
             std::numeric_limits<std::size_t>::max() - *unassigned_input_bytes);
      *unassigned_input_bytes += *read_result;
      // Buffered reads can finish without suspending. Bound uninterrupted
      // receive work so a large body cannot monopolize the connection worker.
      bulk_bytes_since_yield += *read_result;
      if (bulk_bytes_since_yield == kBulkBytesPerYield) {
        bulk_bytes_since_yield = 0;
        co_await Yield(*ThisWorker().self_);
      }
      continue;
    }

    if (input->plaintext_ && input->View().empty()) {
      auto consume = [&](std::span<const std::byte> chunk) {
        status = admit(chunk.size());
        if (!status.ok()) return;
        std::string_view rest(reinterpret_cast<const char*>(chunk.data()),
                              chunk.size());
        status = parse(rest);
        if (status.ok() && !rest.empty()) {
          // Only a split delimiter or the suffix beyond the batch limit needs
          // to survive this callback. Return the network buffer before
          // dispatch.
          auto tail = input->AppendBuffer(rest.size());
          std::memcpy(tail.data(), rest.data(), rest.size());
          input->Commit(rest.size());
        }
      };
      auto read = co_await input->plaintext_->VisitSome(consume);
      if (!read.ok()) co_return read.status();
      if (*read == 0)
        co_return absl::UnavailableError("peer closed connection");
      if (!status.ok()) co_return status;
      continue;
    }

    std::span<std::byte> buffer = input->AppendBuffer();
    auto read_result = co_await stream.ReadSome(buffer);
    if (!read_result.ok()) [[unlikely]] {
      co_return read_result.status();
    }
    if (*read_result == 0) [[unlikely]] {
      co_return absl::UnavailableError("peer closed connection");
    }
    // Read into the already allocated socket buffer first, then charge once
    // for the bytes that the parser may retain. This keeps admission out of
    // every string append while bounding stalled and pipelined clients.
    status = admit(*read_result);
    if (!status.ok()) co_return status;
    input->Commit(*read_result);
  }
  co_return absl::OkStatus();
}

class ResponseWriteAwaiter {
 public:
  explicit ResponseWriteAwaiter(Task<absl::Status> task, bool count = true)
      : task_(std::move(task)),
        awaiter_(std::move(task_).operator co_await()),
        count_(count) {}
  bool await_ready() { return awaiter_.await_ready(); }
  std::coroutine_handle<> await_suspend(std::coroutine_handle<> handle) {
    if (count_) {
      AdjustResponseWrites(1);
      active_ = true;
    }
    return awaiter_.await_suspend(handle);
  }
  absl::Status await_resume() {
    End();
    return std::move(awaiter_.await_resume());
  }
  ~ResponseWriteAwaiter() { End(); }

 private:
  void End() {
    if (std::exchange(active_, false)) AdjustResponseWrites(-1);
  }
  Task<absl::Status> task_;
  Task<absl::Status>::Awaiter awaiter_;
  bool count_ = true;
  bool active_ = false;
};

constexpr std::size_t kMaximumBatchedReplyBytes = 64 * 1024;

struct PendingReplyBatch {
  std::string bytes_;
  std::unique_ptr<std::vector<OnlineTraceHandle>> online_traces_;
  void AddOnlineTrace(OnlineTraceHandle trace) {
    if (!trace) return;
    if (!online_traces_)
      online_traces_ = std::make_unique<std::vector<OnlineTraceHandle>>();
    online_traces_->push_back(std::move(trace));
  }

  bool empty() const noexcept { return bytes_.empty(); }

  void Append(std::string_view bytes) { bytes_.append(bytes); }
};

static_assert(sizeof(PendingReplyBatch) == sizeof(std::string) + sizeof(void*));

Task<absl::Status> FlushReplyBatch(TcpStream& stream,
                                   PendingReplyBatch* batch) {
  if (batch->empty()) co_return absl::OkStatus();
  OnlineLatencyTrace* clock = nullptr;
  std::uint64_t start_ns = 0;
  if (batch->online_traces_ && !batch->online_traces_->empty()) {
    const auto now = LatencyMonotonicNanos();
    for (auto& trace : *batch->online_traces_) trace.get()->send_ns_ = now;
    clock = batch->online_traces_->front().get();
    start_ns = TraceNowNanos(clock);
  }

  absl::Status status =
      co_await ResponseWriteAwaiter(stream.WriteAll(std::span<const std::byte>(
          reinterpret_cast<const std::byte*>(batch->bytes_.data()),
          batch->bytes_.size())));
  // The connection owns every cohort lease through this socket await. A
  // cancelled await discards those leases without retaining partial traces.
  if (clock) {
    const auto end_ns = TraceNowNanos(clock);
    for (auto& trace : *batch->online_traces_)
      RecordTraceInterval(trace.get(), TraceStage::kSocketSend, start_ns,
                          end_ns);
  }
  if (batch->online_traces_) {
    for (auto& trace : *batch->online_traces_) trace.Complete(status.ok());
    batch->online_traces_->clear();
  }
  batch->bytes_.clear();
  co_return status;
}

Task<absl::Status> WriteOrBatchReplySlow(TcpStream& stream,
                                         std::string_view encoded,
                                         bool more_commands,
                                         PendingReplyBatch* batch,
                                         OnlineTraceHandle online_trace = {}) {
  if (encoded.size() > kMaximumBatchedReplyBytes) {
    absl::Status flushed = co_await FlushReplyBatch(stream, batch);
    if (!flushed.ok()) co_return flushed;
  } else {
    if (!batch->empty() &&
        encoded.size() > kMaximumBatchedReplyBytes - batch->bytes_.size()) {
      absl::Status flushed = co_await FlushReplyBatch(stream, batch);
      if (!flushed.ok()) co_return flushed;
    }
    if (more_commands || !batch->empty()) {
      batch->Append(encoded);
      batch->AddOnlineTrace(std::move(online_trace));
      if (!more_commands || batch->bytes_.size() >= kMaximumBatchedReplyBytes) {
        co_return co_await FlushReplyBatch(stream, batch);
      }
      co_return absl::OkStatus();
    }
  }

  if (online_trace) [[unlikely]]
    online_trace.get()->send_ns_ = LatencyMonotonicNanos();
  TraceSpanScope send(online_trace.get(), TraceStage::kSocketSend);
  absl::Status status =
      co_await ResponseWriteAwaiter(stream.WriteAll(std::span<const std::byte>(
          reinterpret_cast<const std::byte*>(encoded.data()), encoded.size())));
  send.End();
  online_trace.Complete(status.ok());
  co_return status;
}

ResponseWriteAwaiter WriteOrBatchReply(TcpStream& stream,
                                       std::string_view encoded,
                                       bool more_commands,
                                       PendingReplyBatch* batch,
                                       OnlineTraceHandle online_trace = {}) {
  // With no pending reply and no following command, batching has no work to
  // do. Return the socket task directly instead of allocating a forwarding
  // coroutine frame per command. The serving frame still owns encoded until
  // the socket task completes, including partial writes and TLS suspension.
  if (!online_trace && !more_commands && batch->empty()) {
    return ResponseWriteAwaiter(stream.WriteAll(std::span<const std::byte>(
        reinterpret_cast<const std::byte*>(encoded.data()), encoded.size())));
  }
  return ResponseWriteAwaiter(
      WriteOrBatchReplySlow(stream, encoded, more_commands, batch,
                            std::move(online_trace)),
      false);
}

bool ShutdownRequested() {
  return g_shutdown_requested.load(std::memory_order_acquire);
}

Task<absl::Status> RedisService::TrimRespBuffers(Worker& worker,
                                                 RespBufferBudget& budget) {
  while (!worker.stop_requested()) {
    const auto delay = budget.Review(RespBufferBudget::Clock::now());
    if (delay == RespBufferBudget::Clock::duration::zero()) break;
    auto status = co_await bycorf::SleepFor(worker, delay);
    if (!status.ok()) {
      while (!worker.stop_requested() &&
             budget.Review(RespBufferBudget::Clock::now(), /*drain=*/true) !=
                 RespBufferBudget::Clock::duration::zero()) {
        co_await bycorf::Yield(worker);
      }
      co_return status;
    }
  }
  co_return absl::OkStatus();
}

Task<absl::Status> RedisService::MonitorRuntimeHealth(Worker& worker) {
  bool storage_failure_handled = false;
  bool replication_quiesce_handled = false;
  while (!worker.stop_requested()) {
    if (!replication_quiesce_handled &&
        replication_quiesce_requested_.load(std::memory_order_acquire)) {
      absl::Status quiesced = co_await replication_->QuiesceForShutdown();
      replication_quiesce_status_ = std::move(quiesced);
      replication_quiesce_complete_.store(true, std::memory_order_release);
      replication_quiesce_complete_.notify_all();
      replication_quiesce_handled = true;
    }
    RefreshMemoryStats();
    if (!storage_failure_handled && !ShutdownRequested() &&
        storage_->RuntimeFailureLatched()) {
      storage_failure_handled = true;
      ready_.store(false, std::memory_order_release);
      cluster::ClusterRuntime* runtime = cluster::GetClusterRuntime();
      if (runtime != nullptr) {
        const absl::Status fenced = co_await bycorf::SubmitTaskTo(
            runtime->control_worker_id_, [runtime] {
              return runtime->node_control_installer_
                  .LoseStorageReadinessTransition();
            });
        if (!fenced.ok()) {
          runtime_failure_cleanup_failed_.store(true,
                                                std::memory_order_release);
          spdlog::critical(
              "runtime storage failure cleanup is uncertain; stopping the "
              "process: {}",
              fenced.message());
          if (server_ != nullptr) {
            server_->RequestStop();
          } else {
            worker.RequestStop();
          }
          co_return fenced;
        }
        spdlog::error(
            "runtime storage failure fenced cluster authority and "
            "replication capabilities until restart");
      } else {
        // LatchRuntimeFailure already closed the process-wide request gate.
        // Standalone mode has no cluster capabilities left to join.
        spdlog::error(
            "runtime storage failure fenced request serving until restart");
      }
    }
    absl::Status slept =
        co_await bycorf::SleepFor(worker, std::chrono::milliseconds(100));
    if (!slept.ok()) {
      co_return absl::OkStatus();
    }
  }
  if (!replication_quiesce_handled &&
      replication_quiesce_requested_.load(std::memory_order_acquire)) {
    replication_quiesce_status_ = absl::CancelledError(
        "replication shutdown monitor stopped before target quiescence");
    replication_quiesce_complete_.store(true, std::memory_order_release);
    replication_quiesce_complete_.notify_all();
  }
  co_return absl::OkStatus();
}

Task<absl::Status> RedisService::Serve(TcpStream stream) {
  static std::atomic<std::uint64_t> next_connection_id{1};
  ConnectionContext ctx;
  auto& budget = resp_buffer_budgets_[ThisWorker().id_];
  absl::Cleanup release_buffer_credit = [&] {
    budget.Release(ctx.command_args_storage_);
  };
  ctx.hello_authenticator_ = &authenticator_;
  ctx.hello_replication_ = replication_;
  ctx.hello_handler_ = &ExecuteHelloFromContext;
  ctx.authenticated_ = !authenticator_.required();
  ctx.authentication_required_ = authenticator_.required();
  ctx.conn_id_ = next_connection_id.fetch_add(1, std::memory_order_relaxed);
  ctx.socket_fd_ = stream.NativeFd();
  auto peer_address = stream.PeerAddress();
  const std::string address =
      peer_address.ok() ? std::move(*peer_address) : std::string("?:0");
  ctx.peer_address_ = address;
  const bool tls = stream.IsTls();
  RegisterClientConnection(ctx.conn_id_, stream.NativeFd(), address, tls, false,
                           0, &ctx);
  ConnectionOpened();
  absl::Status observed = stream.SetPeerDisconnectCallback(
      [](void* context) noexcept {
        auto* connection = static_cast<ConnectionContext*>(context);
        // A command may be suspended before registering its blocking waiter.
        // Preserve peer EOF for late waiters without retiring buffered commands
        // or changing Pub/Sub's existing connection lifecycle.
        connection->wait_peer_disconnected_ = true;
        (void)CancelBlockedClientOnCurrentWorker(connection->conn_id_);
      },
      &ctx);
  if (!observed.ok()) {
    UnregisterClientConnection(ctx.conn_id_);
    ConnectionClosed();
    co_return observed;
  }
  const absl::Status status = co_await Serve(stream, ctx);
  stream.ClearPeerDisconnectCallback();
  // Single connection-scoped cleanup point: every disconnect path funnels
  // through this co_return.
  UnregisterMonitorSession(ctx.monitor_session_);
  UnregisterPubSubSession(ctx.pubsub_session_);
  UnregisterClientConnection(ctx.conn_id_);
  co_await ReleaseConnectionWatches(ctx);
  if (ctx.counted_as_client_) ConnectionClosed();
  co_return status;
}

// A gate-holding streamed reply (KEYS) is paced by the peer: a client that
// stops reading parks the chunk write in io_uring indefinitely while the
// database gate stays closed and graceful shutdown cannot drain. Redis
// bounds the analogous exposure with client output-buffer limits that
// disconnect the offender; the streaming equivalent is a stall deadline —
// no forward progress on the socket for this long ends the connection.
constexpr auto kStreamStallLimit = std::chrono::seconds(30);

struct StreamStallState {
  // Both holders run on the connection's worker. The count protects lifetime
  // across the detached watchdog without paying std::shared_ptr's atomic RMWs.
  std::size_t references_ = 1;
  std::chrono::steady_clock::time_point last_progress_;
  bool done_ = false;  // same-worker access only
};

class StreamStallRef {
 public:
  StreamStallRef() = default;

  static StreamStallRef Make() { return StreamStallRef(new StreamStallState); }

  StreamStallRef(const StreamStallRef& other) noexcept : state_(other.state_) {
    Retain();
  }

  StreamStallRef& operator=(const StreamStallRef& other) noexcept {
    if (this != &other) {
      Release();
      state_ = other.state_;
      Retain();
    }
    return *this;
  }

  StreamStallRef(StreamStallRef&& other) noexcept
      : state_(std::exchange(other.state_, nullptr)) {}

  StreamStallRef& operator=(StreamStallRef&& other) noexcept {
    if (this != &other) {
      Release();
      state_ = std::exchange(other.state_, nullptr);
    }
    return *this;
  }

  ~StreamStallRef() { Release(); }

  explicit operator bool() const noexcept { return state_ != nullptr; }
  StreamStallState* operator->() const noexcept { return state_; }

 private:
  explicit StreamStallRef(StreamStallState* state) noexcept : state_(state) {}

  void Retain() noexcept {
    if (state_ != nullptr) ++state_->references_;
  }

  void Release() noexcept {
    StreamStallState* state = std::exchange(state_, nullptr);
    if (state != nullptr && --state->references_ == 0) delete state;
  }

  StreamStallState* state_ = nullptr;
};

// Watchdog for one streamed reply. shutdown() rather than close: it fails
// the parked write immediately without releasing the descriptor out from
// under the pending io_uring operation, and the serve loop's normal
// teardown then reopens the gate and closes the socket.
Task<absl::Status> BreakStalledStream(StreamStallRef state, int fd) {
  while (!state->done_) {
    const auto deadline = state->last_progress_ + kStreamStallLimit;
    const auto now = std::chrono::steady_clock::now();
    if (now >= deadline) {
      ::shutdown(fd, SHUT_RDWR);
      co_return absl::OkStatus();
    }
    absl::Status slept = co_await bycorf::SleepFor(
        *ThisWorker().self_,
        std::chrono::duration_cast<std::chrono::milliseconds>(deadline - now) +
            std::chrono::milliseconds(1));
    if (!slept.ok()) {
      co_return slept;  // worker shutting down
    }
  }
  co_return absl::OkStatus();
}

// The reply owns every fragment and the builder owns the header until this
// await finishes. Bound both iovec count and bytes per write so large replies
// remain below transport limits and the watchdog observes partial progress.
Task<absl::Status> WriteReplyContinuation(
    TcpStream& stream, std::string_view header, ReplyContinuation& continuation,
    StreamStallRef stall, OnlineLatencyTrace* diagnostics = nullptr) {
  constexpr std::size_t kMaximumBuffers = 64;
  constexpr std::size_t kWriteSegmentBytes = 256 * 1024;
  std::array<iovec, kMaximumBuffers> buffers;
  std::size_t index = 0;
  std::size_t offset = 0;
  while (index <= continuation.fragments_.size()) {
    std::size_t count = 0;
    std::size_t bytes = 0;
    while (index <= continuation.fragments_.size() && count < buffers.size() &&
           bytes < kWriteSegmentBytes) {
      const std::string_view fragment =
          index == 0 ? header : continuation.fragments_[index - 1];
      const std::size_t length =
          std::min(fragment.size() - offset, kWriteSegmentBytes - bytes);
      if (length != 0) {
        buffers[count++] =
            iovec{.iov_base = const_cast<char*>(fragment.data() + offset),
                  .iov_len = length};
        bytes += length;
        offset += length;
      }
      if (offset == fragment.size()) {
        ++index;
        offset = 0;
      }
    }
    if (count == 0) break;
    absl::Status status;
    TraceSpanScope send(diagnostics, TraceStage::kSocketSend);
    if (count == 1) {
      status = co_await ResponseWriteAwaiter(
          stream.WriteAll(std::span<const std::byte>(
              static_cast<const std::byte*>(buffers[0].iov_base),
              buffers[0].iov_len)));
    } else {
      status = co_await ResponseWriteAwaiter(
          stream.WriteAllV(std::span<const iovec>(buffers.data(), count)));
    }
    send.End();
    if (!status.ok()) co_return status;
    if (stall) stall->last_progress_ = std::chrono::steady_clock::now();
  }
  continuation.fragments_.clear();

  // Lazy producers may retain a database gate. Keep their original production
  // order and send each chunk before asking for the next one.
  while (continuation.source_) {
    auto chunk = co_await continuation.source_();
    if (!chunk.ok()) co_return chunk.status();
    if (chunk->empty()) break;
    std::span<const std::byte> remaining(
        reinterpret_cast<const std::byte*>(chunk->data()), chunk->size());
    while (!remaining.empty()) {
      const std::size_t length = std::min(kWriteSegmentBytes, remaining.size());
      TraceSpanScope send(diagnostics, TraceStage::kSocketSend);
      absl::Status status = co_await ResponseWriteAwaiter(
          stream.WriteAll(remaining.first(length)));
      send.End();
      if (!status.ok()) co_return status;
      remaining = remaining.subspan(length);
      if (stall) stall->last_progress_ = std::chrono::steady_clock::now();
    }
  }
  co_return absl::OkStatus();
}

Task<absl::Status> RedisService::ReadSubscribedCommands(
    TcpStream& stream, ConnectionContext& ctx, RequestInputBuffer* input,
    RespCommandParser* parser, CommandBatch* ready,
    ClientBufferReservation* client_buffers,
    std::size_t* unassigned_input_bytes, std::size_t* multi_input_bytes,
    std::optional<absl::Status>* deferred_read_error,
    std::shared_ptr<PubSubSession> session) {
  struct ReaderDone {
    std::shared_ptr<PubSubSession> session_;
    ~ReaderDone() { MarkPubSubReaderDone(session_); }
  } reader_done{session};

  // Serve waits for this reader to finish before reusing the connection's
  // builder. The writer consumes owned queue entries, never this buffer.
  auto& budget = resp_buffer_budgets_[ThisWorker().id_];
  ReplyBuilder& builder = ctx.reply_builder_;
  auto enqueue_command_reply = [&](CommandReply reply) -> Task<absl::Status> {
    if (reply.disk_value_.valid()) {
      std::string encoded;
      reply.disk_value_.AppendNetworkBytes(encoded);
      EnqueuePubSubReply(session, std::move(encoded));
      co_return absl::OkStatus();
    }
    if (!reply.encoded_.empty()) {
      EnqueuePubSubReply(session, std::string(reply.encoded_));
    }
    if (reply.continuation_) {
      for (auto& fragment : reply.continuation_->fragments_) {
        if (!fragment.empty()) EnqueuePubSubReply(session, std::move(fragment));
      }
    }
    while (reply.continuation_ && reply.continuation_->source_) {
      auto chunk = co_await reply.continuation_->source_();
      if (!chunk.ok()) co_return chunk.status();
      if (chunk->empty()) break;
      EnqueuePubSubReply(session, std::move(*chunk));
    }
    co_return absl::OkStatus();
  };
  while (stream.IsOpen() && PubSubSubscriptionCount(session) != 0) {
    if (ShutdownRequested()) {
      ClosePubSubSession(session);
      co_return absl::OkStatus();
    }
    absl::Status read_status = absl::OkStatus();
    if (ready->empty()) {
      if (deferred_read_error->has_value()) {
        read_status = std::move(**deferred_read_error);
        deferred_read_error->reset();
      } else {
        read_status = co_await ReadCommandBatch(
            stream, input, parser, ready, client_buffers,
            &client_query_buffer_limit_bytes_, unassigned_input_bytes,
            deferred_read_error);
        if (budget.Admit(ctx.command_args_storage_)) {
          auto& worker = *ThisWorker().self_;
          worker.SpawnBackground(TrimRespBuffers(worker, budget));
        }
      }
    }
    if (!read_status.ok()) {
      if (read_status.code() != absl::StatusCode::kUnavailable) {
        builder.Reset();
        EnqueuePubSubReply(session,
                           std::string(builder.AppendError(
                               CommandErrorReasonForStatus(read_status),
                               absl::StrCat("ERR ", read_status.message()))));
        RecordCommandError(builder.outcome().prefix_);
        ExitPubSubMode(session);
        co_return read_status;
      }
      ClosePubSubSession(session);
      co_return absl::OkStatus();
    }
    if (ctx.closing_) {
      ClosePubSubSession(session);
      co_return absl::OkStatus();
    }
    CommandBatch::BufferedCommand buffered = ready->PopFront();
    CommandBufferGuard command_memory(client_buffers, buffered.input_bytes_);
    RespCommand command = std::move(buffered.command_);

    CommandRequest request =
        BuildParsedCommandRequest(std::move(command), ctx.selected_db_);
    if (!TryBeginRequest()) [[unlikely]] {
      builder.Reset();
      EnqueuePubSubReply(session, std::string(builder.AppendRejectedError(
                                      CommandErrorReason::kShutdown,
                                      "ERR server is shutting down")));
      RecordCommandResult(CommandResultId(request), builder.outcome(), 0);
      ExitPubSubMode(session);
      co_return absl::OkStatus();
    }
    RequestGuard request_guard(this);
    request.connection_tls_ = stream.IsTls();
    builder.Reset();
    const CommandKind kind = request.kind_;
    if (HasMonitorSessions()) [[unlikely]] {
      PublishMonitorMessage(PrepareMonitorMessage(
          request.db_id_, ctx.peer_address_, request.args_, &request));
    }
    if (kind == CommandKind::kQuit || kind == CommandKind::kReset) {
      const std::size_t queued_before = ctx.queued_.size();
      CommandReply reply = co_await DispatchCommand(ctx, request);
      if (ctx.queued_.size() > queued_before) {
        *multi_input_bytes += command_memory.Detach();
      } else if (queued_before != 0 && ctx.queued_.empty()) {
        client_buffers->Release(*multi_input_bytes);
        *multi_input_bytes = 0;
      }
      const bool succeeded =
          reply.encoded_.empty() || reply.encoded_.front() != '-';
      (void)co_await enqueue_command_reply(std::move(reply));
      if (!succeeded) continue;
      ResetPubSubSubscriptions(session);
      SetClientPubSubCounts(ctx.conn_id_, 0, 0);
      ctx.close_after_pubsub_ = kind == CommandKind::kQuit;
      ExitPubSubMode(session);
      co_return absl::OkStatus();
    }
    const auto execution_start = bycorf::ReadCycleCounter();
    if (kind == CommandKind::kPing && ctx.resp_version() == RespVersion::k2) {
      if (request.args_.size() > 2) {
        EnqueuePubSubReply(
            session, std::string(builder.AppendRejectedError(
                         CommandErrorReason::kArity,
                         "ERR wrong number of arguments for 'ping' command")));
      } else {
        builder.AppendPushHeader(2);
        builder.AppendBulkString("pong");
        builder.AppendBulkString(request.args_.size() == 2
                                     ? std::string_view(request.args_[1])
                                     : std::string_view{});
        EnqueuePubSubReply(session, std::string(builder.View()));
      }
      RecordCommandResult(CommandResultId(request), builder.outcome(),
                          bycorf::ReadCycleCounter() - execution_start);
      continue;
    }

    if (ctx.resp_version() == RespVersion::k2 &&
        kind != CommandKind::kSubscribe && kind != CommandKind::kUnsubscribe &&
        kind != CommandKind::kPSubscribe &&
        kind != CommandKind::kPUnsubscribe) {
      if (kind == CommandKind::kUnknown) {
        EnqueuePubSubReply(session,
                           std::string(builder.AppendRejectedError(
                               CommandErrorReason::kUnknownCommand,
                               "ERR unknown command '" +
                                   std::string(request.args_.front()) + "'")));
      } else {
        std::string name(CommandCanonicalName(kind));
        EnqueuePubSubReply(
            session,
            std::string(builder.AppendRejectedError(
                CommandErrorReason::kPermission,
                "ERR Can't execute '" + name +
                    "': only (P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / PING / QUIT / "
                    "RESET are allowed in this context")));
      }
      RecordCommandResult(CommandResultId(request), builder.outcome(),
                          bycorf::ReadCycleCounter() - execution_start);
      continue;
    }

    const std::size_t queued_before = ctx.queued_.size();
    CommandReply reply = co_await DispatchCommand(ctx, request);
    if (ctx.queued_.size() > queued_before) {
      *multi_input_bytes += command_memory.Detach();
    } else if (queued_before != 0 && ctx.queued_.empty()) {
      client_buffers->Release(*multi_input_bytes);
      *multi_input_bytes = 0;
    }
    const bool succeeded =
        reply.encoded_.empty() || reply.encoded_.front() != '-';
    if (reply.selected_db_.has_value()) ctx.selected_db_ = *reply.selected_db_;
    absl::Status enqueued = co_await enqueue_command_reply(std::move(reply));
    if (!enqueued.ok()) {
      ClosePubSubSession(session);
      co_return enqueued;
    }
    if (succeeded) {
      SetPubSubRespVersion(session, ctx.resp_version());
    }
    if (PubSubSubscriptionCount(session) == 0) {
      ExitPubSubMode(session);
      co_return absl::OkStatus();
    }
  }
  ExitPubSubMode(session);
  co_return absl::OkStatus();
}

Task<absl::Status> RedisService::ServeSubscribed(
    TcpStream& stream, ConnectionContext& ctx, RequestInputBuffer* input,
    RespCommandParser* parser, CommandBatch* ready,
    ClientBufferReservation* client_buffers,
    std::size_t* unassigned_input_bytes, std::size_t* multi_input_bytes,
    std::optional<absl::Status>* deferred_read_error) {
  std::shared_ptr<PubSubSession> session = ctx.pubsub_session_;
  MarkPubSubReaderStarted(session);
  ThisWorker().self_->Spawn(ReadSubscribedCommands(
      stream, ctx, input, parser, ready, client_buffers, unassigned_input_bytes,
      multi_input_bytes, deferred_read_error, session));

  absl::Status streamed = co_await StreamPubSubMessages(stream, session);
  const bool normal_exit = PubSubSubscriptionCount(session) == 0;
  ClosePubSubSession(session);
  if (!streamed.ok() || !normal_exit) {
    (void)::shutdown(stream.NativeFd(), SHUT_RDWR);
  }
  absl::Status joined = co_await WaitPubSubReaderDone(session);
  UnregisterPubSubSession(session);
  ctx.pubsub_session_.reset();
  if (!streamed.ok()) co_return streamed;
  if (ctx.close_after_pubsub_) {
    stream.Close().IgnoreError();
  }
  co_return joined;
}

Task<absl::Status> RedisService::HandoffReplicationConnection(
    TcpStream& stream, ConnectionContext& ctx, CommandArgsHandle args,
    ReplicationHandshake kind, bool isolated, PendingReplyBatch& pending,
    CommandBufferGuard& command_memory) {
  assert(kind == ReplicationHandshake::kRedisSync ||
         kind == ReplicationHandshake::kNative);
  const bool native = kind == ReplicationHandshake::kNative;
  // The replication reader receives only the socket, not bytes already read
  // into the command parser or input queue. Reject those bytes before handoff.
  if (!isolated) {
    co_return absl::InvalidArgumentError(
        native ? "replication handshake must be the first isolated command"
               : "PSYNC handshake must be an isolated command");
  }
  // Native classification leaves the ordinary registry before any await so
  // client sweeps cannot retire it. Redis export keeps its existing ordering:
  // prior replies flush while it is still registered as an ordinary client.
  if (native) UnregisterClientConnection(ctx.conn_id_);
  absl::Status flushed = co_await FlushReplyBatch(stream, &pending);
  if (!flushed.ok()) co_return flushed;
  ConnectionClosed();
  ctx.counted_as_client_ = false;
  auto peer_address = stream.PeerAddress();
  const std::string address =
      peer_address.ok() ? std::move(*peer_address) : std::string("?:0");
  const bool tls = stream.IsTls();
  if (!native) UnregisterClientConnection(ctx.conn_id_);
  command_memory.Release();
  // The replication connection outlives ordinary request dispatch and owns
  // its handshake arguments through the existing replication API.
  std::vector<std::string> owned_args(std::make_move_iterator(args.begin()),
                                      std::make_move_iterator(args.end()));
  if (native) {
    co_return co_await replication_->ServeNativeConnection(
        stream, std::move(owned_args), ctx.conn_id_, address, tls);
  }
  co_return co_await replication_->ServeRedisExportConnection(
      stream, std::move(owned_args), ctx.conn_id_, address, tls,
      ctx.redis_replica_eof_);
}

Task<absl::Status> RedisService::Serve(TcpStream& stream,
                                       ConnectionContext& ctx) {
  auto& budget = resp_buffer_budgets_[ThisWorker().id_];
  RequestInputBuffer input(stream);
  RespCommandParser parser(client_query_buffer_limit(),
                           &ctx.command_args_storage_);
  CommandBatch ready;
  ClientBufferReservation client_buffers;
  std::size_t unassigned_input_bytes = 0;
  std::size_t multi_input_bytes = 0;
  std::optional<absl::Status> deferred_read_error;
  PendingReplyBatch pending_replies;

  while (stream.IsOpen()) {
    if (ctx.closing_) co_return absl::OkStatus();
    ctx.reply_builder_.Reset();
    if (ShutdownRequested()) [[unlikely]] {
      co_return co_await FlushReplyBatch(stream, &pending_replies);
    }

    if (ready.empty()) {
      absl::Status read_status;
      if (deferred_read_error.has_value()) {
        read_status = std::move(*deferred_read_error);
        deferred_read_error.reset();
      } else {
        read_status = co_await ReadCommandBatch(
            stream, &input, &parser, &ready, &client_buffers,
            &client_query_buffer_limit_bytes_, &unassigned_input_bytes,
            &deferred_read_error);
        if (budget.Admit(ctx.command_args_storage_)) {
          auto& worker = *ThisWorker().self_;
          worker.SpawnBackground(TrimRespBuffers(worker, budget));
        }
      }
      if (!read_status.ok()) [[unlikely]] {
        if (read_status.code() == absl::StatusCode::kUnavailable) [[unlikely]] {
          co_return absl::OkStatus();
        }

        const std::string_view encoded = ctx.reply_builder_.AppendError(
            CommandErrorReasonForStatus(read_status),
            absl::StrCat("ERR ", read_status.message()));
        // No command identity exists, but the constructed RESP error still
        // belongs to global errorstats even if the socket write fails.
        RecordCommandError(ctx.reply_builder_.outcome().prefix_);
        auto write_status = co_await ResponseWriteAwaiter(
            stream.WriteAll(std::span<const std::byte>(
                reinterpret_cast<const std::byte*>(encoded.data()),
                encoded.size())));
        if (!write_status.ok()) [[unlikely]] {
          co_return write_status;
        }
        co_return read_status;
      }
    }
    if (ctx.closing_) co_return absl::OkStatus();
    CommandBatch::BufferedCommand buffered = ready.PopFront();
    CommandBufferGuard command_memory(&client_buffers, buffered.input_bytes_);
    RespCommand command = std::move(buffered.command_);

    // Classify once for both connection control and ordinary dispatch. Known
    // data commands never enter the replication-handshake name checks.
    CommandRequest request =
        BuildParsedCommandRequest(std::move(command), ctx.selected_db_);
    request.latency_trace_ = buffered.trace_.get();
    if (request.latency_trace_) [[unlikely]] {
      BindOnlineTraceCommand(request.latency_trace_, request);
      request.latency_trace_->dispatch_ns_ = LatencyMonotonicNanos();
    }
    if (request.kind_ == CommandKind::kAuth ||
        (request.kind_ == CommandKind::kHello && !ctx.in_multi_)) {
      const std::uint64_t execution_start = bycorf::ReadCycleCounter();
      const std::string_view encoded =
          request.kind_ == CommandKind::kAuth
              ? ExecuteAuth(authenticator_, ctx, request.args_)
              : ExecuteHello(authenticator_, replication_, ctx, request.args_,
                             ctx.reply_builder_);
      RecordCommandResult(static_cast<std::size_t>(request.kind_),
                          ctx.reply_builder_.outcome(),
                          bycorf::ReadCycleCounter() - execution_start);
      if (request.latency_trace_) [[unlikely]]
        request.latency_trace_->dispatch_done_ns_ = LatencyMonotonicNanos();
      absl::Status written = co_await WriteOrBatchReply(
          stream, encoded, !ready.empty(), &pending_replies,
          std::move(buffered.trace_));
      if (!written.ok()) co_return written;
      continue;
    }

    if (!ctx.authenticated_) {
      const std::string_view encoded = ctx.reply_builder_.AppendRejectedError(
          CommandErrorReason::kNoAuth, "NOAUTH Authentication required.");
      RecordCommandResult(CommandResultId(request),
                          ctx.reply_builder_.outcome(), 0);
      if (request.latency_trace_) [[unlikely]]
        request.latency_trace_->dispatch_done_ns_ = LatencyMonotonicNanos();
      absl::Status written = co_await WriteOrBatchReply(
          stream, encoded, !ready.empty(), &pending_replies,
          std::move(buffered.trace_));
      if (!written.ok()) co_return written;
      continue;
    }

    if (request.kind_ == CommandKind::kUnknown) [[unlikely]] {
      const ReplicationHandshake handshake =
          ClassifyReplicationHandshake(request.args_);
      if (handshake != ReplicationHandshake::kNone) {
        // Dedicated replication transports have their own diagnostics. A
        // command lease must not survive for the lifetime of their session.
        buffered.trace_ = {};
        request.latency_trace_ = nullptr;
        if (auto encoded =
                PrepareReplicationHandshake(handshake, ctx, request.args_)) {
          absl::Status written = co_await WriteOrBatchReply(
              stream, *encoded, !ready.empty(), &pending_replies);
          if (!written.ok()) co_return written;
          continue;
        }
        const bool isolated =
            ready.empty() && input.View().empty() && parser.idle();
        co_return co_await HandoffReplicationConnection(
            stream, ctx, std::move(request.args_), handshake, isolated,
            pending_replies, command_memory);
      }
    }

    if (!TryBeginRequest()) [[unlikely]] {
      const std::string_view encoded = ctx.reply_builder_.AppendRejectedError(
          CommandErrorReason::kShutdown, "ERR server is shutting down");
      RecordCommandResult(CommandResultId(request),
                          ctx.reply_builder_.outcome(), 0);
      if (request.latency_trace_) [[unlikely]]
        request.latency_trace_->dispatch_done_ns_ = LatencyMonotonicNanos();
      absl::Status write_status =
          co_await FlushReplyBatch(stream, &pending_replies);
      if (write_status.ok()) {
        write_status =
            co_await WriteOrBatchReply(stream, encoded, false, &pending_replies,
                                       std::move(buffered.trace_));
      }
      stream.Close().IgnoreError();
      co_return write_status;
    }
    RequestGuard request_guard(this);

    // Cluster MOVED/discovery replies select the TLS port for connections
    // that arrived over TLS (Redis getNodeClientPort semantics).
    request.connection_tls_ = stream.IsTls();
    const std::size_t queued_before = ctx.queued_.size();
    CommandReply reply;
    std::shared_ptr<const std::string> monitor_message;
    bool publish_monitor_after_dispatch = false;
    {
      // A reply batch must never cross an unbounded command boundary. A
      // pipelined blocking command can park this connection before the loop
      // reaches its ordinary write path, otherwise replies for commands that
      // already completed remain invisible to the client indefinitely.
      // Blocking commands queued by MULTI execute non-blocking at EXEC time,
      // so preserve batching while they are only being queued.
      const bool may_block = !ctx.in_multi_ && request.spec_ != nullptr &&
                             (request.spec_->flags_ & kCmdMayBlock) != 0;
      if (may_block && !pending_replies.empty()) {
        absl::Status flushed =
            co_await FlushReplyBatch(stream, &pending_replies);
        if (!flushed.ok()) co_return flushed;
      }

      // Valkey emits queued MULTI children only when EXEC reaches them. The
      // transaction implementation publishes those children after WATCH and
      // other pre-execution checks pass.
      if (HasMonitorSessions()) [[unlikely]] {
        const CommandKind kind = request.kind_;
        publish_monitor_after_dispatch = kind == CommandKind::kExec;
        const bool defer_to_exec =
            ctx.in_multi_ && kind != CommandKind::kExec &&
            kind != CommandKind::kDiscard && kind != CommandKind::kMulti &&
            kind != CommandKind::kWatch;
        if (!defer_to_exec) {
          monitor_message = PrepareMonitorMessage(
              request.db_id_, ctx.peer_address_, request.args_, &request);
        }
      }
      if (monitor_message != nullptr && !publish_monitor_after_dispatch)
          [[unlikely]] {
        PublishMonitorMessage(std::move(monitor_message));
      }
      // A worker may start connection cleanup while an earlier pipelined
      // reply is suspended. Do not dispatch another buffered command.
      if (ctx.closing_) co_return absl::OkStatus();
      reply = co_await DispatchCommand(ctx, request);
    }
    // Dispatch may move a QUEUED request and deliberately clear its borrowed
    // pointer. The network batch still owns this request's completion lease.
    if (buffered.trace_) [[unlikely]] {
      buffered.trace_.get()->dispatch_done_ns_ = LatencyMonotonicNanos();
      buffered.trace_.get()->queued_ =
          ctx.reply_builder_.outcome().result_ == CommandResult::kQueued;
    }
    if (ctx.queued_.size() > queued_before) {
      multi_input_bytes += command_memory.Detach();
    } else if (queued_before != 0 && ctx.queued_.empty()) {
      client_buffers.Release(multi_input_bytes);
      multi_input_bytes = 0;
    }
    if (monitor_message != nullptr) [[unlikely]] {
      PublishMonitorMessage(std::move(monitor_message));
    }
    if (reply.start_monitoring_) [[unlikely]] {
      ctx.monitor_session_ = RegisterMonitorSession(stream.NativeFd());
    }
    if (reply.selected_db_.has_value()) {
      ctx.selected_db_ = *reply.selected_db_;
    }

    // Streamed replies hold the database gate at the peer's pace; arm the
    // stall watchdog for the whole stream, header included. The scope guard
    // retires it on every exit path, including error co_returns.
    StreamStallRef stall;
    struct RetireStall {
      StreamStallRef state_;
      ~RetireStall() {
        if (state_) {
          state_->done_ = true;
        }
      }
    } retire_stall;
    if (reply.continuation_ && reply.continuation_->source_) {
      stall = StreamStallRef::Make();
      stall->last_progress_ = std::chrono::steady_clock::now();
      retire_stall.state_ = stall;
      ThisWorker().self_->Spawn(BreakStalledStream(stall, stream.NativeFd()));
    }

    absl::Status write_status;
    // An empty batch needs no ordering flush. Check before creating the
    // coroutine so direct/streamed replies avoid a frame and symmetric transfer
    // when no encoded replies precede them; nonempty batches still flush first.
    if (reply.disk_value_.valid()) {
      if (!pending_replies.empty()) {
        write_status = co_await FlushReplyBatch(stream, &pending_replies);
      }
      if (write_status.ok()) {
        if (buffered.trace_) [[unlikely]]
          buffered.trace_.get()->send_ns_ = LatencyMonotonicNanos();
        TraceSpanScope send(buffered.trace_.get(), TraceStage::kSocketSend);
        if (!reply.disk_value_.shared()) {
          write_status = co_await ResponseWriteAwaiter(
              stream.WriteAll(reply.disk_value_.network_bytes()));
        } else {
          // These objects live in this coroutine across every partial write;
          // none of the senders writes into the shared record or its margins.
          std::array<std::byte, 32> header;
          const auto parts = reply.disk_value_.network_parts(header);
          std::array<iovec, 3> vectors;
          for (unsigned i = 0; i < parts.size(); ++i)
            vectors[i] = {const_cast<std::byte*>(parts[i].data()),
                          parts[i].size()};
          write_status =
              co_await ResponseWriteAwaiter(stream.WriteAllV(vectors));
        }
      }
    } else if (reply.continuation_) {
      if (!pending_replies.empty()) {
        write_status = co_await FlushReplyBatch(stream, &pending_replies);
      }
      if (write_status.ok()) {
        if (buffered.trace_) [[unlikely]]
          buffered.trace_.get()->send_ns_ = LatencyMonotonicNanos();
        write_status = co_await WriteReplyContinuation(
            stream, reply.encoded_, *reply.continuation_, stall,
            buffered.trace_.get());
      }
    } else {
      write_status = co_await WriteOrBatchReply(
          stream, reply.encoded_, !ready.empty(), &pending_replies,
          std::move(buffered.trace_));
    }
    buffered.trace_.Complete(write_status.ok());
    if (!write_status.ok()) [[unlikely]] {
      co_return write_status;
    }
    if (reply.start_monitoring_) [[unlikely]] {
      // MONITOR is no longer an in-flight request while its connection waits
      // indefinitely for asynchronously published messages.
      absl::Status flushed = co_await FlushReplyBatch(stream, &pending_replies);
      if (!flushed.ok()) co_return flushed;
      request_guard.Release();
      command_memory.Release();
      co_return co_await StreamMonitorMessages(stream, ctx.monitor_session_);
    }
    if (PubSubSubscriptionCount(ctx.pubsub_session_) != 0) [[unlikely]] {
      // The first SUBSCRIBE/EXEC response is already on the wire. Messages
      // published during that write have only been queued, so the dedicated
      // single writer preserves confirmation-before-message ordering.
      absl::Status flushed = co_await FlushReplyBatch(stream, &pending_replies);
      if (!flushed.ok()) co_return flushed;
      request_guard.Release();
      command_memory.Release();
      absl::Status subscribed = co_await ServeSubscribed(
          stream, ctx, &input, &parser, &ready, &client_buffers,
          &unassigned_input_bytes, &multi_input_bytes, &deferred_read_error);
      if (!subscribed.ok()) co_return subscribed;
      continue;
    }
    if (reply.close_connection_ || ShutdownRequested()) [[unlikely]] {
      absl::Status flushed = co_await FlushReplyBatch(stream, &pending_replies);
      if (!flushed.ok()) co_return flushed;
      stream.Close().IgnoreError();
      co_return absl::OkStatus();
    }
  }

  co_return absl::OkStatus();
}

}  // namespace

int RunServer(ServerOptions options) {
  options.meta_managed_ = !options.meta_seeds_.empty();
  options.client_mode_ = ClientMode::kSingle;
  const absl::Status validated = ValidateServerOptions(options);
  if (!validated.ok()) {
    spdlog::error("configuration error: {}", validated.message());
    return 1;
  }
  auto cpu_ids = ResolveWorkerCpuIds(options);
  if (!cpu_ids.ok()) {
    spdlog::error("CPU placement failed: {}", cpu_ids.status().message());
    return 1;
  }
  if (options.object_store_.restore_local ||
      options.object_store_.restore_and_publish) {
    if (options.storage_backend_ != "uring") {
      spdlog::error("object restore requires the io_uring storage backend");
      return 1;
    }
    auto status = object_store::RestoreDatabase(
        options.object_store_, options.data_files_, options.shard_count_);
    if (!status.ok())
      spdlog::error("object restore failed: {}", status.message());
    return status.ok() ? 0 : 1;
  }
  const auto backends = bycorf::ConfigureIoBackends(
      {.dpdk_network = options.network_backend_ == "dpdk",
       .spdk_storage = options.storage_backend_ == "spdk"});
  if (!backends.ok()) {
    spdlog::error("I/O backend configuration failed: {}", backends.message());
    return 1;
  }
  // Freeze before metadata probes or DMA buffers, which can precede workers.
  bycorf::FreezeIoBackends();
  spdlog::info("I/O backends: network={} storage={} rings=one-per-worker",
               options.network_backend_, options.storage_backend_);
  // Meta management delegates population lifecycle to NodeControl and
  // disables standalone replication control and export.
  options.replication_options_.meta_managed_ = options.meta_managed_;
  auto allowed_max_clients = MaxClientsAllowedByFileLimit(options.max_clients_);
  if (!allowed_max_clients.ok()) {
    spdlog::error("maxclients file-descriptor setup failed: {}",
                  allowed_max_clients.status().message());
    return 1;
  }
  if (*allowed_max_clients == 0) {
    spdlog::error(
        "RLIMIT_NOFILE cannot preserve the {} file descriptors reserved "
        "outside maxclients",
        kMaxClientsFileDescriptorReserve);
    return 1;
  }
  if (*allowed_max_clients < options.max_clients_) {
    spdlog::warn(
        "reducing maxclients from {} to {} to preserve {} file descriptors "
        "under RLIMIT_NOFILE",
        options.max_clients_, *allowed_max_clients,
        kMaxClientsFileDescriptorReserve);
    options.max_clients_ = *allowed_max_clients;
  }
  if (options.load_rdb_replace_) {
    // Never erase storage for a missing, corrupt, or unsupported source.
    // ImportRdb validates again immediately before application so a source
    // changed during startup cannot silently produce a partial dataset.
    auto reader = rdb::FileReader::Open(options.load_rdb_file_);
    if (!reader.ok()) {
      spdlog::error("RDB replacement preflight failed: {}",
                    reader.status().message());
      return 1;
    }
    std::uint64_t entries = 0;
    std::uint64_t skipped = 0;
    while (true) {
      auto entry = reader->NextStreaming();
      if (!entry.ok()) {
        spdlog::error("RDB replacement preflight failed: {}",
                      entry.status().message());
        return 1;
      }
      if (!entry->has_value()) break;
      auto drained = reader->DrainCollection();
      if (!drained.ok()) {
        spdlog::error("RDB replacement preflight failed: {}",
                      drained.message());
        return 1;
      }
      if ((**entry).kind_ == rdb::FileEntryKind::kValue) {
        ++entries;
      } else {
        ++skipped;
      }
    }
    struct stat rdb_info{};
    if (::stat(options.load_rdb_file_.c_str(), &rdb_info) != 0) {
      spdlog::error("cannot identify replacement RDB '{}': {}",
                    options.load_rdb_file_, std::strerror(errno));
      return 1;
    }
    std::vector<struct stat> storage_identities;
    storage_identities.reserve(options.data_files_.size());
    for (std::size_t i = 0; i < options.data_files_.size(); ++i) {
      const std::string& path = options.data_files_[i];
      if (bycorf::IsSpdkStoragePath(path)) {
        if (std::find(options.data_files_.begin(),
                      options.data_files_.begin() + i,
                      path) != options.data_files_.begin() + i) {
          spdlog::error(
              "duplicate storage path configured for replacement: '{}'", path);
          return 1;
        }
        continue;
      }
      struct stat info{};
      if (::stat(path.c_str(), &info) != 0) {
        spdlog::error("cannot identify replacement storage path '{}': {}", path,
                      std::strerror(errno));
        return 1;
      }
      if (info.st_dev == rdb_info.st_dev && info.st_ino == rdb_info.st_ino) {
        spdlog::error(
            "replacement RDB and data-file resolve to the same file: '{}'",
            path);
        return 1;
      }
      const auto duplicate = std::find_if(
          storage_identities.begin(), storage_identities.end(),
          [&info](const struct stat& prior) {
            if (S_ISBLK(info.st_mode) && S_ISBLK(prior.st_mode)) {
              return info.st_rdev == prior.st_rdev;
            }
            return info.st_dev == prior.st_dev && info.st_ino == prior.st_ino;
          });
      if (duplicate != storage_identities.end()) {
        spdlog::error(
            "duplicate storage target configured for replacement: '{}'", path);
        return 1;
      }
      storage_identities.push_back(info);
    }
    spdlog::info(
        "validated replacement RDB '{}' version={} entries={} "
        "unsupported-skipped={}",
        options.load_rdb_file_, reader->version(), entries, skipped);
  }
  const std::string bind_display = absl::StrJoin(options.bind_addresses_, ",");
  std::string advertised_bind = options.bind_addresses_.front();
  if (advertised_bind == "*") advertised_bind = "0.0.0.0";
  const std::uint16_t advertised_port =
      options.port_ != 0 ? options.port_ : options.tls_port_;

  std::shared_ptr<bycorf::TlsContext> tls_server_context;
  if (options.tls_port_ != 0) {
    bycorf::TlsClientAuth client_auth = bycorf::TlsClientAuth::kNo;
    if (options.tls_auth_clients_ == "optional") {
      client_auth = bycorf::TlsClientAuth::kOptional;
    } else if (options.tls_auth_clients_ == "yes") {
      client_auth = bycorf::TlsClientAuth::kRequired;
    }
    auto created = bycorf::TlsContext::CreateServer(bycorf::TlsServerOptions{
        .cert_file_ = options.tls_cert_file_,
        .key_file_ = options.tls_key_file_,
        .ca_cert_file_ = options.tls_ca_cert_file_,
        .client_auth_ = client_auth,
    });
    if (!created.ok()) {
      spdlog::error("TLS server setup failed: {}", created.status().message());
      return 1;
    }
    tls_server_context = std::move(*created);
  }

  std::shared_ptr<bycorf::TlsContext> tls_client_context;
  if (options.tls_replication_) {
    auto created = bycorf::TlsContext::CreateClient(bycorf::TlsClientOptions{
        .ca_cert_file_ = options.tls_ca_cert_file_,
        .cert_file_ = options.tls_cert_file_,
        .key_file_ = options.tls_key_file_,
    });
    if (!created.ok()) {
      spdlog::error("TLS replication setup failed: {}",
                    created.status().message());
      return 1;
    }
    tls_client_context = std::move(*created);
  }
  spdlog::info(
      "mimalloc recovery_purge_delay={} online_purge_delay={} "
      "arena_eager_commit={} allow_thp={}",
      mi_option_get(mi_option_purge_delay), options.mimalloc_purge_delay_ms_,
      mi_option_get(mi_option_arena_eager_commit),
      mi_option_get(mi_option_allow_thp));
  spdlog::info(
      "lavik version={} listening on {}:{} tls_port={} metrics_port={} "
      "shards={} "
      "maxclients={} maxclients_fd_reserve={} "
      "pin_workers={} "
      "idle_timeout_ms={} "
      "busy_poll_us={} foreground_budget_us={} background_budget_us={} "
      "background_warrant_percent={} "
      "spdk_max_completions_per_poll={} spdk_foreground_pre_poll_us={} "
      "registered_buffer_bytes={} per worker "
      "storage_write_buffers={} archive_flush_lanes={} "
      "storage_read_buffer_bytes={} "
      "record_crc={} "
      "replication_publish_queue_bytes={} per worker max_memory={} "
      "maxmemory_clients={} resp_buffer_cache_limit={} "
      "client_query_buffer_limit={} "
      "flush_max_ms={} "
      "flush_size_bytes={} "
      "defrag_max_active_per_device={} defrag_sleep_ms={} "
      "defrag_record_sleep_us={} defrag_paused={} shutdown_checkpoint={} "
      "replication_backlog_backpressure={}",
      kVersion, bind_display, options.port_, options.tls_port_,
      options.metrics_port_, options.shard_count_, options.max_clients_,
      kMaxClientsFileDescriptorReserve, options.pin_workers_,
      options.idle_timeout_ms_, options.busy_poll_us_,
      options.foreground_budget_us_, options.background_budget_us_,
      options.background_warrant_percent_,
      options.spdk_max_completions_per_poll_,
      options.spdk_foreground_pre_poll_us_, options.registered_buffer_bytes_,
      options.storage_write_buffer_count_, options.archive_flush_lanes_,
      options.storage_read_buffer_bytes_, options.record_crc_,
      options.replication_publish_queue_bytes_, options.max_memory_bytes_,
      FormatClientBufferLimit(options.maxmemory_clients_),
      FormatClientBufferLimit(options.resp_buffer_cache_limit_),
      options.client_query_buffer_limit_bytes_, options.flush_max_ms_,
      options.flush_size_bytes_, options.defrag_max_active_per_device_,
      options.defrag_sleep_ms_, options.defrag_record_sleep_us_,
      options.defrag_paused_, options.shutdown_checkpoint_,
      options.replication_options_.backlog_backpressure_);

  const absl::Status memory_status =
      InitMemoryLimit(options.max_memory_bytes_, options.shard_count_,
                      options.maxmemory_clients_);
  if (!memory_status.ok()) {
    spdlog::error("memory limit setup failed: {}", memory_status.message());
    return 1;
  }
  const MemoryStats initial_memory = GetMemoryStats();
  spdlog::info("memory limit={} ({}) initial_used={} initial_rss={}",
               initial_memory.max_bytes_,
               HumanReadableMemory(initial_memory.max_bytes_),
               initial_memory.used_bytes_, initial_memory.rss_bytes_);

  const auto signal_status = InstallShutdownSignalHandler();
  if (!signal_status.ok()) [[unlikely]] {
    spdlog::error("signal setup failed: {}", signal_status.message());
    return 1;
  }

  std::optional<object_store::DatabaseArchive> archive;
  storage::StorageEngineOptions storage_options;
  if (options.object_store_.provider != object_store::ArchiveProvider::kOff) {
    auto client = object_store::ArchiveClient::Open(options.object_store_);
    if (!client.ok() || options.storage_backend_ != "uring") {
      spdlog::error(
          "object archive requires the io_uring storage backend and a valid "
          "endpoint: "
          "{}",
          client.status().message());
      CleanupShutdownSignalHandler();
      return 1;
    }
    archive.emplace(*std::move(client));
    archive->Attach(storage_options);
  }
  cluster::control::ServiceDeclaration service_declaration;
  auto service_capabilities = cluster::SupportedClientServiceCapabilities();
  if (options.meta_managed_) {
    cluster::DataBootstrapOptions bootstrap{
        .seeds = options.meta_seeds_,
        .node_id = options.node_id_,
        .capabilities = service_capabilities,
        .tls = std::nullopt,
        .cancel_fd = g_signal_event_fd};
    if (options.tls_replication_) {
      bootstrap.tls =
          net::SyncTlsOptions{.ca_file_ = options.tls_ca_cert_file_,
                              .certificate_file_ = options.tls_cert_file_,
                              .private_key_file_ = options.tls_key_file_,
                              .server_name_ = {}};
    }
    auto mode = cluster::BootstrapClientService(bootstrap);
    if (!mode.ok()) {
      spdlog::error("Meta bootstrap ended: {}", mode.status().message());
      CleanupShutdownSignalHandler();
      return absl::IsCancelled(mode.status()) ? 0 : 1;
    }
    service_declaration = *mode;
    options.client_mode_ = *mode->client_mode;
    spdlog::info("Meta committed client mode: {}",
                 ClientModeName(options.client_mode_));
  }
  cluster::SetClientMode(options.client_mode_);
  options.replication_options_.client_mode_ = options.client_mode_;
  storage_options.database_count_ = options.client_mode_ == ClientMode::kCluster
                                        ? 1
                                        : storage::kLogicalDatabaseCount;
  storage_options.data_files_ = options.data_files_;
  storage_options.reset_data_files_ = options.load_rdb_replace_;
  storage_options.record_crc_ = options.record_crc_;
  storage_options.shutdown_checkpoint_ = options.shutdown_checkpoint_;
  storage_options.flush_max_ms_ = options.flush_max_ms_;
  storage_options.archive_flush_lanes_ = options.archive_flush_lanes_;
  storage_options.flush_size_bytes_ = options.flush_size_bytes_;
  storage_options.replication_publish_queue_bytes_ =
      options.replication_publish_queue_bytes_;
  storage_options.replication_backlog_backpressure_ =
      options.replication_options_.backlog_backpressure_;
  // A node configured with an upstream must not create local
  // expiration mutation sequences. It still hides expired values by their
  // absolute deadline and applies the primary's replicated tombstone.
  storage_options.expiration_authority_ = !options.meta_managed_ &&
                                          !options.replicaof_.has_value() &&
                                          !options.redis_replicaof_.has_value();
  storage_options.tomb_raider_interval_ms_ = options.tomb_raider_interval_ms_;
  storage_options.tomb_raider_sleep_ms_ = options.tomb_raider_sleep_ms_;
  storage_options.defrag_max_active_per_device_ =
      options.defrag_max_active_per_device_;
  storage_options.defrag_sleep_ms_ = options.defrag_sleep_ms_;
  storage_options.defrag_record_sleep_us_ = options.defrag_record_sleep_us_;
  storage_options.defrag_paused_ = options.defrag_paused_;
  storage_options.buffers_.registered_bytes_ = options.registered_buffer_bytes_;
  storage_options.buffers_.storage_write_buffer_count_ =
      options.storage_write_buffer_count_;
  storage_options.buffers_.read_slot_bytes_ =
      options.storage_read_buffer_bytes_;
  RecoveryMemoryBudget recovery_memory;
  storage::StorageEngine storage(std::move(storage_options));
  absl::Status storage_status =
      archive
          ? archive->Prepare(storage, options.shard_count_, options.data_files_,
                             options.object_store_, options.load_rdb_replace_)
          : storage.Prepare(options.shard_count_);
  if (!storage_status.ok()) [[unlikely]] {
    spdlog::error("storage prepare failed: {}", storage_status.message());
    CleanupShutdownSignalHandler();
    return 1;
  }
  service_capabilities.installed_mode = options.client_mode_;
  service_capabilities.database_count = storage.database_count();
  options.replication_options_.listen_port_ = options.port_;
  if (options.tls_replication_ && options.tls_port_ != 0) {
    options.replication_options_.listen_port_ = options.tls_port_;
  }
  options.replication_options_.use_tls_ = options.tls_replication_;
  // Meta control reuses this exact client identity when mTLS is enabled, so
  // retain a shared owner while also passing it to replication.
  options.replication_options_.tls_context_ = tls_client_context;
  options.replication_options_.masteruser_ = options.masteruser_;
  options.replication_options_.masterauth_ = options.masterauth_;
  options.replication_options_.publish_queue_bytes_per_worker_ =
      options.replication_publish_queue_bytes_;
  options.replication_options_.redis_psync_ =
      options.redis_replicaof_.has_value();
  if (options.meta_managed_) {
    // The Meta session and native replication protocol must name the same
    // stable data node; boot and history incarnations remain manager-owned.
    options.replication_options_.node_id_override_ = options.node_id_;
  }
  std::optional<ReplicaOfConfig> replication_upstream =
      options.redis_replicaof_.has_value() ? std::move(options.redis_replicaof_)
                                           : std::move(options.replicaof_);
  ReplicationManager replication(&storage,
                                 std::move(options.replication_options_),
                                 std::move(replication_upstream));
  InitStorage(&storage, &replication);
  InitRdbBackup(
      &storage,
      absl::StrCat(options.rdb_dir_, options.rdb_dir_.ends_with('/') ? "" : "/",
                   options.dbfilename_),
      std::move(options.rdb_save_rules_));
  InitWorkerMetrics(options.shard_count_);
  InitLatencyDiagnostics(options.shard_count_, &options.logging_);
  InitSlowLog(options.shard_count_, options.slowlog_log_slower_than_us_,
              options.slowlog_max_len_);
  SetLuaScriptBusyThresholdMs(options.lua_time_limit_ms_);
  SetServerInfo(std::move(advertised_bind), advertised_port,
                options.shard_count_, options.config_file_);
  tx::TxRuntime::Create(options.shard_count_);

  // Meta control: install the process-wide runtime before any
  // listener accepts a client. It starts without serving topology and stays
  // fail-closed until Meta supplies an authenticated complete state. Storage
  // also starts unready, so non-whitelisted commands answer LOADING until
  // recovery completes.
  std::unique_ptr<cluster::MetaControlClientService> meta_control_client;
  if (options.meta_managed_) {
    std::unique_ptr<cluster::NodeControlActions> control_actions =
        cluster::CreateReplicationNodeControlActions(replication,
                                                     options.tls_replication_);
    auto runtime = std::make_unique<cluster::ClusterRuntime>(
        std::move(control_actions), &RetireClientConnections);
    // Announce-address defaults: an explicit announce ip wins; otherwise the
    // first non-wildcard bind address; a wildcard bind stays empty so
    // discovery self entries keep the "use the startup node" convention.
    runtime->announce_ip_ = options.announce_ip_;
    if (runtime->announce_ip_.empty()) {
      const std::string& first_bind = options.bind_addresses_.front();
      const bool wildcard =
          first_bind == "*" || first_bind == "0.0.0.0" || first_bind == "::";
      if (!wildcard) runtime->announce_ip_ = first_bind;
    }
    runtime->announce_port_ =
        options.announce_port_ != 0 ? options.announce_port_ : options.port_;
    runtime->announce_tls_port_ = options.announce_tls_port_ != 0
                                      ? options.announce_tls_port_
                                      : options.tls_port_;
    cluster::InstallClusterRuntime(std::move(runtime));
    cluster::GetClusterRuntime()->control_worker_id_ = options.shard_count_;
    auto created = cluster::MetaControlClientService::Create(
        cluster::MetaControlClientOptions{
            .seeds_ = options.meta_seeds_,
            .node_id_ = options.node_id_,
            .request_worker_count_ = options.shard_count_,
            .control_worker_id_ = options.shard_count_,
            .tls_context_ =
                options.tls_replication_ ? tls_client_context : nullptr,
            .service_ = service_declaration,
            .capabilities_ = service_capabilities,
            .incompatible_service_ = [] { ShutdownSignalHandler(0); },
        },
        cluster::GetClusterRuntime()->node_control_installer_,
        cluster::GetClusterRuntime()->topology_cache_, replication);
    if (!created.ok()) {
      spdlog::error("Meta control client setup failed: {}",
                    created.status().message());
      cluster::InstallClusterRuntime(nullptr);
      CleanupShutdownSignalHandler();
      return 1;
    }
    meta_control_client = std::move(*created);
  }

  bycorf::ServerOptions runtime_options;
  runtime_options.bind_addresses_ = options.bind_addresses_;
  // A service-free worker still spins in DPDK poll mode. Only Meta-managed
  // nodes need the additional control worker.
  runtime_options.thread_count_ = options.shard_count_ + options.meta_managed_;
  runtime_options.pin_workers_ = options.pin_workers_;
  runtime_options.cpu_ids_ = std::move(*cpu_ids);
  spdlog::info(
      "runtime workers={} data_shards={} control_worker={} cpus={}",
      runtime_options.thread_count_, options.shard_count_,
      options.meta_managed_ ? std::to_string(options.shard_count_) : "none",
      absl::StrJoin(runtime_options.cpu_ids_, ","));
  runtime_options.idle_timeout_ms_ = options.idle_timeout_ms_;
  runtime_options.recv_buffer_count_ = options.recv_buffer_count_;
  runtime_options.busy_poll_us_ = options.busy_poll_us_;
  runtime_options.foreground_budget_us_ = options.foreground_budget_us_;
  runtime_options.background_budget_us_ = options.background_budget_us_;
  runtime_options.background_warrant_percent_ =
      options.background_warrant_percent_;
  runtime_options.spdk_max_completions_per_poll_ =
      options.spdk_max_completions_per_poll_;
  runtime_options.spdk_foreground_pre_poll_us_ =
      options.spdk_foreground_pre_poll_us_;

  RedisService redis(options.port_, &storage, &replication, &recovery_memory,
                     options.mimalloc_purge_delay_ms_, options.requirepass_,
                     std::move(options.load_rdb_file_), options.max_clients_,
                     options.client_query_buffer_limit_bytes_,
                     options.resp_buffer_cache_limit_);
  InitClientLimit(&redis);
  if (tls_server_context != nullptr) {
    redis.AddTlsEndpoint(options.tls_port_, std::move(tls_server_context));
  }
  std::unique_ptr<Service> metrics;
  Server server;
  std::vector<unsigned> data_workers;
  for (unsigned id = 0; id < options.shard_count_; ++id)
    data_workers.push_back(id);
  redis.SetWorkers(data_workers);
  redis.BindServer(&server);
  server.AddService(&redis);
  if (meta_control_client != nullptr) {
    meta_control_client->SetWorkers({options.shard_count_});
    server.AddService(meta_control_client.get());
  }
  if (options.metrics_port_ != 0) {
    metrics = CreateMetricsService(
        options.metrics_port_, &storage, [&redis] { return redis.ready(); },
        &replication);
    // Scraping includes shard fan-out and response rendering. Keep that work
    // with the data services so it cannot occupy the Meta control worker.
    metrics->SetWorkers(data_workers);
    server.AddService(metrics.get());
  }
  auto start_status = server.Start(runtime_options);
  if (!start_status.ok()) [[unlikely]] {
    spdlog::error("server start failed: {}", start_status.message());
    cluster::InstallClusterRuntime(nullptr);
    CleanupShutdownSignalHandler();
    return 1;
  }

  const WaitResult wait_result = WaitForSignalOrServerStop(server);
  int shutdown_exit_code = 0;
  bool fast_process_exit = false;
  bool storage_flushed = false;
  if (wait_result == WaitResult::kSignal) {
    const int signal = static_cast<int>(g_last_shutdown_signal);
    spdlog::info("shutdown requested by signal {}",
                 (signal == 0 ? "unknown" : std::to_string(signal)));

    redis.StopAcceptingRequests();
    StopAutomaticRdbBackups();
    server.StopAccepting();
    // A native or Redis downstream can pin a full backlog and suspend an
    // already-admitted publisher. Close replication transports before either
    // the Meta-control join or request drain; worker-zero cleanup and history
    // retirement remain deferred until accepted control/client work is done.
    replication.RequestShutdown();
    redis.WaitForRequestsDrained();
    absl::Status control_quiesce = absl::OkStatus();
    if (meta_control_client != nullptr) {
      // The shutdown checkpoint must describe a state after all accepted Meta
      // directives and the final fail-closed transition. Stop() only starts
      // that worker-affine drain; join it while the Runtime can still service
      // socket cancellation and replication/storage completions.
      control_quiesce = meta_control_client->WaitUntilQuiesced();
      if (!control_quiesce.ok()) {
        spdlog::error(
            "Meta control shutdown cleanup failed; normal storage checkpoint "
            "is unsafe: {}",
            control_quiesce.message());
        shutdown_exit_code = 1;
      } else {
        spdlog::info("Meta control client quiesced before storage flush");
      }
    }
    absl::Status replication_quiesce = redis.WaitForReplicationQuiesced();
    if (!replication_quiesce.ok()) {
      spdlog::error(
          "replication target shutdown cleanup failed; normal storage "
          "checkpoint is unsafe: {}",
          replication_quiesce.message());
      shutdown_exit_code = 1;
    } else {
      spdlog::info("replication targets quiesced before storage flush");
    }
    WaitForRdbBackupDrained();
    if (!control_quiesce.ok() || !replication_quiesce.ok()) {
      // Replication cleanup may still own a candidate root or native flow.
      // Do not bless that uncertain state with a clean-shutdown checkpoint.
      spdlog::error(
          "skipping normal storage flush after uncertain control or "
          "replication cleanup");
    } else {
      spdlog::info("all active requests drained; flushing storage buffers");
      absl::Status flush_status = storage.FlushForShutdown();
      if (!flush_status.ok()) {
        spdlog::error("shutdown storage flush failed: {}",
                      flush_status.message());
        shutdown_exit_code = 1;
      } else {
        storage_flushed = true;
        spdlog::info("all storage buffers durably flushed");
        fast_process_exit = storage.AbandonWorkerStateForProcessExit();
        if (fast_process_exit) {
          spdlog::info(
              "durable shutdown checkpoint permits OS-reclaimed worker "
              "state");
        }
      }
    }
    server.RequestStop();
  }
  server.WaitUntilStopped();
  StopLatencyDiagnostics();
  InitClientLimit(nullptr);
  int exit_code = redis.startup_failed() ||
                          redis.runtime_failure_cleanup_failed() ||
                          shutdown_exit_code != 0
                      ? 1
                      : server.exit_code();
  if (archive && storage_flushed && exit_code == 0 &&
      !storage.RuntimeFailureLatched()) {
    auto status = archive->FinishCleanShutdown(options.data_files_);
    if (!status.ok()) {
      spdlog::error("archive clean shutdown failed: {}", status.message());
      exit_code = 1;
    }
  }
  cluster::InstallClusterRuntime(nullptr);
  CleanupShutdownSignalHandler();
  if (fast_process_exit) {
    // All worker IO backends and coroutine frames are already quiescent. A
    // normal return would only run process-lifetime destructors after the
    // deliberately abandoned stores, so flush the synchronous logger and make
    // the process-only contract explicit. ASan builds never arm this branch.
    if (auto logger = spdlog::default_logger(); logger != nullptr) {
      logger->flush();
    }
    std::_Exit(exit_code);
  }
  return exit_code;
}

}  // namespace lavik
