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

#include "lavik/db.h"

#include <fcntl.h>
#include <mimalloc.h>
#include <poll.h>
#include <sys/file.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <charconv>
#include <chrono>
#include <exception>
#include <future>
#include <mutex>
#include <optional>
#include <string_view>
#include <utility>

#include "../redis/data_worker_startup.h"
#include "bycorf/io/backend_options.h"
#include "bycorf/net/server.h"
#include "lavik/cluster/runtime.h"
#include "lavik/command.h"
#include "lavik/command_table.h"
#include "lavik/memory.h"
#include "lavik/metrics.h"
#include "lavik/session.h"
#include "lavik/storage/format.h"
#include "lavik/tx/tx_shard.h"

namespace lavik {
namespace {
using bycorf::Task;
using namespace std::chrono_literals;

absl::Status BadReply() {
  return absl::InternalError("malformed embedded command reply");
}

// Dispatch builds RESP2 replies. Decode the supported commands' scalar and
// array results while the owning worker still holds the connection buffers.
absl::StatusOr<DBReply> Decode(std::string_view& bytes) {
  const auto end = bytes.find("\r\n");
  if (end == bytes.npos || end == 0) return BadReply();
  const char kind = bytes.front();
  const auto field = bytes.substr(1, end - 1);
  bytes.remove_prefix(end + 2);
  if (kind == '+') return DBReply{DBReply::SimpleString{std::string(field)}};
  if (kind == '-') return DBReply{DBReply::Error{std::string(field)}};
  std::int64_t n;
  const auto [ptr, ec] =
      std::from_chars(field.data(), field.data() + field.size(), n);
  if (ec != std::errc{} || ptr != field.data() + field.size())
    return BadReply();
  if (kind == ':') return DBReply{n};
  if (kind != '$' && kind != '*') return BadReply();
  if (n == -1) return DBReply{};
  if (n < 0 || static_cast<std::uint64_t>(n) > bytes.size()) return BadReply();
  if (kind == '$') {
    if (!bytes.substr(n).starts_with("\r\n")) return BadReply();
    DBReply reply{std::string(bytes.substr(0, n))};
    bytes.remove_prefix(n + 2);
    return reply;
  }
  DBReply::Array values;
  values.reserve(n);
  for (std::int64_t i = 0; i < n; ++i) {
    auto child = Decode(bytes);
    if (!child.ok()) return child.status();
    values.push_back(*std::move(child));
  }
  return DBReply{std::move(values)};
}

// Each invocation owns a fresh connection context. Commands that retain
// session state or wait for future requests cannot use this lifecycle.
bool SupportsEmbeddedCommand(const CommandRequest& request) {
  switch (request.kind_) {
    case CommandKind::kPing:
    case CommandKind::kEcho:
    case CommandKind::kKeys:
    case CommandKind::kScan:
    case CommandKind::kRandomKey:
    case CommandKind::kDbSize:
    case CommandKind::kFlushDb:
      return true;
    case CommandKind::kWatch:
      return false;
    default:
      return request.spec_ && request.spec_->first_key_ != 0 &&
             !(request.spec_->flags_ & kCmdMayBlock);
  }
}

Task<absl::Status> RunCommand(
    std::vector<std::string> args, std::uint8_t db_id,
    std::shared_ptr<std::promise<absl::StatusOr<DBReply>>> done) {
  // The command outcome belongs to the application. The detached task
  // completes successfully once it has delivered that outcome.
  auto finish = [&](absl::StatusOr<DBReply> result) {
    done->set_value(std::move(result));
    return absl::OkStatus();
  };
  try {
    auto request = BuildCommandRequest(
        RespCommand{CommandArgsHandle(args.begin(), args.end())}, db_id);
    if (!request.ok()) co_return finish(request.status());
    if (request->kind_ == CommandKind::kSelect)
      co_return finish(absl::UnimplementedError(
          "pass the database index to Execute instead of SELECT"));
    if (!SupportsEmbeddedCommand(*request))
      co_return finish(
          absl::UnimplementedError("command unavailable in embedded mode"));
    ConnectionContext connection;
    connection.selected_db_ = db_id;
    auto reply = co_await DispatchCommand(connection, *request);
    if (reply.disk_value_.valid()) {
      const auto value = reply.disk_value_.value_bytes();
      co_return finish(DBReply{std::string(
          reinterpret_cast<const char*>(value.data()), value.size())});
    }
    std::string joined;
    std::string_view bytes = reply.encoded_;
    if (reply.continuation_) {
      joined.assign(bytes);
      for (const auto& part : reply.continuation_->fragments_) joined += part;
      while (reply.continuation_->source_) {
        auto part = co_await reply.continuation_->source_();
        if (!part.ok()) co_return finish(part.status());
        if (part->empty()) break;
        joined += *part;
      }
      bytes = joined;
    }
    auto result = Decode(bytes);
    if (result.ok() && !bytes.empty()) co_return finish(BadReply());
    co_return finish(std::move(result));
  } catch (const std::bad_alloc&) {
    co_return finish(
        absl::ResourceExhaustedError("allocating embedded command or reply"));
  } catch (const std::length_error& e) {
    co_return finish(absl::InvalidArgumentError(e.what()));
  }
}

bool WorkersExited(const bycorf::Server& server) {
  pollfd fd{server.completion_fd(), POLLIN, 0};
  return poll(&fd, 1, 0) > 0;
}

template <class T>
T Await(const bycorf::Server& server, std::future<T>& result) {
  // A failed backend may stop a worker before it runs an accepted callback.
  while (result.wait_for(100ms) != std::future_status::ready) {
    if (WorkersExited(server))
      return T(absl::UnavailableError("data workers stopped"));
  }
  try {
    return result.get();
  } catch (const std::future_error&) {
    return T(absl::UnavailableError("data worker cancelled the request"));
  }
}

template <class T, class Fn>
T Submit(const bycorf::Server& server, bycorf::ForeignExecutor executor,
         Fn fn) try {
  auto done = std::make_shared<std::promise<T>>();
  auto future = done->get_future();
  bool accepted = executor.Notify(
      [done = std::move(done), fn = std::move(fn)]() mutable noexcept {
        try {
          bycorf::ThisWorker().self_->Spawn(fn(done));
        } catch (const std::bad_alloc&) {
          // Spawn can fail after taking ownership of the frame. Keep the
          // producer alive here so the application thread still wakes.
          done->set_value(
              T(absl::Status(absl::StatusCode::kResourceExhausted, "")));
        }
      });
  if (!accepted)
    return T(absl::UnavailableError("data worker rejected submission"));
  return Await(server, future);
} catch (const std::bad_alloc&) {
  return T(absl::ResourceExhaustedError("allocating command submission"));
}

class EmbeddedService final : public bycorf::Service {
 public:
  EmbeddedService(storage::StorageEngine& engine, ReplicationManager& manager,
                  RecoveryMemoryBudget& memory)
      : storage(engine),
        replication(manager),
        startup(engine, manager, memory, mi_option_get(mi_option_purge_delay),
                {}) {}
  void Prepare(unsigned n) override {
    ready.resize(n);
    executors.resize(n);
  }
  Task<absl::Status> Run(bycorf::Worker& worker,
                         bycorf::ServiceContext ctx) override {
    auto status = co_await startup.Recover(worker, server);
    if (status.ok()) {
      replication.StorageReady(worker);
      executors[worker.id()] = ctx.control_executor_;
    }
    ready[worker.id()].set_value(status);
    co_return status;
  }
  void Stop() noexcept override {}
  void FinalizeWorker(bycorf::Worker& worker) noexcept override {
    storage.FinalizeWorker(worker);
  }
  storage::StorageEngine& storage;
  ReplicationManager& replication;
  DataWorkerStartup startup;
  std::vector<std::promise<absl::Status>> ready;
  std::vector<bycorf::ForeignExecutor> executors;
  bycorf::Server server;
};

struct Host {
  explicit Host(storage::StorageEngineOptions options)
      : storage(std::move(options)) {}
  ~Host() {
    if (service) {
      service->server.RequestStop();
      service->server.WaitUntilStopped();
    }
    if (bound) {
      InitStorage(nullptr, nullptr);
      tx::TxRuntime::Destroy();
      ReleaseWorkerMetrics();
    }
    for (int fd : locked_files) close(fd);
  }

  absl::Status Start(const DBOptions& options) {
    const unsigned workers = options.workers;
    // Hold advisory locks through worker teardown. Other tools that access
    // raw storage must still be taken offline by the application.
    locked_files.reserve(options.data_files.size());
    for (const auto& path : options.data_files) {
      if (path.find('\0') != std::string::npos)
        return absl::InvalidArgumentError("NUL in data file path");
      const int fd = open(path.c_str(), O_RDWR | O_CLOEXEC);
      if (fd < 0) return absl::ErrnoToStatus(errno, path);
      locked_files.push_back(fd);
      if (flock(fd, LOCK_EX | LOCK_NB) != 0)
        return absl::ErrnoToStatus(errno, path);
    }
    auto status = bycorf::ConfigureIoBackends({});
    if (!status.ok()) return status;
    status = InitMemoryLimit(0, workers);
    if (!status.ok()) return status;
    status = storage.Prepare(workers);
    if (!status.ok()) return status;
    replication.emplace(&storage, ReplicationOptions{}, std::nullopt);
    cluster::SetClientMode(ClientMode::kSingle);
    tx::TxRuntime::Create(workers);
    bound = true;
    InitStorage(&storage, &*replication);
    InitWorkerMetrics(workers);
    service.emplace(storage, *replication, memory);
    auto& server = service->server;
    server.AddService(&*service);
    status = server.Start({.thread_count_ = workers,
                           .pin_workers_ = false,
                           .recv_buffer_count_ = 0});
    if (!status.ok()) return status;
    for (auto& ready : service->ready) {
      auto future = ready.get_future();
      status = Await(server, future);
      if (!status.ok()) return status;
    }
    return absl::OkStatus();
  }

  Task<absl::Status> Quiesce(std::shared_ptr<std::promise<absl::Status>> done) {
    try {
      done->set_value(co_await replication->QuiesceForShutdown());
    } catch (const std::exception& e) {
      done->set_value(absl::InternalError(e.what()));
    }
    co_return absl::OkStatus();
  }

  absl::Status Drain() {
    storage.BeginShutdown();
    replication->RequestShutdown();
    auto status = Submit<absl::Status>(
        service->server, service->executors[0],
        [this](auto done) { return Quiesce(std::move(done)); });
    if (status.ok()) status = storage.FlushForShutdown();
    return status;
  }
  std::vector<int> locked_files;
  RecoveryMemoryBudget memory;
  storage::StorageEngine storage;
  std::optional<ReplicationManager> replication;
  std::optional<EmbeddedService> service;
  bool bound = false;
};
}  // namespace

struct DB::Impl {
  // Only the owning application thread and Close touch this mutex. Keep
  // adjacent callers' lock words on separate cache lines.
  struct alignas(64) Caller {
    std::mutex gate;
  };

  // A thread can outlive a DB and its address can be reused after reopening.
  // Compare an instance ID on the hot path without touching a shared refcount.
  inline static std::atomic<std::uint64_t> next_id{0};
  const std::uint64_t id = next_id.fetch_add(1, std::memory_order_relaxed);
  std::atomic<bool> closing{false};
  std::mutex lifecycle;
  std::vector<std::weak_ptr<Caller>> callers;

  Caller* CurrentCaller() {
    struct Registration {
      std::uint64_t id;
      std::shared_ptr<Caller> caller;
    };
    thread_local Registration local{};
    if (local.caller && local.id == id) return local.caller.get();

    std::lock_guard lock(lifecycle);
    if (closing.load()) return nullptr;
    auto caller = std::make_shared<Caller>();
    std::erase_if(callers, [](const auto& slot) { return slot.expired(); });
    callers.emplace_back(caller);
    local = {id, std::move(caller)};
    return local.caller.get();
  }
  std::optional<DataRuntimeLease> lease;
  std::unique_ptr<Host> host;
  absl::Status closed_status;
};

DB::DB() : impl_(std::make_unique<Impl>()) {}
DB::~DB() { (void)Close(); }

absl::StatusOr<std::unique_ptr<DB>> DB::Open(DBOptions options) try {
  if (bycorf::ThisWorker().self_)
    return absl::FailedPreconditionError("Open requires an application thread");
  if (options.data_files.empty() || options.workers == 0)
    return absl::InvalidArgumentError(
        "provide data files and at least one worker");
  auto db = std::unique_ptr<DB>(new DB);
  if (!db->impl_->lease.emplace().acquired())
    return absl::FailedPreconditionError("a Lavik database is already open");
  storage::StorageEngineOptions storage_options;
  storage_options.data_files_ = options.data_files;
  auto host = std::make_unique<Host>(std::move(storage_options));
  auto status = host->Start(options);
  if (!status.ok()) return status;
  db->impl_->host = std::move(host);
  return db;
} catch (const std::bad_alloc&) {
  return absl::ResourceExhaustedError("allocating embedded runtime");
} catch (const std::exception& e) {
  return absl::InternalError(e.what());
}

absl::StatusOr<DBReply> DB::Execute(std::vector<std::string> args,
                                    int db_id) try {
  if (bycorf::ThisWorker().self_)
    return absl::FailedPreconditionError(
        "Execute requires an application thread");
  auto* caller = impl_->CurrentCaller();
  if (!caller) return absl::FailedPreconditionError("database closed");
  std::lock_guard lock(caller->gate);
  if (impl_->closing.load())
    return absl::FailedPreconditionError("database closed");
  if (db_id < 0 || db_id >= storage::kLogicalDatabaseCount)
    return absl::InvalidArgumentError("DB index is out of range");
  auto& host = *impl_->host;
  if (host.storage.RuntimeFailureLatched())
    return absl::UnavailableError("storage failed");
  auto& service = *host.service;
  // Start near the first declared key. The shared dispatcher resolves the
  // full key set and coordinates commands that span several workers.
  const auto* spec = args.empty() ? nullptr : FindCommand(args.front());
  const auto owner = spec && spec->first_key_ && spec->first_key_ < args.size()
                         ? host.storage.OwnerForKey(args[spec->first_key_])
                         : 0;
  return Submit<absl::StatusOr<DBReply>>(
      service.server, service.executors[owner],
      [args = std::move(args),
       db_id = static_cast<std::uint8_t>(db_id)](auto done) mutable {
        return RunCommand(std::move(args), db_id, std::move(done));
      });
} catch (const std::bad_alloc&) {
  return absl::ResourceExhaustedError("allocating embedded request");
}

absl::Status DB::Close() {
  if (bycorf::ThisWorker().self_)
    return absl::FailedPreconditionError(
        "Close requires an application thread");
  impl_->closing.store(true);
  std::lock_guard lock(impl_->lifecycle);
  if (impl_->host) {
    // Registration is sealed. Crossing each live caller's gate waits for its
    // admitted request; subsequent requests see closing under that same gate.
    for (const auto& slot : impl_->callers) {
      if (auto caller = slot.lock()) {
        std::lock_guard wait(caller->gate);
      }
    }
    impl_->callers.clear();
    impl_->closed_status = impl_->host->Drain();
    impl_->host.reset();
    impl_->lease.reset();
  }
  return impl_->closed_status;
}
}  // namespace lavik
