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
#include "lavik/fault_injection.h"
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

// Decode before releasing the worker-owned reply buffers.
absl::StatusOr<DBReply> Decode(std::string_view& bytes,
                               std::string* get_output = nullptr) {
  const auto end = bytes.find("\r\n");
  if (end == bytes.npos || end == 0) return BadReply();
  const char kind = bytes.front();
  const auto field = bytes.substr(1, end - 1);
  bytes.remove_prefix(end + 2);
  if (kind == '+') return DBReply{DBReply::SimpleString{std::string(field)}};
  if (kind == '-') return DBReply{DBReply::Error{std::string(field)}};
  if (kind == '_' && field.empty()) return DBReply{};
  if (kind == '#' && (field == "t" || field == "f"))
    return DBReply{field == "t"};
  if (kind == '(') return DBReply{DBReply::BigNumber{std::string(field)}};
  if (kind == ',') {
    double value;
    auto [endptr, error] =
        std::from_chars(field.data(), field.data() + field.size(), value);
    if (endptr != field.data() + field.size()) return BadReply();
    if (error == std::errc::result_out_of_range)
      return DBReply{DBReply::Decimal{std::string(field)}};
    if (error != std::errc{}) return BadReply();
    return DBReply{value};
  }
  std::int64_t n;
  const auto [ptr, ec] =
      std::from_chars(field.data(), field.data() + field.size(), n);
  if (ec != std::errc{} || ptr != field.data() + field.size())
    return BadReply();
  if (kind == ':') return DBReply{n};
  if (kind != '$' && kind != '*' && kind != '%' && kind != '~' && kind != '=')
    return BadReply();
  if (n == -1) return DBReply{};
  if (n < 0 || static_cast<std::uint64_t>(n) > bytes.size()) return BadReply();
  if (kind == '$' || kind == '=') {
    if (!bytes.substr(n).starts_with("\r\n")) return BadReply();
    auto payload = bytes.substr(0, n);
    bytes.remove_prefix(n + 2);
    if (kind == '=') {
      if (payload.size() < 4 || payload[3] != ':') return BadReply();
      return DBReply{DBReply::VerbatimString{std::string(payload.substr(0, 3)),
                                             std::string(payload.substr(4))}};
    }
    if (get_output) {
      if (!bytes.empty()) return BadReply();
      get_output->assign(payload);
      return DBReply{true};
    }
    return DBReply{std::string(payload)};
  }
  if (kind == '%') {
    DBReply::Map map;
    map.entries.reserve(n);
    for (std::int64_t i = 0; i < n; ++i) {
      auto key = Decode(bytes);
      if (!key.ok()) return key.status();
      auto value = Decode(bytes);
      if (!value.ok()) return value.status();
      map.entries.emplace_back(*std::move(key), *std::move(value));
    }
    return DBReply{std::move(map)};
  }
  DBReply::Array values;
  values.reserve(n);
  for (std::int64_t i = 0; i < n; ++i) {
    auto child = Decode(bytes);
    if (!child.ok()) return child.status();
    values.push_back(*std::move(child));
  }
  if (kind == '~') return DBReply{DBReply::Set{std::move(values)}};
  return DBReply{std::move(values)};
}

Task<absl::Status> RunCommand(
    CommandArgsHandle args, std::uint8_t db_id, std::string* get_output,
    std::shared_ptr<std::promise<absl::StatusOr<DBReply>>> done) {
  // The command outcome belongs to the application. The detached task
  // completes successfully once it has delivered that outcome.
  auto finish = [&](absl::StatusOr<DBReply> result) {
    done->set_value(std::move(result));
    return absl::OkStatus();
  };
  try {
    auto request = BuildCommandRequest(RespCommand{std::move(args)}, db_id);
    if (!request.ok()) co_return finish(request.status());
    if (!request->spec_ ||
        (request->spec_->flags_ & (kCmdMayBlock | kCmdRequiresServer)))
      co_return finish(
          absl::UnimplementedError("command unavailable in embedded mode"));
    ConnectionContext connection;
    connection.selected_db_ = db_id;
    connection.SetRespVersion(RespVersion::k3);
    auto reply = co_await DispatchCommand(connection, *request);
    LAVIK_FAULT_INJECT(
        if (LAVIK_FAULT_MATCHES("LAVIK_EMBEDDED_REPLY_OOM",
                                request->args_[0])) throw std::bad_alloc(););
    if (reply.disk_value_.valid()) {
      const auto value = reply.disk_value_.value_bytes();
      const std::string_view bytes(reinterpret_cast<const char*>(value.data()),
                                   value.size());
      if (get_output) {
        get_output->assign(bytes);
        co_return finish(DBReply{true});
      }
      co_return finish(DBReply{std::string(bytes)});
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
    auto result = Decode(bytes, get_output);
    if (result.ok() && !bytes.empty()) co_return finish(BadReply());
    co_return finish(std::move(result));
  } catch (const std::bad_alloc&) {
    // An empty Abseil status message fits inline even if allocation keeps
    // failing. Dispatch may already have applied a write before reply copying.
    co_return finish(absl::Status(absl::StatusCode::kResourceExhausted, ""));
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
    if (WorkersExited(server)) {
      // A worker may have delivered the reply between the timeout and exit.
      // Prefer that outcome, especially when it already filled caller storage.
      if (result.wait_for(0ms) == std::future_status::ready) break;
      return T(absl::UnavailableError("data workers stopped"));
    }
  }
  try {
    return result.get();
  } catch (const std::future_error&) {
    return T(absl::UnavailableError("data worker cancelled the request"));
  }
}

template <class T, class Fn>
T Submit(const bycorf::Server& server, bycorf::ForeignExecutor executor,
         Fn fn) {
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
}

class EmbeddedService final : public bycorf::Service {
 public:
  EmbeddedService(storage::StorageEngine& engine, RecoveryMemoryBudget& memory)
      : storage(engine),
        startup(engine, memory, mi_option_get(mi_option_purge_delay), {}) {}
  void Prepare(unsigned n) override {
    ready.resize(n);
    executors.resize(n);
  }
  Task<absl::Status> Run(bycorf::Worker& worker,
                         bycorf::ServiceContext ctx) override {
    auto status = co_await startup.Recover(worker, server, nullptr);
    if (status.ok()) executors[worker.id()] = ctx.control_executor_;
    ready[worker.id()].set_value(status);
    co_return status;
  }
  void Stop() noexcept override {}
  void FinalizeWorker(bycorf::Worker& worker) noexcept override {
    storage.FinalizeWorker(worker);
  }
  storage::StorageEngine& storage;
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
    cluster::SetClientMode(ClientMode::kSingle);
    tx::TxRuntime::Create(workers);
    bound = true;
    InitStorage(&storage, nullptr);
    InitWorkerMetrics(workers);
    service.emplace(storage, memory);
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

  absl::Status Drain() try {
    storage.BeginShutdown();
    return storage.FlushForShutdown();
  } catch (const std::bad_alloc&) {
    // Close also runs from the destructor. Report allocation failure without
    // allocating an error message during teardown.
    return absl::Status(absl::StatusCode::kResourceExhausted, "");
  }
  std::vector<int> locked_files;
  RecoveryMemoryBudget memory;
  storage::StorageEngine storage;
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
  template <class Arg>
  absl::StatusOr<DBReply> Execute(std::span<const Arg> args, int db_id,
                                  std::string* get_output);
  std::optional<DataRuntimeLease> lease;
  std::unique_ptr<Host> host;
  absl::Status closed_status;
};

DB::DB() : impl_(std::make_unique<Impl>()) {}
DB::~DB() { (void)Close(); }

absl::StatusOr<std::unique_ptr<DB>> DB::Open(DBOptions options) {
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
}

template <class Arg>
absl::StatusOr<DBReply> DB::Impl::Execute(std::span<const Arg> args, int db_id,
                                          std::string* get_output) {
  if (bycorf::ThisWorker().self_) [[unlikely]]
    return absl::FailedPreconditionError(
        "Execute requires an application thread");
  auto* caller = CurrentCaller();
  if (!caller) [[unlikely]]
    return absl::FailedPreconditionError("database closed");
  std::lock_guard lock(caller->gate);
  if (closing.load()) [[unlikely]]
    return absl::FailedPreconditionError("database closed");
  if (db_id < 0 || db_id >= storage::kLogicalDatabaseCount) [[unlikely]]
    return absl::InvalidArgumentError("DB index is out of range");
  auto& active = *host;
  if (active.storage.RuntimeFailureLatched()) [[unlikely]]
    return absl::UnavailableError("storage failed");
  auto& service = *active.service;
  // Start near the first declared key. The shared dispatcher resolves the
  // full key set and coordinates commands that span several workers.
  const auto* spec = args.empty() ? nullptr : FindCommand(args.front());
  const auto owner = spec && spec->first_key_ && spec->first_key_ < args.size()
                         ? active.storage.OwnerForKey(args[spec->first_key_])
                         : 0;
  return Submit<absl::StatusOr<DBReply>>(
      service.server, service.executors[owner],
      [args = CommandArgsHandle(args.begin(), args.end()), get_output,
       db_id = static_cast<std::uint8_t>(db_id)](auto done) mutable {
        return RunCommand(std::move(args), db_id, get_output, std::move(done));
      });
}

absl::StatusOr<DBReply> DB::Execute(std::vector<std::string> args, int db_id) {
  return impl_->Execute(std::span<const std::string>(args), db_id, nullptr);
}

absl::StatusOr<DBReply> DB::Execute(std::span<const std::string_view> args,
                                    int db_id) {
  return impl_->Execute(args, db_id, nullptr);
}

absl::Status DB::Get(std::string_view key, std::string& value, int db_id) {
  const std::string_view args[] = {"GET", key};
  auto result =
      impl_->Execute(std::span<const std::string_view>(args), db_id, &value);
  if (!result.ok()) return result.status();
  if (std::holds_alternative<bool>(result->value)) return absl::OkStatus();
  if (std::holds_alternative<std::monostate>(result->value))
    return absl::NotFoundError("key not found");
  if (auto* error = std::get_if<DBReply::Error>(&result->value))
    return absl::FailedPreconditionError(error->text);
  return BadReply();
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
