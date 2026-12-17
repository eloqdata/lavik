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
#include <linux/futex.h>
#include <mimalloc.h>
#include <poll.h>
#include <sys/file.h>
#include <sys/syscall.h>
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
#include <set>
#include <string_view>
#include <thread>
#include <utility>

#include "../redis/data_worker_startup.h"
#include "absl/cleanup/cleanup.h"
#include "absl/strings/ascii.h"
#include "async_test_hooks.h"
#include "bycorf/io/backend_options.h"
#include "bycorf/io/spdk_storage.h"
#include "bycorf/net/server.h"
#include "dispatch.h"
#include "lavik/cluster/runtime.h"
#include "lavik/command.h"
#include "lavik/command_table.h"
#include "lavik/fault_injection.h"
#include "lavik/memory.h"
#include "lavik/metrics.h"
#include "lavik/session.h"
#include "lavik/storage/format.h"
#include "lavik/tx/tx_shard.h"
#include "reply.h"
#include "reply_builder.h"

namespace lavik {
namespace {
using bycorf::Task;
using namespace std::chrono_literals;

absl::Status BadReply() {
  return absl::InternalError("malformed embedded command reply");
}

bool WorkersExited(const bycorf::Server& server) {
  pollfd fd{server.completion_fd(), POLLIN, 0};
  return poll(&fd, 1, 0) > 0;
}

// One request at a time owns a slot. The caller, queued notification and
// suspended frame can each hold a producer. Only dropping the last producer
// without a result cancels an accepted command.
struct RequestSlot {
  CommandArgsStorage input;
  std::atomic<unsigned> producers{0};
};

// Copies use the slot's preallocated bookkeeping. The shared_ptr pins
// the existing caller or queue through publication and any late wake.
template <class Slot>
struct Delivery {
  explicit Delivery(std::shared_ptr<Slot> target) : slot(std::move(target)) {
    slot->producers.store(1, std::memory_order_relaxed);
  }
  Delivery(const Delivery& other) : slot(other.slot) {
    slot->producers.fetch_add(1, std::memory_order_relaxed);
  }
  Delivery(Delivery&&) noexcept = default;
  ~Delivery() {
    if (slot && slot->producers.fetch_sub(1, std::memory_order_acq_rel) == 1)
      slot->Cancel();
  }
  void Finish(absl::Status status) noexcept {
    // Consume this producer without decrementing the count. Post may
    // still drop its local copy, but it holds the gate until it does so.
    // No producer can outlive reuse of this slot.
    auto target = std::move(slot);
    target->Publish(std::move(status));
  }
  std::shared_ptr<Slot> slot;
};

template <class Slot>
struct Dispatch {
  Delivery<Slot> done;
  std::uint8_t db_id;
  DBReply& out;
  void operator()() noexcept;
};

// Each registered caller admits only one command at a time under its gate.
// Keep the wait word alive through the wake syscall, even if the caller has
// already observed the result and exited. A late wake is harmless because
// the waiter always rechecks the word.
class ReplySlot : public RequestSlot {
 public:
  bycorf::ForeignExecutor::NotificationSlot<Dispatch<ReplySlot>> notification;

  void Publish(absl::Status status) noexcept {
    result = std::move(status);
    Signal(kComplete);
  }

  // A discarded frame can be unwinding an allocation failure. Leave status
  // construction to the calling thread.
  void Cancel() noexcept { Signal(kCancelled); }

  absl::Status Wait() {
    std::atomic_ref flag(ready);
    // The worker either completes the command or drops the last producer
    // during teardown, including callbacks left in its foreign inbox.
    std::uint32_t outcome;
    while ((outcome = flag.load(std::memory_order_acquire)) == kPending) {
      if (syscall(SYS_futex, &ready, FUTEX_WAIT_PRIVATE, kPending, nullptr,
                  nullptr, 0) == 0 ||
          errno == EAGAIN || errno == EINTR)
        continue;
      // A syscall error cannot end the worker's borrow of the reply.
      std::this_thread::sleep_for(1ms);
    }
    flag.store(kPending, std::memory_order_relaxed);
    if (outcome == kCancelled)
      return absl::UnavailableError("data worker cancelled the request");
    return std::move(result);
  }

 private:
  enum : std::uint32_t { kPending, kComplete, kCancelled };

  void Signal(std::uint32_t outcome) noexcept {
    // The release pairs with Wait's acquire for both result and DBReply.
    // FUTEX_WAIT checks kPending atomically with going to sleep.
    std::atomic_ref(ready).store(outcome, std::memory_order_release);
    syscall(SYS_futex, &ready, FUTEX_WAKE_PRIVATE, 1, nullptr, nullptr, 0);
  }

  static_assert(std::atomic_ref<std::uint32_t>::is_always_lock_free);
  alignas(std::atomic_ref<std::uint32_t>::required_alignment)
      std::uint32_t ready = kPending;
  absl::Status result;
};

template <class Slot>
Task<absl::Status> RunCommand(std::uint8_t db_id, DBReply& out,
                              Delivery<Slot> done) {
  // The caller may reuse the slot as soon as we publish. Release the
  // command's borrowed input and any dispatch state before that point.
  std::optional<absl::Status> outcome;
  absl::Cleanup publish = [&] {
    if (outcome) done.Finish(std::move(*outcome));
  };
  auto finish = [&](absl::Status result) {
    outcome.emplace(std::move(result));
    return absl::OkStatus();
  };
  try {
    auto request = BuildCommandRequest(
        RespCommand{CommandArgsHandle::TryBorrow(done.slot->input)}, db_id);
    if (!request.ok()) co_return finish(request.status());
    if (!request->spec_ ||
        (request->spec_->flags_ & (kCmdMayBlock | kCmdRequiresServer)))
      co_return finish(
          absl::UnimplementedError("command unavailable in embedded mode"));
    LAVIK_FAULT_INJECT(if (LAVIK_FAULT_MATCHES(
                               "LAVIK_EMBEDDED_DROP_REPLY",
                               request->args_[0])) co_return absl::OkStatus(););
    LAVIK_FAULT_INJECT(if (embedded::drain_test && request->args_[0] == "GET")
                           embedded::drain_test->resume.acquire(););
    EmbeddedCommandContext connection(db_id, out);
    auto reply = co_await DispatchCommand(connection, *request);
    LAVIK_FAULT_INJECT(
        if (LAVIK_FAULT_MATCHES("LAVIK_EMBEDDED_REPLY_OOM",
                                request->args_[0])) throw std::bad_alloc(););
    if (reply.disk_value_.valid()) {
      const auto value = reply.disk_value_.value_bytes();
      const std::string_view bytes(reinterpret_cast<const char*>(value.data()),
                                   value.size());

      embedded::Reuse<std::string>(out).assign(bytes);
      co_return finish(absl::OkStatus());
    }
    // A final wire reply (including a replacement error) takes precedence
    // over any earlier result. Stream producers can have an empty prefix.
    if (reply.encoded_.empty() && !reply.continuation_)
      co_return finish(connection.output_.status());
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
    auto result = embedded::Decode(bytes, out);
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

template <class Slot>
void Dispatch<Slot>::operator()() noexcept {
  bycorf::ThisWorker().self_->Spawn(RunCommand(db_id, out, std::move(done)));
}

template <class Slot, class Arg>
absl::Status Post(bycorf::ForeignExecutor executor, std::shared_ptr<Slot> slot,
                  std::span<const Arg> args, std::uint8_t db_id, DBReply& out) {
  slot->input.assign(args.begin(), args.end());
  Delivery<Slot> done(std::move(slot));
  auto& notification = done.slot->notification;
  Dispatch<Slot> dispatch{done, db_id, out};
#if LAVIK_FAULTS_ENABLED
  // Force the real dispatch into a fresh batch, then exit this single-worker
  // loop before the next poll can consume it.
  const bool accepted =
      LAVIK_FAULT_MATCHES("LAVIK_EMBEDDED_EXIT_WITH_PENDING", "1")
          ? executor.Notify([executor, &notification,
                             dispatch =
                                 std::move(dispatch)]() mutable noexcept {
              auto& worker = *bycorf::ThisWorker().self_;
              (void)executor.NotifyInPlace(notification, std::move(dispatch));
              worker.RequestStop();
              (void)worker.NotifyWake();
            })
          : executor.NotifyInPlace(notification, std::move(dispatch));
#else
  const bool accepted =
      executor.NotifyInPlace(notification, std::move(dispatch));
#endif
  if (!accepted) {
    // No waiter will consume a cancellation for rejected work.
    done.slot.reset();
    return absl::UnavailableError("data worker rejected submission");
  }
  return absl::OkStatus();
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

// Validate the entire set before locking files, freezing the process backend
// or probing hardware. Unlike file aliases, two names for the same namespace
// cannot be detected by flock. An empty namespace must only be labelled once.
absl::Status ValidateStoragePaths(std::vector<std::string>& paths, bool spdk) {
  std::set<std::string_view> namespaces;
  for (auto& path : paths) {
    if (path.find('\0') != std::string::npos)
      return absl::InvalidArgumentError("NUL in data file path");
    if (bycorf::IsSpdkStoragePath(path) != spdk)
      return absl::InvalidArgumentError("cannot mix SPDK and kernel storage");
    if (!spdk) continue;

    constexpr std::string_view prefix = "spdk://";
    const auto body = std::string_view(path).substr(prefix.size());
    const auto slash = body.find('/');
    const auto bdf = body.substr(0, slash);
    if (bdf.size() != 12 || bdf[4] != ':' || bdf[7] != ':' || bdf[10] != '.' ||
        bdf[8] > '1' || bdf[11] > '7')
      return absl::InvalidArgumentError("invalid SPDK PCI address");
    for (auto field : {bdf.substr(0, 4), bdf.substr(5, 2), bdf.substr(8, 2),
                       bdf.substr(11)}) {
      if (!std::all_of(field.begin(), field.end(), absl::ascii_isxdigit))
        return absl::InvalidArgumentError("invalid SPDK PCI address");
    }
    std::uint32_t nsid = 1;
    if (slash != std::string_view::npos) {
      const auto ns = body.substr(slash + 1);
      const auto* end = ns.data() + ns.size();
      const auto parsed = std::from_chars(ns.data(), end, nsid);
      if (parsed.ec != std::errc{} || parsed.ptr != end || nsid == 0)
        return absl::InvalidArgumentError("invalid SPDK namespace id");
    }
    path = "spdk://" + absl::AsciiStrToLower(bdf) + "/" + std::to_string(nsid);
    if (!namespaces.insert(path).second)
      return absl::InvalidArgumentError("duplicate SPDK namespace");
  }
  return absl::OkStatus();
}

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

  absl::Status LockFiles(const std::vector<std::string>& paths) {
    // Hold advisory locks through worker teardown. Other tools that access
    // raw storage must still be taken offline by the application.
    locked_files.reserve(paths.size());
    for (const auto& path : paths) {
      const int fd = open(path.c_str(), O_RDWR | O_CLOEXEC);
      if (fd < 0) return absl::ErrnoToStatus(errno, path);
      locked_files.push_back(fd);
      if (flock(fd, LOCK_EX | LOCK_NB) != 0)
        return absl::ErrnoToStatus(errno, path);
    }
    return absl::OkStatus();
  }

  absl::Status Start(const DBOptions& options, bool spdk) {
    const unsigned workers = options.workers;
    // An SPDK controller is dedicated to the process and has no file to lock.
    if (!spdk) {
      auto locked = LockFiles(options.data_files);
      if (!locked.ok()) return locked;
    }
    auto status = bycorf::ConfigureIoBackends({.spdk_storage = spdk});
    if (!status.ok()) return status;
    status = InitMemoryLimit(options.max_memory_bytes, workers);
    if (!status.ok()) return status;
    bycorf::FreezeIoBackends();
    // Prepare releases metadata queues on success. Also return them if an
    // incomplete probe or a failed recovery preflight aborts startup.
    absl::Cleanup cleanup = [spdk] {
      if (spdk) bycorf::ReleaseSpdkStorageMetadataQpairs();
    };
    status = storage.Prepare(workers);
    if (!status.ok()) return status;
    std::move(cleanup).Cancel();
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
                           .recv_buffer_count_ = 0,
                           .busy_loop_ = options.busy_loop});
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

template <class Arg, class Slot>
absl::Status PostCommand(Host& active, std::span<const Arg> args, int db_id,
                         DBReply& out, std::shared_ptr<Slot> slot) {
  if (active.storage.RuntimeFailureLatched()) [[unlikely]]
    return absl::UnavailableError("storage failed");
  auto& service = *active.service;
  // Start near the first declared key. The shared dispatcher resolves the
  // full key set and coordinates commands that span several workers.
  const auto* spec = args.empty() ? nullptr : FindCommand(args.front());
  const auto owner = spec && spec->first_key_ && spec->first_key_ < args.size()
                         ? active.storage.OwnerForKey(args[spec->first_key_])
                         : 0;
  return Post(service.executors[owner], std::move(slot), args,
              static_cast<std::uint8_t>(db_id), out);
}
}  // namespace

// The consumer owns the free list and the detached FIFO. A producer borrows
// one reserved slot until publication. Its aliasing shared_ptr keeps the
// queue alive through a late notify, even if the consumer already exited.
struct AsyncContext::Impl {
  struct alignas(64) Slot : RequestSlot {
    Impl* owner;
    Slot* next;
    Completion value;
    bycorf::ForeignExecutor::NotificationSlot<Dispatch<Slot>> notification;

    void Publish(absl::Status status) noexcept {
      value.status = std::move(status);
      owner->Push(this);
    }
    void Cancel() noexcept {
      Publish(absl::Status(absl::StatusCode::kUnavailable, ""));
    }
  };

  Impl(Host* host, std::atomic<bool>* closing, std::size_t depth)
      : host(host), closing(closing), slots(depth) {
    for (auto& slot : slots) {
      slot.owner = this;
      slot.next = free;
      free = &slot;
    }
  }

  void Push(Slot* slot) noexcept {
    auto* old = inbox.load(std::memory_order_relaxed);
    do {
      slot->next = old == &sleeping ? nullptr : old;
    } while (!inbox.compare_exchange_weak(old, slot, std::memory_order_release,
                                          std::memory_order_relaxed));
    // A reader and a concurrent drain can share the sleeping marker.
    if (old == &sleeping) inbox.notify_all();
  }

  // Called under gate. Joining an existing wait must leave its marker
  // intact so the next publication wakes all interested threads.
  bool ArmWait() {
    Slot* empty = nullptr;
    return inbox.compare_exchange_strong(empty, &sleeping) ||
           empty == &sleeping;
  }

  void Collect() {
    auto* head = inbox.load(std::memory_order_relaxed);
    if (!head || head == &sleeping) return;
    auto* list = inbox.exchange(nullptr, std::memory_order_acquire);
    auto* last = list;
    Slot* first = nullptr;
    while (list) {
      auto* node = list;
      list = node->next;
      node->next = first;
      first = node;
      --pending;
    }
    if (tail)
      tail->next = first;
    else
      ready = first;
    tail = last;
  }

  std::size_t Read(std::span<Completion> out, bool wait) {
    if (out.empty()) return 0;
    // Poll never waits for a concurrent drain to finish collecting.
    std::unique_lock lock(gate, std::defer_lock);
    if (wait) {
      lock.lock();
    } else if (!lock.try_lock()) {
      return 0;
    }
    if (pending && (!ready || !wait)) {
      if (wait && ArmWait()) inbox.wait(&sleeping);
      Collect();
    }
    std::size_t n = 0;
    while (ready && n < out.size()) {
      auto* slot = ready;
      ready = slot->next;
      std::swap(out[n++], slot->value);
      slot->next = free;
      free = slot;
    }
    if (!ready) tail = nullptr;
    return n;
  }

  void Drain() {
    std::unique_lock lock(gate);
    host = nullptr;
    closing = nullptr;
    while (pending) {
      if (ArmWait()) {
        LAVIK_FAULT_INJECT(if (embedded::drain_test && ready)
                               embedded::drain_test->parked.release(););
        // The reader may take ready results or collect the last batch
        // while we sleep. Recheck pending under the gate after each wake.
        lock.unlock();
        inbox.wait(&sleeping);
        lock.lock();
      } else {
        Collect();
      }
    }
  }

  alignas(64) std::atomic<Slot*> inbox{nullptr};
  Slot sleeping{};
  // Only the application thread and DB::Close take this gate. Workers
  // publish without it, so Close can drain without application polling.
  std::mutex gate;
  Host* host;
  std::atomic<bool>* closing;
  std::vector<Slot> slots;
  Slot* free = nullptr;
  Slot* ready = nullptr;
  Slot* tail = nullptr;
  std::size_t pending = 0;
};

struct DB::Impl {
  // Only the owning application thread and Close touch this mutex. Keep
  // adjacent callers' lock words on separate cache lines.
  struct alignas(64) Caller {
    std::mutex gate;
    std::shared_ptr<ReplySlot> slot = std::make_shared<ReplySlot>();
  };

  // A thread can outlive a DB and its address can be reused after reopening.
  // Compare an instance ID on the hot path without touching a shared refcount.
  inline static std::atomic<std::uint64_t> next_id{0};
  const std::uint64_t id = next_id.fetch_add(1, std::memory_order_relaxed);
  std::atomic<bool> closing{false};
  std::mutex lifecycle;
  std::vector<std::weak_ptr<Caller>> callers;
  std::vector<std::weak_ptr<AsyncContext::Impl>> contexts;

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
  absl::Status Execute(std::span<const Arg> args, int db_id, DBReply& out);
  std::optional<DataRuntimeLease> lease;
  std::unique_ptr<Host> host;
  absl::Status closed_status;
};

AsyncContext::AsyncContext(std::shared_ptr<Impl> impl)
    : impl_(std::move(impl)) {}

AsyncContext::~AsyncContext() { impl_->Drain(); }

absl::StatusOr<std::unique_ptr<AsyncContext>> DB::CreateAsyncContext(
    AsyncOptions options) {
  if (bycorf::ThisWorker().self_)
    return absl::FailedPreconditionError("requires an application thread");
  if (!options.queue_depth)
    return absl::InvalidArgumentError("queue depth must be positive");
  std::lock_guard lock(impl_->lifecycle);
  if (impl_->closing.load())
    return absl::FailedPreconditionError("database closed");
  auto state = std::make_shared<AsyncContext::Impl>(
      impl_->host.get(), &impl_->closing, options.queue_depth);
  std::erase_if(impl_->contexts, [](const auto& c) { return c.expired(); });
  impl_->contexts.emplace_back(state);
  return std::unique_ptr<AsyncContext>(new AsyncContext(std::move(state)));
}

absl::Status AsyncContext::Submit(std::span<const std::string_view> args,
                                  std::uint64_t user_data, int db_id) {
  if (bycorf::ThisWorker().self_)
    return absl::FailedPreconditionError("requires an application thread");
  auto& ctx = *impl_;
  std::lock_guard lock(ctx.gate);
  if (!ctx.host || ctx.closing->load())
    return absl::FailedPreconditionError("database closed");
  if (db_id < 0 || db_id >= storage::kLogicalDatabaseCount)
    return absl::InvalidArgumentError("DB index is out of range");
  auto* slot = ctx.free;
  if (!slot) return absl::ResourceExhaustedError("completion queue full");
  // The worker can publish before Post returns, overwriting slot->next.
  // Save the successor first. Rejection never transfers slot ownership.
  auto* next = slot->next;
  slot->value.user_data = user_data;
  auto status = PostCommand(*ctx.host, args, db_id, slot->value.reply,
                            std::shared_ptr<Impl::Slot>(impl_, slot));
  if (status.ok()) {
    ctx.free = next;
    ++ctx.pending;
  }
  return status;
}

std::size_t AsyncContext::Poll(std::span<Completion> out) {
  return impl_->Read(out, false);
}

std::size_t AsyncContext::Wait(std::span<Completion> out) {
  return impl_->Read(out, true);
}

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
  const bool spdk = bycorf::IsSpdkStoragePath(options.data_files.front());
  auto status = ValidateStoragePaths(options.data_files, spdk);
  if (!status.ok()) return status;
  storage::StorageEngineOptions storage_options;
  storage_options.data_files_ = options.data_files;
  storage_options.shutdown_checkpoint_ = options.shutdown_checkpoint;
  storage_options.max_flush_write_bytes_ = options.max_flush_write_bytes;
  auto host = std::make_unique<Host>(std::move(storage_options));
  status = host->Start(options, spdk);
  if (!status.ok()) return status;
  db->impl_->host = std::move(host);
  return db;
}

template <class Arg>
absl::Status DB::Impl::Execute(std::span<const Arg> args, int db_id,
                               DBReply& out) {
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
  auto status = PostCommand(*host, args, db_id, out, caller->slot);
  if (!status.ok()) return status;
  return caller->slot->Wait();
}

absl::StatusOr<DBReply> DB::Execute(std::vector<std::string> args, int db_id) {
  DBReply out;
  auto status = Execute(args, out, db_id);
  if (!status.ok()) return status;
  return out;
}

absl::StatusOr<DBReply> DB::Execute(std::span<const std::string_view> args,
                                    int db_id) {
  DBReply out;
  auto status = Execute(args, out, db_id);
  if (!status.ok()) return status;
  return out;
}

absl::Status DB::Execute(std::span<const std::string> args, DBReply& out,
                         int db_id) {
  return impl_->Execute(args, db_id, out);
}

absl::Status DB::Execute(std::span<const std::string_view> args, DBReply& out,
                         int db_id) {
  return impl_->Execute(args, db_id, out);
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
    for (auto& weak : impl_->contexts) {
      if (auto ctx = weak.lock()) ctx->Drain();
    }
    impl_->contexts.clear();
    impl_->closed_status = impl_->host->Drain();
    impl_->host.reset();
    impl_->lease.reset();
  }
  return impl_->closed_status;
}
}  // namespace lavik
