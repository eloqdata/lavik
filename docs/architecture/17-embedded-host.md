<!--
Copyright (C) 2026 EloqData Inc.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    https://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
-->

# Embedded C++ host

An application links the CMake target `lavik::embedded` and includes
`lavik/db.h`. `DB::Open` starts dedicated data workers and waits for data
recovery on every worker. Startup consumes any previous clean-shutdown proof
before admitting writes. The embedded host runs storage and transactions
without a replication manager. The application retains ownership of its signals
and network endpoints. The process can host one Lavik data runtime at a time
because command bindings and the transaction runtime are process-wide.

The application provisions the complete storage set. Files and block devices
use io_uring and stay exclusively locked through worker teardown. A set of
`spdk://` URIs selects [SPDK storage](../operations/spdk-storage.md#embedded-applications)
on dedicated NVMe controllers. The host rejects mixed sets and duplicate
namespaces before probing. Bycorf fixes the backend for the process lifetime
before storage preparation, even if a later startup step fails. Each SPDK open
reacquires temporary metadata queues and releases them before workers start.
Controller attachments and EAL memory outlive `Close` and remain process-owned.

Workers sleep when idle by default. Set `DBOptions::busy_loop` to `true` to
keep polling for commands and I/O completions on dedicated CPUs. Each worker
can consume a full CPU even with no requests. Application threads still block
in `Execute` and `AsyncContext::Wait` as usual.

`DBOptions::max_flush_write_bytes` bounds each data write for block flushes
and payload extents independently of the dirty-byte trigger. It defaults to
1 MiB and must be a positive multiple of the storage set's direct-I/O
alignment up to 8 MiB. The limit can change on reopen.

`DBOptions::max_memory_bytes` sets the [memory admission budget](04-storage-and-recovery.md)
shared by Lavik's data workers. Zero selects 80% of the effective host or
cgroup capacity. Applications must leave room for their own memory, temporary
allocations and reply payloads outside the budget.

`Execute` copies binary-safe argument views into command-owned storage and
submits a coroutine through a foreign executor. The worker calls the Redis
dispatcher with a fresh context and exclusive access to the destination
`DBReply` until the synchronous call returns. Command errors are reply values.
A rejected submission, runtime error or unsupported command returns a status.
Allocation failures on the calling thread may propagate as C++ exceptions.

Each registered application thread has a reusable completion slot. Its caller
gate admits one synchronous command at a time and lets close wait for that
command. The worker publishes the status after its final access to the reply.
The caller waits on a private futex. When a worker exits, Bycorf destroys
unconsumed notifications along with any suspended command frames. Dropping
the last producer without a result signals cancellation and wakes the caller.
A rejected submission leaves the slot available for the next call.

An application thread can also create a bounded `AsyncContext` using
`DB::CreateAsyncContext`. Each accepted `Submit` copies its arguments and
reserves one slot until the application consumes the completion. A full queue
returns `ResourceExhausted` without accepting work. Commands can execute and
complete out of order even on the same key. Applications use `user_data` to
match results and wait for dependencies before submitting dependent work.

Each asynchronous queue slot and each registered synchronous caller owns
reusable argument storage, a Bycorf notification slot and completion
bookkeeping. Bycorf moves the queued callback out of the slot before
dispatch or cancellation, allowing immediate reuse. The worker releases
its borrowed command arguments before publishing the result.
Large argument lists and payloads can grow beyond the inline buffers.

Worker dispatch is `noexcept`. An allocation exception escaping coroutine
creation or scheduling terminates the host process. Copying a reply can
return `ResourceExhausted` after a write takes effect, so callers cannot
infer that a write is safe to retry from the status alone.

Workers use the same dispatcher and publish completed slots to a per-context
multi-producer inbox. Dropping the last producer without a result publishes
`Unavailable` for the accepted request.
`Poll` detaches completed batches without sleeping. `Wait` parks the sole
consumer only when work is outstanding and no result is ready. The first
producer to replace the sleeping marker wakes both the consumer and any
concurrent drain. Neither operation runs user code on a worker. Close seals
submission and drains outstanding commands while the application can still
consume ready results. The context retains unread results after the DB is
closed or destroyed. Destroying the context drains accepted work and
discards remaining results.

The embedded dispatch context owns a typed builder for the duration of one
call. Its static type follows the request through owner routing and selects
the embedded specialization of each shared handler. Handlers can project
a complete result directly into the destination using RESP3 types. The
projection copies borrowed data while the storage lease is valid and
reuses matching strings and aggregate elements recursively. For
`MGET`, shards collect owned values in argument order and the coordinator
fills the array after the shard barrier. Direct disk values are copied from
their read lease. Handlers that supply wire bytes or lazy chunks retain the
encoded path. The worker drains those producers and decodes their complete
reply before signaling the caller.

Each call selects its logical database by index, defaulting to DB 0.
Concurrent callers can use different databases on the same handle. COPY
uses the call's database as its source and accepts an explicit destination DB.
Command metadata declares server dependencies and potentially blocking handlers.
The host admits commands that require neither. Arrays, maps, sets, and doubles
retain their protocol types in the public reply. Floating-point results outside
the range of C++ `double` retain their decimal text in `DBReply::Decimal`.
The host rejects SELECT (including SELECT 0), FLUSHALL, scripting,
session management and commands that may wait for another caller.

`Close` rejects new work and waits for admitted calls, flushes storage, and
joins the workers. After a successful close the application may reopen the same
storage in the same process. An ordinary write reply follows Lavik's
asynchronous durability semantics.

Set `DBOptions::shutdown_checkpoint` to `true` on both opens to trade extra
work at clean shutdown for faster recovery. `Close` builds a
[one-use index checkpoint](06-shutdown-index-checkpoints.md), which the next
`Open` can load with the same worker count. A missing or incompatible
checkpoint falls back to ordinary recovery. The option defaults to `false`
and does not change when writes become durable.

## Source map

| Interface | Source |
|---|---|
| Public lifecycle, supported commands and result ownership | `include/lavik/db.h` |
| Worker startup, submission and shutdown | `src/embedded/db.cpp`, `src/redis/data_worker_startup.cpp` |
| Dispatch and typed reply construction | `src/embedded/dispatch.h`, `src/embedded/reply_builder.h` |
| External caller, binary replies, concurrent close and reopen | `tests/embedded_db_test.cpp` |
