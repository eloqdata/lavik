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

# Using Lavik in a C++ application

English · [简体中文](README.zh-CN.md)

Link `lavik::embedded` to run commands in your process without starting a Redis
server or a Meta service. Your application owns its network endpoints and
signals. Lavik runs dedicated data workers and provides local storage without
replication. Open one `lavik::DB` per process and share it across application
threads. Use a logical database ID on each call to separate keyspaces.

## Run the example

On Linux, follow the [kernel requirements](../operations/building-and-packaging.md#kernel-requirements)
and [local build prerequisites](../operations/building-and-packaging.md#local-builds).
The embedded target needs no Go toolchain. On Ubuntu 24.04 you can run
`./scripts/install_build_deps.sh --without-go`. For SPDK, add `--with-bypass`,
initialize the [extra submodules](../operations/building-and-packaging.md#experimental-dpdk-networking)
and pass `-DLAVIK_KERNEL_BYPASS=ON` when configuring the example.

From the repository root, build the [example](../../examples/embedded/main.cpp)
and give it a fresh file on a filesystem that supports direct I/O.

```bash
cmake -S examples/embedded -B build/example -G Ninja -DCMAKE_BUILD_TYPE=Release
cmake --build build/example --target embedded_example
data_file=$(mktemp)
truncate -s 256M "$data_file"
build/example/embedded_example "$data_file"
```

The example writes `greeting` in DB 3, reads it back, prints `hello` and closes
the database. To reopen the same file, repeat only the last line. The example
writes the key again on each run. **Never run `truncate` on an existing database.**

## Link your application

With the Lavik checkout and its submodules under `vendor/lavik`, add these
lines after defining your executable target `my_app`. The target inherits the
C++23 requirement from Lavik.

```cmake
add_subdirectory(vendor/lavik EXCLUDE_FROM_ALL)
target_link_libraries(my_app PRIVATE lavik::embedded)
```

## Open the database and read a key

Use this program with the file from the example to check that the value
survived the previous close. Pass the file path as the first argument.
`Open` waits for all workers to finish recovery. Check the call status first,
then check the Redis reply, even for writes.

```cpp
#include <iostream>
#include "lavik/db.h"

int main(int argc, char** argv) {
  if (argc != 2) return 1;
  auto db = lavik::DB::Open({.data_files = {argv[1]}});
  if (!db.ok()) {
    std::cerr << db.status() << '\n';
    return 1;
  }

  auto result = (*db)->Execute({"GET", "greeting"}, 3);
  if (!result.ok()) {
    std::cerr << result.status() << '\n';
  } else if (result->IsError()) {
    std::cerr << result->AsError() << '\n';
  } else if (result->IsNull()) {
    std::cout << "Key missing\n";
  } else if (result->IsString()) {
    std::cout << result->AsString() << '\n';
  }

  auto status = (*db)->Close();
  if (!status.ok()) std::cerr << status << '\n';
  return status.ok() && result.ok() && result->IsString() ? 0 : 1;
}
```

### Choose commands and interpret replies

Pass one argument per element, including the command name. Arguments and bulk
strings can contain zero bytes. For a binary buffer, pass a
`std::string_view(data, length)` that stays valid until `Execute` returns.

| Call on a `lavik::DB& db` | Expected reply after a successful call |
|---|---|
| `db.Execute({"SET", "greeting", "hello"}, 3)` | `IsSimpleString()` with `AsSimpleString() == "OK"` |
| `db.Execute({"GET", "greeting"}, 3)` | `IsString()` for a value, including an empty string, or `IsNull()` for a missing key |
| `db.Execute({"INCR", "visits"})` | `AsInteger()` after checking `IsInteger()`, in DB 0 |
| `db.Execute({"MGET", "a", "b"})` | `AsArray()` after checking `IsArray()`, with results in argument order |

- **Call failure.** An invalid database ID, unsupported command or runtime
  failure can return a non-OK status. A failure during reply construction can
  occur after a write takes effect. Blindly retrying `INCR` could count twice.
- **Command error.** An OK status can carry `DBReply::Error`, such as
  `WRONGTYPE`. Check `IsError()` before reading the expected result.
- **Reply lifetime.** A `DBReply` owns its data. A mismatched `As*` accessor
  throws `std::bad_variant_access`. Copy borrowed views before moving,
  modifying or destroying the reply. To reuse storage, pass a private
  `lavik::DBReply out` to `db.Execute({"GET", "greeting"}, out, 3)`.
  Give the call exclusive access and ignore `out` if the status fails.

Use IDs 0 through 15 (default 0) with `Execute` and `Submit`. Nonblocking keyed
commands and database-local keyspace operations are available. Lavik rejects `SELECT`,
`FLUSHALL`, scripts, session commands and blocking commands such as `BLPOP`.
See the [public header](../../include/lavik/db.h) for all reply types and overloads.

## Submit independent requests asynchronously

Create a separate `AsyncContext` for each application thread. The following
helper uses the same headers as the program above. Define it before `main`
and call `ReadPair(**db)` before `Close`. The tags 1 and 2 identify the keys
even if the second read finishes first.

```cpp
void ReadPair(lavik::DB& db) {
  auto ctx = db.CreateAsyncContext({.queue_depth = 2});
  if (!ctx.ok()) {
    std::cerr << ctx.status() << '\n';
    return;
  }

  std::size_t pending = 0;
  std::uint64_t tag = 0;
  for (auto key : {"greeting", "farewell"}) {
    auto status = (*ctx)->Submit({"GET", key}, ++tag, 3);
    if (status.ok()) {
      ++pending;
    } else {
      std::cerr << tag << " rejected " << status << '\n';
    }
  }

  lavik::Completion batch[2];
  while (pending > 0) {
    auto count = (*ctx)->Wait(batch);
    pending -= count;
    for (std::size_t i = 0; i < count; ++i) {
      const auto& c = batch[i];
      std::cout << c.user_data << " ";
      if (!c.status.ok()) std::cout << c.status;
      else if (c.reply.IsError()) std::cout << c.reply.AsError();
      else if (c.reply.IsNull()) std::cout << "Key missing";
      else if (c.reply.IsString()) std::cout << c.reply.AsString();
      std::cout << '\n';
    }
  }
}
```

`Submit` copies arguments before returning. Each accepted request produces
exactly one completion, even on cancellation. A rejection produces none.
`AsyncOptions::queue_depth` defaults to 256 and must be positive. When the
queue is full, `Submit` returns `ResourceExhausted`. Consume completions to
free slots before retrying the rejected request.

Use `Poll(batch)` for a nonblocking check. With a nonempty buffer and pending
work, `Wait(batch)` waits for at least one result. Both return the number of
entries filled. Commands can run and finish out of order even for the same key.
For a read after a write, wait for the write and check its result before
submitting the read.

## Configure storage and workers

Pass [`DBOptions`](../../include/lavik/db.h) to `DB::Open`.

| Option | Default | Guidance |
|---|---|---|
| `data_files` | Required | Supply the complete set of preallocated files or block devices for exclusive use. Lavik holds the locks until worker teardown. `Open` waits up to one second for a previous owner, then fails. |
| `workers` | 1 | Choose a positive number of data workers. Application threads can share them. |
| `max_memory_bytes` | 0 | Zero uses 80% of the smaller of host and cgroup capacity. Leave space outside this shared budget for the application, temporary allocations and replies. |
| `busy_loop` | `false` | Reserve one CPU per worker for continuous polling. Application threads can still block in `Execute` and `Wait`. |
| `shutdown_checkpoint` | `false` | Enable on both runs to trade extra shutdown time for faster recovery. |
| `max_flush_write_bytes` | 1 MiB | Limit individual flush writes to a positive multiple of the storage set's direct-I/O alignment, up to 8 MiB. Smaller writes can reduce read stalls but increase I/O completions. |

Files and block devices use io_uring. For [SPDK](../operations/spdk-storage.md#embedded-applications),
use only `spdk://` namespace URIs on dedicated controllers. Once initialized,
the storage backend stays fixed for the process lifetime, even if opening
later fails. Restart the process to switch backends.

## Close and reopen safely

A successful write reply can precede durable storage. Stop submitting work
and call `Close()` explicitly to observe flush errors. It rejects new work,
drains accepted commands, flushes storage and joins workers. Keep the handle
alive until all callers finish. You can consume unread completions after
close. Destroying a context drains accepted work and discards unread results.

After a successful close, reopen the same storage with `DB::Open`. To reuse
a [one-use index checkpoint](../architecture/06-shutdown-index-checkpoints.md),
keep the worker count unchanged. A missing or incompatible checkpoint falls
back to normal recovery. Checkpoints leave write durability unchanged.
See the [embedded host architecture](../architecture/17-embedded-host.md)
for the worker and recovery lifecycle.
