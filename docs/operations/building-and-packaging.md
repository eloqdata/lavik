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

# Building and packaging

The [release Docker images](../../deploy/docker/README.md) package the published
`v0.1.0-beta.1` binaries for Linux AMD64 and ARM64. The Dockerfile has standalone
and cluster targets, with a release-specific primary/follower Compose example
and a local verification script.

The optional [Lavik Admin service](lavik-admin.md) ships in a
[separate archive](#standalone-lavik-admin) for each architecture. It can deploy
clusters over SSH or connect to existing Meta and Data. Admin itself does not
run io_uring. The [Docker demo](../../admin/quickstart/README.md) downloads a
checksummed minimal server package and uses a runtime image with Node.js to
run the in-container client. It requires no source checkout or second Admin.

## Kernel requirements

Running `lavik` or `lavik-meta` requires **Linux 6.1 or newer** with io_uring
enabled. This applies to both `minimal` and standard packages on x86_64 and
ARM64. Selecting DPDK/SPDK does not remove the requirement: workers retain an
io_uring instance for runtime services, including timers and wakeups.

Bycorf creates each worker ring with `IORING_SETUP_DEFER_TASKRUN`, available
since Linux 6.1, and does not retry initialization without that flag. The other
required setup flags, `SINGLE_ISSUER`, `COOP_TASKRUN`, and `TASKRUN_FLAG`, were
available by Linux 6.0. See the upstream
[io_uring setup manual](https://github.com/axboe/liburing/blob/master/man/io_uring_setup.2).
The runtime's separate `IORING_FEAT_NODROP` check mentions Linux 5.5, but that
is only the minimum for that feature, not for the complete runtime.

Linux 6.1 is the API compatibility floor, not a claim that every 6.1 kernel
has been tested. Use an updated distribution kernel with its bug fixes;
release CI builds on Ubuntu 24.04 and does not test a Linux 6.1 kernel matrix.
For containers, the host kernel must meet this requirement and the container
policy must allow `io_uring_setup`, `io_uring_enter`, and `io_uring_register`.
CPU instruction-set and [glibc requirements](#runtime-library-requirements)
remain separate constraints.

### Coroutine frame memory

`--coroutine-frame-pool-mib` sets the coroutine arena capacity for each
Bycorf worker at startup. The default is 8 MiB per worker. The same setting
is available as the `coroutine-frame-pool-mib` configuration directive.
Budget another 12.5% for allocator metadata. For example, 16 workers using
the default reserve about 144 MiB for these arenas and their metadata once
all workers have allocated frames. Frames that do not fit can use the heap.
This budget is separate from the registered storage buffers.

### io_uring storage buffers and memlock

`--registered-buffer-mb-per-worker` sets each data worker's storage-buffer pool
budget (64 MiB by default). `--storage-write-buffers-per-worker` reserves five
8 MiB write buffers by default and requires at least two; the remaining budget
supplies a fixed read arena. Shutdown checkpoints reuse two drained write slots.
`--storage-read-buffer-kb` selects the preferred chunk size, including framing
space, rather than a fixed slot size or maximum read length. The 32 KiB default
contains 4 KiB of headroom, a 24 KiB disk-read area, and 4 KiB of tailroom.
Explicit reads reserve their actual aligned length from the arena. If a full
range is unavailable, reads use smaller chunks and wait FIFO for capacity;
neither backend allocates temporary disk-read buffers. Values must be multiples
of 4 KiB and greater than 8 KiB. The arena must hold at least one payload page
plus framing or startup fails. These startup options also work as Redis-style
configuration directives without the leading `--`.

When upgrading a configuration that used the previous four-buffer default
with a 40 MiB budget, set `--storage-write-buffers-per-worker=4` to keep
8 MiB for reads. To use five write buffers and keep the same read capacity,
set `--registered-buffer-mb-per-worker=48`.

`--flush-depth=P` controls how many record, transaction and indirect-key blocks a
worker can flush concurrently, both locally and with object storage. The
default is one. Budget `P + 1` write buffers for ordinary records so one
block can accept appends while P flush. For mixed workloads start with
`P + 4` buffers. This covers P snapshots in flight, an append buffer for each
of the three streams, and one concurrent extent write. Startup warns when the
shared pool is smaller than this recommendation. Increasing the count may
also require increasing the registered-buffer budget to leave room for reads.

Additional fixed DMA allocations are 24 MiB per data worker for three
maintenance readers, 8 MiB per process for Redis export, 8 KiB per device
for metadata writes, and 8 KiB per worker owning a device allocator for an
immutable zero header. With defaults, fixed storage-buffer capacity is
`88 MiB × data workers + 8 MiB + 8 KiB × (storage devices + device-owner workers)`.
Read-arena metadata uses ordinary memory: one 16-byte descriptor per 4 KiB unit
plus allocator control state (96 KiB of descriptors for the default 24 MiB read arena).
All count toward retained memory; allocation failure prevents startup.
Startup metadata I/O, recovery, and shutdown checkpoints reuse these allocations.
See [storage ownership](../architecture/04-storage-and-recovery.md) and
[SPDK sizing](spdk-storage.md) for their lifetimes and internal hugepage overhead.

Both backends allocate a contiguous virtual read arena and separate write
buffers at startup. The read arena can span multiple registered regions to
respect io_uring's 1 GiB per-region limit. Registration covers existing
allocations; retries do not move memory or allocate another pool.

The pool first attempts to register all fixed workspaces. If io_uring rejects
it, Lavik uses the finite `RLIMIT_MEMLOCK` soft limit (`ulimit -l`, displayed in
KiB) divided across runtime workers as a starting budget, with this priority:

1. The owner worker's per-device 8 KiB metadata write buffers, then its shared
   8 KiB zero header.
2. An aligned prefix of the ordinary read arena.
3. Ordinary write slots.
4. The 8 MiB maintenance images, ordered defrag, TxCleaner, then Tomb Raider.

Device, write, and maintenance workspaces are admitted whole; the read arena
prefix is rounded to its allocation alignment. Each class is admitted fully
before considering the next. Failed retries reduce the budget, which is an
estimate because other locked resources can consume the allowance. Export and
ordinary-heap result assembly buffers remain unregistered. With defaults,
registration requests `88 MiB + 8 KiB × owned devices` per data worker, plus
8 KiB when that worker owns at least one device allocator.
Registration adds no second memory charge.

Allocated capacity never shrinks. A read lease outside the registered prefix
or crossing a registration-region boundary uses ordinary asynchronous direct
I/O. Lavik does not raise the process's memlock limit. If the limit is unlimited
or unavailable, registration failure uses ordinary I/O without estimating a
smaller budget. SPDK still requires DMA-addressable memory and fails startup if
registration fails. It also uses only the preallocated arena for disk reads.

## Runtime library requirements

The official Standard and Minimal packages for x86_64 and ARM64 require
**glibc 2.38 or newer**. The `lavik`, `lavik-meta`, and `lavik-ctl` executables
reference symbols versioned `GLIBC_2.38`. Run `getconf GNU_LIBC_VERSION` in the
target environment. For containers, check glibc inside the image and the
kernel on the host. Switching to Minimal leaves the glibc requirement unchanged.

[Lavik Admin's SSH deployment preflight](lavik-admin.md#prepare-ssh-hosts-and-create-a-cluster)
checks the same glibc minimum on each remote target.

Both v0.7.0 variants require `libxml2.so.2` (`libxml2` on Ubuntu 24.04).
The v0.7.0 standard package also needs `libnuma1` and `libuuid1` on Ubuntu.

Both current packages link libxml2 statically. The standard package also links
NUMA, UUID, libibverbs, its MANA and mlx5 providers, and libnl statically.

CI builds on Ubuntu 24.04. To verify the glibc symbol versions required by
a particular build, run the following in the extracted package directory.

```bash
for binary in lavik lavik-meta lavik-ctl; do
  printf '%s ' "$binary"
  readelf --version-info "$binary" | grep -oE 'GLIBC_[0-9.]+' | sort -Vu | tail -1
done
```

## Local builds

On Ubuntu 24.04 (x86_64 or ARM64), install build packages with the same script
used by release CI:

```bash
./scripts/install_build_deps.sh
```

The script invokes `sudo` only for apt when needed. Add `--dry-run` to inspect
the package list. Use `--with-bypass` for [DPDK/SPDK](#experimental-dpdk-networking)
or a [standard release package](#standard-packages-and-main-branch-ci).
Both modes include Bycorf's base dependencies. Follow the
[Lavik checkout steps](../../README.md#build-from-source) to initialize the
submodules. Lavik configures Bycorf as part of its own CMake build.

For a manual installation, start with the pinned
[Bycorf prerequisites](https://github.com/eloqdata/bycorf/blob/c0c871d74f974e5f8742f98cb8b0f0d0dd68a4bd/README.md#ubuntu-2404-prerequisites).
Use a C++23 compiler, CMake 3.20 or newer, Ninja, Git, GNU Make and the
OpenSSL headers and static libraries. The default io_uring build uses Make
to compile liburing. The Lavik installer also provides `pkg-config`, `python3`,
`golang-go`, `curl` and `xz-utils` for building and packaging. On other
distributions, install the equivalent packages.

For an embedded application, `lavik` or `lavik-ctl`, pass `--without-go` to
the installer and build only the desired targets. This works with either
value of `LAVIK_KERNEL_BYPASS`. A full build includes `lavik-meta`.

Building Meta's Raft archive requires CGO and the configured C compiler.
The archive, Go client fixtures and Go tests select and verify the Go toolchain
pinned by `raft/go.mod` (currently 1.26.8) when they run. The installer includes
a Go launcher by default. The first Go invocation may download the toolchain
and checksummed modules. CI uses `actions/setup-go` with the same module
file. No etcd service or submodule is required. Offline builders must
prepopulate the Go toolchain/module caches. Set
`-DLAVIK_GO_EXECUTABLE=/path/to/go` to select the Go launcher.

Optimized local builds use the current machine's instruction set by default:

```bash
./scripts/configure_release.sh
cmake --build build --target lavik lavik-meta lavik-ctl --parallel
```

Build on the deployment machine to enable CPU optimizations beyond the
portable release package's baseline. Performance gains depend on the workload
and toolchain; benchmark with representative traffic. These binaries may not
run on CPUs with fewer instruction-set features, so use a shared CPU target
when building for a fleet of different machines.

Additional arguments are forwarded to CMake, for example
`./scripts/configure_release.sh -DLAVIK_KERNEL_BYPASS=ON` after installing and
initializing the bypass dependencies below. Build the selected targets with
`cmake --build build --parallel` after configuration. The configure scripts
set bypass to `OFF` by default on every run, so pass the `ON` override each time
you reconfigure a bypass build. `cmake --build` does not accept CMake `-D`
options.

`LAVIK_KERNEL_BYPASS` defaults to `OFF`. Set `-DLAVIK_KERNEL_BYPASS=ON` to
include DPDK networking and SPDK storage in `lavik`. The same build produces
`lavik-meta` with kernel TCP and io_uring only. It links neither the bypass
libraries nor the private FreeBSD stack. For a Meta-only build, leave bypass
disabled to skip configuring the Data server's bypass dependencies.

This configures `LAVIK_MARCH=native`, including Bycorf, mimalloc, and the
Abseil CRC translation units used by the durable storage format. The latter is
important because Abseil compiles its hardware CRC engine only when the target
exposes the required instruction macros; leaving those translation units at
the compiler baseline silently selects its generic table implementation.

The S3 and Azure Blob clients parse UTF-8 listing responses with the pinned
`third_party/libxml2` submodule. Both package variants build the thread-safe
tree parser statically. Hosts running these builds need no system libxml2.
Update the submodule and rebuild the binaries to pick up parser fixes.
Standard package builds isolate pkg-config from optional host libraries
such as libarchive, which can introduce a shared libxml2 dependency. Use
a clean build tree if packaging detects one from an earlier configuration.

OpenSSL is linked statically, so the resulting executable does not depend on
`libssl.so` or `libcrypto.so`. The build machine still needs the OpenSSL
headers and static archives (`libssl-dev` on Ubuntu, which provides `libssl.a`
and `libcrypto.a`).

For a different local CPU target, configure CMake directly with
`-DLAVIK_MARCH=<target>`. An empty value disables the explicit `-march` flag.

Command latency tracing is enabled at runtime through `CONFIG SET`; it needs
no special build. See [online latency diagnostics](metrics.md#online-latency-diagnostics).

Use `-DLAVIK_BYCORF_SOURCE_DIR=/absolute/path/to/bycorf-worktree` to build and
test a separate Bycorf checkout without replacing the repository's submodule.
The default remains the pinned `bycorf/` checkout. Record both revisions when
comparing performance with an alternate runtime.

The pinned runtime is hosted at [eloqdata/bycorf](https://github.com/eloqdata/bycorf).
In an existing checkout, refresh the locally cached submodule URL before updating:

```bash
git submodule sync -- bycorf
git submodule update --init bycorf
```

When aggressive optimization is enabled, CMake's IPO support configures both
compilation and linking for the non-Debug server and every bundled runtime
library that feeds it, including Bycorf and the C libraries. Test-only
executables omit IPO because their deliberately oversized coroutine stress
cases can trigger GCC compiler failures; they still link against the optimized
production libraries. Clang test links enable its LLVM bitcode reader without
compiling the test sources with IPO. Debug builds also omit IPO to keep iteration time
predictable. LTO is not required for functional correctness.

Bycorf's public CMake target enables `-foptimize-sibling-calls` for GCC,
including Debug builds. Immediate coroutine calls and returns rely on this
option to bound native stack use; it does not enable general optimization or
disable Debug assertions. Do not override it with `-fno-optimize-sibling-calls`
on coroutine translation units. Runtime transfers and completed I/O resume
directly, without an intermediate dispatcher. Keep the bounded-stack Task and
grouped-recovery regressions in toolchain validation; sanitizer guidance is
[below](#addresssanitizer-builds).

The release build produces `lavik`, `lavik-meta`, and the Raft-free
`lavik-ctl` operator client. `lavik-meta` and `lavik-ctl` provide direct
administration and cluster readiness. To build them from an existing build
directory:

```bash
cmake --build <build-dir> --target lavik-meta lavik-ctl
```

The downloadable release archive below includes all three executables.

### Linking an embedded application

The [standalone C++ example](../../examples/embedded/main.cpp) opens a data
file, writes and reads a string in logical DB 3, checks both the command reply
and the host status, and closes the database. From the repository root on Linux:

```bash
cmake -S examples/embedded -B build/example -G Ninja -DCMAKE_BUILD_TYPE=Release
cmake --build build/example --target embedded_example
data_file=$(mktemp)
truncate -s 256M "$data_file"
build/example/embedded_example "$data_file"
```

The program prints `hello`. Run it again with the same path to reopen the file.
Omit the second argument to `Execute` to use DB 0.

With the source checkout and its submodules available under `vendor/lavik`,
a C++ application can consume the embedded target in its CMake project:

```cmake
add_subdirectory(vendor/lavik EXCLUDE_FROM_ALL)
target_link_libraries(my_app PRIVATE lavik::embedded)
```

Include `lavik/db.h` and pass the paths of exclusively provisioned Lavik data
files to `lavik::DB::Open`. Use the returned handle on application threads.
Call `Close()` explicitly to observe flush errors. The
[embedded host](../architecture/17-embedded-host.md) describes result ownership,
supported operations and lifecycle.

### Experimental DPDK networking

DPDK startup requires an EAL memory allowance after storage initialization.
Insufficient capacity prevents Redis readiness and logs the per-NUMA deficit,
budget breakdown, and host hugepage counts. See the
[startup memory allowance](../../bycorf/docs/dpdk-prototype.md#startup-memory-allowance)
for sizing and diagnostics.

On Ubuntu 24.04, install the additional build dependencies before configuring
bypass support:

```bash
./scripts/install_build_deps.sh --with-bypass
```

This covers [Bycorf's DPDK/SPDK prerequisites](https://github.com/eloqdata/bycorf/blob/c0c871d74f974e5f8742f98cb8b0f0d0dd68a4bd/README.md#optional-dpdk-and-spdk-backends),
including Clang 18 for the FreeBSD stack and `python3-jinja2` and
`python3-tabulate` for SPDK's RPC generator. For standard release packages it also
installs `libibverbs-dev`, `libnl-3-dev` and `libnl-route-3-dev` alongside
`libnuma-dev` and `uuid-dev` for their static archives.
Installing these packages leaves the local DPDK driver selection at TAP,
ring and virtio. For Azure, see [standard packages](#standard-packages-and-main-branch-ci).

The pinned Bycorf includes an optional FreeBSD/DPDK IPv4 TCP backend for
AArch64 and x86-64. The default network backend remains Linux TCP/io_uring.
Initialize the required dependencies explicitly; SPDK uses Bycorf's direct DPDK
submodule, so its nested DPDK checkout is not needed:

```bash
git submodule update --init bycorf third_party/mimalloc third_party/libxml2
git -C bycorf submodule update --init third_party/liburing third_party/abseil \
  third_party/spdk third_party/dpdk
git -C bycorf/third_party/spdk submodule update --init isa-l isa-l-crypto
cmake -S . -B build-dpdk-net -G Ninja \
  -DCMAKE_BUILD_TYPE=RelWithDebInfo -DLAVIK_ENABLE_OPT=OFF \
  -DCMAKE_C_COMPILER=clang-18 -DCMAKE_CXX_COMPILER=clang++-18 \
  -DBYCORF_SPDK_C_COMPILER=gcc-13 \
  -DBYCORF_SPDK_CXX_COMPILER=g++-13 \
  -DLAVIK_KERNEL_BYPASS=ON -DBUILD_TESTING=OFF
cmake --build build-dpdk-net --target lavik -j4
```

To test Lavik against a separate Bycorf checkout, add
`-DLAVIK_BYCORF_SOURCE_DIR=/absolute/path/to/bycorf-worktree` to the configure
command above. Initialize the bypass dependencies in that checkout as well.
Record both repository revisions when validating the integration.

On AArch64, the pinned SPDK ISA-L Crypto dependency requires GCC. Bycorf's
separate SPDK compiler settings keep Lavik and DPDK on Clang while configuring
SPDK and its nested libraries with GCC. The private FreeBSD stack is also built
separately with Clang by the BSD build helper, so both compiler toolchains are
required. CMake invokes the BSD build helper automatically; Python 3 remains a
build dependency. See Bycorf's
[prototype runbook](../../bycorf/docs/dpdk-prototype.md) for prerequisites, TAP
setup, physical-device selection, poll/adaptive mode,
and queue configuration. The default device is a virtual TAP. Ordinary data
files use `--storage=uring`; the bypass build also supports
`--storage=spdk` and `spdk://` NVMe paths. Select `--network=dpdk` explicitly;
compiling support alone leaves the default kernel network active. Use a fresh
disposable file and disable the metrics listener with
`--metrics-port=0` for the initial standalone SET/GET run. Bind Lavik to the
configured stack address and configure the TAP after initialization as described
in the Bycorf runbook. Pin memtier to CPUs outside the server worker set; for
example, keep it off CPUs 0 and 1 when those CPUs run two Lavik workers.

TLS, replication, and cluster use are outside this prototype's validation scope.
Lavik's replication handoff and application paths that operate directly on
Linux descriptors have not been ported to the DPDK backend. BSD socket handles
must stay on their owning worker and use Bycorf's stream operations.

The default DPDK build supports up to 128 network workers. Set
`-DBYCORF_DPDK_MAX_WORKERS=N` to change this capacity (1–1023); Bycorf builds a
matching FreeBSD stack and DPDK with `N+1` lcore registration slots, and links
SPDK against that same DPDK. An external `BYCORF_DPDK_PREFIX` must have enough
slots or configuration fails. This is a build capacity, not the active thread
count; `--threads` chooses that at startup. RSS still requires a queue pair per
worker; hash steering can use fewer queues. See Bycorf's
[worker capacity guide](../../bycorf/docs/dpdk-prototype.md#worker-capacity).

### Runtime backend selection

Build with `-DLAVIK_KERNEL_BYPASS=ON` to include all four
combinations in one executable. Startup defaults are `--network=kernel
--storage=uring`, independent of build capabilities.

| Network | Storage | Flags |
|---|---|---|
| Kernel TCP | Kernel file/block I/O | `--network=kernel --storage=uring` |
| Kernel TCP | SPDK NVMe | `--network=kernel --storage=spdk` |
| DPDK/FreeBSD TCP | Kernel file/block I/O | `--network=dpdk --storage=uring` |
| DPDK/FreeBSD TCP | SPDK NVMe | `--network=dpdk --storage=spdk` |

SPDK selection requires every `--data-file` to use `spdk://`; io_uring requires
kernel paths. Unsupported compiled capabilities and mismatched paths fail
before device initialization. Existing SPDK launch commands must now include
`--storage=spdk`, and existing DPDK network commands must include
`--network=dpdk`. Backend selection is not a live `CONFIG SET` option.

For a complete release-package startup example, device binding, hugepage
configuration, and host restoration, follow [SPDK storage](spdk-storage.md).

Device binding remains an operator step. Supply the complete selected NIC and
NVMe allowlist in `BYCORF_EAL_ARGS` before launch; either accelerator can be the
first EAL user. With neither selected, EAL and its device discovery are inactive.
Changing modes requires a clean process stop and appropriate device binding.
The private TCP stack still has the prototype compatibility limits above.

The disposable-file regression covers kernel networking and recovery:

```bash
python3 tests/runtime_backends_smoke.py build-dpdk-net/lavik
# Optional TAP test, without physical NIC rebinding:
sudo python3 tests/runtime_backends_smoke.py build-dpdk-net/lavik --dpdk
```

With `BUILD_TESTING=ON` and `LAVIK_KERNEL_BYPASS=ON`, CTest also registers
`lavik_dpdk_control` to check data-listener placement and outgoing control-worker
connections over a temporary TAP. It runs serially and skips with exit code 77
when `iproute2`, access to `/dev/net/tun`, or effective `CAP_NET_ADMIN` and
`CAP_NET_RAW` capabilities are unavailable, or `bycorfdp0` already exists.
Once these prerequisites pass, runtime failures fail the test. It does not
rebind physical NICs.

### AddressSanitizer builds

AddressSanitizer builds use Clang so coroutine symmetric transfers remain tail
calls under sanitizer instrumentation:

```bash
./scripts/build_asan.sh
ctest --test-dir build_asan --output-on-failure
```

The script defaults to `clang-18` and `clang++-18`. Override them with
`LAVIK_ASAN_CC`, `LAVIK_ASAN_CXX`, and use `LAVIK_ASAN_BUILD_DIR` to select
a different build directory. It enables the non-packageable fault-server
variant so crash-safety hooks remain available even though RelWithDebInfo may
define `NDEBUG`.

Tests place disposable data under `/tmp` by default. Set
`LAVIK_TEST_DATA_DIR` to an existing, writable directory to relocate test
devices, logs, snapshots, and other generated artifacts for CTest, direct
test-binary, shell, and Python test runs:

```bash
LAVIK_TEST_DATA_DIR=/path/to/test-data \
  ctest --test-dir <build-dir> --output-on-failure
```

An unset or empty value uses `/tmp`. Trailing directory separators are
accepted. An explicit work-directory argument to a Python harness takes
precedence over this environment variable. The focused failover gates inherit
the same setting; their auxiliary Unix sockets use short build-directory
paths to stay within the platform's socket-name limit.

The focused large-Hash durability suite uses its own temporary 128 MiB files
and local child servers. Run it against a Debug build or a test build configured
with `LAVIK_ENABLE_TEST_FAULTS=ON` to exercise the crash injections:

```bash
cmake --build bld-clang18-debug --target lavik lavik_list_e2e_test -j 8
ctest --test-dir bld-clang18-debug -R '^lavik_large_hash_durability_e2e$' --output-on-failure
```

Substitute your configured build directory. This suite covers large Hash
command compatibility, extent durability, grouped writes and bounded-device
reclamation. The dedicated grouped-storage suites cover additional graph
publication, relocation and snapshot boundaries.
Crash cases require exit code 86 at their armed boundary; ordinary
release builds without test instrumentation skip those cases and the injected
storage-admission failure case. Bounded-device reclamation and command-level
RESP OOM cases run without fault instrumentation. The grouped side-index
memory/admission tests are part of `lavik_unit_tests`.

The grouped-storage recovery suite constructs its own temporary disk images
and starts local child servers. It exercises actual group-record recovery,
transaction decisions, GC and snapshot lifetimes without touching configured
benchmark devices:

```bash
cmake --build bld-clang18-debug --target lavik lavik_grouped_recovery_e2e_test -j 8
ctest --test-dir bld-clang18-debug -R '^lavik_grouped_recovery_e2e$' --output-on-failure
```

Finish linking the child server before running either integration suite; do
not rebuild that executable while its test fixture starts server processes.
The foreground suites use the actual command handlers and their own temporary
devices, including oversized elements, transaction failure and cold restart:

```bash
cmake --build bld-clang18-debug --target lavik lavik_grouped_hash_write_e2e_test lavik_grouped_ordered_write_e2e_test -j 8
ctest --test-dir bld-clang18-debug -R '^lavik_grouped_(hash|ordered)_write_e2e($|\.)' --output-on-failure
```

The Hash and ordered write executables register each GoogleTest case with
CTest under the `lavik_grouped_hash_write_e2e.` and
`lavik_grouped_ordered_write_e2e.` prefixes, including parameterized cases.
Each case has a five-minute deadline and runs serially on its host. CI can
distribute the cases across its isolated runners; newly added cases are
discovered automatically. The opt-in large RDB stress invocation below remains
separate from ordinary CTest execution.

The collection write-concurrency suite uses cold compact and grouped records
and deterministic Debug pauses to verify that unrelated keys progress while
the same key stays locked. Grouped cases cover page preparation, Sorted Set
member-index preparation, oversized extent IO and shutdown during that IO.
It also checks command semantics, TTL, WATCH, EXEC/Lua, cold recovery and grouped
promotion. Creation cases cover missing keys, compact and directly grouped
values, both Sorted Set indexes, oversized extents, expired/deleted predecessors
and allocation failure before publication:

```bash
cmake --build bld-clang18-debug --target lavik lavik_compact_collection_write_e2e_test -j 8
ctest --test-dir bld-clang18-debug -R '^lavik_compact_collection_write_e2e$' --output-on-failure
```

Hash, Set, List and Sorted Set automatically promote to grouped storage at
16 KiB of encoded collection data in both ordinary and Debug builds. Promotion
does not need an environment switch. Debug/fault builds additionally provide
the crash and admission hooks exercised by the integration tests.
The current adapter and integration limits are documented in
[Grouped collections](../architecture/09-grouped-collections.md).

### Adding deterministic fault sites

Use `include/lavik/fault_injection.h` for internal crash, allocation-failure
and scheduling hooks. Its single build policy enables hooks in Debug or with
`LAVIK_ENABLE_TEST_FAULTS=ON`; ordinary Release builds erase the hook bodies
and their arguments, including environment lookups and injected suspension
points. Set fault environment variables before launching the server, not
concurrently with its workers.

```cpp
LAVIK_FAULT_BAD_ALLOC("LAVIK_FAIL_GROUP_HANDOFF_KEY", key);
LAVIK_MAYBE_CRASH_AT("group-batch-before-root");
LAVIK_FAULT_INJECT(
    if (LAVIK_FAULT_MATCHES("LAVIK_TEST_PAUSE_KEY", key)) {
      // Keep the existing coroutine, lock ownership and error handling.
      auto status = co_await bycorf::SleepFor(worker, delay);
      if (!status.ok()) co_return status;
    });
```

Use `LAVIK_FAULT_MATCHES_NTH` for an exact key plus a one-based position
within the current operation. It does not introduce a shared hit counter.
Keep fault effects inside the existing rollback/commit boundary.
`LAVIK_FAULT_INJECT` introduces a block, not a coroutine or lambda;
cross-scope diagnostic declarations and outer-loop `break`/`continue` need
the central `#if LAVIK_FAULTS_ENABLED` guard instead. The crash selector
`LAVIK_CRASH_POINT` is cached on first use and terminates with exit code 86
without flushing or unwinding.

The `lavik_fault_injection_*` CTest cases independently compile the helper
in Debug, ordinary Release and fault-enabled Release modes. Integration
fixtures that require a hook must skip against ordinary Release servers.

### TTL index memory reclamation

The Tomb Raider suite checks that TTL expiration and tombstone reaping release
retained index memory. It writes 102,400 inline keys of 1 KiB each (100 MiB of
key bytes), with one-byte values:

```bash
cmake --build build-clang --target lavik lavik_tomb_raider_e2e_test -j 8
ctest --test-dir build-clang -R '^lavik_tomb_raider_e2e$' --output-on-failure
```

Substitute the configured build directory as needed. The suite owns a
temporary 1 GiB data file under `/tmp`, pauses defrag, and checks `used_memory`
after all expiring keys have been reaped. One permanent key remains. It can
take several minutes and has a 600-second CTest timeout. Process RSS is reported
separately as `used_memory_rss` and is not the reclamation assertion.

### Large collection stress tests

The opt-in aggregate-size tests exercise collections whose encoded contents
exceed 1 GiB, without a single aggregate import or COPY buffer:

```bash
cmake --build bld-clang18-debug --target lavik_replica_abort_reclaim_e2e_test lavik_grouped_ordered_write_e2e_test lavik -j 8
bld-clang18-debug/lavik_replica_abort_reclaim_e2e_test --large-list
bld-clang18-debug/lavik_replica_abort_reclaim_e2e_test --large-hash
LAVIK_RUN_LARGE_RDB=1 bld-clang18-debug/lavik_grouped_ordered_write_e2e_test \
  bld-clang18-debug/lavik \
  --gtest_filter=GroupedRdbStreamE2e.LargeListOverOneGiBImportsAndExportsWithoutAggregate
```

These are correctness tests, not throughput benchmarks. They use temporary
files under `/mnt/dev`, require several GiB of free space per concurrent test,
and can take tens of minutes with Debug instrumentation. The native tests use
8 GiB sparse device files. The RDB test additionally retains input and output
files, validates every exported item, and performs a cold restart; its longer
startup/shutdown deadlines apply only to this opt-in case. A failed large RDB
case preserves its files and phase logs for diagnosis. Do not point these
fixtures at an existing database or benchmark block device.

### Cluster fault tests

Cluster fault tests use a dedicated build and bounded tier runner:

```bash
cmake -S . -B build_cluster_fault -DCMAKE_BUILD_TYPE=Debug \
  -DLAVIK_ENABLE_OPT=OFF \
  -DBUILD_TESTING=ON -DLAVIK_ENABLE_TEST_FAULTS=ON
./scripts/run_cluster_fault_tests.sh --tier model
./scripts/run_cluster_fault_tests.sh --tier integration
./scripts/run_cluster_fault_tests.sh --tier soak --duration 600
```

See [`tests/cluster/README.md`](../../tests/cluster/README.md) for the
determinism boundary, invariant matrix, trace/replay commands, and hardware
allowlist rules. The CTest labels are `cluster-model`,
`cluster-integration`, `cluster-soak`, and `cluster-hardware`.

## Continuous integration

The [CI workflow](../../.github/workflows/ci.yml) runs on pull requests, manual
dispatch, and pushes to `main` and numeric `major.minor` maintenance branches
such as `0.8`. A merge triggers a fresh run on the resulting branch commit.
Maintenance branch pushes do not publish nightly packages.

Formatting and CI-runner regression checks run independently.
AMD64 and ARM64 each build the complete software test runtime
once, then distribute it to six isolated runners of the same architecture.
All registered CTest, native large-List/Hash, >1 GiB RDB, and vendored Valkey TCL
coverage runs on both architectures; there is no separate reduced PR tier.

Independent `Admin tests (amd64)` and `Admin tests (arm64)` jobs run the
JavaScript, remote-helper and demo download suites with Node 24.15.0 and Python 3.12,
without building Lavik. Release packaging checks the archived Admin assets,
launcher and runtime, and runs the packaged-service smoke test; it does not
run the source functional suites. To run those locally with the same tools:

```bash
node --test admin/test/*.test.mjs
python3 admin/test/remote_test.py
python3 admin/test/quickstart_download_test.py
```

The shared Meta failover and recovery fault matrices run in Cluster mode.
Single keeps representative multi-database handoff, rebuild, recovery, and
fencing cases, plus its distinct client-command coverage; hostname cases also
exercise Single handoff and Candidate Recovery. Managed-command fault gates
exercise shared durability boundaries in Single and keep representative Cluster
authority cuts alongside both modes' command semantics. Sentinel transport and
address-mapping cases use real clients, while shared authentication and TLS
failover scenarios run once. Direct listeners retain their dedicated TLS
handshake matrix. These choices live in the CTest registrations and gate
scenarios, so local full runs and CI use the same coverage boundary.

Builds use Clang 18, Debug, `BUILD_TESTING=ON`,
`LAVIK_ENABLE_TEST_FAULTS=ON`, and `LAVIK_ENABLE_OPT=OFF`. Debug is required
for the Meta fault gates; the Data fault option alone does not enable them.
The workflow fetches the exact public Bycorf and mimalloc gitlinks and pinned
runtime dependencies, without a deploy key or persisted checkout credentials.
SPDK is not part of this software build. The architecture-specific compiler
cache accelerates later builds; a cache miss still builds every target.

Redis, RedisShake, and hash-pinned redis-py are installed before configuration
under `build_ci/test_tools`. The compressed runtime bundle includes these peers,
Debug binaries and symbols, shared test libraries, generated CTest metadata, and
private working directories; compilation intermediates are omitted. Each shard
checks the source revision, architecture, original workspace/build paths, and
CTest inventory before testing. Builders and shards must use the same absolute
workspace path because both CTest and test binaries reference source fixtures.
The Go Raft race test still runs `go test -race`, so shards also provision the
pinned Go toolchain and C compiler.

The runner discovers the actual CTest inventory on each invocation. A
deterministic duration-based planner assigns every case and the four external
suites to exactly one shard. `scripts/ci_test_durations.json` contains scheduling
estimates, not a coverage allowlist: new tests are included automatically using
family defaults. Fixture dependencies stay together. Estimates can be refreshed
from recorded timings when suites change; each run saves the full assignment
and inventory fingerprint in `plan.json`.

Run the complete suite locally after building all targets:

```bash
./scripts/run_ci_tests.sh build_ci
```

Inspect a six-shard plan without starting servers, or execute one shard:

```bash
./scripts/run_ci_tests.sh build_ci --shard-index 0 --shard-count 6 --plan-only
./scripts/run_ci_tests.sh build_ci --shard-index 0 --shard-count 6
```

Do not run shards concurrently on one host without additional isolation. Each
CI shard has its own VM and runs CTest serially: fixed ports, large disk images,
and timing-sensitive fault scenarios remain isolated. Tested servers still use
multiple workers; fixtures with more than two workers disable CPU pinning on
small runners. Bycorf's registered software regressions remain included.

The runner continues its assigned external suites after a CTest failure and
returns nonzero if any suite fails. The ordinary CTest report marks the opt-in
large RDB case skipped inside its GTest executable; its explicit execution has
a separate log. The three memory-heavy codec cases also remain enabled.

CI enables the hardware safety gate using an unmounted private file-backed
loop device and detaches it on exit. Raw-device/SPDK testing still requires a
hardware host. Local runs skip this gate unless `LAVIK_CLUSTER_HARDWARE_OPT_IN=1`
and a valid `LAVIK_CLUSTER_SCRATCH_DEVICE` are supplied.

Provide several GiB of free space for scratch files under `/mnt/dev` and `/tmp`,
and enable io_uring with sufficient memlock. CI prepares those on disposable
VMs. Local callers can set `LAVIK_TEST_DATA_DIR` to another writable directory.
Logs, JUnit, and plans are under `<build>/test-results/`, with
`shard-N-of-M/` subdirectories for partitioned runs. Per-architecture/shard
artifacts are retained for seven days; build bundles for one day.
The software test command is capped at 80 minutes within the 90-minute shard
job, leaving time to upload diagnostics when a shard times out.
The existing required check names `Tests (amd64)` and `Tests (arm64)` are
preserved as completion gates. Each requires its own architecture's build,
six shards, and Admin job to succeed; failure, cancellation, or skipped work
cannot report a passing test gate. Each architecture's shards start after its
own build succeeds, and its gate waits only for that architecture's jobs.

The RedisShake ScanReader integration test additionally needs RedisShake on
PATH (or `-DLAVIK_REDIS_SHAKE_EXECUTABLE=/path/to/redis-shake`) and Meta enabled.
The ScanReader destination must accept RDB 11 payloads (Redis 7.2 or newer).
CI builds pinned, checksummed Redis 7.2.14 using
`scripts/install_test_redis.sh <destination-directory>` and installs the
pinned, checksummed RedisShake v4.6.2 binary using
`scripts/install_test_redisshake.sh <destination-directory>` on x86_64 and ARM64.
Local configurations without this optional test client omit that test; it is
not a Lavik runtime dependency.

## Source formatting

See the [contributing guide](../../CONTRIBUTING.md#set-up-formatting-once)
for the pinned pre-commit formatter, installation, quick formatting commands,
and the commit workflow.

The CMake `format` and `format-check` targets use a system installation only
when it reports exactly version 23.1.1. This exact check prevents a local tool
upgrade from silently rewriting unrelated code. The pre-commit hook is the
portable path when that system binary is unavailable.

## Downloadable release package

```bash
./scripts/package_release.sh
```

The packaging script builds `lavik`, `lavik-meta`, and `lavik-ctl` in Release
mode, statically links libxml2, OpenSSL and the GNU C++/compiler runtimes, strips staged
copies, verifies each executable's linkage and `--help`, and writes a versioned
server archive and `.tar.gz.sha256` file under `dist/`. The checksum uses a
relative archive name so `sha256sum --check *.sha256` works after downloading.
The archive carries `LICENSE` (the shared Apache-2.0 text) and
`THIRD_PARTY_NOTICES`, which includes the project's `NOTICE`, upstream
attributions, and other license terms. `scripts/package_notices.py` collects
these from the pinned native sources, Meta's Go dependency graph and toolchain,
and the Ubuntu packages owning the selected static OpenSSL and GNU runtime
archives. Standard packages additionally include DPDK/SPDK and FreeBSD notices
and the copyright files for the Ubuntu packages owning the static NUMA,
UUID, rdma-core and libnl archives. To rebuild with replacement libraries,
install the corresponding development archives and run the standard packaging
command in a fresh build tree. The `BYCORF_DPDK_STATIC_ARCHIVES` entry in
`CMakeCache.txt` records the archives used for linking and notice collection.
The collector conservatively retains notices within enabled dependency trees;
it is not an inventory of individual objects retained by the linker.
Required notice inputs must be present or packaging fails. Packaging uses
Ubuntu-provided OpenSSL/GNU archives and their installed copyright files;
custom dependency distributions require adapting the collector's inputs.
When adding a native dependency, update the collector's explicit manifest.
Go modules are discovered automatically with the pinned toolchain and
`go list -mod=readonly -deps ./bridge`.
It explicitly configures `BUILD_TESTING=OFF`; CMake also rejects
`LAVIK_ENABLE_TEST_FAULTS=ON` whenever testing is off. Meta and the operator
client are unconditional parts of the build graph.

Unlike a local build, a package never selects `native` by default. The `minimal`
variant uses the compiler's default CPU target on both x86_64 and aarch64,
with no explicit `-march` flag for Lavik. The standard package uses the fixed
targets listed below.

For `minimal`, the script explicitly passes `-DLAVIK_MARCH=` so that
CMake's local `native` default and cached CPU targets cannot leak into the
package. Check the release toolchain's default target: it determines the CPU
baseline when `-march` is omitted. On GCC, `c++ -Q --help=target` reports it.
Toolchain files and externally supplied compiler flags must also be considered.

Override the Lavik target with `LAVIK_PACKAGE_MARCH` when producing a package
for a specific fleet; an explicitly empty value selects the compiler default
on either architecture. This does not lower DPDK/SPDK's CPU requirements in a
standard package. Other useful overrides are `LAVIK_PACKAGE_BUILD_DIR`,
`LAVIK_PACKAGE_OUTPUT_DIR`, and `LAVIK_PACKAGE_JOBS`.
`LAVIK_PACKAGE_VERSION=nightly` selects stable nightly archive names and writes
the CMake project version plus `-dev` to `VERSION`, matching the executables.
For example, a project version bump from `0.1.0` to `0.1.1` changes nightly's
`VERSION` from `0.1.0-dev` to `0.1.1-dev`. `REVISION` records the full source
commit. Local packages without a channel override keep their Git-described
archive name and `VERSION`; that description excludes the moving `nightly` tag.
For a tagged release, set `LAVIK_PACKAGE_TAG=v0.1.0-beta.1` instead. This takes
precedence over `LAVIK_PACKAGE_VERSION`, uses the exact tag for the archive and
`VERSION`, and sets the executable version to `0.1.0-beta.1`. The tag must
resolve to the checked-out commit and its numeric version must match
`project(lavik VERSION ...)` in `CMakeLists.txt`. Tags accept `vX.Y.Z` with an
optional SemVer prerelease suffix; build metadata (`+...`) is not supported.
Packaging explicitly resets the CMake version suffix to `-dev` for untagged
builds, or to the tag's suffix (empty for a stable release), so a reused build
directory cannot retain a previous release's suffix.

The bundled Abseil CRC32C engine requires both SSE4.2 and PCLMUL at compile time
to enable its x86 hardware implementation. A baseline `x86-64` build uses its
software implementation even on a CPU that supports these instructions;
`x86-64-v2` also lacks PCLMUL and therefore does not enable that engine.
Globally enabling these instructions raises the package's CPU requirements;
it does not provide runtime fallback for older x86 CPUs.

The release remains a normal Linux ELF executable and therefore uses the
platform C library. Build official artifacts in the oldest supported Linux
environment so their glibc requirement remains compatible with newer systems.

### Standard packages and main-branch CI

After installing the prerequisites and initializing the pinned submodules in
[Experimental DPDK networking](#experimental-dpdk-networking), build a package
with both network and storage bypass capabilities:

```bash
CC=gcc-13 CXX=g++-13 LAVIK_PACKAGE_KERNEL_BYPASS=ON ./scripts/package_release.sh
```

This produces a `lavik-<version>-linux-<arch>.tar.gz` archive containing
the same three server and client executables. Without this environment
variable the default is `OFF`, producing `lavik-<version>-linux-<arch>-minimal.tar.gz`. The script sets
the CMake option explicitly to prevent a previous build directory's setting
from leaking into the package. A standard
binary still starts with kernel TCP and io_uring; select `--network=dpdk`
and/or `--storage=spdk` to activate those capabilities.

Standard packages retain TAP, ring and virtio and add the NetVSC, MANA and
mlx5 poll-mode drivers for Azure. See [Bycorf's Azure setup](https://github.com/eloqdata/bycorf/blob/c0c871d74f974e5f8742f98cb8b0f0d0dd68a4bd/README.md#azure-accelerated-networking)
for the driver list and device requirements. The package selects these drivers explicitly
and sets `BYCORF_DPDK_STATIC_DEPS=ON` even if the build directory previously
disabled it. Local bypass builds also default to static NUMA and UUID, with
Bycorf's virtual drivers. Use `-DBYCORF_DPDK_STATIC_DEPS=OFF` for local system
linkage. Standard packages embed the MANA and mlx5 userspace providers.
The host still needs kernel drivers and access to the matching RDMA devices. NetVSC uses the VMBus driver and needs
`uio_hv_generic` for a device assigned to DPDK. Select an interface dedicated
to the user-space stack and keep the management interface on kernel TCP.

| Architecture | `minimal` target | Standard target (DPDK/SPDK) |
|---|---|---|
| x86_64 | Compiler default | `x86-64-v2` |
| aarch64 / ARM64 | Compiler default | `armv8-a+crc` |

Bypass dependencies have their own CPU baselines: the pinned DPDK uses
`platform=generic` (x86 `corei7`/SSE4.2; ARM `armv8-a+crc`). The bypass targets
above satisfy its public inline headers, including SPDK's DPDK adapter;
forcing that adapter to plain `x86-64` fails to compile. A bypass package does
not support every CPU allowed by plain compiler-default code.
The script overrides SPDK's independent native default through its supported
`TARGET_ARCHITECTURE` make variable, using the bypass target. It cleans previous
SPDK build outputs first because SPDK builds in its source tree and does not
track CPU flag changes. Do not build SPDK concurrently from another build directory
using the same checkout.

See [runtime library requirements](#runtime-library-requirements) for the
Ubuntu packages. Static OpenSSL and C++ runtime checks apply to all three
executables in either package variant.

[Ubuntu release packages](../../.github/workflows/release.yml) runs on every
push to `main` or a `v*` tag and can also be started with `workflow_dispatch`.
It builds on
native `ubuntu-24.04` (x86_64) and `ubuntu-24.04-arm` (aarch64) runners using
GCC 13. Each job verifies the extracted server archive, checks that Admin and
Node are absent, and runs kernel/io_uring SET/GET and recovery checks. The two
minimal jobs also build and extract the standalone Admin archive, compare its
client and metadata to the server package, and run an authenticated launcher
smoke test. Actions retains the archives and checksums for 30 days.
CI calls `scripts/package_release.sh` directly with the selected variant and
`LAVIK_PACKAGE_VERSION=nightly` for branch builds or `LAVIK_PACKAGE_TAG` for
version tags; tar creation, license inclusion, executable
checks and checksums are shared with local packaging.

After all four jobs succeed on `main`, a separate job updates the
[nightly prerelease](https://github.com/eloqdata/lavik/releases/tag/nightly).
It verifies all six archives and checksums before replacing the twelve assets,
moves the `nightly` tag to the built commit, and records that commit in the
release notes. Stable asset names keep download links unchanged:

```text
lavik-nightly-linux-x86_64.tar.gz
lavik-nightly-linux-x86_64-minimal.tar.gz
lavik-nightly-linux-aarch64.tar.gz
lavik-nightly-linux-aarch64-minimal.tar.gz
lavik-admin-nightly-linux-x86_64.tar.gz
lavik-admin-nightly-linux-aarch64.tar.gz
```

Each archive has a matching `.tar.gz.sha256` asset. A failed build does not
publish, and a completed build skips publication if `main` has already
advanced. Workflow runs are serialized so a new push cannot cancel an active
asset upload; GitHub keeps the newest pending run. Manual builds on other
branches upload Actions artifacts without updating nightly. The publication
jobs alone have `contents: write`; they use the workflow's `GITHUB_TOKEN`.
No scheduled build is needed: a push to main triggers the replacement.

### Standalone Lavik Admin

Run `./scripts/package_release.sh --with-admin` to build the minimal server
and `lavik-admin-<version>-linux-<arch>.tar.gz` together. Each archive gets
its own checksum. Only minimal builds accept this option so that the local
`lavik-ctl` uses the portable CPU baseline. Admin copies the stripped client,
version, revision, license and conservative notices from the minimal package.

`scripts/package_admin.sh` stages the launcher, browser, demo and monitoring
assets, SSH helper and `LAVIK-ADMIN.md` in the Admin directory. It downloads
Node.js 24.15.0 for the native Linux
architecture from nodejs.org, verifies the architecture-specific SHA-256 pinned
in the script, and includes its complete upstream license in both
`runtime/LICENSE` and `THIRD_PARTY_NOTICES`. Updating Node requires updating
both architecture digests together. Packaging needs `curl`, `ca-certificates`,
and `xz-utils`; the Ubuntu build-dependency installer includes them.

There is no runtime npm dependency, build-time frontend compilation, or
workspace/key inclusion. Admin state lives outside the archive. Run
`./lavik-admin` after extraction; Linux uses `runtime/bin/node`, while macOS
requires a separately installed Node.js 24.15+ and uses SSH to execute the
selected release's Linux client on the cluster hosts. Local OpenSSH (`ssh` and
`scp`) and remote Python 3 are required for deployment. No native macOS Data
or Meta binary is implied by the portable Admin launcher.

### Tagged releases

Commit the workflow and packaging changes before tagging: the workflow is
loaded from the tagged revision. Ensure `CMakeLists.txt` has the intended
numeric version (for example, `0.1.0`), then push one release tag:

```bash
git tag -a v0.1.0-beta.1 -m 'Lavik 0.1.0-beta.1'
git push origin v0.1.0-beta.1
```

Both annotated and lightweight tags are supported. All four package jobs must
succeed before the workflow creates a GitHub Release for that tag with six
archives and their checksums. For example, the standard x86_64 archive is
`lavik-v0.1.0-beta.1-linux-x86_64.tar.gz`; its executables report
`0.1.0-beta.1` with `--version`. Release notes include the source commit,
platform requirements, and GitHub-generated changes. Tags with a prerelease
suffix (`-beta.1`, `-rc.1`, etc.) create prereleases and do not become Latest;
tags without a suffix create regular releases with GitHub's automatic Latest
selection. Tag builds do not update nightly.

An invalid version tag, a mismatch with the CMake version, or a moved tag
fails the release path. Publication creates a new release only; it never
overwrites existing release assets. A failed build can be rerun from Actions;
if interrupted publication left a draft, inspect and remove that unpublished
draft before retrying. Once published, use a new tag for any changed contents.
Manual dispatch on a version tag follows the same release path.
