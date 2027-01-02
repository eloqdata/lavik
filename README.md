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

<div align="center">

# Lavik

### In-memory performance. NVMe-backed capacity. Redis-compatible.

Lavik is built around a simple idea: use high-performance NVMe storage instead 
of DRAM for the data capacity tier, then optimize every layer of the I/O path
until disk-resident workloads reach performance territory once reserved for
in-memory services.

**Keep the Redis interface. Break the memory-capacity ceiling.**

</div>

Other languages: [简体中文](README.zh-CN.md)

Lavik is a Linux C++23 key-value server that speaks RESP2 and RESP3. It keeps
a compact key index in DRAM and stores data on files, raw block devices, or
SPDK NVMe namespaces, so capacity scales with storage. Networking uses kernel
TCP with io_uring by default, with an optional
[experimental DPDK backend](docs/operations/building-and-packaging.md#experimental-dpdk-networking).

You can also [embed Lavik in a C++ application](docs/embedded/README.md)
and run commands in-process without a separate server.

## Highlights

- **Grow beyond RAM.** Keep a compact key index in memory and values on NVMe;
  serve hundreds of millions of keys from files, raw devices, or SPDK storage.
- **In-memory-class throughput.** With 10M keys, Lavik v0.9.0 reached
  **1.62M GET QPS** and **1.50M SET QPS**, exceeding the three in-memory peers’ peak
  throughput in that test. See [full results](#in-memory-redis-and-valkey).
- **Keep your Redis tools.** RESP2/RESP3, familiar data structures, Lua,
  transactions, Pub/Sub, authentication, TLS, and RDB import/export.
- **Atomic transactions on primaries and replicas.** Multi-key commands and
  `MULTI`/`EXEC` coordinate across workers; native replication preserves
  transaction atomicity on replicas. See [replication](docs/architecture/05-replication.md).
- **Use multiple cores and scale to a cluster.** Parallel workers, replication,
  Redis Cluster routing, and [Prometheus metrics](docs/operations/metrics.md).

## Benchmark

Browse the [performance reports](perf_reports/README.md) for full results,
test configurations, and methodology.

<a id="in-memory-redis-and-valkey"></a>

### Comparison with in-memory Redis, Valkey and Dragonfly

<a id="performance-at-a-glance"></a>

#### 2 vCPUs

On 2 vCPUs, Lavik v0.9.0 served 100M 1 KiB values from NVMe, peaking at **215,440 GET and 234,776 SET ops/s**. The same server also ran Lavik, Redis 8.12.2, Valkey 9.2.2 and in-memory Dragonfly 2.2.3 at 1M keys. Each point averages three 60-second windows.

<img src="perf_reports/lavik-vs-memory-databases/2vcpu-combined.svg" alt="2 vCPUs: GET and SET throughput and p99.9 latency for Lavik with 1M and 100M keys and Redis, Valkey and Dragonfly with 1M keys" width="800">

[2-vCPU test details and methodology](perf_reports/lavik-vs-memory-databases/README.md)
· [16-vCPU results](#16-vcpus)
· [Disk-backed comparisons](#disk-backed-kv-systems)

#### 16 vCPUs

On 16 vCPUs, a separate 32-vCPU client ran 32 threads at 160, 320, 640 and 1,280 connections. All four databases ran at 10M keys. Lavik also ran at 1B keys.

<img src="perf_reports/lavik-vs-memory-databases/16vcpu-combined.svg" alt="16 vCPUs: GET and SET throughput and p99.9 latency for Lavik with 10M and 1B keys and Redis, Valkey and Dragonfly with 10M keys" width="800">

At 1,280 connections, Lavik reached **1,621,390 GET and 1,502,212 SET ops/s** at 10M keys, and **1,543,655 GET and 1,374,990 SET ops/s** at 1B keys.

### Disk-backed KV systems

The [1TB storage comparison](perf_reports/lavik-storage-peers-1tb/README.md) tests
Lavik, Dragonfly, Garnet, Apache Kvrocks, Pika and Tendis on an Azure
Standard_L16aos_v5 VM with **1 billion keys and 1 KiB values**.
Results below use **320 connections** and **32 client threads**, with three 60-second
windows averaged per point, sorted by QPS for each command. QPS bars grow from left to right;
p99.9 latency bars grow from right to left on the same row. The full
**160/320/640/1280-connection** sweep is available in the linked report.

<img src="perf_reports/lavik-storage-peers-1tb/ranked-320.svg" alt="320 connections: paired horizontal QPS and p99.9 latency bars for each database, sorted by QPS within GET and SET" width="900">

See also the [100-million-record YCSB comparison with Aerospike](perf_reports/lavik-aerospike-ycsb/README.md),
covering the Lavik v0.4.0 source revision with io_uring on workloads A/B/C/D and their tail latencies.

## Installation

### Download a release

Start with a prebuilt package from [Releases](https://github.com/eloqdata/lavik/releases/latest).
Packages are available for **Linux x86_64 and ARM64 (aarch64)**. Use `minimal`
for kernel TCP and io_uring, or the standard package for DPDK/SPDK support.
Both variants require **glibc 2.38 or newer** (`GLIBC_2.38`) and Linux 6.1
or newer with io_uring enabled. For SSH deployments,
[Lavik Admin](docs/operations/lavik-admin.md#prepare-ssh-hosts-and-create-a-cluster)
checks these requirements on each target host.
Run `getconf GNU_LIBC_VERSION` on the target host and see the
[platform requirements](#release-hardware-and-platform-requirements).

For the browser UI, download `lavik-admin-<version>-linux-<arch>.tar.gz`
for the management machine and [start Admin](docs/operations/lavik-admin.md#start-from-a-release).
It includes Node.js and `lavik-ctl`. Older releases such as v0.7.0 bundle Admin
in the server archive.

To install the minimal v0.7.0 release on Ubuntu 24.04, run the following commands.

```bash
set -e
sudo apt-get update
sudo apt-get install -y curl ca-certificates libxml2

VERSION=v0.7.0
ARCH="$(uname -m)"             # x86_64 or aarch64
PACKAGE="lavik-${VERSION}-linux-${ARCH}-minimal"
RELEASE_URL="https://github.com/eloqdata/lavik/releases/download/${VERSION}"
curl -fLO "${RELEASE_URL}/${PACKAGE}.tar.gz"
curl -fLO "${RELEASE_URL}/${PACKAGE}.tar.gz.sha256"
sha256sum --check "${PACKAGE}.tar.gz.sha256"
tar -xzf "${PACKAGE}.tar.gz"
sudo install -m 0755 "${PACKAGE}/lavik" "${PACKAGE}/lavik-meta" \
  "${PACKAGE}/lavik-ctl" /usr/local/bin/
lavik --version
```

For DPDK/SPDK, download the package without the `-minimal` suffix and also
install `libnuma1` and `libuuid1` on Ubuntu. See the
[SPDK storage guide](docs/operations/spdk-storage.md) for device setup.
Development builds are available from [Nightly](https://github.com/eloqdata/lavik/releases/tag/nightly).
After installing, continue to [Quick Start](#quick-start).

### Release hardware and platform requirements

| Package | Backends included | x86_64 CPU target | ARM64 CPU target |
|---|---|---|---|
| `lavik-<version>-linux-<arch>-minimal.tar.gz` | Kernel TCP and io_uring | Compiler default (`x86-64` with the CI toolchain) | Compiler default |
| `lavik-<version>-linux-<arch>.tar.gz` | Kernel TCP/io_uring, DPDK networking, and SPDK storage | `x86-64-v2` | `armv8-a+crc` |

Nightly uses `nightly` as the filename version so download URLs stay stable.
The archive's `VERSION` and `REVISION` files identify the source build.
Executable names are the same in both variants: `lavik`, `lavik-meta`, and
`lavik-ctl`. Only the standard package's `lavik` binary includes DPDK and
SPDK. Both packages use kernel TCP and io_uring for `lavik-meta`.
Minimal rejects `--network=dpdk` and `--storage=spdk` with a
configuration error; `--network=kernel` and `--storage=uring` remain available.

Neither CI variant uses `-march=native`. On x86, the standard package requires
all x86-64-v2 features, including SSE3, SSSE3, SSE4.1, SSE4.2, POPCNT,
CMPXCHG16B, and LAHF/SAHF in 64-bit mode. CPUs or VMs lacking any of these
features must use `minimal`. On ARM64, the standard package additionally
requires the CRC32 instruction extension. The requirement applies to the
package even when bypass is not selected at startup.

Prebuilt packages use these CPU targets for portability across supported
machines. To enable additional CPU optimizations available on your deployment
machine, [build from source](#build-from-source) there with
`./scripts/configure_release.sh`, which uses `-march=native`, followed by
`cmake --build build --parallel`. Performance gains
depend on the workload and toolchain; the resulting binaries may not run on
CPUs with fewer instruction-set features.

Both variants require **Linux 6.1 or newer** with usable io_uring for `lavik`
and `lavik-meta`, including when DPDK/SPDK is selected. Worker initialization
requires `IORING_SETUP_DEFER_TASKRUN`, introduced in Linux 6.1, with no fallback
to older kernels. This is the API compatibility floor, not a tested-kernel
matrix; see [Kernel requirements](docs/operations/building-and-packaging.md#kernel-requirements).

The official x86_64 and ARM64 builds of `lavik`, `lavik-meta`, and `lavik-ctl`
require **glibc 2.38 or newer**. If the loader reports `GLIBC_2.38 not found`,
check the glibc version where the binary runs (inside the container for
container deployments).

Both v0.7.0 variants of `lavik` need `libxml2.so.2`. The v0.7.0 standard
package also requires `libnuma1` and `libuuid1` on Ubuntu.

Current packages link libxml2 statically. The standard package also links
NUMA, UUID and the RDMA providers statically. Its DPDK drivers include TAP,
ring, virtio, NetVSC, MANA and mlx5.
The host still needs the corresponding kernel drivers and device access.
Kernel TCP and io_uring remain the defaults. Select and provision DPDK or
SPDK explicitly.
SPDK mode requires an SPDK-accessible NVMe device. Follow the
[SPDK storage guide](docs/operations/spdk-storage.md) for device binding,
hugepage setup, a release-package launch command, and host restoration.

See [Building and packaging](docs/operations/building-and-packaging.md)
for dependency setup, standard-package builds, and compatibility details.

### Build from source

Building locally with `-march=native` can improve peak QPS by enabling hardware
acceleration for CRC32C storage-integrity checks on supported CPUs, beyond the
conservative CPU targets used by portable release packages.

#### Build prerequisites

On Ubuntu 24.04 (x86_64 or ARM64), start with Git and CA certificates.
The Lavik installer below installs GCC 13, as used by release CI, and covers
[Bycorf's Ubuntu prerequisites](https://github.com/eloqdata/bycorf/blob/c0c871d74f974e5f8742f98cb8b0f0d0dd68a4bd/README.md#ubuntu-2404-prerequisites).
Lavik builds the pinned Bycorf submodule directly. You can skip the
standalone Bycorf clone and build steps.

The first build needs network access to download the Go toolchain and
modules pinned by `raft/go.mod` for Meta unless they are already cached.
For manual package installation, see [Local builds](docs/operations/building-and-packaging.md#local-builds).
Running Lavik requires Linux 6.1 or newer with io_uring enabled.

```bash
sudo apt-get update
sudo apt-get install -y git ca-certificates
```

#### Check out Lavik and its dependencies

```bash
git clone https://github.com/eloqdata/lavik.git
cd lavik
git submodule update --init bycorf third_party/mimalloc third_party/libxml2
git -C bycorf submodule update --init third_party/liburing third_party/abseil
```

#### Configure one build

Choose one of the following configurations. Add `--dry-run` to the
installer command to preview its package list.

**Kernel TCP and io_uring**

```bash
./scripts/install_build_deps.sh
CC=gcc-13 CXX=g++-13 ./scripts/configure_release.sh
```

**Kernel TCP and io_uring with optional DPDK/SPDK**. The `--with-bypass`
installer includes the base packages and the
[additional Bycorf dependencies](docs/operations/building-and-packaging.md#experimental-dpdk-networking).

```bash
./scripts/install_build_deps.sh --with-bypass
git -C bycorf submodule update --init third_party/spdk third_party/dpdk
git -C bycorf/third_party/spdk submodule update --init isa-l isa-l-crypto
CC=gcc-13 CXX=g++-13 ./scripts/configure_release.sh -DLAVIK_KERNEL_BYPASS=ON
```

#### Compile and install

```bash
cmake --build build --target lavik lavik-meta lavik-ctl --parallel
sudo install -m 0755 build/lavik build/lavik-meta build/lavik-ctl /usr/local/bin/
```

`LAVIK_KERNEL_BYPASS` is a configure-time option. Pass it to the configure
script, not to `cmake --build`. Both configure scripts default it to `OFF` on
every run; pass `-DLAVIK_KERNEL_BYPASS=ON` when configuring either build tree
to enable the bypass targets and dependencies.

Local release builds use `-march=native`; use the packaging script below for
portable artifacts. Bypass remains an explicit runtime choice via
`--network=dpdk` and/or `--storage=spdk`.

To create a portable archive for the current architecture, run:

```bash
./scripts/package_release.sh
```

The local bypass build defaults to TAP, ring and virtio. For a
[standard archive](docs/operations/building-and-packaging.md#standard-packages-and-main-branch-ci)
that also includes Azure NetVSC, MANA and mlx5 drivers, run
`LAVIK_PACKAGE_KERNEL_BYPASS=ON ./scripts/package_release.sh` after the
bypass dependency and submodule steps above.

The archive contains `lavik`, `lavik-meta`, `lavik-ctl`, `LICENSE`, and notices
under `dist/`. Without the bypass option, packaging builds the `minimal` variant. Main-branch
[Ubuntu release CI](.github/workflows/release.yml) builds both variants for
x86_64 and ARM64. Use `./scripts/package_release.sh --with-admin` to also
build a separate Admin archive alongside the minimal server. Download the
four server archives, two Admin archives and their SHA-256 files from
[Nightly](https://github.com/eloqdata/lavik/releases/tag/nightly), which is
updated after successful builds of the latest main. CI artifacts are also
retained for 30 days.

## Quick Start

To use Lavik inside a C++ application, follow the [embedded C++ guide](docs/embedded/README.md) or [build and run](docs/operations/building-and-packaging.md#linking-an-embedded-application) the [example](examples/embedded/main.cpp).

For deployment beyond the basic example below:

- [Quick startup tuning](docs/operations/quick-start-tuning.md): generate this
  machine's CPU plan and start Lavik.
- [Cluster deployment](docs/operations/cluster-deployment.md): launch the local
  Meta-managed cluster example.

For a throwaway local instance, provision a file and start the server:

```bash
mkdir -p /tmp/lavik-quickstart
fallocate -l 1G /tmp/lavik-quickstart/lavik.data

lavik \
  --data-file /tmp/lavik-quickstart/lavik.data
```

In another terminal, use any Redis-compatible client:

```bash
redis-cli PING
# PONG

redis-cli SET greeting "hello from Lavik"
# OK

redis-cli GET greeting
# "hello from Lavik"

redis-cli HSET user:42 name Ada language C++
redis-cli HGETALL user:42
```

Stop the server with `Ctrl-C`. See [Multi-Device Storage](docs/operations/multi-device-storage.md)
for persistent files, raw devices, and storage expansion.
Starting with v0.4.0, Lavik can archive a storage set to S3 or Azure Blob
and restore it on replacement disks. See [Object storage](docs/operations/object-storage.md).

CRC generation for new data records and value/key extents is disabled by
default. Enable it with `--record-crc` or `record-crc yes` in a Redis-style
configuration file; `--no-record-crc` or `record-crc no` disables it on the next
startup. Reads always verify CRCs that are present, including records written
under a previous startup setting. Device metadata, block headers, checkpoints,
Function catalog and replication CRCs remain enabled. Without a data CRC,
structural checks still run but arbitrary payload corruption is not detected.
Damage to a record header or key can then also rename a key, lose it, or bring
back an older value or a deleted key. If the damaged record has a CRC, because
it was written with `--record-crc`, the server refuses to start instead. After
a start from a shutdown checkpoint, at most the reads of that record fail. Keys
longer than 2048 bytes have a record of their own, which every start checks.

A block header has two copies. When the newest one is damaged, startup uses the
older one, which leaves out the last writes to that 8 MiB block, and logs a
warning with the file and the offset if it finds such writes. A crash in the
middle of a header write gives the same warning. After a start from a shutdown
checkpoint, reads of values in the left-out part can fail instead, until a start
without a checkpoint leaves them out. After such a warning, compare the data
with a replica or restore a backup.

## Compatibility and operational notes

Lavik supports RESP2/RESP3 clients and the Redis commands described in
[Highlights](#highlights). See the [Valkey compatibility test coverage](tests/valkey/README.md)
for the command suites exercised by the project. Operational differences include:

- A successful write is not a synchronous `fsync` fence; see the
  [storage architecture](docs/architecture/04-storage-and-recovery.md) before
  selecting failure semantics.
- Read replies while sending a large pipeline. On ordinary request/reply
  connections, Lavik pauses command reads while it waits to write a reply.
  If the client sends the entire pipeline before reading, both sides can
  block when their socket buffers fill. If your client must send first,
  split the pipeline into batches based on request and expected reply sizes
  in bytes. A command count alone cannot prevent a stall. RESP3 subscribed
  connections use separate reader and writer coroutines.
  On ordinary connections, non-streamed replies have no write timeout of
  their own. For streamed replies such as `KEYS`, Lavik logs a
  warning and closes the connection if 30 seconds pass without completing
  a write segment. Partial writes within a segment do not reset the timer.
- Redis-style configuration files may enable automatic RDB snapshots with
  `save <seconds> <changes>` pairs; `save ""` disables them. Lavik keeps
  automatic snapshots disabled when no `save` directive is present.
- Lavik Meta manages native replication and automatic failover. See the
  [cluster deployment guide](docs/operations/cluster-deployment.md).
- A replication restart can require a full synchronization.
- Raw block and SPDK paths require exclusive device ownership.

## Contributing

See the [contributing guide](CONTRIBUTING.md) for development setup, building
and testing, formatting with pre-commit, and committing a change.

Useful references:

- [Documentation index](docs/README.md)
- [Architecture](docs/architecture/README.md)
- [Operations](docs/operations/README.md)
- [Lavik Admin](docs/operations/lavik-admin.md): browser and CLI workspace
  for SSH cluster setup, version selection, multi-cluster monitoring, follower
  resizing, and key browsing
- [Prometheus metrics](docs/operations/metrics.md)
- [Network IRQ affinity tuning](docs/operations/irq-affinity-tuning.md)
- [Performance reports](perf_reports/README.md)

---

<div align="center">

### Help Lavik grow

If Lavik looks useful, please
**[star the project on GitHub](https://github.com/eloqdata/lavik)**.
It helps more Redis users and storage engineers discover the project.

[![Star Lavik on GitHub](https://img.shields.io/github/stars/eloqdata/lavik?style=for-the-badge&logo=github&label=Give%20Lavik%20a%20Star&color=gold)](https://github.com/eloqdata/lavik)

</div>

## License

EloqData-authored code is licensed under [Apache-2.0](LICENSE).
Third-party components retain their original copyright notices and licenses;
see [NOTICE](NOTICE) and the notices in each dependency.
