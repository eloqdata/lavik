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

# SPDK storage with kernel TCP

Use this guide to run a standard Lavik release package on dedicated NVMe
namespaces with `--storage=spdk`. Network traffic continues
through Linux; no NIC rebinding or DPDK network setup is required.

## Package and setup helper

Download the standard package for your architecture from
[Releases](https://github.com/eloqdata/lavik/releases), verify its published
SHA-256 file, and extract it. The `-minimal` package does not include SPDK.
See [building and packaging](building-and-packaging.md#downloadable-release-package)
for CPU, Linux 6.1+, glibc, and runtime-library requirements. On Ubuntu 24.04,
the v0.7.0 standard package needs `libnuma1` and `libuuid1`. Standard packages
built from current source link both libraries statically.

The binary archive does not bundle SPDK's host setup script. Obtain the helper
from the source revision matching the package; this does not require compiling
Lavik. For v0.1.0-beta.1:

```bash
git clone --branch v0.1.0-beta.1 --depth 1 https://github.com/eloqdata/lavik.git lavik-spdk-setup
cd lavik-spdk-setup
git submodule update --init bycorf
git -C bycorf submodule update --init third_party/spdk
LAVIK_SPDK_SETUP="$PWD/bycorf/third_party/spdk/scripts/setup.sh"
```

For a source build, follow [building and packaging](building-and-packaging.md)
to initialize and build the pinned bypass dependencies with
`LAVIK_KERNEL_BYPASS=ON`. The same setup helper and explicit runtime
`--storage=spdk` selection apply to a locally built binary.

The commands below use Bash, `sudo`, `pciutils`, and the standard Linux
`util-linux` tools. Run them on the host that owns the NVMe controllers.

## Identify dedicated controllers

Binding to VFIO removes the controller's namespaces from Linux block-device
access. Select only controllers dedicated to this Lavik instance. Check all
namespaces and partitions for mounted filesystems, swap, RAID/LVM membership,
and open users. Do not bind the OS/workspace drive or a shared controller.

```bash
lsblk -o NAME,SIZE,MODEL,SERIAL,FSTYPE,MOUNTPOINTS
for controller in /sys/class/nvme/nvme*; do
  printf '%s serial=%s pci=%s\n' \
    "${controller##*/}" "$(cat "$controller/serial")" \
    "$(basename "$(readlink -f "$controller/device")")"
done
```

Record serial numbers, full PCI addresses (including domain), and namespace
IDs before binding. Kernel names such as `/dev/nvme1n1` can change after reset.
A Lavik path has the form `spdk://DOMAIN:BUS:DEVICE.FUNCTION/NAMESPACE_ID`.
The examples below use namespace 1; replace it if your namespace ID differs.

Set an explicit allowlist using your inventory. The addresses below are
examples, not a device-discovery mechanism:

```bash
LAVIK_NVME_PCI='0000:01:00.0 0000:02:00.0'
```

Use existing complete Lavik storage sets without clearing their contents.
For a new set, provision empty dedicated media according to
[multi-device storage](multi-device-storage.md). The benchmark erased its
allowlisted scratch devices before each independent load; that is a test
preparation step, not part of normal startup or recovery.

## Reserve memory and bind devices

An IOMMU-enabled host with VFIO is the normal configuration. Before changing
anything, save the original settings. The commands assume 2 MiB hugepages,
as used in the benchmark:

```bash
sudo modprobe vfio-pci
LAVIK_PREVIOUS_HUGEPAGES=$(cat /sys/kernel/mm/hugepages/hugepages-2048kB/nr_hugepages)
LAVIK_PREVIOUS_NOIOMMU=$(cat /sys/module/vfio/parameters/enable_unsafe_noiommu_mode)
sudo env PCI_ALLOWED="${LAVIK_NVME_PCI:?Set the dedicated controller allowlist}" \
  DRIVER_OVERRIDE=vfio-pci HUGEMEM=8192 \
  "$LAVIK_SPDK_SETUP" config
for bdf in $LAVIK_NVME_PCI; do
  readlink -f "/sys/bus/pci/devices/$bdf/driver"
done
```

Each selected controller should now use `vfio-pci`. `HUGEMEM=8192` requests
8 GiB of hugepage memory. Lavik's `BYCORF_DPDK_MEMORY_MB=8192` below selects
that EAL memory budget; neither setting limits total Lavik RSS. Hugepage
allocation can fail on a fragmented or memory-constrained host. Allocate
before starting other large services and inspect the helper's error output.
Never run `setup.sh config` with an empty allowlist: its default device scope
is broader than this guide's selected controllers.

Size hugepages for all simultaneous SPDK processes. Start with each process's
[fixed storage-buffer capacity](building-and-packaging.md#io_uring-storage-buffers-and-memlock),
then allow for SPDK/DPDK internal allocations. Ordinary reads use fixed
per-worker arenas; pressure leads to smaller reads and waiting, without runtime
DMA overflow allocations. Read-arena descriptors and assembled outputs use
ordinary memory. Startup metadata, recovery, and shutdown checkpoints reuse
fixed workspaces; failure to allocate any required workspace prevents startup.
The storage-buffer formula excludes SPDK/DPDK internal resources. Use the EAL
diagnostics below to inspect those allocations after initialization.

On NUMA hosts, keep selected NVMe controllers, hugepages and worker CPUs on the
same node where possible. Keep network IRQ cores separate from workers when
following the [IRQ affinity guide](irq-affinity-tuning.md).

The benchmark VM did not expose an IOMMU and temporarily used VFIO's unsafe
no-IOMMU mode. This removes DMA isolation and is specific to that dedicated
benchmark environment. If reproducing in an equally isolated VM that requires
it, enable it **after saving the previous value and before binding**:

```bash
printf '1\n' | sudo tee /sys/module/vfio/parameters/enable_unsafe_noiommu_mode
```

Do not enable this on a shared host as a general workaround. Prefer exposing
an IOMMU. If config failed before that VM-specific step, inspect the current
driver state and rerun the same allowlisted config after enabling the mode.

## Start Lavik and check the configuration

Use a current source build for this example and set its absolute binary path.
Adjust the bind address and CPU list to your machine. The default worker count
follows the CPU affinity, so `taskset -c 0-15` selects 16 workers. Other options
use their defaults:

```bash
LAVIK_BINARY='/absolute/path/to/lavik/build/lavik'
LAVIK_EAL_ARGS=''
LAVIK_DATA_ARGS=()
for bdf in $LAVIK_NVME_PCI; do
  LAVIK_EAL_ARGS+="-a $bdf "
  LAVIK_DATA_ARGS+=("--data-file=spdk://$bdf/1")
done
sudo prlimit --memlock=unlimited:unlimited --nofile=65535:65535 \
  env BYCORF_EAL_ARGS="$LAVIK_EAL_ARGS" BYCORF_DPDK_MEMORY_MB=8192 \
  taskset -c 0-15 "$LAVIK_BINARY" \
  --storage=spdk \
  "${LAVIK_DATA_ARGS[@]}"
```

Both the EAL allowlist and the `--data-file` list must cover the intended
controllers/storage set. The latter uses SPDK URIs, never `/dev/nvme...`
paths.

Current source builds default `spdk-max-completions-per-poll` to `0`, which
removes the worker-wide completion cap and uses SPDK's completion budget.
A positive value can still be selected at startup or through
`CONFIG SET spdk-max-completions-per-poll <value>` to limit completion batches.
This setting does not affect io_uring storage.

Use another terminal with a Redis-compatible CLI to inspect the running
server. Query the same bind address and port used at launch:

```bash
redis-cli -h 127.0.0.1 -p 6379 PING
redis-cli -h 127.0.0.1 -p 6379 CONFIG GET spdk-max-completions-per-poll
```

Expect `PONG` and `0`, respectively. Inspect startup logs for SPDK
initialization and the selected namespaces before loading data.

With SPDK storage, `SPDK/EAL memory phase=storage-open` logs a snapshot after
all data workers have allocated their fixed storage buffers and opened their
NVMe queue pairs, before recovery completes. It reports each EAL NUMA node and
one `numa=all` aggregate, with byte-valued fields:

| Field | Meaning |
|---|---|
| `heap_total_bytes` | Capacity currently managed by the EAL heap |
| `heap_allocated_bytes` | Allocated EAL heap space, including storage DMA buffers and SPDK/DPDK internal allocations |
| `heap_free_bytes` | Unallocated space within that heap |
| `largest_free_block_bytes` | Largest individual free heap block; the aggregate takes the maximum across nodes, not their sum |

This allocator snapshot is not RSS, a host hugepage reservation, or a runtime
peak. It includes already-accounted storage buffers: do not add it to retained
memory or interpret all allocated bytes as internal overhead. Free capacity and
largest-block size do not guarantee future DMA allocations. A query failure
warns and suppresses the aggregate without preventing startup.

When DPDK networking is also selected, a separate `DPDK memory budget` check
runs after recovery and optional RDB import, before Redis starts serving. It
compares the actual EAL remainder with the network growth allowance; an
insufficient or unavailable heap snapshot prevents startup. Logs include the
per-node shortfall and separate host hugepage counts. See the
[budget and diagnostic fields](../../bycorf/docs/dpdk-prototype.md#startup-memory-allowance).
With DPDK networking and io_uring storage, the same check runs without an SPDK
storage allocation component.

Separate instances must use disjoint namespaces and distinct listener ports.
For storage-set expansion, worker/controller affinity and queue-capacity
constraints, follow [multi-device storage](multi-device-storage.md). Benchmark
configurations and reproduction results belong in the
[performance reports](../../perf_reports/README.md).

## Embedded applications

Build with `LAVIK_KERNEL_BYPASS=ON` and link `lavik::embedded`. Follow the
same dedicated-controller setup above. Set `BYCORF_EAL_ARGS` with the PCI
allowlist and `BYCORF_DPDK_MEMORY_MB` in the application's environment before
the first open. Budget for hugepages separately from Lavik's memory limit.

Pass the complete set of namespace URIs in `DBOptions::data_files`. The
embedded API selects SPDK from these paths. Each URI names a full PCI address
and a positive decimal namespace ID, which defaults to 1 if omitted.
The following call opens namespace 1 on both example controllers above.

```cpp
auto db = lavik::DB::Open({
    .data_files = {"spdk://0000:01:00.0/1", "spdk://0000:02:00.0/1"},
    .workers = 4,
});
```

A build without bypass support returns `Unimplemented` for SPDK. Use a new
process to change backends. After a successful `Close`, the same process can
reopen its SPDK database. Exit the application before rebinding controllers
or releasing hugepages. The optional `DBOptions::busy_loop` setting works with
either backend and can occupy one CPU per worker even when idle.

## Stop and restore the host

Stop the client, send `SIGTERM` to this Lavik process, and wait for it to exit
before rebinding. Use the same allowlist; never reset a controller still owned
by a running process. On a dedicated host, restore the saved settings once
no other process needs the reserved hugepages or VFIO mode:

```bash
sudo env PCI_ALLOWED="${LAVIK_NVME_PCI:?Set the dedicated controller allowlist}" \
  DRIVER_OVERRIDE=vfio-pci "$LAVIK_SPDK_SETUP" reset
printf '%s\n' "$LAVIK_PREVIOUS_HUGEPAGES" | \
  sudo tee /sys/kernel/mm/hugepages/hugepages-2048kB/nr_hugepages
if [ "$LAVIK_PREVIOUS_NOIOMMU" = Y ]; then
  printf '1\n' | sudo tee /sys/module/vfio/parameters/enable_unsafe_noiommu_mode
else
  printf '0\n' | sudo tee /sys/module/vfio/parameters/enable_unsafe_noiommu_mode
fi
for bdf in $LAVIK_NVME_PCI; do
  readlink -f "/sys/bus/pci/devices/$bdf/driver"
done
lsblk -o NAME,SIZE,SERIAL,FSTYPE,MOUNTPOINTS
```

The selected controllers should use `nvme` again. Verify by serial number
because namespace device names may have changed. Resetting driver ownership
does not erase data. Subsequent Lavik recovery still requires the complete
original storage set.
