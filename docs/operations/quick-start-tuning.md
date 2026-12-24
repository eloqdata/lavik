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

# Quick startup tuning

Build Lavik, then generate a CPU plan for the current machine:

```bash
./scripts/configure_release.sh
cmake --build build --target lavik --parallel
./scripts/plan_startup_tuning.sh > lavik-tuning.env
cat lavik-tuning.env
```

The script uses the default-route NIC. Override it with `--nic eth0` when
client traffic uses another interface. The generated file contains the exact
CPU set, worker count, buffer size, and start parameters for this machine. By
default it keeps about one quarter of the physical cores for the OS and NIC
IRQs. To choose that yourself, pass `--reserve-cores N`.

Provision storage once, then source the generated plan and start Lavik:

```bash
install -d -m 0700 /var/lib/lavik
fallocate -l 100G /var/lib/lavik/data

source ./lavik-tuning.env
taskset -c "$LAVIK_CPUSET" ./build/lavik \
  --threads "$LAVIK_THREADS" --pin-workers \
  --registered-buffer-mb-per-worker "$LAVIK_REGISTERED_BUFFER_MB_PER_WORKER" \
  --busy-poll-us "$LAVIK_BUSY_POLL_US" \
  --flush-max-ms "$LAVIK_FLUSH_MAX_MS" \
  --shutdown-checkpoint \
  --data-file /var/lib/lavik/data
```

`LAVIK_CPUSET` and `LAVIK_THREADS` select the CPU set and data shard count.
`--shards N` is the preferred spelling; `--threads N` and `-t N` remain aliases.
Lavik starts N data workers. Meta-managed mode adds one final control worker;
standalone mode has no extra worker. The data layout and per-shard budgets use N.

With pinning enabled, workers cycle over the inherited affinity mask. Use
`--cpus 2,4,6,8` (or `cpus 2,4,6,8` in a config file) to select a different
ordered list inside that mask. Four shards then map to CPUs 2,4,6,8 and the
control worker, when present, maps to CPU 2. Supplying N entries in standalone
mode or N+1 in Meta-managed mode specifies the complete
mapping; repeated CPU IDs are supported. `--no-pin-workers` disables pinning
and cannot be combined with an explicit CPU list. Startup logs show the
resolved worker count, shard count, control worker ID and CPU mapping.
`--meta-exclusive-cpu` (config: `meta-exclusive-cpu yes`) defaults to false.
In standalone mode it is ignored, including with `--no-pin-workers` when no
explicit CPU list is set. In Meta-managed mode, it reserves the final selected
logical CPU for the Meta worker and cycles data
workers over the remaining CPUs. Without an explicit shard count, ten selected
CPUs produce ten data workers in standalone mode. In Meta-managed mode, they
produce ten data workers plus Meta by default, or nine data workers plus
Meta with this option. An explicit `--shards N` keeps N data workers, even when
N exceeds the available data CPUs; none are pinned to the reserved Meta CPU.
In Meta-managed mode the option requires pinning and at least two selected
CPUs; the reserved CPU
must not also appear earlier in an explicit list. This isolates Lavik workers,
not other processes, IRQs, or SMT siblings. Keep an explicit shard count when
restarting existing storage: changing automatic sizing can change its layout.

`LAVIK_IRQ_CPUSET` is the disjoint CPU set to reserve for the OS and NIC IRQs.
Apply that reservation in your service manager or follow the
[IRQ tuning guide](irq-affinity-tuning.md) when manually configuring IRQs.

Use the same data path and generated CPU plan on restart. Storage files must
exist before Lavik starts; see [multi-device storage](multi-device-storage.md)
when using several files or raw devices.

The server and generated plan both default to `--flush-max-ms=100`. This bounds
the age of a partially filled write block before periodic flushing requests
submission; size-triggered writes can flush sooner. It does not bound how much
a crash can lose. When clients write faster than the device, the requested
flush waits for the one before it, and acknowledged writes stay in memory until
the write buffers of the worker are full. That is up to
`--storage-write-buffers-per-worker` times 8 MiB per worker, which a device
with 5 MB/s needs 8 seconds to write. Watch
`lavik_storage_oldest_unflushed_seconds` or `storage_oldest_unflushed_ms` in
`INFO stats` for the real age.

`--unflushed-write-max-ms=N` lets the writes of a worker wait while its oldest
unflushed write is older than N milliseconds, similar to what Redis does with
`appendfsync everysec`. The default 0 never waits for age. The limit stops new
writes, so what was accepted before still has to reach the device. If clients
write four times as fast as the device, the age can reach about five times N.
Fewer write buffers bound the same window by size. A value near
`--flush-max-ms` makes writes wait on a healthy device too; start with 1000 or
more.

`--flush-size-kb` sets the
dirty-byte trigger threshold, which defaults to 128 KiB. The independent
`--max-flush-write-kb` option limits each block or payload extent data write
to 1024 KiB by default. Choose a positive size up to 8192 KiB aligned to every
device in the set. Smaller submissions can reduce read stalls but add I/O
completion round trips. A flush uses the available snapshot data. Explicit
durability requests and the periodic timer can flush smaller tails. Data
accumulated during an in-flight flush is queued again as soon as that flush
finishes if the new tail has reached the threshold.

The same `--flush-size-kb` setting bounds each record-block read during defrag
and transaction cleaning. These maintenance reads await one aligned chunk at a
time so foreground I/O can interleave; the complete block is assembled before
record validation and relocation. Smaller values reduce read bursts but can
slow reclamation. Check both latency and available-space trends during sustained
writes when tuning this setting.
