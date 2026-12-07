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

# Azure Blob archiving on two vCPUs

[简体中文](README.zh-CN.md)

On a 100 GiB dataset, three ordinary flush pipelines per worker raised archived
SET throughput by 90.7% over one pipeline in the fixed-count
test. The sustained three-pipeline comparison below shows how the cost of
archiving changes with the write share. QPS and latency are measured at the
Redis client. A command can be acknowledged before its storage flush.
Throughput changed by -41.5% on sustained SET and +5.5%
on the matched 90/10 workload. The mixed run ranges overlap and the shorter
mixed test changed direction, so the data do not establish a fixed 10% cost
or a read-performance gain from archiving.

| Workload | Pipelines | Local QPS | Blob QPS | Change | Local p99.9 (ms) | Blob p99.9 (ms) |
|---|---:|---:|---:|---:|---:|---:|
| 100% SET | 3 | 132,352 | 77,394 | -41.5% | 5.89 | 69.12 |
| 90% GET / 10% SET | 3 | 124,318 | 131,134 | +5.5% | 5.12 | 2.10 |

![Throughput and p99.9 on local NVMe with and without Azure Blob](comparison.svg)

The SET row is one 125-second window per mode. The mixed row and bars show
medians of three windows of 8,388,608 commands per mode, starting from the
same disk image with identical request counts and key generators. The vertical lines span the three
observations. Mixed throughput ranged from 121,942–132,518 QPS locally and
130,167–137,895 with Blob. The raw windows include p50, p99 and p99.9.
[Per-window measurements](windows.csv)

## Effect of pipeline count

Each SET cell summarizes three windows, each mixed cell two, and the GET
control one. Each window completed 1,048,576 requests. An additional series of
three 75-second mixed windows on the independently aged copies gave a change of
+6.0%; the matched-copy result above controls for different
numbers of updates completed in time-limited runs. Single-command GET
throughput changed by -0.2% in the read-only control. Archived
databases still serve reads from local storage.

| Workload | Pipelines | Local QPS | Blob QPS | Change | Local p99.9 (ms) | Blob p99.9 (ms) |
|---|---:|---:|---:|---:|---:|---:|
| 100% SET | 1 | 132,501 | 41,913 | -68.4% | 8.64 | 84.48 |
| 100% SET | 3 | 132,731 | 79,929 | -39.8% | 13.89 | 66.05 |
| 90% GET / 10% SET | 1 | 145,026 | 134,361 | -7.4% | 2.75 | 4.17 |
| 90% GET / 10% SET | 3 | 138,933 | 134,730 | -3.0% | 3.06 | 1.47 |
| 100% GET | 3 | 147,780 | 147,463 | -0.2% | 1.38 | 1.52 |

## Write-buffer count under pure SET

Each cell gives **achieved SET/s / client p99.9 in ms**. A separate Azure run used the same binary, VM SKU, dataset size, and 64 single-outstanding-request connections as above. Each worker used three ordinary flush pipelines. Its 8, 16 or 32 write buffers had 96, 160 or 288 MiB of registered memory respectively, preserving 32 MiB outside the write slots. Across two workers the change from 8 to 32 adds 384 MiB of registered memory.

At the 70k cap, all three configurations delivered about 69k SET/s with p99.9 between 1.75 and 2.08 ms. Over 6,291,456 SETs per configuration there were 31 write-buffer suspensions with eight buffers and zero with sixteen or thirty-two. Under uncapped load, moving from eight to thirty-two buffers did not bring p99.9 below 10 ms.

| Offered SET/s | 8 buffers | 16 buffers | 32 buffers |
|---|---:|---:|---:|
| 49,984 | 49,169 / 1.55 | 49,170 / 1.42 | 49,167 / 1.42 |
| 60,032 | 59,562 / 1.47 | 59,566 / 1.63 | 59,579 / 1.69 |
| 70,016 | 68,909 / 2.08 | 68,809 / 2.06 | 68,960 / 1.75 |
| Uncapped, fixed count | 68,568 / 104.96 | 69,001 / 95.23 | 66,711 / 106.50 |
| Uncapped, 125 s | 64,951 / 103.42 | 67,212 / 98.81 | 61,756 / 105.98 |

![SET p99.9 across buffer counts, log scale](write-buffer-latency.svg)

Whiskers span the three fixed-count windows for each point.

The three cases used separate reflink copies of one cleanly stopped, archive-bound disk, and server-side copies of its Blob container. Every destination had the same object names, lengths and `CURRENT`. The order was 16, 8, then 32 buffers. Each case warmed up with 1,048,576 SETs, then ran three windows of 2,097,152 SETs at each rate, rotating rate order between repetitions. Numbers in the first four rows are medians; the 125-second row is a single window per configuration. For the fixed-count runs use `--ratio=1:0 --requests=32768` with the memtier client settings below. The per-connection `--rate-limiting` values were 781, 938 and 1,094. These are pacing ceilings, so compare **achieved** QPS, particularly near saturation.

| Buffers per worker | 125 s: write-buffer waits / million SETs | 125 s: durability waits / million SETs | 30 s: sampled slow SETs | With append-capacity timing | Mean observed append-capacity time (ms) |
|---:|---:|---:|---:|---:|---:|
| 8 | 140 | 0 | 461 | 461 | 67.21 |
| 16 | 123 | 0 | 389 | 389 | 78.92 |
| 32 | 134 | 0 | 535 | 535 | 55.78 |

Suspensions include storage maintenance and do not map one-to-one to requests. After each uninstrumented 125-second run, a separate 30-second uncapped run sampled 1 in 32 commands and retained server-side SET traces taking at least 10 ms. The append-capacity stage covers obtaining staging capacity, including related flush waits. The stage average covers retained samples in which this stage was observed. [Per-window throughput, latency, waits and host counters](write-buffer-windows.csv) · [Sampled stage totals](write-buffer-traces.csv)

## Where append-capacity time goes

A diagnostic build timestamped every ordinary append that entered the slow path. The probe recorded waits for the pipeline allocation lock, a physical block, and a worker write buffer. It also timed marker and durability waits, lock holders and flush operations. Worker-local event buffers were written at clean shutdown. The local comparisons below used release binaries without these probes.

Under uncapped SET the client p99.9 on the production PR was 70.66 ms. The diagnostic binary reproduced it at 69.63–71.17 ms. Across three windows, 67,162 foreground append attempts spent at least 10 ms obtaining capacity. **98.27% of their accumulated elapsed time was spent waiting for the pipeline allocation lock**. During 95.66% of that lock wait a holder on the same pipeline was waiting for a write buffer. The 1,116 direct buffer waits took 63.0 seconds in total and all occurred on worker 0 in this two-worker, single-device run. For 98.3–98.6% of direct wait time per window, the actual slot later handed to that writer was in the fragment publisher. This is elapsed time around publication, including the awaited remote response.

| Window | SET/s | Client p99.9 ms | Slow appends | Lane gate % | Direct buffer % | Block acquisition % | Gate time with owner waiting for buffer % |
|---|---:|---:|---:|---:|---:|---:|---:|
| Paced | 69,004 | 1.77 | 105 | 95.5 | 0.0 | 4.5 | 0.0 |
| Uncapped 1 | 77,175 | 71.17 | 21,005 | 98.2 | 1.8 | 0.0 | 97.3 |
| Uncapped 2 | 78,555 | 70.14 | 22,793 | 98.3 | 1.6 | 0.1 | 94.6 |
| Uncapped 3 | 79,010 | 69.63 | 23,364 | 98.3 | 1.6 | 0.1 | 95.1 |

![A writer waits for its buffer while peers queue on its pipeline lock](append-wait-timeline.svg)

In the second uncapped window, take the median-duration direct buffer wait among waits lasting at least 10 ms. The elected writer waited 66.62 ms, with fragment publication on its eventual slot overlapping 66.10 ms. Up to 63 other foreground appends queued on the same pipeline lock. The dashed lines mark the direct buffer wait.

The first three percentage columns divide the summed elapsed time of foreground append attempts taking at least 10 ms. The last column uses only time waiting for the pipeline lock and matches the lock holder by worker, pipeline and overlapping monotonic interval. Concurrent waiters each accrue their own time. Intervals shorter than 5 µs were omitted. The server used three pipelines and sixteen write buffers per worker. The three uncapped windows lasted 45 seconds each. [Per-window attribution](append-capacity.csv) · [Stage durations and counts](append-stages.csv) · [Diagnostic-only patch against b5467769c](append-capacity.patch)

To reproduce the instrumentation, apply the patch to b5467769c with `git apply --unidiff-zero <patch-path>`. On shutdown, the diagnostic process writes its event files under `/opt/lv100/`.

## Local NVMe overhead

The comparison ran on an independently provisioned pair of two-vCPU hosts of the same SKU. Both binaries used the same Release settings and source dependencies. `main` is e28c57cd2 and the PR implementation is b5467769c. The pair in the first column is ordinary pipelines / write buffers per worker. The archive was disabled in every cell. The separate memtier client used two threads and 32 connections per thread in both local and Blob modes, giving 64 connections with one outstanding request each.

| Binary / per worker | SET/s | SET p99.9 ms | CPU µs/SET | 90% GET QPS | Mixed p99.9 ms | GET/s | GET p99.9 ms |
|---|---:|---:|---:|---:|---:|---:|---:|
| main · 1 / 4 | 129,361 | 10.02 | 13.92 | 148,360 | 1.19 | 147,893 | 1.35 |
| PR · 1 / 4 | 130,213 | 10.27 | 13.73 | 147,344 | 1.28 | 148,366 | 1.39 |
| main · 1 / 8 | 135,270 | 10.30 | 13.70 | 145,706 | 1.34 | 153,176 | 1.41 |
| PR · 1 / 8 | 130,322 | 10.46 | 13.38 | 153,810 | 1.27 | 147,800 | 1.38 |
| PR · 3 / 8 | 127,871 | 15.20 | 14.03 | 149,643 | 1.33 | 147,665 | 1.40 |

At the default settings the three paired SET throughput changes were +0.7%, −3.6% and −1.9%. The median client p99.9 rose by 0.26 ms. The GET and 90% GET throughput medians changed by +0.3% and −0.7% respectively. With one pipeline and eight buffers in both binaries, median SET throughput was 3.7% lower on the PR, with paired differences ranging from −9.5% to +2.9%. With eight buffers, enabling three pipelines lowered median SET throughput by 1.9%. SET p99 improved from 2.48 to 1.48 ms, while p99.9 rose in every paired pass. Its median increased from 10.46 to 15.20 ms.

Every process started from a fresh reflink copy of the same 100 GiB cold-start image. Each configuration ran in three separate passes with rotated execution order. After warming with 1,048,576 SETs, each pass executed 2,097,152 requests per window in the order SET, GET, 90% GET / 10% SET, SET. Each SET entry is the median of the three within-pass medians; GET and mixed entries are the medians of three windows. CPU includes worker polling. Startup assigns each partition its pipeline index. An ordinary write loads that index and uses the corresponding worker-local active block. Additional pipelines schedule flush coroutines on the same worker. The x86-64 release type layouts measured 10,496 B per `WorkerStore` on main and 10,816 B on the PR. `BlockState` (32 B), the staging slot (40 B) and partition state (952 B) had identical sizes. These are in-object sizes. [All client windows, CPU and storage counters](pipeline-control-windows.csv)

## Where the extra work goes

An ordinary flush writes and synchronizes the local data and header. With
archiving enabled it also publishes the changed bytes and block header to
Azure and waits for the PUT response before the pipeline can complete that
flush. The first flush of a staged block can open a remote write marker.
Marker cleanup and retired-block listing and deletion generate further
requests. More pipelines let independent partitions make progress during a
remote wait. Each partition still preserves flush order.
[Flush path](../../src/storage/engine/flush.cpp) · [Archive lifecycle](../../docs/architecture/16-record-block-objects.md)

| Workload | Storage | Server CPU µs/op | Server CPU % | NIC TX B/op | NVMe write B/op | Client busy % |
|---|---|---:|---:|---:|---:|---:|
| SET | NVMe | 14.07 | 185.9 | 137 | 4,231 | 76.1 |
| SET | NVMe + Blob | 17.79 | 137.4 | 4,358 | 4,205 | 44.5 |
| 90/10 | NVMe | 14.45 | 170.1 | 3,768 | 832 | 79.1 |
| 90/10 | NVMe + Blob | 14.73 | 186.5 | 4,225 | 526 | 85.9 |

Even on the matched mixed workload, median NVMe write traffic was 832 B per
command locally and 526 B with Blob. Background and flush activity during
these windows therefore differed despite identical initial data and request counts.

The CPU counters cover the Lavik process, including worker polling, and can
reach 200% on this VM. NIC and NVMe bytes are whole-device counters taken
around each client window. In the 125-second SET test, archiving increased
CPU time per completed operation and reduced total CPU occupancy. That is
consistent with both extra work per write and time waiting for publication.
In a separate 30-second on-CPU sample during SET, OpenSSL's AVX-512 AES-GCM
encryption routine accounted for 1.7% of sampled CPU with Blob. The samples identify encryption work but cannot apportion the entire QPS gap.
[CPU profile summaries](cpu-profile.txt)

| Phase | SET commands | PutBlob | DeleteBlob | ListBlobs | PUT ingress GiB | Ingress B/SET | PUT E2E ms |
|---|---:|---:|---:|---:|---:|---:|---:|
| Initial matrix | 19,581,986 | 35,406 | 27,738 | 5,648 | 76.76 | 4,209 | 27.5 |
| 90/10 confirmation | 6,131,412 | 192,264 | 84,373 | 4,140 | 27.63 | 4,838 | 6.2 |

Azure Monitor figures are totals for the dedicated account across each phase,
including warmup, reconciliation, cleanup, and a small number of benchmark
control requests. Phase boundaries include quiet time for minute-bucket
reporting. PUT latency is Azure's transaction-weighted end-to-end metric for successful requests.
It covers the request as observed by the storage service and excludes the time Lavik spends preparing it. Azure counts marker, metadata and data PUTs under the same
API name. Foreground writes are batched, so a SET does not imply a PUT per key.
[Azure phase totals and UTC intervals](azure-metrics.json)

## Reproduce the comparison

- **Version and date.** December 7, 2026. Release build of
  [b5467769c](https://github.com/thweetkomputer/lavik/commit/b5467769c4689b8ddecc32124814a5c2d2cf68ed)
  rebased on [e28c57cd2](https://github.com/eloqdata/lavik/commit/e28c57cd2e481610cd09f6fd7dc4ffbcc88e823d).
- **Hosts.** Two `Standard_L2aos_v5` VMs in East US, zone 3. Each had two
  SMT threads on one physical AMD EPYC 9V45 core and 16 GiB nominal RAM.
  Lavik used one local 1.44 TB NVMe with XFS. A separate load generator used
  the private VM address. The archive used an East US Standard LRS Blob
  account over HTTPS.
- **Dataset.** Preload the keys `bench:0` through `bench:26214399` exactly
  once with 4,096-byte values (107,374,182,400 value bytes). The preload used
  the v0.3.2 release. After clean shutdown, make two XFS reflink copies of the
  same 416 GiB sparse data file. Publish the initial archive from one copy.
  Initial publication through verification and shutdown took 18m 15s and was
  excluded from all measured windows. Check `DBSIZE` and sample `STRLEN`
  before measuring. All measured windows reported zero misses and connection errors.
- **Workload.** memtier 2.4.3, 64 independent connections, one outstanding
  command each, uniform random existing keys and distinct deterministic client
  seeds. The fixed-count matrix ran local/1, Blob/1, Blob/3, local/3, with
  warmup after each restart. The longer mixed confirmation ran local/3 then
  Blob/3 with mixed warmup. Timed runs leave different amounts of garbage on the
  two copies. For the primary mixed comparison, stop the archived server cleanly
  and take a new reflink copy of its data file. Test Blob/3 on the original,
  then local/3 on that copy. Each starts from identical disk contents, warms up
  with 1,048,576 mixed commands and runs the same fixed count in each trial. The client used a closed loop with no offered-rate limit.
- **Commands.** The examples use three pipelines. Omit `--flush-pipeline=3`
  for the one-pipeline control. Set `HOST` to the server’s private IP and the
  two clone variables to the prepared paths. Supply `AZURE_STORAGE_ACCOUNT`
  and `AZURE_STORAGE_KEY` in the server environment.

```bash
opts=(--bind="$HOST" --threads=2 --metrics-port=9398
      --storage-write-buffers-per-worker=8 --registered-buffer-mb-per-worker=96)
lavik "${opts[@]}" --data-file="$LOCAL_CLONE" --flush-pipeline=3
# Run separately on the matching archived clone, with its Shared Key in the environment.
lavik "${opts[@]}" --data-file="$BLOB_CLONE" --flush-pipeline=3 --object-store=azure \
  --object-endpoint="https://${AZURE_STORAGE_ACCOUNT}.blob.core.windows.net" \
  --object-container="$CONTAINER"
```

```bash
args=(--server="$HOST" --threads=2 --clients=32 --data-size=4096
      --key-prefix=bench: --key-maximum=26214399 --distinct-client-seed)
memtier_benchmark "${args[@]}" --ratio=1:0 --test-time=125 --json-out-file=set.json
memtier_benchmark "${args[@]}" --ratio=1:9 --requests=131072 --json-out-file=mixed.json
```

Use `--requests=16384` for the short matrix, or `--test-time=75` for the time-limited mixed series.
