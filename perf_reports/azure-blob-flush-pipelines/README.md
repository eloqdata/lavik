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
