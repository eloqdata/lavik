# Lavik and in-memory databases on String workloads

[English](README.md) | [简体中文](README.zh-CN.md)

In Azure East US, we measured 70 configurations across 210 one-minute windows on 2 vCPUs on January 1, 2027 (UTC). The 16-vCPU results cover 40 configurations across 120 one-minute windows on December 7, 2026 (UTC). Each cell gives the arithmetic mean throughput (ops/s) and the mean of the three per-window p99.9 latencies (ms).

The 2-vCPU server ran Lavik v0.9.0 (commit `ac9975ccc6218369cfae1ea87664f0a3ab704ed4`). The 16-vCPU server ran Lavik v0.4.0 (commit `2e801173430688d4298748d502c193f413556569`). Lavik used local NVMe. Redis, Valkey and Dragonfly kept their datasets in RAM. Compare products at equal key counts. The larger Lavik datasets show how its performance changes with capacity.

## 2 vCPU

At 1M keys, Dragonfly reached the highest GET throughput (232,893 ops/s at 160 connections). Lavik reached the highest SET throughput (240,034 ops/s at 320 connections).

![GET / SET, ops/s and p99.9 (ms)](2vcpu-combined.svg)

The chart shows 16, 32, 80, 160 and 320 connections. The table also includes 640 and 1,280.

| Operation | Connections | Lavik 0.9.0 / 1M | Lavik 0.9.0 / 100M | Redis 8.12.2 / 1M | Valkey 9.2.2 / 1M | Dragonfly 2.2.3 / 1M |
| --- | --- | --- | --- | --- | --- | --- |
| GET | 16 | 106,861 / 0.327 | 107,448 / 0.239 | 133,489 / 0.252 | 163,697 / 0.220 | 152,754 / 0.231 |
| GET | 32 | 194,298 / 0.394 | 195,072 / 0.287 | 169,924 / 0.362 | 212,290 / 0.306 | 217,550 / 0.308 |
| GET | 80 | 216,294 / 0.759 | 212,218 / 0.684 | 185,558 / 0.692 | 214,813 / 0.602 | 230,982 / 0.676 |
| GET | 160 | 212,947 / 1.439 | 212,953 / 1.476 | 190,683 / 1.540 | 206,475 / 1.450 | 232,893 / 1.626 |
| GET | 320 | 215,067 / 3.178 | 215,381 / 3.140 | 191,253 / 3.620 | 202,106 / 3.594 | 226,977 / 3.316 |
| GET | 640 | 216,463 / 6.356 | 215,158 / 6.463 | 202,363 / 6.900 | 203,252 / 9.023 | 221,931 / 7.284 |
| GET | 1280 | 216,498 / 11.690 | 215,440 / 11.988 | 186,031 / 17.407 | 201,937 / 17.194 | 208,079 / 13.610 |
| SET | 16 | 152,825 / 0.226 | 154,035 / 0.239 | 131,783 / 0.244 | 164,992 / 0.236 | 149,379 / 0.242 |
| SET | 32 | 205,353 / 0.327 | 202,817 / 0.300 | 164,942 / 0.340 | 198,175 / 0.306 | 208,954 / 0.322 |
| SET | 80 | 231,374 / 0.666 | 224,992 / 0.668 | 167,256 / 0.807 | 202,972 / 0.820 | 216,941 / 0.748 |
| SET | 160 | 237,971 / 1.572 | 232,523 / 1.602 | 164,726 / 2.028 | 194,732 / 1.991 | 217,914 / 1.735 |
| SET | 320 | 240,034 / 3.167 | 234,776 / 3.215 | 161,614 / 4.330 | 193,325 / 3.679 | 217,451 / 3.471 |
| SET | 640 | 229,834 / 6.196 | 232,706 / 6.335 | 160,084 / 10.388 | 188,993 / 9.023 | 217,522 / 6.975 |
| SET | 1280 | 226,486 / 11.540 | 230,105 / 11.775 | 157,089 / 19.882 | 186,572 / 17.620 | 203,623 / 13.930 |

## 16 vCPU

At 1,280 connections and 10M keys, Lavik reached 1,221,399 GET and 1,042,194 SET ops/s. At 1B keys and the same concurrency, throughput fell by 6.5% and 9.7%, respectively, and SET p99.9 rose from 6.890 to 7.786 ms.

![GET / SET, ops/s and p99.9 (ms)](16vcpu-combined.svg)

| Operation | Connections | Lavik 0.4.0 / 1B | Lavik 0.4.0 / 10M | Redis 8.12.1 / 10M | Valkey 9.2.1 / 10M | Dragonfly 2.1 / 10M |
| --- | --- | --- | --- | --- | --- | --- |
| GET | 160 | 364,953 / 0.620 | 365,545 / 0.660 | 363,809 / 0.898 | 426,372 / 0.852 | 401,850 / 0.575 |
| GET | 320 | 661,470 / 0.724 | 666,298 / 0.818 | 640,885 / 1.004 | 692,985 / 1.060 | 708,174 / 0.948 |
| GET | 640 | 1,109,686 / 1.428 | 1,143,232 / 1.522 | 953,694 / 1.786 | 877,780 / 2.124 | 1,022,626 / 1.652 |
| GET | 1280 | 1,141,903 / 5.492 | 1,221,399 / 5.364 | 1,099,294 / 5.919 | 947,905 / 6.495 | 1,048,820 / 6.186 |
| SET | 160 | 406,602 / 0.588 | 411,896 / 0.660 | 367,869 / 0.810 | 420,934 / 0.884 | 397,197 / 0.586 |
| SET | 320 | 679,447 / 0.786 | 718,132 / 0.719 | 609,268 / 1.052 | 632,253 / 1.138 | 682,758 / 0.756 |
| SET | 640 | 909,017 / 1.903 | 986,319 / 1.740 | 833,859 / 2.068 | 729,677 / 2.266 | 971,208 / 1.751 |
| SET | 1280 | 941,271 / 7.786 | 1,042,194 / 6.890 | 954,026 / 6.634 | 739,567 / 7.402 | 993,350 / 6.506 |

## Method and raw measurements

The 2-vCPU server used a separate 16-thread memtier_benchmark 2.5.1 client. The 16-vCPU server used a separate 32-vCPU, 32-thread client. Redis and Valkey I/O threads and Dragonfly proactor threads matched the server vCPU count. memtier ran GET and overwrite SET separately with 1 KiB values. All measured windows recorded zero connection errors.

Each sweep began with a full dataset load. The in-memory peers and smaller Lavik datasets then ran a 10-second GET warmup before the sweep. The 1B-key Lavik sweep proceeded directly from load and validation to measurement.

Raw windows, commands, validation and summary tables for [2 vCPUs](https://github.com/eloqdata/lavik-agent/tree/1d3f2de6a2b400648c20accd00b8ae295746742c/perf_reports/lavik-v0.9.0-memory-2027-01-01) and [16 vCPUs](https://github.com/eloqdata/lavik-agent/tree/2a7ab7fae6b3d1c6dca73fc7bda3d856b9f73300/perf_reports/lavik-v0.4.0-memory-2026-12-07).

## Resource usage

RSS spans process resident memory at the end of each measured window. Client CPU is the highest window-average memtier core count in the group.

| Server vCPUs | System | RSS (MiB) | Client CPU (cores) | Max server steal (%) |
| --- | --- | --- | --- | --- |
| 2 | Dragonfly | 950–954 | 3.53 | 0.000 |
| 2 | Lavik / 1000000 | 189–191 | 3.79 | 0.000 |
| 2 | Lavik / 100000000 | 3,515–3,518 | 3.74 | 0.000 |
| 2 | Redis | 1,285–2,273 | 2.96 | 0.000 |
| 2 | Valkey | 1,288–1,871 | 2.81 | 0.000 |
| 16 | Dragonfly | 9,217–9,222 | 10.73 | 0.000 |
| 16 | Lavik / 10000000 | 953–977 | 12.17 | 0.000 |
| 16 | Lavik / 1000000000 | 39,867–39,887 | 11.60 | 0.000 |
| 16 | Redis | 12,814–12,946 | 11.02 | 0.000 |
| 16 | Valkey | 12,778–13,067 | 9.12 | 0.000 |

All 2-vCPU sweeps and the 16-vCPU 1B-key sweep used distinct client seeds. The 16-vCPU 10M-key sweeps used the default memtier seed policy. The 10M-to-1B comparison therefore also changes the access sequence.

## Prepare the server and client

1. Provision separate Ubuntu 24.04 server and client VMs in the same Azure East US availability zone. For 2 vCPUs, use a Standard_L2aos_v5 server and Standard_D16as_v7 client in the same proximity placement group. For 16 vCPUs, use a Standard_L16aos_v4 server and Standard_L32aos_v5 client. Install memtier_benchmark and redis-cli on the client and connect to port 6379 over the private network.
2. Run one product at a time using the versions in the corresponding table and the standard Lavik Linux x86_64 release. Disable transparent hugepages on the server and set vm.overcommit_memory=1. For Lavik, follow the [SPDK setup guide](../../docs/operations/spdk-storage.md) with dedicated empty NVMe devices and VFIO. Reserve 2 GiB of hugepages on 2 vCPUs and 8 GiB on 16 vCPUs. Bind the benchmark devices using their local PCI addresses and namespace IDs.
3. Download formal-small.tgz or formal-large.tgz from the pinned raw measurements above. Extract it and select the matching dataset directory. Use its server-command.json arguments, substituting local binary paths, private addresses and output directories. For Lavik, also apply server-env.json (2 vCPUs) or eal-environment.json (16 vCPUs) with the local PCI addresses. For Redis and Valkey, fill and SAVE with the load configuration, then restart from that RDB. Use the in-memory configuration for Dragonfly.
4. For Lavik and Dragonfly, fill the empty database from the separate client using the archived fill.command.json. For Redis and Valkey, start this step with the dataset restored from the RDB in step 3. In all four cases, verify the key count and sampled value lengths before warmup. Apply the warmup described above, then sweep GET followed by overwrite SET with three runs at each connection count. Use the matching command.json arguments and a separate output path for each run. Average throughput and per-window p99.9 separately.

## Reproduce the 16-vCPU GET measurement at 1B keys

Load an empty database, verify the key count and sample lengths, then measure on the separate 32-vCPU client. Set SERVER to the benchmark server address. The example uses 320 connections. The raw archives retain the command for every window and the server startup arguments for all products.

```bash
set -euo pipefail
common=(--server="$SERVER" --threads=32 --key-minimum=1
        --key-maximum=1000000000 --key-prefix= --data-size=1024)
taskset -c 0-31 memtier_benchmark "${common[@]}" --clients=20 \
  --requests=1562500 --ratio=1:0 --key-pattern=P:P --json-out-file=fill.json
test "$(redis-cli -h "$SERVER" --raw DBSIZE)" = 1000000000
for key in 1 2 500000000 999999999 1000000000; do
  test "$(redis-cli -h "$SERVER" --raw STRLEN "$key")" = 1024
done
for rep in 1 2 3; do
  taskset -c 0-31 memtier_benchmark "${common[@]}" --clients=10 \
    --test-time=60 --command='GET __key__' --command-key-pattern=R \
    --command-is-read --distinct-client-seed --hide-histogram \
    --print-percentiles=50,99,99.9,99.99 --show-config \
    --json-out-file="get-c320-r$rep.json"
done
```
