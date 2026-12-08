# Lavik v0.4.0 and in-memory databases on String workloads

[English](README.md) | [简体中文](README.zh-CN.md)

On December 7, 2026 (UTC), we measured 110 configurations across 330 one-minute windows in Azure East US. Each cell gives the arithmetic mean throughput (ops/s) and the mean of the three per-window p99.9 latencies (ms).

Lavik v0.4.0 (commit `2e801173430688d4298748d502c193f413556569`) used local NVMe. Redis, Valkey and Dragonfly kept their datasets in RAM. Compare products at equal key counts. The larger Lavik datasets show how its performance changes with capacity.

## 2 vCPU

At 1M keys, Dragonfly reached the highest GET throughput (230,876 ops/s at 160 connections). Lavik reached the highest SET throughput (229,327 ops/s at 320 connections).

![GET / SET, ops/s and p99.9 (ms)](2vcpu-combined.svg)

The chart shows 16, 32, 80, 160 and 320 connections. The table also includes 640 and 1,280.

| Operation | Connections | Lavik 0.4.0 / 1M | Lavik 0.4.0 / 100M | Redis 8.12.1 / 1M | Valkey 9.2.1 / 1M | Dragonfly 2.1 / 1M |
| --- | --- | --- | --- | --- | --- | --- |
| GET | 16 | 104,179 / 0.324 | 113,307 / 0.242 | 143,651 / 0.215 | 145,296 / 0.228 | 148,640 / 0.220 |
| GET | 32 | 185,692 / 0.391 | 193,912 / 0.298 | 177,966 / 0.311 | 210,434 / 0.271 | 215,838 / 0.300 |
| GET | 80 | 215,628 / 0.687 | 215,613 / 0.626 | 189,192 / 0.631 | 221,663 / 0.516 | 229,597 / 0.735 |
| GET | 160 | 215,642 / 1.159 | 215,644 / 1.103 | 190,163 / 1.450 | 213,046 / 1.194 | 230,876 / 1.626 |
| GET | 320 | 215,608 / 3.002 | 215,638 / 2.676 | 197,838 / 3.322 | 212,486 / 3.007 | 226,920 / 3.423 |
| GET | 640 | 215,713 / 5.972 | 215,640 / 6.356 | 199,817 / 8.138 | 213,304 / 7.466 | 224,368 / 9.940 |
| GET | 1280 | 216,188 / 13.972 | 218,648 / 12.244 | 194,365 / 18.218 | 213,415 / 13.994 | 205,170 / 24.362 |
| SET | 16 | 143,463 / 0.236 | 156,084 / 0.212 | 136,151 / 0.228 | 148,782 / 0.231 | 149,322 / 0.226 |
| SET | 32 | 191,699 / 0.332 | 192,295 / 0.327 | 170,384 / 0.319 | 191,800 / 0.295 | 211,064 / 0.306 |
| SET | 80 | 219,565 / 0.695 | 212,044 / 0.810 | 171,498 / 0.802 | 192,212 / 0.820 | 224,093 / 0.791 |
| SET | 160 | 228,108 / 1.596 | 218,449 / 1.748 | 170,378 / 1.954 | 192,433 / 1.314 | 224,900 / 1.668 |
| SET | 320 | 229,327 / 3.951 | 221,514 / 3.108 | 171,244 / 4.175 | 183,770 / 3.508 | 224,190 / 3.226 |
| SET | 640 | 228,464 / 6.794 | 220,499 / 5.567 | 170,311 / 11.199 | 179,601 / 8.255 | 220,888 / 10.751 |
| SET | 1280 | 224,856 / 13.268 | 214,426 / 14.612 | 171,178 / 23.338 | 178,280 / 16.831 | 198,850 / 24.575 |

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

The 2-vCPU server used a separate 16-thread client. The 16-vCPU server used a separate 32-vCPU, 32-thread client. Redis and Valkey I/O threads and Dragonfly proactor threads matched the server vCPU count. memtier ran GET and overwrite SET separately with 1 KiB values and pipeline depth 1. All measured windows recorded zero connection errors.

Each sweep began with a full dataset load. The in-memory peers and smaller Lavik datasets then ran a 10-second GET warmup before the sweep. The 1B-key Lavik sweep proceeded directly from load and validation to measurement.

[Raw windows, commands, validation and summary tables](https://github.com/eloqdata/lavik-agent/tree/2a7ab7fae6b3d1c6dca73fc7bda3d856b9f73300/perf_reports/lavik-v0.4.0-memory-2026-12-07)

## Resource usage

RSS spans process resident memory at the end of each measured window. Client CPU is the highest window-average memtier core count in the group.

| Server vCPUs | System | RSS (MiB) | Client CPU (cores) | Max server steal (%) |
| --- | --- | --- | --- | --- |
| 2 | Dragonfly | 952–956 | 2.07 | 0.000 |
| 2 | Lavik / 1000000 | 190–200 | 2.17 | 0.000 |
| 2 | Lavik / 100000000 | 4,273–4,284 | 2.08 | 0.000 |
| 2 | Redis | 1,285–1,668 | 1.76 | 0.000 |
| 2 | Valkey | 1,288–1,949 | 1.76 | 0.000 |
| 16 | Dragonfly | 9,217–9,222 | 10.73 | 0.000 |
| 16 | Lavik / 10000000 | 953–977 | 12.17 | 0.000 |
| 16 | Lavik / 1000000000 | 39,867–39,887 | 11.60 | 0.000 |
| 16 | Redis | 12,814–12,946 | 11.02 | 0.000 |
| 16 | Valkey | 12,778–13,067 | 9.12 | 0.000 |

All 2-vCPU sweeps and the 16-vCPU 1B-key sweep used distinct client seeds. The 16-vCPU 10M-key sweeps used the default memtier seed policy. The 10M-to-1B comparison therefore also changes the access sequence.

## Prepare the server and client

1. Provision separate Ubuntu 24.04 server and client VMs in the same Azure East US availability zone. For 2 vCPUs, use a Standard_L2aos_v5 server and Standard_L16aos_v5 client. For 16 vCPUs, use a Standard_L16aos_v4 server and Standard_L32aos_v5 client. Install memtier_benchmark and redis-cli on the client and connect to port 6379 over the private network.
2. Run one product at a time using the standard Lavik v0.4.0 Linux x86_64 release, Redis 8.12.1, Valkey 9.2.1 or Dragonfly 2.1. Disable transparent hugepages on the server and set vm.overcommit_memory=1. For Lavik, follow the [SPDK setup guide](../../docs/operations/spdk-storage.md) with dedicated empty NVMe devices and VFIO. Reserve 2 GiB of hugepages on 2 vCPUs and 8 GiB on 16 vCPUs. Bind the benchmark devices using their local PCI addresses and namespace IDs.
3. Download formal-small.tgz or formal-large.tgz from the pinned raw measurements above. Extract it and select the matching dataset directory. Use its server-command.json arguments, substituting local binary paths, private addresses and output directories. For Lavik, also apply eal-environment.json with the local PCI addresses. For Redis and Valkey, fill and SAVE with the load configuration, then restart from that RDB. Use the in-memory configuration for Dragonfly.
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
