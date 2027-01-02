# Lavik and Aerospike on YCSB

[English](README.md) | [简体中文](README.zh-CN.md)

Measurement dates (UTC) · 2027-01-01, 2027-01-02 · Lavik v0.9.0 (`ac9975ccc6218369cfae1ea87664f0a3ab704ed4`)

Each record contains ten 128 B fields. Aerospike and the official Lavik v0.9.0 release independently loaded and recovered 100M records in each repeat. Each point used a 1M-operation warmup and a 300-second measurement. Every cell averages three measurements.

Aerospike used 16 vCPUs on Azure Standard_L16aos_v4 and a raw partition on six-disk RAID0. Lavik used the same raw partition, io_uring, 12 workers and four CPUs for system tasks and NIC interrupts. On a separate 32-vCPU Standard_D32as_v7 client, 256 YCSB workers ran on CPUs 0–15. Workload D used uniform reads.

In the first Aerospike run, four of six NVMe devices showed elevated read latency. We repeated the full run with a fresh load. The tables use Aerospike runs 2–4 and all three Lavik runs. The raw data includes all four runs.

## 100K ops/s

![YCSB](ycsb-100k.svg)

| YCSB | ops/s / p99 ms / p99.9 ms | Aerospike CE 8.2.0.3 | Lavik v0.9.0 |
| --- | --- | --- | --- |
| A | TOTAL | 99,946 | 99,969 |
| A | READ | 49,974 / 0.341 / 0.545 | 49,991 / 0.315 / 0.400 |
| A | UPDATE | 49,972 / 0.256 / 0.356 | 49,978 / 0.248 / 0.334 |
| B | TOTAL | 99,950 | 99,967 |
| B | READ | 94,955 / 0.375 / 0.791 | 94,968 / 0.427 / 1.054 |
| B | UPDATE | 4,995 / 0.287 / 0.431 | 4,999 / 0.283 / 0.388 |
| C | TOTAL | 99,927 | 99,966 |
| C | READ | 99,927 / 0.365 / 0.457 | 99,966 / 0.364 / 0.438 |
| D | TOTAL | 99,928 | 99,961 |
| D | READ | 94,931 / 0.348 / 0.452 | 94,964 / 0.332 / 0.454 |
| D | INSERT | 4,997 / 0.278 / 0.375 | 4,997 / 0.283 / 0.377 |

## Unlimited

![YCSB](ycsb-unlimited.svg)

| YCSB | ops/s / p99 ms / p99.9 ms | Aerospike CE 8.2.0.3 | Lavik v0.9.0 |
| --- | --- | --- | --- |
| A | TOTAL | 499,168 | 552,348 |
| A | READ | 249,598 / 1.313 / 2.299 | 276,181 / 0.887 / 1.597 |
| A | UPDATE | 249,570 / 1.135 / 1.893 | 276,166 / 0.772 / 1.384 |
| B | TOTAL | 448,679 | 586,909 |
| B | READ | 426,236 / 1.356 / 2.482 | 557,559 / 0.742 / 1.380 |
| B | UPDATE | 22,443 / 1.187 / 2.105 | 29,350 / 0.717 / 1.276 |
| C | TOTAL | 457,449 | 593,912 |
| C | READ | 457,449 / 1.225 / 1.659 | 593,912 / 0.741 / 1.252 |
| D | TOTAL | 457,981 | 590,041 |
| D | READ | 435,087 / 1.257 / 1.715 | 560,537 / 0.788 / 1.372 |
| D | INSERT | 22,894 / 1.097 / 1.518 | 29,503 / 0.773 / 1.314 |

A ran 50% reads and 50% updates, B ran 95% reads and 5% updates, C ran reads only, and D ran 95% uniform reads and 5% inserts. Each read or update accessed all ten fields. Latencies come from the YCSB operation histograms.

The raw archive retains each Aerospike configuration, start command, load receipt, recovery samples, warmup and measured YCSB logs. Binary digests are available for both systems.

[Raw data, individual windows, arithmetic means and commands](https://github.com/eloqdata/lavik-agent/tree/17357c659d8d6208af8cb2eec09b6695dbefd0b2/perf_reports/lavik-v0.9.0-ycsb-16c-v4-recheck-2027-01-02)
