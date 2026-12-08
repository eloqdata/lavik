# Lavik and Aerospike on YCSB

[English](README.md) | [简体中文](README.zh-CN.md)

Measurements ran on December 7, 2026 (UTC). Each record contains ten 128 B fields. Aerospike independently loaded and recovered 100M records in each repeat. Each point used a 1M-operation warmup and a 300-second measurement. Aerospike cells average three measurements. Lavik cells reuse one 300-second measurement from the nightly built at the v0.4.0 commit.

Aerospike used 16 vCPUs and a raw partition on six-disk RAID0. Lavik used six independent NVMe devices, io_uring, 12 workers and four CPUs for system tasks and NIC interrupts. On a separate 32-vCPU client, 256 YCSB workers ran on CPUs 0–15. Workload D used uniform reads.

## 100K ops/s

![YCSB](ycsb-100k.svg)

| YCSB | ops/s / p99 ms / p99.9 ms | Aerospike CE 8.2.0.2 | Lavik (2e801173) |
| --- | --- | --- | --- |
| A | TOTAL | 99,928 | 99,972 |
| A | READ | 49,968 / 0.560 / 0.655 | 49,983 / 0.548 / 0.650 |
| A | UPDATE | 49,960 / 0.494 / 0.587 | 49,989 / 0.496 / 0.594 |
| B | TOTAL | 99,936 | 99,958 |
| B | READ | 94,936 / 0.585 / 0.699 | 94,965 / 0.557 / 0.653 |
| B | UPDATE | 5,000 / 0.516 / 0.616 | 4,993 / 0.516 / 0.621 |
| C | TOTAL | 99,924 | 99,977 |
| C | READ | 99,924 / 0.589 / 0.683 | 99,977 / 0.610 / 0.710 |
| D | TOTAL | 99,925 | 99,969 |
| D | READ | 94,926 / 0.577 / 0.674 | 94,969 / 0.539 / 0.634 |
| D | INSERT | 4,999 / 0.518 / 0.617 | 5,000 / 0.503 / 0.591 |

## Unlimited

![YCSB](ycsb-unlimited.svg)

| YCSB | ops/s / p99 ms / p99.9 ms | Aerospike CE 8.2.0.2 | Lavik (2e801173) |
| --- | --- | --- | --- |
| A | TOTAL | 448,075 | 488,148 |
| A | READ | 224,048 / 1.100 / 1.766 | 244,056 / 1.091 / 4.687 |
| A | UPDATE | 224,027 / 0.970 / 1.508 | 244,092 / 0.735 / 1.251 |
| B | TOTAL | 407,049 | 506,133 |
| B | READ | 386,691 / 1.072 / 1.714 | 480,819 / 0.699 / 1.237 |
| B | UPDATE | 20,358 / 0.950 / 1.513 | 25,313 / 0.633 / 1.129 |
| C | TOTAL | 410,319 | 491,850 |
| C | READ | 410,319 / 0.974 / 1.289 | 491,850 / 0.744 / 1.204 |
| D | TOTAL | 409,844 | 501,649 |
| D | READ | 389,353 / 1.003 / 1.328 | 476,566 / 0.751 / 1.369 |
| D | INSERT | 20,490 / 0.890 / 1.174 | 25,083 / 0.685 / 1.293 |

A ran 50% reads and 50% updates, B ran 95% reads and 5% updates, C ran reads only, and D ran 95% uniform reads and 5% inserts. Each read or update accessed all ten fields. Latencies come from the YCSB operation histograms.

The raw archive retains each Aerospike configuration, start command, load receipt, recovery samples, warmup and measured YCSB logs. Binary digests are available for both systems.

[Raw data, individual windows, arithmetic means and commands](https://github.com/eloqdata/lavik-agent/tree/c6f5ec5c91c96890f207c1152279139f7a8b36b8/perf_reports/lavik-v0.4.0-hash-2026-12-07)
