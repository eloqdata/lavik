# Lavik and Aerospike on YCSB

[English](README.md) | [简体中文](README.zh-CN.md)

Measurement dates (UTC) · 2026-12-07, 2026-12-08

Each record contains ten 128 B fields. Aerospike and the official Lavik v0.4.0 release independently loaded and recovered 100M records in each repeat. Each point used a 1M-operation warmup and a 300-second measurement. Every cell averages three measurements.

Aerospike used 16 vCPUs and a raw partition on six-disk RAID0. Lavik used the same raw RAID0 partition, io_uring, 12 workers and four CPUs for system tasks and NIC interrupts. On a separate 32-vCPU client, 256 YCSB workers ran on CPUs 0–15. Workload D used uniform reads.

## 100K ops/s

![YCSB](ycsb-100k.svg)

| YCSB | ops/s / p99 ms / p99.9 ms | Aerospike CE 8.2.0.2 | Lavik v0.4.0 |
| --- | --- | --- | --- |
| A | TOTAL | 99,928 | 99,969 |
| A | READ | 49,968 / 0.560 / 0.655 | 49,984 / 0.563 / 0.669 |
| A | UPDATE | 49,960 / 0.494 / 0.587 | 49,985 / 0.508 / 0.613 |
| B | TOTAL | 99,936 | 99,973 |
| B | READ | 94,936 / 0.585 / 0.699 | 94,975 / 0.560 / 0.674 |
| B | UPDATE | 5,000 / 0.516 / 0.616 | 4,997 / 0.517 / 0.623 |
| C | TOTAL | 99,924 | 99,971 |
| C | READ | 99,924 / 0.589 / 0.683 | 99,971 / 0.604 / 0.692 |
| D | TOTAL | 99,925 | 99,965 |
| D | READ | 94,926 / 0.577 / 0.674 | 94,970 / 0.549 / 0.650 |
| D | INSERT | 4,999 / 0.518 / 0.617 | 4,995 / 0.519 / 0.617 |

## Unlimited

![YCSB](ycsb-unlimited.svg)

| YCSB | ops/s / p99 ms / p99.9 ms | Aerospike CE 8.2.0.2 | Lavik v0.4.0 |
| --- | --- | --- | --- |
| A | TOTAL | 448,075 | 486,333 |
| A | READ | 224,048 / 1.100 / 1.766 | 243,157 / 1.193 / 4.379 |
| A | UPDATE | 224,027 / 0.970 / 1.508 | 243,176 / 0.751 / 1.334 |
| B | TOTAL | 407,049 | 499,047 |
| B | READ | 386,691 / 1.072 / 1.714 | 474,095 / 0.730 / 1.282 |
| B | UPDATE | 20,358 / 0.950 / 1.513 | 24,952 / 0.661 / 1.185 |
| C | TOTAL | 410,319 | 488,571 |
| C | READ | 410,319 / 0.974 / 1.289 | 488,571 / 0.751 / 1.197 |
| D | TOTAL | 409,844 | 499,731 |
| D | READ | 389,353 / 1.003 / 1.328 | 474,747 / 0.708 / 1.156 |
| D | INSERT | 20,490 / 0.890 / 1.174 | 24,984 / 0.647 / 1.054 |

A ran 50% reads and 50% updates, B ran 95% reads and 5% updates, C ran reads only, and D ran 95% uniform reads and 5% inserts. Each read or update accessed all ten fields. Latencies come from the YCSB operation histograms.

The raw archive retains each Aerospike configuration, start command, load receipt, recovery samples, warmup and measured YCSB logs. Binary digests are available for both systems.

[Raw data, individual windows, arithmetic means and commands](https://github.com/eloqdata/lavik-agent/tree/f45d4ffbc7663af7c9f708ec25b1dbb0fdccb652/perf_reports/lavik-v0.4.0-hash-2026-12-07)
