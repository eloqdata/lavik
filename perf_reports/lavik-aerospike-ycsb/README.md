# Lavik and Aerospike on YCSB

[English](README.md) | [简体中文](README.zh-CN.md)

Measurement dates (UTC) · 2027-01-02 · Lavik v0.9.0 (`ac9975ccc6218369cfae1ea87664f0a3ab704ed4`)

Each record contains ten 128 B fields. Aerospike and the official Lavik v0.9.0 release independently loaded and recovered 100M records in each repeat. Each point used a 1M-operation warmup and a 300-second measurement. Every cell averages three measurements.

Aerospike used 16 vCPUs on Azure Standard_L16aos_v5 and a raw partition on one local NVMe device. Lavik used the same raw partition, io_uring, 12 workers and four CPUs for system tasks and NIC interrupts. On a separate 32-vCPU Standard_D32as_v7 client, 256 YCSB workers ran on CPUs 0–15. Workload D used uniform reads.

## 100K ops/s

![YCSB](ycsb-100k.svg)

| YCSB | ops/s / p99 ms / p99.9 ms | Aerospike CE 8.2.0.3 | Lavik v0.9.0 |
| --- | --- | --- | --- |
| A | TOTAL | 99,936 | 99,972 |
| A | READ | 49,972 / 0.274 / 0.439 | 50,001 / 0.212 / 0.323 |
| A | UPDATE | 49,964 / 0.154 / 0.216 | 49,971 / 0.134 / 0.219 |
| B | TOTAL | 99,928 | 99,967 |
| B | READ | 94,929 / 0.383 / 0.968 | 94,967 / 0.222 / 0.490 |
| B | UPDATE | 4,999 / 0.206 / 0.574 | 5,000 / 0.130 / 0.172 |
| C | TOTAL | 99,896 | 99,964 |
| C | READ | 99,896 / 0.244 / 0.307 | 99,964 / 0.204 / 0.249 |
| D | TOTAL | 99,938 | 99,968 |
| D | READ | 94,939 / 0.256 / 0.869 | 94,969 / 0.219 / 0.596 |
| D | INSERT | 4,998 / 0.172 / 0.429 | 4,999 / 0.132 / 0.220 |

## Unlimited

![YCSB](ycsb-unlimited.svg)

| YCSB | ops/s / p99 ms / p99.9 ms | Aerospike CE 8.2.0.3 | Lavik v0.9.0 |
| --- | --- | --- | --- |
| A | TOTAL | 577,376 | 611,867 |
| A | READ | 288,678 / 1.198 / 1.960 | 305,929 / 1.039 / 1.638 |
| A | UPDATE | 288,698 / 1.056 / 1.666 | 305,938 / 1.048 / 1.643 |
| B | TOTAL | 386,875 | 322,237 |
| B | READ | 367,527 / 1.852 / 4.423 | 306,127 / 1.461 / 2.702 |
| B | UPDATE | 19,348 / 1.469 / 3.526 | 16,110 / 0.287 / 1.104 |
| C | TOTAL | 568,985 | 621,616 |
| C | READ | 568,985 / 0.850 / 1.363 | 621,616 / 0.915 / 1.364 |
| D | TOTAL | 329,017 | 357,366 |
| D | READ | 312,571 / 1.832 / 4.662 | 339,496 / 1.052 / 1.873 |
| D | INSERT | 16,446 / 1.530 / 3.709 | 17,870 / 0.251 / 0.959 |

A ran 50% reads and 50% updates, B ran 95% reads and 5% updates, C ran reads only, and D ran 95% uniform reads and 5% inserts. Each read or update accessed all ten fields. Latencies come from the YCSB operation histograms.

The raw archive retains each Aerospike configuration, start command, load receipt, recovery samples, warmup and measured YCSB logs. Binary digests are available for both systems.

[Raw data, individual windows, arithmetic means and commands](https://github.com/eloqdata/lavik-agent/tree/0e1c408e31107764f2dcab3052f418865632f645/perf_reports/lavik-v0.9.0-ycsb-16c-v5-2027-01-02)
