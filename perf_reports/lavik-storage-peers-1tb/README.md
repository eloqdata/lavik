# Disk-backed String workloads at one billion keys

[English](README.md) | [简体中文](README.zh-CN.md)

Each system loaded one billion 1 KiB values. A 16-vCPU server used a separate 32-vCPU, 32-thread memtier client. Each peer loaded a fresh directory on XFS over the same six-disk RAID0. Each GET or overwrite SET window used a 10-second warmup at the measured concurrency and a 60-second measurement, repeated three times. Lavik reuses its existing three SPDK measurements.

![Throughput and tail latency](combined.svg)

## GET

| Connections | Dragonfly 2.1 | Garnet 2.2.14 | Kvrocks 2.17.0 | PikiwiDB v4.0.4 (binary 4.0.5) | Tendis 2.8.4 | Lavik 0.4.0 |
| --- | --- | --- | --- | --- | --- | --- |
| 160 | 325,038 / 1.874 / 6.815 | 313,406 / 2.780 / 4.767 | 89,686 / 3.855 / 4.756 | 199,427 / 1.850 / 2.511 | 131,708 / 2.359 / 23.410 | 364,953 / 0.559 / 0.620 |
| 320 | 505,214 / 3.468 / 12.330 | 465,744 / 3.636 / 6.324 | 110,358 / 5.930 / 7.498 | 358,829 / 2.922 / 4.026 | 209,475 / 2.500 / 3.722 | 661,470 / 0.618 / 0.724 |
| 640 | 556,899 / 12.628 / 27.391 | 476,349 / 5.364 / 10.516 | 108,557 / 12.906 / 16.618 | 339,159 / 6.708 / 7.978 | 210,755 / 4.810 / 8.596 | 1,109,686 / 0.823 / 1.428 |
| 1280 | 522,987 / 31.999 / 57.855 | 538,040 / 6.004 / 12.330 | 106,443 / 22.058 / 27.775 | 329,850 / 13.908 / 16.575 | 205,547 / 11.114 / 17.492 | 1,141,903 / 1.975 / 5.492 |

## SET

| Connections | Dragonfly 2.1 | Garnet 2.2.14 | Kvrocks 2.17.0 | PikiwiDB v4.0.4 (binary 4.0.5) | Tendis 2.8.4 | Lavik 0.4.0 |
| --- | --- | --- | --- | --- | --- | --- |
| 160 | 318,300 / 3.108 / 7.466 | 387,387 / 1.426 / 2.564 | 124,201 / 2.495 / 3.514 | 120,778 / 4.084 / 6.676 | 162,605 / 2.895 / 4.692 | 406,602 / 0.519 / 0.588 |
| 320 | 429,792 / 6.751 / 16.831 | 644,026 / 1.639 / 3.060 | 129,213 / 4.404 / 7.146 | 123,275 / 5.812 / 8.628 | 169,341 / 4.442 / 6.324 | 679,447 / 0.650 / 0.786 |
| 640 | 533,765 / 12.884 / 29.098 | 747,240 / 2.868 / 6.730 | 124,962 / 9.855 / 29.908 | 121,058 / 10.964 / 15.594 | 174,239 / 8.191 / 11.380 | 909,017 / 1.002 / 1.903 |
| 1280 | 532,363 / 26.794 / 61.951 | 755,318 / 4.628 / 10.495 | 126,523 / 18.644 / 36.692 | 120,171 / 19.199 / 24.447 | 151,474 / 16.916 / 21.247 | 941,271 / 1.983 / 7.786 |

Cells give ops/s, p99 and p99.9 (ms). Dragonfly and Garnet also ran a 180-second GET warmup before the sweep. Load receipts and sampled value lengths verify the dataset.

## Configuration and persistence

Dragonfly used 16 proactors, a 96 GiB memory budget and tiered files with periodic snapshots disabled. Garnet used 64 GiB of log memory, 32 GiB of read cache, a 16 GiB index and Lookup compaction. Kvrocks used an 80 GiB block cache, PikiwiDB used a 24 GiB block cache and 32 GiB application cache, and Tendis used a 72 GiB shared cache. Kvrocks and Tendis disabled WAL, and PikiwiDB disabled binlog. Write acknowledgments consequently have different persistence guarantees.

In the raw archive, each product includes server-command.json, server.conf where applicable, fill.command.json and the measured client commands. Dragonfly and Garnet configuration is recorded in their server arguments.

[Raw data, individual windows, arithmetic means and commands](https://github.com/eloqdata/lavik-agent/tree/c5e5e3f51ffdcded349d4dade60dd42891237ee4/perf_reports/lavik-v0.4.0-storage-2026-12-07)

[Lavik 1B-key raw measurements](https://github.com/eloqdata/lavik-agent/tree/2a7ab7fae6b3d1c6dca73fc7bda3d856b9f73300/perf_reports/lavik-v0.4.0-memory-2026-12-07)
