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

# Concurrent LSET on a five-million-element List

Tested 2026-12-03 (Asia/Shanghai). Base `f0788dd` includes #527. Candidate `a403b1d` adds ordered-page preparation for standalone equal-length replacements. Both use the same Release configuration.

| Workload | Base QPS | Candidate QPS | Change | Base p99 | Candidate p99 |
|---|---:|---:|---:|---:|---:|
| Disjoint rank intervals | 7,045 | 13,898 | +97.3% | 7.34 ms | 3.20 ms |
| One rank | 23,248 | 22,556 | -3.0% | 0.90 ms | 0.91 ms |

Azure Standard_L2aos_v5 server (2 vCPUs, local NVMe, XFS, io_uring) and Standard_D4s_v7 client (4 vCPUs). One non-expiring key contains 5,000,000 distinct 16-byte values. Each of 16 TCP connections sends one request at a time. In the disjoint workload each connection samples its own rank interval uniformly, with a gap of at least 1,024 ranks between intervals. The hot workload writes rank zero. Each replacement is 16 bytes. Each workload has 1,024 warm-up requests and 32,768 measured requests.

Each run starts a fresh process on a reflink copy of the same cleanly closed seed. Each process runs disjoint first, then hot. Build order is A/B/B/A/A/B. QPS is total completed requests divided by wall time. p99 is measured by the client. The table shows the median of three runs per build. The individual observations are in [runs.csv](runs.csv).

## Lock timing and correctness

A separate disjoint-rank run sampled one in eight commands with a 1 µs diagnostic threshold. Each build retained 4,113 timed LSET traces. Median time attributed to the parent key lock was 1,216 µs on the base and 0 µs at microsecond precision on the candidate. Page and publication holds are outside this measurement.

A separate correctness run issued 16,384 disjoint-rank writes and checked the final value of every touched position. It also raced LSET with LPUSH or LPOP 100 times, accepting either valid serial order. All five million positions and the length matched the expected List both live and after graceful restart.

## Reproduction

Build both revisions with Clang 18, Release, `-DLAVIK_ENABLE_OPT=OFF -DBUILD_TESTING=ON -DLAVIK_ENABLE_TEST_FAULTS=ON`. Start each server with `--bind=SERVER_IP --port=6416 --shutdown-checkpoint --tomb-raider-interval-ms=0 --data-file=/absolute/path/list.img`. Seed a fresh 8 GiB file once, shut down gracefully, then use a fresh copy for each run. Run these commands on the client.

```sh
go build -o list-load load.go
./list-load -addr SERVER_IP:6416 -mode seed
```

```sh
for mode in disjoint hot; do
  ./list-load -addr SERVER_IP:6416 -mode "$mode" -requests 1024
  ./list-load -addr SERVER_IP:6416 -mode "$mode"
done
```
