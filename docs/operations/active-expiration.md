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

# Active expiration tuning

Each worker starts an expiration/index-maintenance coroutine after storage
recovery. It remains present even without TTL keys. Runtime settings are shared
by all workers and can be inspected with:

```text
CONFIG GET active-expiration-*
```

| Parameter | Default | Meaning |
|---|---:|---|
| `active-expiration-interval-ms` | 10 | Sleep in milliseconds before each cycle |
| `active-expiration-map-steps-per-cycle` | 256 | Maximum expiration scan steps per cycle; a step skips one partition/DB map without TTL keys or advances its index scan cursor |
| `active-expiration-deletes-per-cycle` | 64 | Maximum queued deletion candidates processed per cycle, including stale candidates and failed deletion attempts |
| `active-expiration-index-maintenance-steps-per-cycle` | 256 | Maximum index-maintenance steps per cycle, including on replicas and maps without TTL keys |
| `active-expiration-max-backlog-factor` | 16 | Highest multiple of the scan and deletion budgets that a worker may use while expired keys wait; 1 keeps the budgets fixed |

Each parameter accepts an integer from 1 through 4,294,967,295. Zero, negative,
non-integer, and overflowing values are rejected without changing the setting.

Set the values for every start in the configuration file, or with command-line
options of the same names such as `--active-expiration-interval-ms=50`:

```text
active-expiration-interval-ms 50
active-expiration-deletes-per-cycle 128
```

`CONFIG SET` changes a running server:

```text
CONFIG SET active-expiration-interval-ms 50
CONFIG SET active-expiration-map-steps-per-cycle 512
CONFIG SET active-expiration-deletes-per-cycle 128
CONFIG SET active-expiration-index-maintenance-steps-per-cycle 128
```

Workers sample work budgets after waking and keep those values for the entire
cycle. An interval update changes the next sleep; an existing sleep finishes
with its original duration. The interval is a delay between work batches, not
a bound on how quickly every expired key is collected. Longer intervals or
smaller budgets reduce background work per unit time but delay cleanup. Larger
budgets increase each cycle's work; index maintenance runs without yielding
inside its batch. TTL checks on reads still return expired keys as absent.

A worker that uses up its deletion budget has a backlog. It then doubles its
scan and deletion budgets for the next cycle, up to
`active-expiration-max-backlog-factor` times the configured values, and halves
them again after a cycle that needed less than half. The interval and the
index-maintenance budget do not change. After the backlog clears, the budgets
can remain elevated for several cycles. For example, successive idle cycles
reduce a factor of 16 to 8, 4, 2, and finally 1. Set the maximum factor to 1
to keep the budgets fixed.

These parameters only control pacing. Existing expiration authority and
pause/drain rules still apply. They do not stop the coroutine when TTL counts
reach zero, and they do not configure Tomb Raider's separate tombstone sweep.

A change with `CONFIG SET` lasts for the current process. As for the other
tuning parameters, `CONFIG REWRITE` does not write it to the configuration file,
so add it there to keep it. To restore defaults without restarting, set the five
values to 10, 256, 64, 256, and 16 respectively.
