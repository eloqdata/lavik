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

# Prometheus metrics

Enable the HTTP endpoint with a separate listen port:

```sh
./lavik --port 6379 --metrics-port 9100 --data-file lavik.data
curl http://127.0.0.1:9100/metrics
```

`--metrics-port=0` disables the HTTP listener. The endpoint is `GET /metrics`
and uses the Prometheus text exposition format.

A ready-to-run Prometheus and Grafana deployment, including separate Data and Meta
dashboards and multi-node discovery, is available in
[`deploy/monitoring`](../../deploy/monitoring/README.md).

`lavik_cluster_control_wait_seconds` measures completed Meta control steps,
with `stage="observation"` for data-state collection and
`stage="lease_installation"` for authority installation. It includes
cross-worker waits and is exported as a histogram in seconds. These timings
are diagnostics, not a 1 ms scheduling guarantee or an automatic warning
threshold. Compare their distribution with the effective heartbeat interval
and lease duration; use `lavik_cluster_control_lease_expirations_total` to
identify actual local lease failures.

The Grafana overview includes a collapsed **Data → Meta Control Plane** row for
these step timings, connection state, lease decisions, expirations, reconnects, and
directive results. The metrics HTTP service runs on the data workers; the
last runtime worker remains dedicated to Meta control tasks.

## Immutable read sharing

`lavik_storage_read_flight_joins_total` counts requests joining an existing
worker-local physical read. `read_flight_leaders_total` counts producers admitted
and `read_flight_rejections_total` their synchronous backend rejections; these
suffixes use the same `lavik_storage_` prefix. Physical read counters increment
once per successful completion, including short completions, regardless of the
number of waiters. `read_flight_cancellations_total` counts detached waiters.

`read_flight_eligible_attempts_total` counts physical-read attempts that reach
sharing admission, including retries and batch wave rechecks. It excludes
staging hits and paths that cannot share; it is not a count of unique commands
or submitted I/O. `read_flight_metadata_bypass_total` counts those attempts
when the worker's optional registry is unavailable after failed allocation or
memory admission. These counters survive independently of registry creation.

The `read_flight_table_full_total`, `read_flight_waiter_full_total`, and
`read_flight_shared_budget_total` counters count unsuccessful admission attempts,
not unique requests: a delayed submission can recheck admission. Sharing remains
an optimization and these failures use the existing exclusive path.
`read_flights_pending` counts current producers. `read_flight_waiters_pending`
counts requests still attached to those reads, including producers; delivered
results retained by consumers are excluded. The owning worker derives this
count from its bounded registry during collection, without another hot-path
counter. `shared_read_bytes` includes
reserved or retained shared arena bytes and framing through the final return,
including consumers blocked on network output. `shared_read_peak_bytes` is the
sum of each worker's high-water mark since startup, not a simultaneous
process-wide peak. INFO stats exposes the same
observations with `storage_` names and without counter `_total` suffixes.
Collection visits state owners; cross-worker totals are not an atomic snapshot.

The same suffixes are exported under `lavik_storage_worker_` with a `worker`
label for GET, MGET, remote compact and group/page reads. These are sampled
in the same owner visits as their aggregate counterparts. Use either family
when summing: combining both would double count. Request paths update only
owner-local counters; collection introduces no cross-worker hot counter.

Selected latency traces expose `read_flight_wait` for followers instead of
attributing the producer's physical `read_io` interval to every request.

## String run reads

A whole read of a String above 8 KiB covers adjacent 8 KiB segments with one
device read of at most 128 KiB. `lavik_storage_string_run_reads_total` counts
runs served that way, including runs that joined another request's read.
`lavik_storage_string_run_fallbacks_total` counts planned runs that were read
one segment at a time instead: a segment moved after planning, the read arena
was low, the read failed, or a record in it did not pass its checks. Runs that
are still in a write buffer count as neither. A steadily growing fallback count
without defrag activity points at too little registered buffer memory for the
large-value read load. INFO stats has both as `storage_string_run_reads` and
`storage_string_run_fallbacks`.

## Alerting and readiness

The [alert runbook](alerts.md) documents the maintained rule set and its limits.
The deployment rules are ordinary user-editable Prometheus YAML. `up` is scrape
reachability; `lavik_server_ready` means storage startup completed and no runtime
storage failure is latched. It does not prove serving authority or FULL population
readiness. Before readiness, the exporter deliberately emits only that gauge;
other families must not be treated as missing failures during recovery.
## Meta / Raft metrics

`lavik-meta` has an independent `GET /metrics` HTTP listener. Add
`--metrics-port 9200` to the normal Meta startup command; the default port `0`
disables it. `--metrics-bind` defaults to `127.0.0.1`; set it explicitly to a
numeric private IP (or wildcard) when Prometheus is remote. IPv6 is supported.
The listener has no TLS or authentication; limit network access to monitoring
hosts. Raft, Admin, Data-control and Sentinel ports are unrelated.

The **Lavik Meta / Raft** dashboard uses job `lavik-meta` and a stable `cluster`
target label. The Data **Lavik Overview** dashboard's Data → Meta row observes
the Data client side; it does not describe the Meta process.

Collection runs on a separate worker and reads the protocol owner's published
status and independently updated counters. It never waits for RawNode,
application or storage work. There is no periodic full-state export or retained
text cache. Limits are 32 accepted connections, 16 KiB headers, an 8 MiB body,
a 3 second connection deadline and one collection at a time. Overload or failed
collection returns HTTP 503; a connection past its deadline closes. Recovery
can be scraped before the runtime exists; `lavik_meta_source_available` marks
missing sources and their fields are omitted. Shutdown stops ingress and joins
collection before destroying sources. Prometheus `up=0` covers fail-stop and
network failures when no further application metrics can be collected.

### Upstream process metrics

These six families retain etcd v3.7.0 names, HELP, types and histogram buckets.
Each histogram has finite upper bounds `0.001 * 2^i` seconds for `i=0..13`,
plus `+Inf`. They are process-wide; production runs one Meta runtime per process.
Multi-runtime tests must compare deltas rather than attribute upstream values
to a test node. A narrow registry reuses these actual collectors through the
registration API. Other default-registry collectors (including Go/process collectors),
`etcd_snap_db_*` and `etcd_server_*`, are neither collected nor exported by
this interface.

| Family | Contract |
|---|---|
| `etcd_disk_wal_fsync_duration_seconds` | WAL internal synchronization, including sync inside `Save()` |
| `etcd_disk_wal_write_duration_seconds` | Record writes into PageWriter, potentially buffered; not full durability |
| `etcd_disk_wal_write_bytes_total` | Upstream **Gauge**, despite its cumulative name; encoded WAL bytes |
| `etcd_debugging_snap_save_marshalling_duration_seconds` | etcd envelope, checksum and serialization; excludes C++ capture |
| `etcd_debugging_snap_save_total_duration_seconds` | Successful `SaveSnap()` only; excludes Lavik rename, directory sync and WAL publication |
| `etcd_snap_fsync_duration_seconds` | File write **and** synchronization, not only the fsync syscall |

### Lavik metric contracts

Names below beginning `raft_` have prefix `lavik_meta_raft_`; other names have
prefix `lavik_meta_`. Indices, bytes, states and current counts are Gauges.
`*_total` are Counters except the upstream WAL-byte Gauge noted above.

| Families | Meaning |
|---|---|
| `raft_member_id`, `raft_term`, `raft_leader_id`, `raft_role{role}`, `raft_learner` | Local identity, term, leader hint (zero unknown), complete one-hot protocol role, learner flag; none certifies authority |
| `raft_leader_authority`, `data_control_eligible`, `data_control_term`, `data_control_leadership_age_seconds` | Separate local usable Raft authority and published Data-control eligibility/term and publication age (not a freshness certificate) |
| `raft_durable_index`, `raft_commit_index`, `raft_applied_index` | Current-branch durable prefix (may regress), Raft commit, completed C++ application |
| `raft_snapshot_index`, `raft_first_log_index`, `raft_config_index` | Installed/published snapshot, first retained log, applied configuration |
| `raft_retained_log_bytes`, `raft_pending_durability_bytes` | Logical retained bytes and durability reservations, not filesystem usage |
| `raft_member{peer_id,kind}` | Current member directory; kind is voter or learner |
| `raft_peer_match_index`, `raft_peer_next_index`, `raft_peer_pending_snapshot_index`, `raft_peer_replication_state{state}` | Leader-only peer replication, distinct from application |
| `raft_peer_applied_index`, `raft_peer_fresh`, `raft_peer_heartbeat_age_seconds` | Valid Lavik heartbeat evidence, freshness and age from challenge send; unknown or stale applied is **absent**, never filled with zero |
| `raft_status_age_seconds`, `raft_leadership_validity_seconds` | Age of immutable protocol publication and heartbeat evidence validity interval |
| `raft_peer_send_failures_total`, `raft_vote_responses_total{result}` | Outbound dial/write failures; granted/rejected vote **and pre-vote** responses handed to transport |
| `raft_beyond_log_messages_total` | Ignored peer messages that claim entries missing from the local log; growth on a member means that it lost log entries or that a peer is faulty |
| `raft_snapshot_consecutive_failures`, `raft_gc_consecutive_failures` | Consecutive-failure Gauges, reset on success |
| `raft_snapshot_errors_total`, `raft_gc_errors_total` | Monotonic failed local snapshot rounds and reclamation attempts |
| `proposals_total{result}`, `proposal_duration_seconds{result}`, `proposals_inflight` | First caller outcome, entry-to-result Histogram including queueing, and calls awaiting that result |
| `raft_wal_errors_total{stage}` | Fixed stages `save`, `sync`, `snapshot_marker`; no error-text labels |
| `raft_operation_duration_seconds{stage}`, `raft_operations_total{stage,result}`, `raft_operation_inflight{stage}`, `raft_operation_age_seconds{stage}` | Completed stage Histogram, success/error outcomes, active stage and monotonic age |
| `raft_lane_connected{peer_id,lane,direction}`, `raft_lane_queued_messages`, `raft_lane_queue_capacity`, `raft_lane_queue_rejections_total`, `raft_lane_errors_total{stage}` | Authorized peer lanes `control/log/snapshot`; errors `connect/read/write`; log/snapshot connect on demand, so zero alone is not a fault |
| `data_control_live_session_tasks`, `data_control_live_authority_session_tasks`, `data_control_live_leader_tasks`, `data_control_active_sessions` | Existing Data-control task/session Gauges |
| `data_control_{accepted_sessions,redirected_sessions,rejected_sessions,protocol_errors,full_states_sent,lease_grants,lease_denials,observations_accepted,observations_rejected,directive_results_committed}_total` | Existing atomic Data-control counters |
| `phase{phase}`, `source_available{source}`, `collection_errors_total`, `collection_duration_seconds` | One-hot starting/recovering/running/stopping, assembled sources, failed collections and Summary of prior completed collections (sum/count, no quantiles) |

Proposal results are `applied_success`, `applied_rejected`, `admission_rejected`
and `outcome_unknown`. Timeout, cancellation or demotion after submission is
unknown unless admission proves no append happened. Late completion never
counts again or rewrites that outcome. Proposal and operation histograms use
finite bounds 0.0001, 0.0005, 0.001, 0.005, 0.01, 0.05, 0.1, 0.3, 1, 5, 30 and
120 seconds, plus infinity. Timings use monotonic clocks.

Operation stages are `persist` (one ordered executor batch through completion),
`capture`/`install` (C++ work plus snapshot encode/decode), `prepare` (file,
rename, directory sync) and `publish` (durable snapshot transaction). Received
snapshot publication includes its covering WAL commit. These layers overlap
upstream write/fsync timing and must not be added together. A prepared file
is not a published snapshot. Upstream snapshot histograms sometimes count only
success; use stage outcome counters for attempts and failures.

Raft fields share one published cut; independent counters and C++ authority do
not promise a global transaction. Peer series use current member IDs only and
stop exporting on removal. Terms are values, never labels. Lane counters retain
reconnect history for the current authorized peer incarnation; an identity or
endpoint replacement can reset them. Read errors exclude deadline expiry before
any frame-header bytes arrive; EOF and incomplete-frame deadlines still count.
Source age is not evidence of fresh quorum; combine it with freshness and
authority.

Fault queries and rehearsal examples are in the
[Meta monitoring runbook](meta-monitoring.md), including the installed Meta alert
policy. The existing optional Alertmanager handles both Data and Meta rules.

## Native replication progress and FULL recovery

Collection remains pull-based: the HTTP request asks each owner worker for its
metrics. Native replication's asynchronous `ObserveProgress()` is shared with
`INFO replication`; it copies flow state on its owner and reads the existing
consistent applied frontier. A worker-zero sampler updates observation clocks
and cumulative totals once per second. Collection batches all sessions and flows
on each participating worker into one submission. Sampling skips output rows and
INFO identity copies; HTTP and INFO still request fresh, validated snapshots.
HTTP collection aggregates source peers directly into numeric flow rows and
omits INFO identities and the last FULL diagnostic. It transfers only nonzero
worker counter rows; the exporter restores omitted rows as zero, preserving the
series set before replication starts and after sessions retire. INFO retains
per-peer details. Retired sessions are collected only by the sampler, which
records their final deltas and results before releasing them.
The sampler does not control ACKs,
timeouts, reconnects or authorization, and adds no clock read to each ONLINE
event. A scrape validates relationship/history generation before exposing active
progress. Counter and terminal-result updates may lag by one sample interval.

`lavik_replication_observation_available=0` means no coherent current snapshot.
Active progress is omitted in that case; cumulative counters remain available.
`lavik_replication_comparable_flows{side,worker,flow}` counts ONLINE connections
with comparable cursors. FULL before ONLINE has no applicable online cursor or
pending-event distance. Missing samples are never a healthy zero.

| Metric suffix (all use `lavik_replication_`) | Meaning |
|---|---|
| `cursor_next_lsn{side,worker,flow,cursor}` | Published on source; Received, Applied and ACK sent on target. Same history and flow only. |
| `pending_events{side,worker,flow}` | Source maximum Published minus observed ACK among valid downstreams; target Received minus Applied. Event positions, not bytes. |
| `native_flow_connections`, `pending_work{step}`, `no_progress_seconds{step}` | Connected flows, known pending work and longest sampled age without progress for send/apply/ack/full. |
| `transfer_bytes_total`, `transfer_events_total`, `applied_events_total` | Process cumulative data-frame bytes including framing, complete ONLINE events sent/accepted, and ONLINE target applied events. Labels are side and worker. |
| `fullsync_phase{phase}`, `fullsync_phase_seconds{phase}`, `fullsync_elapsed_seconds` | Current locally visible FULL phase, phase age and attempt age, per side/worker/flow. |
| `fullsync_items_total`, `fullsync_partitions_total` | Actual snapshot record payloads (including fragments) plus complete incremental commands, and completed partition handoffs across attempts. No estimated percentage. |
| `fullsync_results_total{side,result}`, `fullsync_failures_total{side,reason}`, `fullsync_duration_seconds{side}` | Exactly one success/failure/cancelled result per FULL attempt, bounded failure classification and terminal-duration histogram including all results. |
| `retries_total{reason}` | Native reconnect rounds; FULL busy and authority waits are separate from FULL failures. |
| `native_following`, `native_connected`, `population_ready`, `catalog_ready`, `data_readable`, `loading`, `failed_stopped`, `waiting` | Independent current facts. Data readability describes local dataset readiness; it grants no Meta authority and does not replace command routing/READONLY checks. |
| `fullsync_promotion_complete` | Target-local durable root switch during an active FULL; absent when inapplicable. This does not prove population finalization or ONLINE. |
| `wait_reason{reason}` | Current FULL admission or authority wait, separately from disconnected state. |
| `loading_no_progress_seconds` | Required population recovery without effective progress; waiting for FULL admission or authority is excluded. |

A cursor is the next event position. Received advances only after complete
reassembly, validation and queue acceptance; Applied uses the shared all-flow
frontier; ACK sent advances only after a successful write. Source observed ACK
is identity-validated before computing distance. None is a new durable
checkpoint. FULL promotion and finalization remain separate completion facts.
A replica does not know live source Published. Never subtract across nodes in
PromQL and never use `rate()` on raw LSNs: use the cumulative counters. Prometheus
floating-point samples may round very large LSNs; INFO preserves exact integers.

Labels contain only side, worker, logical flow and fixed enumerations. Source
metrics aggregate peers; maximum distance and maximum age may refer to different
peers. Exact peer/session/history and cursors are in `lavik_replication_progressN`
INFO fields. `lavik_replication_last_full_*` retains the last terminal result in
memory; a new attempt does not overwrite it until terminal. Logs record attempt
start, phase and result with identities; repeated target retry messages are
summarized at most every 30 seconds with the number of attempts. Credentials and
flow capabilities are not metric labels or observation log fields.

The [runbook](alerts.md#native-replication-stalled) and Overview's **Replication
and FULL Recovery** row cover idle, catching-up, disconnected, waiting, stalled,
FULL phases, rates, readiness and failures. These fields cover standalone and
Meta-managed native replication. Redis PSYNC import/export retains its existing
compatibility fields and behavior.

## Memory limit

`--max-memory` (also accepted as `--maxmemory`) sets the process memory limit
and accepts byte-size suffixes such as `8GiB`. A value of zero, the default,
uses 80% of the smaller of the host memory capacity and the process cgroup
limit. Commands that may grow retained memory return a Redis-compatible OOM
error when their worker would exceed 90% of its share. Recovery can
consume the remaining 10% of headroom. The separate client-request quota
defaults to 5% of the limit and still applies after recovery. Bounded command,
IO, and protocol scratch may briefly push process memory above `--max-memory`,
so this setting is a retained-memory waterline rather than a strict
instantaneous RSS ceiling. Storage buffer pools consume this budget even on
an empty server. Index arrays count once a database is activated. Startup
fails if the recovered footprint exceeds the full process budget or any
worker's full share.

A `recovered memory exceeds online budget` warning identifies usage above
the online growth limit. Check the affected worker's
[memory metrics](#memory-metrics) and RSS before increasing load. Growth
resumes automatically when enough memory is reclaimed. If fixed allocations
alone exceed the online limit, increase the budget after checking host
capacity or reduce fixed allocations and restart.
Storage I/O allocations remain possible at the waterline to let reads and
reclamation progress, and their charges reduce headroom for later growth.

`--maxmemory-clients` bounds ordinary client request and queued `MULTI` bytes.
It accepts either a percentage such as `5%` or an absolute size such as
`512mb`; the default is `5%`, and `0` disables this client-specific limit.
Every nonzero value has a 128 KiB effective minimum so an accidentally tiny
setting does not make administrative commands unusable. The process-wide value
is divided into fixed worker shares. Ordinary reads charge received bytes;
large bulk reads charge bounded destination windows before allocation, then
consume that reservation as data arrives. Unread reservations are released
when the connection closes. The quota tracks received and reserved request
bytes, not allocator capacity or exact heap usage.

`--resp-buffer-cache-limit` caps the packed RESP argument capacity that
connections may keep for later requests. The startup option accepts an
absolute size such as `64mb` or a percentage of effective `--max-memory`.
It defaults to `1%`. Setting it to `0` disables retention. The same name without the dashes
is accepted in a Redis-style configuration file. Each Data worker receives
a fixed share of the process cap. Retention also consumes the ordinary
retained-memory budget. If either admission fails, the command can still use
its temporary buffer under the normal request limits. Existing hot buffers
keep their credit and idle or underused capacity ages out.

`--client-query-buffer-limit` is the independent per-connection hard limit for
an incomplete command. It accepts an absolute Redis-style memory size, defaults
to `1gb`, and must be at least `1mb`. The same
`client-query-buffer-limit 1gb` directive is accepted in Redis-style
configuration files. The connection closes if incremental parsing crosses the
limit; completed commands continue to count against `maxmemory-clients` until
execution or transaction teardown releases them. `CONFIG GET/SET
client-query-buffer-limit` reads or changes the live process-wide value;
existing connections apply a change before their next parsing round and before
committing bytes received directly into a large argument.

The process budget is split evenly across workers and unused capacity is not
borrowed across workers. SET/MSET/INCR performs one worker-local retained-growth
check. Only a new record-index arena page or bucket allocation enters a slow
path that temporarily reserves exact headroom. Full-sync coverage, replication
backlog ownership, fixed source-publisher/full-sync FIFO budgets, and
multi-frame replica staging also share the 90% retained budget because they
can accumulate beyond one request. Publisher admission normally stays within
the fixed queue budget. One command larger than that waterline may enter only
as the exclusive item; its surplus is not retained-accounted and can remain
allocated while publication is backpressured. The protocol limit bounds this
exception, but neither the passive 10% nor `maxmemory-clients` guarantees that
it fits. Increasing or disabling the default client quota reduces the assumed
headroom further. Operators requiring the publisher copy to remain inside the
retained boundary should configure
`replication-publish-queue-mb-per-worker` at least as large as their largest
accepted replicated command.
Recovery bounds its avoidable routing and live-accounting allocations with a
64 MiB process-wide batch target divided across scan workers. A single record
or external-value manifest is indivisible and may exceed one worker's share,
but that batch is applied before the worker retains another record.
Ordinary temporary allocations do not reserve headroom:
the official mimalloc global new/delete override performs no Lavik
accounting. RSS and allocator diagnostics remain outside command execution.

## Business metrics

- `lavik_commands_total`: completed ordinary dispatches. QPS is
  `rate(lavik_commands_total[1m])`.
- `lavik_command_calls_total{command}`: the same dispatches by base command name.
- `lavik_command_duration_seconds`: command execution histogram, from
  dispatch through reply construction; socket response writes are excluded.
- `lavik_connections`: all current TCP connections, including Redis clients,
  Prometheus scrapes, replication, and outgoing Meta control streams. The
  process counter is read atomically without scheduling work on the control
  worker. `lavik_cluster_control_connected` separately reports whether Meta
  has accepted the control session.
- `lavik_connected_clients`: current Redis client connections. This is always
  less than or equal to `lavik_connections`.

These three legacy command metrics retain their published boundary: dispatch
returns, including dispatch-time rejections and MULTI queue replies. Immediate
AUTH/HELLO and protocol failures are outside that boundary. EXEC/script children
are not additional legacy calls. The histogram ends when a streamed reply is
constructed, before its lazy producer finishes; blocking dispatch includes its
wait. Use the commandstats metrics below for failure ratios, not these legacy calls.

For example, per-command QPS and aggregate p99 latency are:

```promql
sum by (command) (rate(lavik_command_calls_total[1m]))
histogram_quantile(
  0.99,
  sum by (le) (rate(lavik_command_duration_seconds_bucket[5m]))
)
```

### Redis commandstats and errorstats

| Metric | Meaning |
| --- | --- |
| `lavik_command_executions_total{command}` | Completed logical executions (`INFO commandstats` calls), including failed calls. |
| `lavik_command_failed_calls_total{command}` | Commands that failed during execution (`failed_calls`). |
| `lavik_command_rejected_calls_total{command}` | Commands rejected before execution (`rejected_calls`), including MOVED/ASK. |
| `lavik_command_execution_seconds_total{command}` | Accumulated execution time; INFO converts it to `usec` and `usec_per_call`. |
| `lavik_errors_total{err}` | Global error counts by RESP prefix, corresponding to `INFO errorstats`. |
| `lavik_request_input_errors_total{reason}` | Input failures without a valid command: `protocol`, `query_buffer`, or `client_memory`. |

Command names come from the static command table, including supported subcommands
such as `config|get`. As in Redis, each observed command has one row with calls,
failed calls, rejected calls, and time; the fields include zeros. Unobserved
commands have no row. Unknown commands/subcommands contribute global `ERR` errors
but have no commandstats row. Counters accumulate until restart or `CONFIG
RESETSTAT`; scraping never consumes them.

Global errors use the actual RESP prefix selected when constructing the error,
independent of its internal cause. For example, AUTH errors can have either `ERR`
or `WRONGPASS`. The fixed vocabulary is `ERR`, `WRONGTYPE`, `OOM`, `NOAUTH`,
`WRONGPASS`, `NOPERM`, `LOADING`, `READONLY`, `MASTERDOWN`, `CLUSTERDOWN`,
`CROSSSLOT`, `MOVED`, `ASK`, `TRYAGAIN`, `BUSY`, `BUSYGROUP`, `BUSYKEY`, `NOGROUP`,
`NOSCRIPT`, `EXECABORT`, `NOPROTO`, `NOTBUSY`, `UNKILLABLE`, and `UNBLOCKED`.
Unlike Redis's dynamically registered custom prefixes, Lavik groups other
prefixes, including user-defined Lua errors, under `OTHER`. Arguments, keys,
addresses and raw error messages never become labels.

`INFO errorstats` omits zero counts. Prometheus publishes the small fixed prefix
vocabulary at zero from startup, providing a baseline for the first rare error.
Command-level series need two samples for `rate`/`increase`; an error preceding
a command's first scrape cannot be reconstructed there. The global prefix
counters provide the independent error signal. A process failure before a scrape
can still lose observations, as with any pull-based counter.

MULTI queue replies do not execute commands. EXEC records each executed child
once, including commands spanning workers. DISCARD, WATCH abort and dirty
transaction abort do not execute children. An error inside the EXEC reply array
does not fail EXEC itself; EXECABORT does. Lua/Function Redis children count
under their own command names. A caught `redis.pcall` error fails the child;
propagating or returning it also fails EVAL/FCALL. Global errorstats counts the
original error once. Returning a new `{err = caught.err}` object constructs a
new error; returning the original error object preserves its provenance.
Nested returned Lua errors are counted individually, while the outer command
has at most one failed call. This preserves `failed_calls <= calls`; Redis's
implementation can increment the parent failure count more than once when the
same already-counted error object is returned repeatedly in an array. Lavik
counts that parent as one failed execution. Thus errorstats is not a sum of
failed_calls.
Replication application, recovery and background work do not enter these client
counters. Parent and child command counts are logical executions, not network
request counts.

Nil results, unsuccessful conditional writes and normal blocking timeouts are
successful executions. An unfinished blocked or streamed command abandoned on
disconnect does not add a completed call. Lazy producer completion or failure
finalizes a streamed command; socket writes after completion cannot change its
statistics. A late storage failure counts as a failed execution even when a
partial response prevents constructing a RESP error, in which case errorstats
has no new error. This lazy storage boundary is specific to Lavik.

Execution time excludes admission, MULTI residence, dormant blocking waits and
socket writes. It includes storage I/O and cross-worker execution waits.
Parent EXEC/Lua times include child execution; adding both double-counts that
work. These durations are neither CPU usage nor end-to-end latency.

`CONFIG RESETSTAT` clears commandstats, errorstats, legacy command metrics and
input-error counters on their owning workers. INFO then omits reset command and
error rows; Prometheus retains the fixed global error prefixes with zero values.
There is no global request barrier: in-flight commands are counted when they
finish, and the successful `config|resetstat` call is recorded after reset.
Use `rate`/`increase` to handle counter resets.

The dashboard's **Request Health** row filters command panels by instance and
command. Execution failure ratio is `failed_calls / calls`; admission rejection
ratio is `rejected_calls / (calls + rejected_calls)`. Global error prefixes and
input errors use only the instance filter. `ERR` does not distinguish client
mistakes from service faults, so this model does not expose a service-fault
ratio. Existing QPS and latency panels retain the legacy dispatch boundary.

## Online latency diagnostics

The **Lavik Latency Breakdown** dashboard keeps always-on pressure signals
separate from conditional command diagnostics. The existing command histogram
and SLOWLOG retain their existing boundaries and configuration.

| Signal | Semantics |
|---|---|
| `lavik_request_queue_length` | Complete parsed commands still in a connection's ready batch; excludes time queued inside MULTI. |
| `lavik_response_writes_inflight` | Ordinary Redis reply writes awaiting completion; a pipeline batch counts as one write. Excludes replication and metrics HTTP. A value that stays above zero while traffic is low points to clients that do not read their replies. |
| `lavik_wait_events_total{resource}` / `lavik_waiters{resource}` | Actual suspensions and current waiters for `key_lock`, `store_lock`, `read_buffer`, `write_buffer`, and `durability`. Counts include storage maintenance; they are not per-command counts. Fast acquisitions read no clock and add no event. |
| `lavik_latency_diagnostics_stage_seconds{command_family,stage}` | Histogram of stages actually observed in selected commands whose server-total duration reaches the threshold. Missing stages do not contribute synthetic zero samples. |
| `lavik_latency_diagnostics_samples_total{result}` | `eligible`, `selected`, `pool_dropped`, `filtered`, `retained`, `overwritten`, `cancelled`, and `log_dropped`. `eligible` counts complete parsed commands seen while enabled, before session/arity validation. LATENCY and diagnostic CONFIG controls are excluded to avoid observing the diagnostic reader itself; unsupported session handoffs are cancelled. These counters are cumulative and have different meanings, not disjoint command outcomes. |

Recent records retain the canonical command/subcommand identity. Histograms use
12 fixed families (`get`, `set`, `read`, `write`, `multi_key`, `transaction`,
`script`, `blocking`, `replication`, `pubsub`, `admin`, `other`) and emit only
observed family/stage combinations. Keys, child arguments and trace IDs never
become metric labels.

Resource coverage is TxShard key-set acquisitions, the storage-state mutex,
read/write buffer awaiters, and storage durability-progress waits. Transaction
coordination has additional admission/ordering queues; existing storage and
transaction diagnostics remain useful alongside these signals. Queue and waiter
snapshots are instantaneous and short spikes may fall between scrapes.

Collection is disabled after every restart and needs no trace-specific binary.
Use one `CONFIG SET` per setting:

```text
CONFIG SET latency-diagnostics-duration-seconds 120
CONFIG SET latency-diagnostics-sample-every 64
CONFIG SET latency-diagnostics-slow-threshold-us 10000
CONFIG SET latency-diagnostics-enabled yes
CONFIG GET latency-diagnostics-*
LATENCY TRACE GET 20
LATENCY TRACE SHOW 65536
CONFIG SET latency-diagnostics-enabled no
LATENCY TRACE RESET
```

`latency-diagnostics-duration-seconds` defaults to 300 (range 1–3600).
`latency-diagnostics-sample-every` defaults to 64 (range 1–1000000), meaning
independent pseudorandom selection probability 1/N, not Hz. Set N=1 to select
all eligible commands. `latency-diagnostics-slow-threshold-us` defaults to
10000 (range 0–3600000000); zero retains every completed selected command.
`latency-diagnostics-enabled` accepts yes/no. Enabling again restarts the time
window using the current duration; editing duration alone does not extend an
active window. Sampling and threshold changes apply to newly selected commands.
`latency-diagnostics-log-enabled` defaults to `yes` and accepts `yes/no`.
Set it to `no` to stop offering new records to the diagnostic log queue while
keeping sampling, histograms and recent history. Records already queued can
still drain. `lavik_latency_diagnostics_log_enabled` exposes this switch.
`latency-diagnostics-log-max-per-second` defaults to 20 (range 0–1000000),
shared by command records offered to the log queue on each data worker.
Zero removes the enqueue rate limit;
it does not remove the bounded queue or guarantee delivery. Changes take
immediate effect on new output attempts. Lowering a limit below the current
window's usage suppresses output until its next reset. The budget permits
bursts within each one-second window rather than spacing records evenly.
A consumer recovering from a stalled sink may drain queued records together;
this is not a strict per-second disk-write limit.
`lavik_latency_diagnostics_log_max_per_second` exposes the configured limit.
Settings are runtime-only and are not persisted by CONFIG REWRITE. They are
independent of SLOWLOG.

The deadline stops new selection automatically, including on an otherwise idle
server. In-flight samples finish with their captured configuration. Above-threshold
samples update the diagnostic histograms and recent history; below-threshold
samples update only filtering counters. The threshold reduces retention/output
cost, not the cost of measuring selected commands. Histograms describe the slow
sampled subset, **not the full request population**.

Each data worker has 256 trace contexts and retains its latest 128 slow traces.
There is no hidden per-second acquisition cap: pool exhaustion increments
`pool_dropped`, even at N=1. Connection cancellation releases its leases and
increments `cancelled`. History overwrites increment `overwritten`. GET defaults
to 10 records and accepts 0–1024; SHOW returns at most one record. These Lavik
extensions return arrays of JSON bulk strings; RESET clears only recent history,
not cumulative counters/histograms, and does not quiesce in-flight samples.
LATENCY controls are rejected when queued inside MULTI, like other global
diagnostic commands; EXEC then reports EXECABORT for the invalid transaction.
Trace IDs are process-local and must not be used as metric or Loki stream labels.

A `queued: true` record ends when the MULTI client's QUEUED reply is sent. Its
storage work belongs to the later EXEC trace. EXEC and Lua child storage work
contributes to the parent trace's phases. Child execution envelopes and outer
command, transaction, script, append and reply-building spans are not collected.
The record's `total_us` still measures readiness through socket write completion
and controls threshold filtering; it is not a separate stage histogram.

Stages are emitted only when the operation is observed. A write that reads its
predecessor can include both read and write phases; a metadata-only read has no
synthetic disk phase. These names are shared across command families:

| Stages | Measured operation |
| --- | --- |
| `request_queue`, `response_queue` | Parsed-command wait before dispatch; reply wait before the socket write starts |
| `route_to_owner`, `route_back` | Selected cross-worker queue/handoff intervals; same-worker and direct remote reads do not invent hops |
| `admission_wait` | Actual publisher, database or Lua VM admission waits |
| `key_lock`, `store_lock`, `lookup` | Key intent acquisition, store-state lock acquisition and index/metadata lookup |
| `read_flight_wait` | A request waiting for an existing worker-local physical read |
| `read_buffer`, `read_io`, `decode` | Physical read-buffer acquisition, submitted read through completion/resume, and value/page decoding |
| `value_process` | Logical value inspection/modification and record encoding/copying |
| `append_capacity`, `durability_wait` | Staging capacity/related flush waits and awaited durability fences |
| `tx_schedule`, `commit_queue_wait` | Multi-key intent scheduling and commit-capacity admission |
| `watch_check` | WATCH validation |
| `script_prepare` | Script preparation/cache lookup |
| `blocking_wait`, `wake_resume` | Blocking command sleep and wake-to-next-attempt admission |
| `replication_fence`, `replica_ack_wait` | WAIT watermark capture and actual polling sleeps for replica acknowledgements |
| `publish_fanout` | Foreground Pub/Sub subscriber fanout |
| `snapshot_prepare` | Awaited snapshot cut preparation; detached snapshot writing does not borrow a command trace |
| `socket_send` | Actual socket write calls |

The timeline starts with the command total from `total_us`, followed by retained
phase intervals at their measured offsets. Each row
also shows the stage's cumulative duration, observation count and omitted
interval count. Totals include every observation even when the eight-interval
detail limit is reached. Stages can overlap; gaps can contain work without a
phase timer, and durations are not exclusive CPU accounting. The record's
`total_us` is server elapsed time, not client RTT.

A read served by resident data has no `read_io`. GET key-lock timing exists only
when optimistic reading falls back to locking. `durability_wait` does not mean
every write waits for fsync. Detached flush, replication and pin cleanup are not
assigned to an already-completed command. A streamed reply can build data and
perform several socket writes; `socket_send` contains only the socket calls,
not time spent waiting for its producer. Selected commands sharing a pipeline
batch share its socket-write interval.

Concurrent pages and shards own separate physical sidecars. Each worker records
selected foreground intervals into its own segment; completion joins those
segments and freezes an immutable snapshot for history and log output. No
worker-wide current-command pointer survives a coroutine suspension. Selected
contexts allocate segment storage only for participating workers; retained
snapshots and the number of participating workers determine diagnostic memory.
Temporary page sidecars exist only within the bounded read window.

Repeated observations contribute their full summed duration to each command's
stage histogram. Detail retains up to eight exact `intervals`, plus
`observations`, `span_us`, and `intervals_dropped`; aggregate duration remains
complete when detail is truncated. Gaps between intervals are not measured time.
Parallel resource-time sums can exceed server-total wall time. Never add stage
p99s or overlapping parent/child durations to infer total latency.

Within a worker segment, sampled storage timings use TSC and the existing cached
counter frequency. A new worker segment anchors TSC to steady_clock; worker hops
use monotonic timestamps rather than subtracting raw counters from different
cores. This does not calibrate inter-core TSC offsets. Timing is diagnostic,
including host scheduling/preemption, not a CPU-time measurement.

A background consumer writes `command_latency_trace` JSON messages to a dedicated
`<log-dir>/latency-diagnostics.log` rotating JSONL sink, without keys, values,
client addresses or arguments.
Per-worker SPSC queues hold 64 copies; output has its own configurable rate
limit, initially 20 records per second per worker. A full queue or output budget
increments `log_dropped`
without suppressing history or histogram updates. Workers never call the
diagnostic log sink. Its sink instance and file are independent of normal worker logging;
rotation reuses the configured file-size and file-count limits. Diagnostic
output stays in this file even when ordinary logging targets stderr. The consumer
waits for accepted records without periodic idle wakeups, then batches output
for 20 ms and flushes its userspace buffer without fsync. Shutdown can discard
queued output; recent history and counters are process memory, not durable storage.

The optional [monitoring log profile](../../deploy/monitoring/README.md#online-latency-diagnostics)
collects these messages with Alloy into Loki. **Lavik Slow Command Traces** shows
expandable JSON records and filters by command/trace ID. Its single timeline
shows the command total first, followed by measured phase intervals. Enter an
exact trace ID to pin a command. Stage labels include full cumulative duration,
execution count and omitted interval count even when only eight intervals are
retained. Stages can overlap and gaps can contain uninstrumented work; phase
durations are not additive. Zero-microsecond JSON durations can be invisible.
The view queries existing logs and adds no server instrumentation or log volume.
Ordinary metrics deployment continues to require only Prometheus/Grafana.

## Cluster control metrics

Meta-managed Data nodes export process-level control health without node,
group, assignment, directive, or operation identifiers as labels:

- `lavik_cluster_control_connected`: 1 while the final runtime worker (the Meta
  control worker) owns an accepted Meta session, otherwise 0.
- `lavik_cluster_control_reconnects_total`: reconnect rounds after the first
  attempt.
- `lavik_cluster_control_protocol_errors_total`: sessions closed for invalid
  framing or protocol state.
- `lavik_cluster_control_full_states_applied_total`: complete desired-state
  projections installed atomically, including lease-policy-only updates
  installed through the control worker's fast path.
- `lavik_cluster_control_lease_decisions_total{decision="granted|denied"}`:
  finite-authority outcomes returned by Meta.
- `lavik_cluster_control_lease_expirations_total`: locally detected lease
  expirations that fenced authority.
- `lavik_cluster_control_directive_results_total{result="success|failure"}`:
  terminal Data-side directive execution outcomes.

Alert on a Meta-managed node remaining disconnected, repeated protocol errors,
or lease expirations. A reconnect count alone is diagnostic: leader changes and
process restarts legitimately increment it.

## Storage metrics

`INFO STATS` reports `tx_backlog_bytes_total`, the total occupied record bytes
in sealed Tx blocks across workers, and `tx_backlog_bytes_max`, the largest
single-worker amount. These are diagnostic gauges, not admission thresholds.
A high value with no retired-block progress can indicate an outstanding transaction or a pinned
source block. The active Tx append block and extent blocks are excluded from
both values; all allocated blocks still consume device capacity. Neither value
measures block count, allocated device bytes, or retained metadata heap.

### Transaction and durability diagnostics

INFO and Prometheus share `StorageEngine::CollectDiagnostics()`. The following
names have the prefix `lavik_storage_`. A ready process exports 23 process-wide
series and one queue peak per worker, including zero values. Idle pending gauges
return to zero. Counters and queue peaks retain their history. Before startup readiness, only `lavik_server_ready`
is emitted. After a latched runtime storage failure withdraws readiness on a
standalone server, `durability_failed=1` remains exported without visiting failed
workers. A Meta-managed node exits with status 1 instead.

| Metric suffix | Type | INFO STATS field / interpretation |
|---|---|---|
| `tx_backlog_bytes` | gauge, bytes | `tx_backlog_bytes_total`: sum of sealed unreclaimed Tx record bytes |
| `tx_backlog_max_bytes` | gauge, bytes | `tx_backlog_bytes_max`: largest worker's amount |
| `tx_cleaner_rounds_total` | counter | `tx_cleaner_rounds`: rounds started, including failed attempts |
| `tx_cleaner_failures_total` | counter | `tx_cleaner_failures` |
| `tx_cleaner_retired_blocks_total` | counter | `tx_cleaner_retired_blocks` |
| `tx_cleaner_running` | gauge, 0/1 | `tx_cleaner_running` |
| `tx_cleaner_cooldown_seconds` | gauge, seconds | `tx_cleaner_cooldown_ms` divided by 1000; zero disables online cleaning |
| `tx_commit_batches_total` | counter | `tx_commit_batches`: batches dequeued for processing |
| `tx_commit_batch_transactions_total` | counter | `tx_commit_batch_transactions`: transactions in those batches. The collection changes that a transaction commits one by one are not counted |
| `tx_commit_input_fences_total` | counter | `tx_commit_input_fences`: fences before merging |
| `tx_commit_merged_fences_total` | counter | `tx_commit_merged_fences`: fences after merging |
| `tx_commit_backpressure_waits_total` | counter | `tx_commit_backpressure_waits`: enqueues encountering their worker's watermark, not wait duration |
| `tx_commit_retries_total` | counter | `tx_commit_retries`: additional commit attempts after foreground capacity exhaustion |
| `tx_commit_queue_depth` | gauge | `tx_commit_queue_depth`: sum of sampled worker queue depths, excluding dequeued in-flight batches |
| `tx_commit_queue_peak` | gauge | `tx_commit_queue_peak_worker_<id>`: largest depth on that worker since engine startup (Prometheus label `worker`) |
| `tx_commit_queue_high_watermark` | gauge | `tx_commit_queue_high_watermark`: per-worker receipt threshold |
| `dirty_staging_bytes` | gauge, bytes | `storage_dirty_staging_bytes`: committed staging bytes not yet durable |
| `oldest_unflushed_seconds` | gauge, seconds | `storage_oldest_unflushed_ms` divided by 1000: age of the oldest of these bytes over all workers, zero if there are none |
| `flushes_pending` | gauge | `storage_flushes_pending`: active per-worker flush runners, not queued blocks or I/Os |
| `tx_commits_pending` | gauge | `storage_tx_commits_pending`: unfinished commit chains, including dequeued in-flight work |
| `oldest_device_write_ms` | gauge, milliseconds | `storage_oldest_device_write_ms`: age of the oldest data-file write or sync that has not completed, 0 if none; a hung device makes it grow without an error |
| `durability_failed` | gauge, 0/1 | `storage_durability_failed`: terminal durability failure, latched until engine restart |
| `durability_pending` | gauge, 0/1 | `storage_durability_pending`: dirty bytes, flush runners, or commits remain |
| `expiration_pause_count` | gauge | `storage_expiration_pause_count`: current nested pause depth, not cumulative events |

`oldest_unflushed_seconds` shows how much a crash of the server or the machine
can lose right now: acknowledged writes up to this age. It stays near the sum of
`--flush-max-ms` and the time of one flush while the device keeps up, and grows
when it does not. Alert on it when the loss window matters. A transaction is
only safe after its commit record, which is a second flush, so its age can be
the sum of two such times; `tx_commits_pending` counts the ones in between.

A quiescent `durability_pending=0` certifies successful completion only when
`durability_failed=0` too. Retrying capacity exhaustion remains pending without
setting failure; terminal failure remains visible after receipts are released.
Shutdown stops retries, and abandoned commits make shutdown fail rather than
publish a clean certificate. None of these metrics strengthens ordinary command
replies into synchronous durability promises.

Commit batch and fence counters advance before durability succeeds. Queue depth
can fall while `tx_commits_pending` remains positive. Compare each worker's peak to
the per-worker watermark to see whether that queue reached backpressure.
Workers can peak at different times. Storage counters and peaks reset when the engine restarts.
`CONFIG RESETSTAT` resets command statistics but preserves these storage values.

Scrapes collect snapshots on demand. Existing atomic getters supply cleaner and
commit diagnostics; the durability collector visits each data worker and scans
its staging slots without taking the store mutex, yielding after each batch of
256 slots. Each batch reads slots without suspension and the traversal stops at
the initial slot count; concurrent growth is included in a later observation.
Startup durability checks retain their uninterrupted owner-local scan.
Pending flush/commit counts are sampled before and after that traversal, taking
the larger value. This is a conservative observation, not an atomic cross-worker
durability barrier under concurrent writes. Compare INFO and Prometheus exactly
only when the observed state is quiescent.

Full scrapes read dirty staging and replication diagnostics in the same visit
to each data worker. INFO reads only the requested diagnostics, without
allocating replication snapshots. Command and completed I/O statistics also
share one callback per worker. Collection cost remains proportional to data
workers and staging slots. There is no new command-path instrumentation,
collection thread or periodic INFO polling. Existing memory diagnostics and
filesystem capacity queries still contribute to scrape cost. Multiple collectors
each pay that cost; use `scrape_duration_seconds` to inspect collection time and
compare command latency at the same offered load when tuning scrape frequency.

The Data exporter shares literal HELP/TYPE text and precomputed command,
histogram-bound and worker labels across scrapes. Each response owns its changing
numbers and any snapshot-dependent device label text. HTTP sends bounded groups
of borrowed and owned pieces without assembling another contiguous body; all
pieces remain alive through send completion. Every scrape still sends a complete
Prometheus response. This reduces text assembly work, not network payload size.

The **Storage / Transactions** dashboard row aligns backlog, cleaner activity,
commit work/queues, dirty bytes, I/O progress and pending state with command p99.
Counter panels use `rate`; backlog is a gauge and uses its original value or
`deriv` for growth. Missing samples stay missing. For example:

```promql
rate(lavik_storage_tx_cleaner_retired_blocks_total[5m])
deriv(lavik_storage_tx_backlog_bytes[10m])
rate(lavik_storage_tx_commit_backpressure_waits_total[5m])
```

Completed storage writes and `fdatasync` calls are process-wide progress proxies;
other writes can mask a stalled transaction. Neither proves a particular commit
durable. See the [storage alert runbook](alerts.md#storage-durability) for the
conservative warning policy, its coverage limits and upgrade ordering.

### Defrag and capacity

The active defrag tuning values are exported alongside the work gauges so
latency graphs can be correlated with runtime A/B changes:

- `lavik_storage_defrag_max_active_per_device`
- `lavik_storage_defrag_block_sleep_seconds`
- `lavik_storage_defrag_record_sleep_seconds`
- `lavik_storage_defrag_paused`

They can be changed without restarting Lavik:

```text
DEFRAG PAUSE
DEFRAG RESUME
DEFRAG MAX-ACTIVE 1
DEFRAG BLOCK-SLEEP-MS 100
DEFRAG RECORD-SLEEP-US 10
DEFRAG STATUS
```

Reducing concurrency does not cancel relocations already in flight. A block
sleep change applies after the current block; record sleep is loaded at every
record checkpoint. Zero disables either sleep. `PAUSE` prevents new relocation
jobs from starting but lets an already active job finish; queued candidates are
woken by `RESUME`. Pausing defrag indefinitely can eventually prevent writes
from reclaiming space on a nearly full device.

Defrag normally compacts blocks that are at most half live. When a write would
otherwise fail for lack of space, the limit rises in steps up to 87.5% live
before the write is refused, and returns to 50% when space is available again.
`INFO stats` shows it as `defrag_live_limit_permille`. A value above 500 means
that the device is nearly full and that each reclaimed block costs more
relocation I/O. Blocks that hold keys longer than 2,048 bytes always keep the 50%
limit. `DEL` and `UNLINK` can also use part of the protected reserve,
so they keep working after other writes are refused.

- `lavik_storage_defrag_runs_total{result}`: completed defrag attempts,
  classified as `success`, `resource_exhausted`, or `error`.
- `lavik_storage_defrag_active`: defrag jobs currently running.
- `lavik_storage_defrag_pending`: workers waiting to start a defrag job.
- `lavik_storage_capacity_bytes{device,path}`: usable data capacity.
- `lavik_storage_available_bytes{device,path}`: space available to normal
  writes after preserving the protected reserve. This is eight blocks of 8 MiB,
  1/128 of the device, or two blocks for each worker of the device but at most a
  quarter of it, whichever is the most. This is the capacity metric to alert on
  when Lavik is close to rejecting writes.
- `lavik_storage_quarantined_blocks{device,path}`: free 8 MiB blocks that stay
  unused until a restart because a read of them failed, at most 1% of the
  device. Any value above zero is a reason to check the device. `INFO STATS`
  reports the sum of all devices as `storage_quarantined_blocks`.
- `lavik_filesystem_available_bytes{device,path}`: free space reported by
  the filesystem containing a regular data file. It is omitted for raw block
  devices. A preallocated data file can leave this value unchanged while
  `lavik_storage_available_bytes` falls.

Defrag activity can be compared with command latency using:

```promql
sum by (result) (rate(lavik_storage_defrag_runs_total[5m]))
```

## Memory metrics

- `lavik_memory_current_bytes`: cached explicitly retained bytes used for
  limit enforcement.
- `lavik_memory_used_bytes`: explicitly retained bytes. This is not total
  process heap usage; compare RSS and mimalloc diagnostics for that view.
  Includes primary-index objects and directories, fixed read/write,
  maintenance, device-metadata and export workspaces, live overflow and heap
  read outputs, and retained entries, tables, and other tracked owners.
  Charges cover owned capacity on both io_uring and SPDK, excluding allocator
  overhead and SPDK's full hugepage reservation. Workspace reuse and registration
  do not add another charge.
- `lavik_memory_rss_bytes`: resident process memory, refreshed when metrics
  or `INFO memory` is requested.
- `lavik_memory_committed_bytes`: pages committed by mimalloc; diagnostic
  only and valid without per-allocation mimalloc statistics.
- `lavik_memory_reserved_bytes`: virtual address space reserved by mimalloc;
  diagnostic only.
- `lavik_memory_max_bytes`: configured process memory limit.
- `lavik_client_request_buffer_limit_bytes`: effective client request-buffer
  limit after resolving percentages and the nonzero 128 KiB floor.
- `lavik_client_buffered_request_bytes`: wire bytes currently retained by
  ordinary parsers, ready command batches, and queued transactions, plus
  prepaid destination bytes for incomplete direct bulk reads.
- `lavik_fullsync_reserved_memory_bytes`: reusable retained-memory headroom
  promised to active full-sync coverage maps.
- `lavik_memory_admission_pending_bytes`: short-lived worker-local permits
  held while retained page, bucket, replication-owner, or replica-staging
  ownership is constructed.
- `lavik_memory_rejected_commands_total`: commands rejected by the limit.
- `lavik_worker_retained_memory_bytes{worker}`: retained bytes charged to
  one worker's admission share, including its deterministic share of retained
  allocations created outside a bound worker.
- `lavik_worker_memory_admission_pending_bytes{worker}`: that worker's
  short-lived allocation permits.
- `lavik_worker_fullsync_reserved_memory_bytes{worker}`: that worker's
  reusable full-sync coverage reservation.
- `lavik_worker_client_buffered_request_bytes{worker}`: request bytes charged
  to that worker's independent client-buffer quota.
- `lavik_worker_memory_limit_bytes{worker}`: the worker's full share during
  storage recovery and its 90% growth limit after the transition.

The provisioned Grafana **Retained Admission Utilization** gauge approximates
the process-wide admission decision as:

```promql
100 * (
  lavik_memory_current_bytes
  + lavik_fullsync_reserved_memory_bytes
  + lavik_memory_admission_pending_bytes
) / (0.9 * lavik_memory_max_bytes)
```

Admission is enforced per worker, so a single worker can still reject growth
before this process-wide aggregate reaches 100%. Oversized publisher surplus,
ordinary client buffers, untracked temporary heap usage, and RSS are absent
from this retained-admission gauge. Live overflow storage read buffers are
tracked; their charge disappears when the owner processes the lease return.

The provisioned Grafana dashboard keeps the per-worker retained-admission bars
in a collapsed **Worker Memory** row. Expanding it shows
`100 * (retained + pending + full-sync reserved) / worker limit` for every
selected instance and worker without adding any command-path accounting.

The same values are available through Redis `INFO memory`, including
`used_memory`, `used_memory_rss`, `maxmemory`, and
`oom_rejected_commands`.

Worker 0 sums the cache-line-separated worker retained counters every 100 ms.
Release builds use mimalloc's official global C++ override without Lavik
hooks. Explicit retained allocators query `mi_usable_size` only on their much
rarer allocation/free paths. The hot command path reads its own shard and adds
a conservative retained-size estimate, so it performs no allocator aggregation
or `/proc` I/O. RSS is diagnostic only and is sampled by the explicit
metrics/INFO request.

## Replication and Function catalog

`INFO replication` exposes `lavik_replication_group_id`, the current boot
and replica-incarnation IDs, the local/upstream history, and
`lavik_function_catalog_generation` plus its CRC64. Group ID is the stable
peer/reparent lineage; boot, incarnation, and history are process-scoped.
After a restart, expect a new history and whole-group full sync rather than a
continuation from the old in-memory cursor.

The catalog generation is node-local and must only be compared with that
node's promotion base. Generation zero denotes a fresh set's implicit empty
catalog; the first successful catalog commit makes it nonzero. It is useful for
detecting a successful local Function commit or an unexpected catalog change,
but equal or different generations on two nodes say nothing about replicated
equivalence. The CRC64 identifies the local dump content for diagnosis.

Backlog and full-sync metrics are worker-labelled:

- `lavik_replication_backlog_bytes` and
  `lavik_replication_backlog_capacity_bytes` show the current hard reconnect
  window allocation and quota.
- `lavik_replication_backlog_floor_lsn` and
  `lavik_replication_backlog_tail_lsn` show retained event coverage. A
  consumer below the floor must full-sync.
- `lavik_replication_backlog_pinned_cursors` counts current ACK coverage
  claims. At the hard cap, the default policy waits for cursor progress;
  `replication-backlog-backpressure no` instead revokes lagging claims and
  evicts complete old events without allowing the backlog to grow.
- `lavik_replication_backlog_backpressured` identifies workers currently
  waiting for cursor progress, and
  `lavik_replication_backlog_backpressure_waits_total` counts capacity
  conflicts that entered that state.
- `lavik_replication_backlog_coverage_revocations_total` counts those
  revocations.
- `lavik_replication_publish_queue_bytes` and its capacity expose source
  publication staging. The corresponding `lavik_fullsync_*` gauges expose
  active full-sync sessions, their command queues, admission, and waits.
- `lavik_replication_control_connections` and
  `lavik_replication_flow_connections` distinguish native control sockets
  from per-flow data sockets.

Alert on sustained backlog backpressure together with a publisher queue near
capacity. When backpressure is disabled, alert instead on sustained coverage
revocations together with replicas repeatedly leaving `online`. Also alert on
a full-sync queue remaining near capacity or a node remaining `LOADING` after
a full-sync failure. A valid catalog root does not clear that last condition:
full-sync population activation and catalog readiness must complete together.

## Update model

Each worker owns a cache-line-aligned metrics shard and updates plain integers
only in that shard. Scraping submits a short snapshot operation to each worker
and merges the returned copies. Command execution therefore does not contend
on shared QPS or histogram atomics. HTTP response buffers are retained in a
bounded per-worker pool and reused by later scrapes.

INFO collects only the detail needed by its requested section. `clients` and
`persistence` omit command statistics; `stats` receives the legacy dispatch call
total. `commandstats` collects per-command calls, failures, rejections and time;
`errorstats` collects global error prefixes. Default/all INFO includes both.
No INFO section copies latency histograms.

Prometheus snapshots carry only observed command rows and nonzero global error
prefixes. RESETSTAT clears these observations. The renderer emits all four fields
for each observed command and supplies the small fixed global error vocabulary
at zero where absent. Metric names, labels and help text use shared immutable
storage; only changing values are formatted into response-owned storage.
All collections run on serving workers; include polling frequency and worker
count when measuring application tail latency.
