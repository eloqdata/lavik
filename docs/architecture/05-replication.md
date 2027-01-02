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

# Replication

## Responsibility and boundary

The replication subsystem owns node role, upstream and downstream session
lifetime, native Lavik synchronization, Redis PSYNC consumption, and
trusted replay. `ReplicationManager` owns exactly one deep `ReplicationGroup`;
its administrative boundary is directives, peer sockets, and coherent
observation. Multiple Redis Cluster source connections are participants
in that one group, not independent replication groups. The Redis command layer
captures committed logical effects; and the storage engine owns the source
backlog, full-sync capture state, target rebuild state, and durable state.
In cluster mode that deep group also owns one boot-scoped population identity
and readiness proof. Its callable cluster adapter binds the proof to the native
reset, transfer, cut, promotion, activation, follow-owner, and abort paths. The
Data-side node controller is the only caller for Meta-delivered rebuild and
failover desired state, source authorization, revocation, and finite expiration
authority; transport code cannot bypass the replication adapter.

Native transport and Meta lifecycle live in `replication.cpp`; Redis handshake,
RDB consumption, ordered replay, and Cluster source coordination live in
`redis_replication.cpp`. Both use the same group owner and private declarations
in `replication_internal.h`, preserving worker affinity, cancellation, and role
transitions across the two transports.

Replication moves deterministic logical commands, snapshot records, and the
process-global Redis Function catalog, not physical block addresses or record
offsets. The logical stream distinguishes durable keyspace mutations,
Function-catalog mutations, cross-flow transactions and control barriers from
runtime-only effects such as `PUBLISH`. Bycorf owns sockets, TLS, worker scheduling, and cross-core
submissions below this boundary. Normal storage and transaction paths remain
authoritative for mutation ordering and durability. Replication-origin
commands re-enter those paths with client role checks bypassed and publication
disabled.

FLUSH publishes one control barrier to every source flow, carrying the selected
DB epoch or the complete 16-DB epoch vector. The command reserves publisher
capacity and holds the common cross-flow publication order across its DB cut.
Barrier identity, target-epoch validation and each worker's history-bound
payload are prepared before the first irreversible epoch write. Publication
consumes those values after durable detach; the receiver applies the clear
only when all flows rendezvous at the same history-local barrier. Epoch changes
also invalidate any active FULL capture, which restarts from the new epochs.

As with ordinary asynchronous writes, local FLUSH success does not wait for
replica ACKs or backlog memory reclamation. A failed enqueue invalidates the
existing history; normal session cancellation aborts incomplete barriers and
the replacement history requires
FULL. No FLUSH-specific process fence is added, and a prepared old-history
event cannot enter a new history. A control-plane rebuild explicitly bound to
the discarded history still needs its corresponding task update. SYNC changes
local reclamation waiting only; it does not strengthen replication durability
or provide an atomic clear across Groups.

The source backlog is deliberately not durable. It is process-local memory
used for connected downstreams and bounded reconnects. Target records,
Function catalog, full-sync invalidation, population eligibility, and
promotion base are durable. A completed graceful shutdown also certifies its
final source-domain frontier. Startup consumes that certificate durably before
mutation and may reconstruct a fenced Candidate for any former Group role.
Without that proof, automatic eligibility requires whole-group full sync.
Every boot creates a new boot ID, history ID, and replica incarnation; neither
native continuation nor Redis replid/offset state resumes across restart.

In Meta-managed mode the source history belongs to the population lifecycle,
including intervals before the first replica connects or after all replicas
disconnect. Protocol probes and idle-consumer cleanup cannot change that
identity; explicit role or population transitions drain and retire it. Its
in-memory backlog remains bounded by the configured retention budget.

## Population recovery

Completed Bootstrap and replica FULL populations commit their Group/member
assignment, manifest revision/digest, partition epoch and local population scope
through Storage's system-state writer. These records establish where readable
local data belongs; they do not certify replication progress.

Graceful shutdown drains accepted commands and target apply before capturing
source history and the complete per-flow frontier. Storage publishes the Clean
Shutdown Proof only after all workers have flushed ordinary and transactional
records and all transaction decisions have drained. The certificate is
independent of the optional index checkpoint. Startup validates the selected
catalog and population, durably consumes the certificate, then rebinds the
recovered population to the new reporter boot while preserving historical
source provenance. A later crash cannot reuse the consumed certificate.

Recovered candidates advertise no serving readiness until an authorized
promotion preparation creates a new durable base and history. An authority-only
term fence preserves their unchanged population scope. Bootstrap assignment,
election ordering, committed Cutover and finite lease activation remain Meta's
responsibility. Compatible downstreams may adopt the promoted node's direct
parent bridge; missing parent or child coverage requires FULL replacement.

Readable recovered populations without a clean certificate report operator
recovery availability without a source cursor. A committed operator-recovery
action can establish a fresh base over that population with `loss=unknown`;
its new base cursor never enters automatic historical-domain ranking. Missing
scope, corruption and incomplete destructive FULL are not recoverable through
this action.

## Runtime ownership

Worker zero owns mutable role, upstream configuration, target sessions,
population proofs, source authorizations, and failure state. Control actions
and fresh queries from other workers enter through Bycorf submissions and
resume on their caller's worker. The node controller runs on the final control
worker and awaits these owner-side actions at transition boundaries.
Per-worker immutable upstream caches serve legacy MOVED replies without an
owner hop; role and serving-generation admission remain atomic and independent
of that cache.

Ordinary heartbeats read an immutable owner-published snapshot containing
identity, population proof, source-pause evidence, and failover progress. State
changes publish a complete replacement before suspending or signaling their
completion; proof withdrawal and terminal failure retire positive evidence at
that boundary. The control worker retains one snapshot and its corresponding
frontier, samples flow progress with bounded atomic reads, and rechecks the
snapshot version after a suspending readiness transition. Heartbeat production
therefore does not wait for a busy data worker to execute a query.

Data flows remain on their assigned workers and publish progress through their
existing session/frontier boundaries. A malformed or failed flow awaits
owner-side exact-session invalidation before completing teardown; a retired
flow cannot invalidate its replacement. The downstream registry retains its
coroutine-aware cross-worker gate because source flow workers also access it;
it does not block an operating-system worker thread.

Each native target session owns one FULL lifecycle shared by its control
connection and every source flow. Control admits a known FULL before its
successful response can authorize destructive target replacement; a late
coverage miss in steady following returns `FULL` without starting source
capture. The target's mode barrier requests fresh
control admission before either peer starts FULL. The current source admits one
Meta-managed native FULL target session per Group, shared by automatic
FollowOwner and explicit population rebuilds. Other targets
receive a source-scoped `LVFULLBUSY` response before withdrawing trusted
population evidence or starting capture. They retain their exact desired
relationship and retry with a cancellable exponential delay capped at one
second. Explicit rebuilds retain the exact directive and completion handle
while waiting; they do not consume the finite lease-suspension retry budget. CONTINUE, direct-parent partial recovery and established ONLINE
sessions do not consume a slot. The lifecycle completes only after
all flows acknowledge the target's complete cut and promotion; an ONLINE
session no longer owns FULL work. On cancellation, control retirement and FULL
drain are distinct: the exact session remains active until its control setup
and all source flows, capture queues and ACK readers have exited. The
`lavik_full_sync_sessions` field in `INFO replication` includes this retired
but undrained work. Replaying the same desired state or reconnecting to a new
Meta Leader does not reset this source-owned accounting; authority or history
replacement still cancels and drains exports through the existing fences.

This quota limits load rather than protecting the last Candidate. The only
remaining Candidate may enter FULL, and repeated failures can exhaust the
candidate set. It introduces no durable Meta queue, storage-backend interface,
or limits on Redis PSYNC or slot migration. `LVFULLBUSY` is a scoped control
error; the target retries admission before withdrawing its proof or beginning
destructive replacement.

## Roles and lifecycle

### Non-Meta Single mode

The externally reported roles are `master`, `connecting`, `syncing`, and
`online`. A connecting replica without a complete dataset and every syncing
replica are LOADING: ordinary commands cannot observe a partial rebuild. A
disconnected Redis follower with a valid dataset retains read-only access. A configured replica does not perform
authoritative active expiration; it applies the source's absolute deadlines
and replicated deletion effects instead. Its clients do not see an expired
value, but the source's [commands still do](#expired-keys-during-replay).

Only an unfenced master can accept ordinary native LVPSYNC/LVFLOW.
An online follower rejects those source handshakes because cascading is not
implemented. A node detached during an incomplete full sync may report
`role:master`, but its durable LOADING fence also prevents it from exporting
the invalidated or partial population.

`REPLICAOF host port` first authenticates, discovers standalone or Cluster
slot ownership, and completes the Redis PSYNC handshake on its consumer connection.
Failure leaves the current role, data, and subscription unchanged. A successful
handshake is followed by joining any automatic session teardown, closing the
reconfiguration gate, and changing the role epoch. The gate prevents a new
coordinator attempt throughout cancellation and promotion; the epoch rejects
continuations from the old attempt. It cancels the old upstream while database
admission is still open, and waits for
any apply that already crossed the replica FIFO boundary. When leaving the
master role, it also retires source sessions before trying to close command
database gates: an in-progress full sync may itself hold those gates while it
waits for a catalog acknowledgement. The old source log remains enabled until
admitted commands have drained, so their reserved events can still publish;
only then is that history disabled. The transition replaces the desired
upstream, disables local expiration authority, and starts consumption
asynchronously.
Standard `REPLICAOF`, every startup spelling, and `ADDREPLICAOF` use Redis or
Redis Cluster's replication protocol, with no product identity probe or native
fallback. The prepared connection is retained across
the role transition and consumed directly; reconnect uses normal AUTH/PSYNC
with the saved replid/offset. A failed runtime handshake leaves the old
subscription intact. Preparation has a ten-second deadline; a Redis background
save that delays FULLRESYNC beyond it can require a runtime retry. Startup
handshake failures retry while keeping the node
fenced and recovered data intact. The Redis-protocol follower requests a
length-delimited RDB and does not advertise EOF capability. Lavik's Redis PSYNC
export requires EOF capability, so `REPLICAOF` pointed at another Lavik node
fails this handshake. `LAVIK.REPLICAOF host port` instead selects the native
`LVPSYNC`/`LVFLOW` coordinator for a non-Meta source. It authenticates and probes
the Lavik endpoint before changing roles, so an unreachable, non-Lavik, or
already-replicating source leaves the current role and data intact. After
admission it uses the native full/continue and reconnect paths. A native replica
rejects downstream attachment; cascading is not supported. Meta native
relationships continue to use Follow Owner instead.

The retained non-Meta `REPLICAOF NO ONE` implementation uses the role-transition path
and the same private prepare/activate kernel used by Meta-managed promotion.
The group first enters `syncing`, prevents upstream reconnect, and cancels the
transport while database admission remains open. Native commands already
popped for apply, complete registered transactions that entered apply, and a
Redis command already admitted from its serial stream finish and publish their
cursors or offset. Complete
read-ahead frames that never entered apply remain unacknowledged, are discarded,
and stay at or after the frozen frontier. The group then closes and drains
command database admission, takes the Function guard, quiesces expiration,
validates the durable population, captures the parent history and next-event
vector, crosses the storage durability barrier, and commits a `PromotionBase`
containing the population and catalog tokens. This gate-before-Function-guard
order matches FUNCTION/FCALL locking. Only then does it create a child history,
prepare a fresh source backlog, then immediately activate: restore expiration
authority and open writes. The two internal steps are consecutive inside the
one synchronous Redis command; this legacy local transition conveys no Meta
authority and is outside the supported HA contract.
Source retirement first joins old downstream flow teardown/history resets and
the idle-history monitor through their final log-disable steps, so that teardown
cannot disable newly enabled child logs. A
catalog change while preparation holds its token aborts the transition.

A failed durability or source-backlog step keeps the node `syncing` and retains
the frozen parent proof for a complete `REPLICAOF NO ONE` retry. Configuring a
new upstream abandons that pending promotion and retires any partially prepared
source history before the replacement full sync starts. No failure path opens
the master write gate directly.

Native cascading is not supported, so a candidate has no ordinary downstream
session during promotion. Meta-managed replicas can adopt the promoted Owner's
direct child through authenticated parent replay and `HistorySwitch`. External
`REPLICAOF` cannot establish Lavik native relationships; standalone
`LAVIK.REPLICAOF` can. Issuing `REPLICAOF NO ONE` while a
full sync is incomplete does not resurrect the invalidated population; the
node remains fenced rather than exposing the pre-sync state.

Redis-compatible `ROLE`, `INFO replication`, `CONFIG REWRITE`, client eviction,
and `replica-priority` remain available. External Sentinel control of Lavik HA
is not a supported deployment: native attachment requires Meta Follow Owner.

Process shutdown has a stronger one-way barrier. Before draining accepted
client writes, a thread-safe request bit prevents reconnect and closes outbound
target plus inbound native/Redis source sockets. Closing source flows releases
retained backlog cursors, so a slow downstream cannot leave an admitted
publisher waiting on its ACK while shutdown waits on that publisher. Worker
zero owns session cancellation and then joins native and Redis target apply,
aborts incomplete replacement roots, joins source exports and control
handshakes, and disables source history. Storage may start its final
freeze/checkpoint only after that barrier
returns successfully. Main accesses only transport cancellation sets, never
the worker-owned session registry or partially initialized session proofs.
Target sockets join both their session set and the process shutdown set before
connect/TLS; late registration after shutdown is rejected. Transport sets retain
descriptor-lifetime mutexes for concurrent registration, close, and shutdown;
normal command admission, progress publication, and heartbeat queries do not
acquire them.

### Meta-managed lifecycle

Configured `meta-seed` and `node-id` select the fail-closed population mode for a process that may own at
most one replication group. The manager starts in `connecting`, ordinary reads
and writes return LOADING, and storage starts without expiration authority.
Meta management rejects startup `replicaof`, `redis-replicaof`, and `load-rdb`;
runtime `REPLICAOF`/`SLAVEOF` (including `NO ONE`) and `ADDREPLICAOF` are also
rejected, as are unauthenticated native and Redis replication exports. These
restrictions prevent standalone role control or imported data from being
mistaken for an authorized cluster population.

Worker 0 derives the boot-local serving generation from the existing Ready
proof, native data validity and population incarnation. Both managed client
modes retain that generation across a same-population incremental reconnect.
Cluster temporarily closes its open bit while disconnected and reopens it at
the same generation after CONTINUE; Managed Single permits complete-population
reads across that interval. Destructive FULL, proof invalidation or uncertain
apply advances the generation before draining DB operations, including when
Cluster admission was already closed by a disconnect. FULL cancellation cannot
restore an old proof.
Client read checks consume the published generation; no second population
registry, read lease or blocking cross-worker request lock is introduced.
`replica-serve-stale-data no` additionally requires an online replication link.
Replicas hide expired values by deadline without local deletion authority.
When the owner retires an expired key, it publishes a `DEL` at the removal's
partition sequence under the key lock. Incremental replay retires the replica
index entry even if the value is already invisible. Cluster preserves its
existing READONLY and loading rules. Both managed modes share Recovery,
Prepare, Activate and Follow Owner.

The configured stable data-node identity is also the
ReplicationManager's local node identity. Status, the boot-scoped
`ReplicationGroup`, and every native handshake therefore name the same node;
boot and history identities remain freshly generated process incarnations.
Standalone mode generates the local replication node identity at process
start instead.

`ReplicationManager` exposes a callable boundary to the Data-side node
controller: `cluster_population_status()` reports the local node/boot and the
boot-scoped state or ready/failure evidence plus the currently applied
parent-flow frontier, and `StartClusterRebuildDirective()` admits one authorized
source rebuild and returns its exact completion handle.
`StartEmptyPopulationInitialization()` is the source-less first-population
variant and reuses the same completion and proof ownership instead of exposing
a second runtime. NodeControl observes the handle later to distinguish wire
admission from `ReadyToken`, cancellation, or failure; exact replay shares the
same attempt.
FDS reconciliation retains an in-progress attempt only while a current rebuild
directive still names the same local assignment, term, manifest, and partition
replication epoch. Removing
that directive or changing the population identity closes serving, joins the
native session, aborts partial storage, and retires the proof before
`FullStateApplied`. Control-session loss performs the same barrier for a
destructive attempt; it retains a pre-admission request until the next FDS
revalidates it, and retains an already completed matching `ReadyToken`, so
a transient reconnect does not itself force a full rebuild.
An ordinary steady FollowOwner FULL has no rebuild directive. Its exact live
follow relationship, replica session, and rebuild context instead own the
attempt; a forward term-only authority fence preserves that copy while group,
assignment, immutable manifest, and partition replication epoch are unchanged.
Replacing the Owner or any of those population anchors still cancels and joins
the old ingress before another source can start.
`AuthorizeClusterRebuildSource()` plus its revocation method control exact
downstream export capabilities. `MetaControlClientService` receives and
normalizes the wire directive, but only `NodeControlInstaller` may call this
boundary after matching it to the installed projection and authority. The
capability ledger and finite-lease admission gate are separate. Installing an
Owner lease opens new `POPULATION` handshakes only until that lease's absolute
`CLOCK_BOOTTIME` deadline and only after request authority itself is installed.
The native handler checks both the exact current capability and `now < deadline`
under the same source mutex that publishes the session, so a late timer cannot
admit work after expiry.

Native source lease expiry closes new source admission. It retains current FDS
capabilities and every population session already published across the mutex
boundary, including a session that has not reached ONLINE; a later exact lease
renewal reopens the gate in O(1). A live FDS replacement clears and replays
capabilities while an unchanged, unexpired gate may remain open. The authenticated
FDS supplies the number of local `authorize-source` capabilities its directive
lane must replay.
That pending count and every installed capability reserve the current source
history; a source-valid handshake during the bounded replay gap is denied data
with `LVLEASESUSPENDED` and uses the target's finite retry path. Each newly
installed capability consumes one replay slot. An FDS with no such directive,
or a strong revoke, drops the reservation. When the replacement proves the
complete source/member/population scope unchanged, every already-published
matching population session survives, including a session between
`LVFULLRESYNC` admission and ONLINE. Control-session replacement instead closes
the gate, carries the outstanding replay count into the replacement session,
and may preserve only an exact already-ONLINE export while its identity is
revalidated. Fence, committed revocation, membership/population change,
readiness loss, or storage loss uses the stronger join-and-revoke barrier. This
lets ordinary lease and projection convergence avoid aborting destructive
population work without allowing a new source session to start
outside finite authority. It also lets a completed initialization operation
retire its one-shot directives without interrupting the continuous replication
session it established. Until a valid directive completes, a Meta-managed
process remains LOADING. `PING` and the management/diagnostic surfaces needed
to observe the process remain available, but recovered keyspace is not made
readable or writable merely because storage initialization succeeded.

Population readiness itself remains boot-local and is never projected by Meta.
A replacement FDS therefore treats its local `population_ready=false` value as
an omitted proof, not as a negative observation: within the same Data boot,
NodeControl carries an already verified positive proof only when the Group,
local and Owner assignments, Group term, manifest revision and digest, and
partition replication epoch are all unchanged. An explicit NOT_READY report or
any change to those anchors clears readiness and revokes the finite lease. A
Controlled Failover transition changes only the mutation gate, so its pause and
removal preserve reads and the existing lease while writes return `TRYAGAIN`.

Each projected Group carries `steady_replication_enabled`, which Meta sets only
after the committed cluster lifecycle is `Created`. It remains false during
Genesis, so the explicit initialize/rebuild directives own replication ingress
exclusively. Once enabled, NodeControl still defers steady follow-owner
reconciliation while an active failover transition or a current local
initialize/rebuild directive owns ingress. The next complete FDS after that
owner disappears installs the steady relationship; no one-shot handoff is
required.

Failover is level-triggered desired state rather than a rebuild directive. On a
controlled source, `ReconcileClusterSourcePause()` is called only after
NodeControl has published the mutation pause and drained requests admitted by
the preceding state. It holds a nestable expiration pause and captures a stable
native next-LSN vector while the old owner continues reads, lease renewal, and
already-established replication flows. Replacing the same pause transfers the
hold; removing it releases that one level.

On an ordinary selected candidate, `ReconcileClusterFailoverAction()` first
waits for the exact Ready population and compatibility domain. Authorization is
a one-way, action-scoped gate: controlled preparation requires the drained
source frontier; an unauthorized uncontrolled action with historical lineage
first completes bounded Candidate Recovery. Explicit operator recovery has no
comparable historical domain and instead establishes its authorized fresh
local base. Once authorized, the manager joins upstream apply and runs the shared
durable promotion-preparation kernel. The resulting boot-local context freezes the parent frontier and
population/catalog proof and creates the child history, but keeps the node
`syncing`, LOADING, unable to expire, and closed to export. A replaced or
removed action withdraws its observation and joins preparation; exact replay
is idempotent. Before storage durability or history mutation begins,
supersession or shutdown cancels the exact preparation after joining its
detached target flows and releases admission. Ordinary supersession preserves
the Ready population and frontier for a successor action; a self-origin
candidate also returns to its fenced primary role. Shutdown keeps that role
closed and retires the population.

After durability mutation begins, supersession joins preparation and retires
any uncommitted child history before acknowledging the FDS. A successful
replica preparation keeps its parent cursor private until Cutover consumes it
or cancellation finishes retiring the child. On cancellation, only the same
live Ready population with the matching parent history and frozen cursor may
report progress again. It stays fenced and can follow another Owner or compete
for a fresh action. Failed attempts and synthetic operator recovery bases
cannot restore candidacy this way. This state is local to one Data boot.

History rotation precedes publication of the prepared observation. The
existing authenticated Meta session may bridge only the exact installed,
authorized action. A prepared status must name the resulting child history.
Boot, action, child-history, or desired-state mismatch closes the session
normally. Cutover or cancellation removes the action and therefore
forces reauthentication under the current history; the bridge never rewrites
the session identity used by ordinary progress evidence.

Cutover FDS removes the transition and places the exact action id on the new
owner's committed grant. The manager retains only the matching prepared context
across that boundary. On the first valid finite lease, NodeControl rechecks the
FDS, session, and deadline, calls `ActivateClusterPreparedPromotion()` to open
the prepared role provisionally, installs expiration authority through the
same absolute lease deadline, rechecks again, and only then publishes client
authority. Any mismatch fails closed. No one-shot activation RPC can make an
uncommitted candidate serve.

An eligible steady FDS installs one `DesiredClusterUpstream` relationship. The
Owner authorizes exact non-Owner membership incarnations; each target connects
directly. A former Owner first fences serving and expiration, revokes exports,
drains accepted commands and expiration, and binds its complete population to
its own frozen native source cut before retiring the source backlog. Its
resume evidence therefore remains in that source domain until a local switch
or complete replacement succeeds.

### Retained history and Candidate Recovery

Meta-managed native followers retain an optional bounded suffix of original
canonical logical effects after complete apply. Initial FULL contributes no fabricated
history: retention begins with subsequent online events. The boot-local
`ReplicationHistory` owns one worker's cache and published child-block
accounting. Source backlog and replica history share owner-local append-only
block storage and sparse cursor lookup. Their retention policies remain distinct:
source publication obeys consumer ACK pins, while optional replica history may
be discarded without waiting. Complete replica effects remain together in a
block, and their original domain, flow identities and LSNs survive independently
of internal block cursors. Export builds origin-record lookup indexes on demand;
these indexes do not participate in Applied publication.
`repl-backlog-size` counts allocated history block capacity and is divided into
fixed worker quotas using the primary backlog's block allocation; idle quota is
not borrowed across workers. Block indexes and payloads also participate in
ordinary retained-memory accounting.
All cache reads, insertion, eviction and primary-charge release execute on that
worker without a shared history mutex. A cross-flow logical effect stays whole
on its apply worker. Export submits copy-out requests to the owning workers and
merges their coverage before bounding the advertised ranges. History reset
joins owner-local resets before publishing the replacement lineage; superseded
reset requests cannot overwrite a newer worker-local reset. Child publication
has priority and may evict its worker's secondary cache to zero without waiting
for readers. A complete cluster Owner retains its current native domain across
transient downstream disconnections; bounded log eviction still applies. Publisher,
receive/reassembly, and transport memory have separate bounded process-memory
charges. Readers copy bounded chunks without pinning cache entries; eviction
withdraws coverage, never application progress or Owner write admission.

`ReconcileClusterRecovery` installs a read-only export scope from the current
FDS's action and member endpoint directory. `LVRECOVER` binds the Group, target
term, transition/action, both memberships and process boots, parent domain,
manifest/epoch, permitted ranges, and committed finite deadline. This capability
lets a fenced compatible replica donate retained events; it grants neither
ordinary cascading export nor client serving authority. Supersession closes
old I/O and joins accepted complete applies before a replacement population
or action can consume data.

Only an unauthorized uncontrolled Candidate gathers from donors. The Candidate
freezes a target envelope `E` from complete same-domain Applied observations;
actual local Applied `A` advances only after complete storage application, while
available coverage `C` may shrink as donors disconnect or evict history. Normal
streaming, recovery, and parent replay share canonical transaction/control
validation, storage apply, and complete cursor publication. A complete received
effect can survive donor loss; partial fragments or missing transaction
participants cannot advance any participating cursor. There is no all-donor
reply barrier or all-replica activation barrier.

Advertised Data endpoints preserve their registered hostname through topology,
Follow Owner, native FULL/PARTIAL and Recovery. Outgoing TLS verifies that
original hostname and sends it as SNI. Native control and flow connections,
including ordinary follow, use the same bounded asynchronous DNS facility as
Recovery. Resolver jobs own only their inputs and results; cancellation releases
the worker and socket without waiting for libc DNS. The shared in-flight cap
bounds uninterruptible resolver jobs without a cross-worker blocking mutex.
Replication waits asynchronously for resolver capacity under the same session
cancellation and recovery deadline.
Application and native replication share the advertised routes; there is no
separate internal address view.

The one absolute recovery deadline includes discovery, DNS, connection, transfer,
and retry. Reaching `E`, exhausting useful coverage, or expiry stops optional
I/O and drains accepted apply; `CandidateRecoveryComplete` reports actual
`A_final` for the current action. A healthy population can then prepare even
when `E` was unreachable. Controlled failover and a retained already-authorized
lossless action continue their existing lossless preparation path. Recovery
ACKs are process-local progress, never a durable quorum checkpoint.

### Direct-parent reparent and population preservation

Before activation, promotion installs the child backlog and at most one direct
parent descriptor, using its actual frozen Applied boundary and population/
catalog evidence. Parent and child have independent layouts. The child origin
is the boundary established by preparation, not the Owner's later tail. Missing
secondary payload never delays activation.

An authenticated, export-ready Owner accepts `LVPARENT` under current membership
and finite source authority. An exact parent boundary permits a zero-data
switch; a behind cursor requires continuous retained parent coverage and
complete replay. Both cases require every child flow to retain its origin.
Ahead coordinates, domain mismatch, gaps, and incomplete attempts select FULL
for that target. No divergent tail is rolled back or merged.

`HistorySwitch` atomically replaces the target's whole domain, child-origin
vector, and Ready proof while retaining the same complete physical population.
The Owner records a bounded target-boot continuation capability before replying;
the target commits locally before sending its final ACK. ACK loss can therefore
reconnect through ordinary child CONTINUE, including a proved initial LSN of
one, subject to fresh authorization and all-flow coverage checks. Completed
native FULL uses the same boot-local origin proof, including an empty FULL
whose complete cut remains at one. Process
restart invalidates the bridge and continuation proof.

Until local switch, a complete target remains eligible in its actual parent
domain; afterward it reports the child domain. Partial cancellation joins
accepted apply without withdrawing trustworthy Ready. Selecting FULL preserves
Active until a current, authenticated source handshake admits the replacement.
Admission withdraws the old Ready proof before storage durably fences and
rebuilds the single physical population. Only complete FULL publishes a new
Ready proof; cancellation or Owner loss during destructive FULL cannot revive
the old one. Concurrent FULLs can therefore leave the group without an eligible
Candidate if the Owner fails. Preserving Active throughout FULL requires the
separate isolated staged-population primitive. Uncertain apply or proof
outcomes still fail closed.

## Single-group population coordination contract

A cluster data node has one physical dataset and accepts at most one
replication-group assignment during a process boot. `PopulationManifest`
content-addresses the desired `(partition, logical epoch)` set; it may be
empty, sparse, or complete. Meta and Data derive that identity from the same
domain-separated, versioned, big-endian canonical encoding; a manifest
accepted into committed Meta state therefore has exactly the digest Data
recomputes while installing the projected full state. The committed group
also carries a partition
replication epoch that can advance without changing the manifest. Both values
belong to the control-plane population identity and are distinct from the
target-local replication epochs persisted by storage.

One rebuild identity binds the group, distinct target and source membership
assignments, authority term, directive revision and authority identity, source
node/boot/history, target node/boot,
operation, durable directive, execution attempt, manifest revision and digest,
and partition replication epoch. `BeginRebuild` accepts only the
local target boot and a matching manifest, rejects assignment to another
group, and requires the directive's safe-source assertion before returning a
destructive-reset authorization. Safe source is therefore bound to the
accepted boot-scoped directive, not inferred from a reachable socket or a
source name. Accepted directives advance monotonically by `(term,
directive_revision)`; exact in-progress retries are idempotent, while stale or
conflicting revisions and reused attempt identities are rejected. An exact
retry is idempotent only while its proof remains valid and its source endpoint
is unchanged; after invalidation the control plane must issue a fresh attempt
identity. A newer directive is fully validated before admission closes, then
the old session is cancelled, joined, aborted, and proof-invalidated before
the replacement capability is installed. Every later proof operation must
revalidate the complete identity, so an authorization from an older attempt
cannot complete a replacement attempt.

NodeControl publishes the local population as not ready before entering any
destructive rebuild admission. Admission and terminal observation are
separate: the short serialized admission lane may start a newer rebuild while
the prior attempt's completion observer is pending, allowing
ReplicationManager to run the supersession barrier above. Source authorization
and revocation remain serialized against target admission. Completion
observers are projection- and session-scoped; cancelling an observer never
fabricates a terminal result or cancels the underlying attempt, which is
retired only by the explicit ReplicationManager barriers.

The transfer set and physical reset domain are deliberately different. A
destructive rebuild must reset all 16,384 physical partitions, including
partitions absent from a sparse desired manifest, so no record outside the
desired population can survive. The source scans baseline data only for
manifest members, and the target refuses to install out-of-manifest records or
full-sync tail commands; reset and handoff still cover the full physical domain.
Every reset returns a nonzero target-local storage epoch. Completion evidence
maps each partition's saved logical manifest epoch (zero for a non-member) to
that exact target-local epoch, so a handoff from a prior attempt cannot satisfy
the current proof. It also covers the partitionless Function catalog, one
immutable stable cut for every declared source flow, and storage finalization
before publishing a boot-scoped ready token. A sparse manifest never permits a
sparse physical reset.

`StartClusterRebuildDirective()` retains a pending immutable directive separately
from the trusted population. It closes serving and joins old ingress while
preserving a completed root, Ready proof and applied frontier. Only a successful,
identity-validated source control response grants FULL admission: worker zero
then withdraws the old proof, calls `BeginRebuild`, and installs the resulting
destructive-reset capability before publishing any flow tasks. Each storage
reset batch revalidates that capability. Busy waiting grants no capability and
never promotes an unready node to Candidate. Malformed replies, wrong source
scope and permission failures remain terminal, distinct from FULL busy and the
bounded source-lease retry. A cancelled pending request is retained as an
accepted-version watermark so stale exact replay cannot resurrect it. The
native flows feed reset epochs and manifest handoffs into the same
`ReplicationGroup`. After the all-flow cut rendezvous, flow zero records the
complete cut vector and Function-catalog proof before storage promotion. Only
then does the manager publish its ready token and open the serving generation.
Exact replay of the current completed directive returns that existing result
without calling `BeginRebuild` again. A partial attempt is cancelled and joined
as one session, its candidate population is aborted, and a cluster retry after
proof loss requires a fresh directive identity. An uncertain promotion, cut
installation,
cancellation/join, proof invalidation, or abort enters a group-identity-bound
current-boot failure latch: the process remains LOADING and accepts no later
attempt until restart.

Meta control-session replacement cancels a destructive in-progress population
directive because that session owned its terminal result channel. An explicit
request still waiting for source admission is preserved until the replacement
FDS revalidates its exact population scope; a committed fence, directive
revocation or shutdown cancels and joins it without retiring a still-valid old
root. Session replacement also preserves an exact
active steady `FollowOwner` FULL, which is level-triggered by the installed FDS
rather than a session-scoped directive. The FULL itself rotates the target's
local replication history and therefore forces the Meta client to reconnect;
cancelling the FDS relationship at that boundary would make a slow follower
rebuild cancel itself. A later FDS owner, assignment, manifest, or partition
epoch replacement still cancels and joins the attempt, and process shutdown
never preserves it.

First population follows the same destructive boundary without inventing a
source. The accepted identity binds the current target replication history and
requires zero flows and no safe-source assertion. The manager durably
invalidates serving, resets and hands off all 16,384 physical partitions using
logical epoch 1 from the complete manifest, commits an empty Function catalog,
and promotes through the normal root path. Only the complete reset, catalog,
handoff, promotion, and proof sequence can publish the boot-scoped ReadyToken;
its cut vector is empty. A matching desired population retains that token after
the initialization directive is removed. Definite failures before promotion
remain fenced, while any uncertain reset/abort/promotion or post-promotion
failure uses the existing fail-stop/restart barrier.

A source-side cluster export is separately fail-closed. The control adapter
may authorize a downstream identity only while the local population has a
valid ready token for the same group, manifest, and partition replication
epoch, the native dataset is valid,
the local role is primary with no upstream, and the directive names the current
source node, membership assignment, boot, history, and flow layout. The common
directive assignment remains target-scoped; a separate source assignment must
exactly match both the installed FDS member and the source's ready token.
`NodeControlInstaller` proves both memberships current before crossing this
boundary. Authorization is exact to the complete rebuild identity and can
be revoked by cancelling and joining the affected source sessions. One
revision may authorize multiple targets only when their common group term,
source membership/boot/history, manifest, partition replication epoch, and flow
layout agree; each target
keeps its own assignment and authority identity. A newer revision
first revokes and joins every older export. Revocation clears active grants but
removes its sessions from the registry, and discards their reconnect leases. A
committed revoke also retains the accepted term/revision as a rejection floor,
so that revision and every older directive cannot resurrect authority; a
revoke before any directive was accepted is an idempotent no-op. Replacing an
authenticated Meta session uses a distinct cleanup path: it joins the
predecessor's process-local exports without advancing that floor, and only
after old-session dispatch is stopped may the replacement session reinstall
the exact live directives from its authenticated full state. Authorization
and both cleanup modes share the source-session registry lock, and grants stay
closed while old flows are joined. The
safe-source assertion alone does not promote an `Online` follower or permit
unsupported native cascading. Cluster-primary activation and upstream
detachment are outside this adapter; without that role transition, source
authorization remains fail-closed.

## Native control and data flow

Native replication uses authenticated, isolated RESP commands on the ordinary
Redis listener. Worker 0 owns the `LVPSYNC` control connection. The source has
one `LVFLOW` data connection per source worker and adopts each flow socket onto
that worker. A target may have a different worker count; it assigns source flow
`n` to target worker `n % target_worker_count` without changing the source flow
identity. The `LVFLOW` request and response require the `ACKRANGE` marker.
Native peers support both bounded range ACKs for contiguous ONLINE completions
and single ACKs for individual completions and FULL synchronization boundaries.
Incomplete or malformed handshakes fail the session. The control hello carries
the group, replica incarnation, replica boot, requested history context, and complete
Applied vector; the response supplies the source group, boot, history, session,
flow count, and a fresh 160-bit flow capability generated from the OS CSPRNG.
The target captures that vector once for the control handshake and every
`LVFLOW` request in the session. It reuses the vector only when source
group/history and flow layout all match; a missing proof or changed layout
starts every flow at one, never by copying a matching prefix from an older
layout. If retained coverage later forces collective FULL, the target installs
the all-ones vector before destructive reset.
Every `LVFLOW` presents that bearer capability when claiming its flow id; the
source compares it in constant time before binding the socket. A guessed
session number therefore cannot steal a flow from the corresponding control
session. `Applied[flow]` is the next incomplete logical event and starts at
one. A flow socket binds its flow and repeats that component. Mode
selection waits for every flow: identical group/history context, the exact
control-vector component, and complete retained event coverage on every flow
selects `CONTINUE`; any restart, mismatch, gap, or missing event selects full
sync for the whole group. Mixed continue/full sessions are not allowed.
Every native data frame carries a payload CRC32C that the receiver verifies
before parsing, applying, or acknowledging it. A cluster rebuild additionally
carries the complete `POPULATION` identity, including both target and source
assignment ids and the partition replication epoch, in `LVPSYNC`; the source
returns its current boot identity and
accepts the session only when that identity exactly matches its current ready
population, an installed source authorization, and the connecting target node.
A Meta-managed source rejects an anonymous or standalone native export and
accepts only an exactly authorized `POPULATION` handshake inside its current
finite-lease deadline. An exact authorization presented while that admission
gate is closed receives the dedicated `LVLEASESUSPENDED` response before any
target mutation. The target retries only that response, only while the same
immutable rebuild context has no flow and has not crossed its destructive-root
boundary, at one-second intervals for at most three retries; all other protocol
or transport failures remain terminal for the attempt.

The steady-state source path is:

```text
client write
  -> publisher admission before database/key gates
  -> normal storage or transaction commit
  -> canonical command, transaction envelope, control barrier, or ephemeral event
  -> worker-local publisher FIFO
  -> shared in-memory replication frames
  -> duplex LVFLOW sender and ACK receiver
  -> target reassembly queue (at most 256 complete commands)
  -> ordered staging and cross-flow transaction scheduler
  -> trusted apply
  -> target resume-cursor publication
  -> per-flow ordered ACK
```

The source includes a final expiration effect when the canonical command does
not already establish the committed deadline or persistence. An ordered
in-place update can inherit persistence from a live persistent key. During
transaction settlement the source considers the predecessor of the first write
to each database/key pair and the canonical effects in replay order. FULL
capture requires the effects themselves to establish the final TTL, since its
baseline can differ from the predecessor seen by the source.

### Expired keys during replay

The source alone decides whether a key still exists for a command. The target
usually applies the command later, when more deadlines have passed, so its own
clock would give another result: `RENAME` would fail, and `APPEND` or `PERSIST`
would lose the value. Replay therefore treats an expired value as existing, and
the source publishes `DEL` as the first child of an envelope when an in-place
mutation, or the first in-place child of a transaction, creates a key. That
removes an expired value which the target may still hold. Commands that replace
the value, such as `SET`, `MSET` and `RESTORE`, need no `DEL`. A mutation that
gives a key an elapsed deadline publishes its deletion, and active expiration
publishes a `DEL` for each key that it removes. Until that arrives, a target
stores the expired value, which only trusted replay can observe.

A target asks for this rule before the control hello with `REPLCONF
explicit-expiry ?`, and a source that follows it answers `+explicit-expiry`.
Sources without the option answer `+OK`; the target then decides with its own
clock, as those sources expect. A target without the option applies the `DEL`
as an ordinary child. Redis sources always follow the rule, so an import also
keeps the expired keys of an RDB until the source deletes them.

A process does not remember the answer. After a restart, records that the target
had received and not yet applied are replayed with its own clock until the
next control handshake.

A command of a transaction or script that changes nothing is not published. It
could fail on an expired value of the target, and the leading `DEL` relies on
the first published in-place command to be one that wrote.
A command that fails and is rolled back inside a transaction or script is not
published either. The source also drops the expiration effects of its writes and
of the writes that restore its keys. Otherwise a restored key would look like
one that the next in-place command creates, and the leading `DEL` would remove
its value on the target.
A transaction or script that deletes an expired key leaves it to active
expiration.

Canonical commands use the LRC1 command-body encoding: a four-byte magic,
one-byte version, one-byte logical database, argument count, per-argument
32-bit lengths, then argument bytes. Counts and lengths are little-endian.
V1 uses a 16-bit argument count and an eight-byte fixed header; V2 uses a
32-bit count bounded by `INT32_MAX` and a ten-byte fixed header. Readers accept
both versions. Writers retain V1 for up to 65,535 arguments and use V2 for
larger commands, preserving old-reader compatibility for representable events.
There is no command-codec capability negotiation; all nodes that may consume
V2 events or events larger than 1 GiB must support them before those commands
are issued. Older readers reject complete events above 1 GiB even when their
individual arguments are valid. Decoding is not enough for a command with more
than 65,535 arguments. Lavik versions up to 0.8.2 keep key positions in 16 bits,
even where they accept V2, so they can execute such a command on only a part of
its keys and still reply or acknowledge as if it had succeeded. A primary and
all its replicas must hold key positions in 32 bits before it is issued;
otherwise their data can differ. Each argument remains bounded by 1 GiB;
argument counts, addressable sizes, and fragment indices retain their encoding
bounds. The complete event has no additional fixed byte limit. Large arguments
stream into the backlog without another complete flattened allocation. Receivers
assemble a complete event before decoding its owned arguments, so reception
and replay can require several times the event's payload size in memory.
The native v1
transport wraps each fragment in a versioned little-endian header containing
magic, header and payload lengths, kind, and payload CRC32C. One logical event
has one flow-local LSN and may span transport fragments and 8 MiB memory blocks,
but target continuation state contains only next-LSNs: fragment position is
source/backlog/wire state and is never published as applied progress. Applied
advances and ACKs only after the complete event succeeds. Mutation,
catalog-mutation, transaction, database-control, and ephemeral events are
distinct kinds. `kEphemeral` is reserved for runtime-only effects such as
standalone `PUBLISH`; Function mutations carry the original Redis command in
the catalog-mutation kind.

Publisher queues, full-sync subscriber queues, backlog blocks, full-sync
coverage, and multi-frame target staging are retained replication state. New
writes check worker memory and reserve publisher capacity before mutation.
Each active worker log and full-sync session owns a bounded publisher budget.
Transaction participants share immutable command envelopes; independently
copied full-sync payloads retain their own allocation charges. Once a write is
admitted, allocations needed to complete its replication may exceed the
worker's soft memory budget. Payload, encoding metadata, and backlog allocations
are charged until freed, so subsequent admissions observe the excess. Fixed
queue staging allowances remain separate from these actual allocation charges.
Worker-local publication retains bounded encoding scratch across queued
ordinary commands.
Argument bodies remain owned by the queued command until append completes;
only then may the publisher clear its borrowed views and reuse codec capacity.
Retained scratch stays charged, and oversized metadata is released after use.
Each publisher invocation owns its scratch, so an old suspended publisher and
a replacement log epoch cannot alias the same encoding buffers.

One command larger than its publisher-staging waterline may proceed only as the
sole queued item so the queue cannot deadlock on an item that no consumer can
make smaller. Command and EXEC admission reject an estimated event larger than
the effective per-flow `repl-backlog-size` capacity. Once admitted, dynamic
effects such as Lua writes may exceed the backlog budget and 1 GiB total size.
The publisher allocates blocks on demand and completes accepted events
without waiting for ACKs between participant markers and payload. Commands
release their locks and publisher admission without waiting for background
publication or memory reclamation. Excess backlog blocks stop new publisher
admission while accepted work continues to drain; actual memory charges also
remain visible to normal write admission. An asynchronous publication may cross
the soft budget after its command has replied. ACK progress or cancellation
reclaims safe excess memory, and teardown owns retired history's allocations.

EXEC and Lua retain successful children's deterministic effects and final
expiration after-images even when a later child fails. Capture and encoding use
the same accounting and soft-budget policy. Hard encoding limits remain in
force; physical allocation failure remains process-fatal.

The source sends bounded batches while a separate receiver validates ACK order
and advances the retained cursor. An ONLINE range ACK carries two
little-endian 64-bit inclusive LSN endpoints in frame kind 9. It represents
at most 128 already-completed, contiguous events on one flow; an incomplete transaction or
a gap ends the range without delaying earlier completions. Before advancing
retention or `WAIT`, the source checks the entire bounded interval against its
sent-event queue. FULL, cursor and singleton completions use individual ACK frames.
Neither native history nor applied-frontier semantics depend on this transport
compression. Sending can continue across batch boundaries
so every participant of a cross-flow transaction can reach its rendezvous;
socket backpressure bounds outstanding output. A full-sync flow that stalls, or
an online flow with unacknowledged work whose ACK cursor stops advancing, is
eventually cancelled. A progressing full sync has no overall wall-clock limit.
A peer host that answers nothing at the TCP level for a minute is treated as
gone and disconnected without waiting for those progress deadlines.

## Runtime backlog and backpressure

Each source worker has one heap-backed backlog shared by all downstream native
sessions. Downstreams own only their cursors and
retention pins. `repl-backlog-size` is a global quota divided across workers in
8 MiB blocks, and block ownership is charged to worker-local retained memory.
Accepted publication may temporarily borrow above the soft budget. Per-worker
LSNs start at one for a new history and increase monotonically. The log remains
active across a downstream disconnect while that
replica can still resume from the circular reconnect window. Each online native
session records the next LSN after its highest completely written socket batch
on every flow; this is a conservative upper bound even when the final ACK is
lost. Once one flow's floor advances beyond that upper bound, the all-flow
native session can no longer continue. Meta-managed Owners keep their source
sequence active even without consumers so a clean shutdown can certify the
final all-flow frontier; unpinned log entries remain bounded and evictable.
For standalone sources, after every disconnected native replica
reaches that state and no native session, installed population
capability, or FDS replay reservation is active, the manager closes and drains
command admission, rechecks that the source is still idle, rotates the history
ID, and disables all worker logs. Draining preserves events and fences already
reserved by admitted commands. A later downstream must full-sync and re-enables
a fresh history before its snapshot cut.

A Redis `PSYNC` export uses that worker-local memory history for
publisher ordering and for the live tail. While its RDB is being sent, the
connection-owning worker merges completed source events into one temporary
command stream on the configured data devices. The disk stream has its own
`redis-export-disk-backlog-size` ceiling and never replaces or changes the native log.
Only this full-sync session allocates export blocks; it does not index or
defragment them. Exhausting the disk allowance or device space fails the Redis
export while foreground writes and native history continue. An interrupted
process discards these blocks during recovery.

A connected native downstream advertises its first unacknowledged LSN as a
coverage claim. Pinned history may temporarily exceed the retention target;
backpressure blocks new admission while leaving every accepted participant
able to finish and ACK its transaction.
Runtime `CONFIG SET replication-backlog-backpressure no` changes capacity
conflicts to revoke lagging claims, evict complete old events, and let affected
consumers discover a floor gap and reconnect with whole-group full sync.
Re-enabling it affects the next capacity conflict. A full-sync session pinned
after its cut follows the same selected policy.

The native source checks online flows once per second. A flow with
unacknowledged history must advance its ACK cursor within the configured
interval. New writes cannot extend this interval. A caught-up flow has no
deadline. On expiry the source closes the stalled flow so session cleanup
can release its retention claims. Both native stall limits are sampled on
each check against elapsed time since progress, including for existing
sessions. Runtime changes are local and do not persist across restarts.

ACK advancement, session cancellation, publication completion, and quota changes
actively reclaim whole safe events and release their physical blocks. No later
write is required to return excess memory. Repaying borrowed blocks can shrink
the reconnect window below its target, including releasing a partially occupied
active block once all its events are safe. Incomplete events remain protected
until publication finishes. Eviction, trim, and reconnect coverage never retain
or advertise only a suffix of a fragmented event. Disconnect leaves a bounded
reconnect window.

Client `WAIT` uses the same ACK cursors without changing the native wire
protocol. Because worker LSN domains are independent, the source captures a
publisher fence on every worker after the connection's preceding writes and
retains that vector with the source history ID. An online replica counts only
after every flow reaches its corresponding fence. A history change invalidates
the cached vector and causes the connection to establish a new cut; offsets
from different histories are never compared. The initial connection offset
precedes all events, so every online native replica satisfies it without a
fence.

The source-side native session registry and history/continuation leases are
shared by control and flow coroutines on different workers. They are protected
by Bycorf's FIFO `CrossWorkerMutex`: contention suspends only the calling
coroutine and resumes it on its original worker, so an unrelated connection on
that worker is never parked behind a process-thread mutex. The mutex's atomic
guard covers only waiter-list handoff; no replication registry work or
`co_await` runs while that guard is held.

Writes reserve the worker publisher queue and all relevant active full-sync
queues before entering database or key gates. Multi-participant requests
attempt queue credit in parallel with one stable process-wide admission
priority. Worker-local pending intents retain that order across retries. A
coordinator joins every attempt and returns all partial grants before waiting,
so competing requests cannot hold each other's missing capacity. Admission
waiters own no database, key, or publication-order gates; an older pending
request cannot be repeatedly bypassed by younger small requests. Uncontended
single-worker requests normally enter directly without a shared priority
allocation. A registered blocking command uses withdrawable intents even on
one worker. On timeout or cancellation the coordinator removes each intent
on its owner and joins all pending waits before reclaiming the intent nodes.
After complete admission, the cross-flow publication-order slot keeps
participant marker order consistent across worker FIFOs. Queue exhaustion
therefore backpressures the client before commit instead of silently dropping
publication. A blocking command makes its reservation for each attempt and
returns it before it sleeps, so waiting clients take no space from the writes
that wake them. Memory-budget rejection belongs to new-write admission;
accepted replication may exceed that soft budget. An internal encoding/backlog
invariant failure or an explicit publication fault invalidates the history:
the manager assigns a new history ID, cancels downstream sessions, clears all
worker logs, and requires full sync. An already-admitted head item may drain
above the current waterline to preserve forward progress; new admissions remain
blocked until occupancy falls below it.
A publisher fence waits for queued items only, not for reservations. A write with
a reservation can wait for a database gate, and the owner of the fence may keep
that gate closed until the fence is complete.

Active expiration reserves the live log slot and relevant FULL queue slots
together before taking the key lock. The shared byte reservation covers the
larger of the DEL command and the FULL after-image. If a foreground writer
is waiting or capacity is unavailable, the candidate stays queued for a later
cycle while reads continue to hide it by deadline. This also delays the
owner's full-device fallback while backlog pressure persists. ACK progress
or release of the pin restores admission under the configured backlog policy.
A history reset discards the reservation. The replacement history captures
the removal through FULL and drains expiration before its cut.

A replica may need space for a tombstone even when its deadline already hides
the value. If applying the DEL fails, the normal apply failure path invalidates
continuation and requires a fresh FULL. The owner's in-memory fallback grants
no independent deletion authority to the replica.

## RedisShake import into managed targets

RedisShake's SyncReader consumes a Redis snapshot and its ongoing replication
stream. Its RedisWriter sends ordinary RESTORE/type commands and incremental
writes to Meta-managed Single or Cluster endpoints. These commands use the
same Owner authority, mutation lifecycle, Function catalog, FLUSH barriers and
native publication as application requests. Import does not change the target's
role or introduce an external-replication bypass. Cluster routing maps keys to
target slots independently of source node count; keyless broadcast and source
catalog reconciliation remain the tool's responsibility.

Migration keeps business clients off the target until every source tail and
writer reply is drained and the target population and required native replicas
have been checked. WAIT observes one local Group's all-worker fence, including
Single's logical databases; it is neither a cross-Group snapshot nor a consensus
commit. Tool/connection loss or target failover leaves ambiguous write outcomes.
A fresh baseline on an isolated empty target is the recovery boundary, not
blind replay of a possibly committed non-idempotent suffix. See the
[import runbook](../operations/redis-import.md) for pinned versions, object
compatibility, TTL semantics, verification and rerun steps.

## Full-sync lifecycle

Full sync destructively rebuilds one target population in place. It neither
allocates a parallel staging root nor retains the previous active root for
rollback. LOADING admission, rather than a root swap, prevents clients from
observing the indexes while they are reset and repopulated. The source
registers a bounded full-sync session queue on every worker and captures a
database epoch vector plus each partition's baseline mutation sequence. A flow
scans the source partitions assigned to it, one logical database at a time.
Each `(partition, database)` moves through `unstarted`, `scanning`, and
`tailing`:

- an unstarted database needs no capture because its later scan sees committed
  state;
- an uncovered key in a scanning database coalesces to its latest after-image
  or tombstone;
- a covered key, or any key in a tailing database, enters the ordered session
  command FIFO.

A covered key whose first copy is not acknowledged yet enters the FIFO as an
after-image instead of a command. The FIFO is served during the scan and can
overtake the batch that holds the first copy, and a command needs the old value.

Storage-origin mutations without a replayable command, including active
expiration, enter that FIFO as after-images whenever the key is covered or
its database is tailing. A covered key stays ordered even while other keys in
the database are still scanning; it never returns to replacement capture.
A replacement that a newer effect supersedes before its ACK also covers its key,
and the newer effect joins the FIFO.

An after-image is read when the FIFO reaches it, so it holds the latest value.
Until then, further after-images of its key need no FIFO item. A replayable
command still gets its own item, and the target skips it when the after-image
already covers its sequence.

The scan of a flow and its FIFO take turns by time. A turn of the FIFO is
normally one batch, and the scan then runs for at least as long. A batch holds
only what was queued when it began, so a key that is written all the time cannot
hold the scan. Above the high watermark the FIFO sends further batches, which can
hold newer items, until it reaches the low watermark or has taken three times as
long as the scan before it. The time is checked between batches, so a slow batch
can exceed it. The next turn of the scan is then longer as well, at least a third
of that time. The scan never stops: when writes arrive faster than the target
applies them, writers wait for room in the FIFO.

Publisher admission is independent of the reusable coverage reservation owned
by the database currently being scanned.

Baseline scans tolerate index growth and shrinking: continuously present keys
remain enumerable, and per-key capture state suppresses repeated bucket visits
while preserving concurrent after-images. A key too long for the index is read
from disk; if an overwrite or defrag moves its record during that read, the scan
finds the new record instead of skipping the key. Baseline values are captured
under the key-ordering boundary. Native FULL baselines and after-images carry
indexed values with their absolute deadlines until the Owner removes them.
Readers hide expired values immediately. Keeping the same physical version
on both nodes lets a new Owner publish the pending deletion after failover.
Hash and Set FULL payloads use the seed-free `LHVALUE1` framing with a
64-bit logical byte length for both compact and grouped sources. The receiver
encodes local values and chooses its own routing seed on promotion.
Large external values pin immutable extents and
stream bounded value chunks between `begin`
and `commit` frames. Grouped sources pin an immutable root and its complete
group graph, measure the compact wire length page by page, and traverse the
same graph again to emit chunks. Source state retains one admitted decoded
page; completion and cancellation release the graph only after active reads
have finished. These source-local handles do not enter the wire format. Grouped Streams use
portable `LSR1` length-framed logical records rather than a whole `LXS1` image;
compatible peers decode those records incrementally with the same ingest
transaction and complete-sequence validation contract.
Non-collection targets reserve key plus encoded-value
staging capacity from their worker-local memory share. Grouped String sources
stream raw segment bytes without collection framing; eligible target Strings
publish their fixed-size grouped graph after the complete raw value arrives.
Hash, Set, List and Sorted Set targets instead decode the same compact wire
image incrementally,
admitting one page at a time and writing complete grouped snapshots under one
outer transaction. The key-ordering guard spans the entire framed value;
partial page roots remain hidden behind LOADING and cannot become a promotable
population. The final frame validates exact bytes and cardinality before the
transaction's durability boundary. Malformed input, cancellation or OOM
rolls back uncommitted pages and invalidates the rebuild. Cleanup errors after
durable commit never roll back that committed decision.
Ordinary values are materialized into bounded record batches. Transactions
committed during the LOADING rebuild publish their participant after-images
only after the commit decision. `FLUSHDB` or `FLUSHALL` invalidates an active
capture attempt so the next attempt starts from the new database epochs.

Before replaying a FULL command, the receiver compares each affected key's
physical source version with the incoming sequence, including expired records
and tombstones. An equal or newer record covers that key's effects before Redis
type checks or non-idempotent operations run. Canonical envelope children share
a pre-execution coverage decision per `(database, key)`, so the mutation and its
deletion, absolute-expiration or persistence companions are applied or skipped
together.
The serialized partition flow and LOADING admission preserve those decisions
through execution; commands retain their session-bound source sequence.

Grouped target views use partition/database-local population generations.
Reset batches invalidate only the indexes they detach; promotion changes
visibility without changing the candidate's index identity. The worker-wide
generation used by ordinary suspended IO remains separate. See
[Grouped collections](09-grouped-collections.md) for graph ownership,
incremental mutation and snapshot limits.

Before a source session becomes visible, each worker reserves coverage-map
headroom for its largest `(partition, database)` scan, because only one such
map is live at a time. The estimate comes from per-database summaries maintained
with the indexes, so session startup does not scan the dataset. Coverage stores
key identity rather than value bytes; external baseline keys use their digest,
while later replacements can consume additional reserved credit. The
reservation is reused as partitions hand off and released when the session
ends. If post-fence writes introduce more identities than it covers, the
durable foreground mutations remain valid but the lower-priority full-sync
attempt is invalidated and retried.

Native replication frame receive/send buffers, fragmented-command assembly,
decoded record key/value strings and record vectors are bounded
temporary materializations. They rely on protocol size limits and checked
allocation rather than max-memory reservations. State that can accumulate or
survive an individual frame is still admitted against retained memory: this
includes journal/backlog ownership, full-sync coverage and subscriber queues,
and the replica's multi-frame large-value staging buffer. Collection RDB
decoders reserve memory before allocating a plain page or packed node; the
page carries that charge through storage ingestion or output backpressure.

Runtime-only commands published while the key snapshot is in progress enter
the same bounded full-sync command FIFOs without creating snapshot state.
Partition reset epochs are installed on the target in bounded batches, so a
channel-sharded `PUBLISH` may arrive before its transport partition's batch.
The target still validates its partition range, frame order, fragmentation,
and LRC1 body. A bare `PUBLISH` or a structurally valid EXEC envelope containing
only `PUBLISH` children needs neither an installed partition epoch nor a storage
apply context, because it cannot touch the rebuilding dataset. Envelopes with
storage effects, including canonical writes paired with expiration effects,
require that epoch and retain one source sequence throughout their apply.
In Meta-managed mode `PUBLISH` also carries slot-scoped mutation authority
through its final replication-publication check. A controlled failover pauses
new publications and drains those already admitted before freezing the source
frontier, so its cut cannot strand an ephemeral publication on the old owner.
Function libraries live outside the storage snapshot. Catalog mutations
therefore remain in online history but are projected out of full-sync command
FIFOs; a mixed EXEC retains its non-Function effects. At the final native cut,
flow zero dumps the exact catalog before fencing the online backlog. It sends the
dump as one fragmentable `FUNCTION RESTORE ... FLUSH` command after its FIFO.

Before any target partition reset or frame apply, every flow waits for one
idempotent durable full-sync invalidation. It clears the old population token,
promotion base, and catalog readiness and leaves the node `LOADING`. The
synthetic RESTORE then passes through ordinary complete-catalog staging,
overwrites the durable dump, swaps all runtimes, and ACKs. A later population
or activation failure does not roll the catalog back. Final activation clears
the durable fence only when the population token and catalog readiness both
belong to that full-sync session; restart while the fence exists restarts the
whole group instead of serving the old root.

Before any target reset, every flow must select the same FULL mode. Flow zero
then closes command database admission, drains work admitted against the old
serving generation, and quiesces expiration while all other flows wait at a
session barrier. Storage's durable FULL-begin boundary separately drains Tomb
Raider before invalidation, including when the control handshake reaches that
boundary before the flows start. Admission reopens only after the flow barrier so
trusted replica apply can proceed; external commands remain fenced by the
closed serving generation. This makes the first destructive reset, rather than
the final cut, the boundary after which no request admitted against the old
serving generation, Tomb Raider round, or expiration task can mutate or
publish the old logical population. Physical maintenance such as defrag and
transaction cleanup may continue; epoch, index-generation, and record-location
revalidation prevents that stale work from publishing into the replacement.

The storage gate is independent of the Tomb Raider schedule and serving
authority. FULL closes it before durable invalidation and keeps it closed until
root promotion, all-flow cut installation, and required population completion
records succeed. Replication reports these population lifecycle boundaries;
storage owns the maintenance gate and its generation internally. The adapter
validates the current attempt before final completion and joins its mutators
before abort or session-identifier reuse. Storage captures the admission's
private generation at final completion and before the abort drain, so delayed
completion or cleanup can release only that admission.
Redis FULLRESYNC and source-less initialization use the same boundary, and a
multi-source Redis import completes only when every source in its session is
complete. An interrupted destructive attempt stays ineligible until a complete
population replaces it. Ordinary role changes, lease loss, and transport-only
disconnects do not disable Tomb Raider on a complete local population.

After that boundary, the native flows collectively call
`ResetReplicaPartitions` for all 16,384 physical partitions, including empty
ones. Each bounded reset batch persists new candidate replication epochs and
then detaches the old indexes. Recovery rejects the old population because its
partition epochs are stale. Candidate records use the next database epochs,
which are persisted only by successful promotion, so recovery also rejects an
interrupted or aborted candidate. Cluster restart independently creates a fresh
`NOT_READY` proof domain and remains LOADING. Baseline, replacement, and tail
records all enter the same indexes while LOADING. For a cluster population, the
source opens partition snapshot capture and scans baseline data only for
partitions present in the authorized manifest; non-member partitions proceed
directly from reset to an empty handoff. The target also discards
out-of-manifest records and full-sync commands as a final guard. Partition
handoff still covers every physical partition: it records the manifest's
logical epoch, including zero for a non-member, against the exact target-local
epoch returned by reset. On the target, every handoff marks the corresponding
empty or populated partition as tailing.

FULL export uses the storage engine's enabled DB range: Cluster client mode
exports DB0, and Single client mode covers all 16 DBs. Meta management does
not select the DB range.
An empty source DB may move directly to tailing without a baseline scan only
when its owning worker also observes no outstanding unstarted write admission.
That check and transition do not suspend, so later writes enter the full-sync
publish FIFO. An admitted write keeps the scan necessary until its admission
drains. Target reset clears every enabled logical DB in every physical
partition, including DBs excluded from source export. Epoch metadata retains
all 16 database slots even when runtime indexes cover DB0 only.

Partition handoffs are independent asynchronous completions. Each source flow
owns a session-local ledger covering every assigned physical partition:
not sent, in flight, or acknowledged. It registers a handoff before sending
and sends immediately while its bounded in-flight window has room. Only an
exact partition/sequence ACK decreases the unfinished count. One flow-local
reader dispatches all FULL ACKs, allowing handoff completion out of order
without confusing record, command, or cut acknowledgements. The target keeps
frame admission in sequence order but dispatches independent handoffs to their
partition workers; it records the cluster proof before acknowledging each
completion. ACK frame writes remain serialized. Same-partition dependencies,
reset, and cut boundaries join pending handoffs. Cancellation joins all
handoff tasks before the stream and rebuild attempt can be retired.

The handoff ledger is not durable and has no partition-level resend protocol.
A failed FULL session follows the existing whole-attempt recovery rules.
A flow cannot reach the final cut until every partition is acknowledged.
After scanning, it continues draining live writes while awaiting
handoff and peer-flow completion. The cut begins once no flow has more than 1,024
after-images in its FIFO, because the cut has to read them. This limit grows by
1,024 for each second that a flow waits, so writes that change keys faster than
their values are sent cannot put off the cut forever.

At the final cut, the source closes and drains snapshot-transaction admission,
closes and drains command database gates, quiesces active expiration on every
worker, drains replacement queues, fences each shared backlog, pins each
returned stable cursor, reads the after-images that the session FIFOs still
refer to, and reopens foreground admission. The fence and the end of the capture
are one step on each worker. `PUBLISH` passes no command gate, so a message is
either in the FIFO or behind the fence. A flow stops this read before the next
after-image when its session is cancelled. The FIFOs are final now, and large
values in them are only pinned. Each flow sends the rest of its FIFO and then
its cut while clients write again. The new writes are in the retained backlog,
which grows until the target has applied the cut.
`FLUSHDB` or `FLUSHALL` still invalidates the session in this phase, until all
flows have sent their FIFOs, and the target then starts a new full sync.
A slow target can still hold up writes in this phase in two cases. The first is a
full backlog with `replication-backlog-backpressure yes`. The second is a lack of
write buffers: a large value stays pinned until the target has acknowledged it,
and if a part of it was still in a write buffer at the cut, that buffer stays in
use for as long. When a worker has no other write buffer left
(`--storage-write-buffers-per-worker`, five by default), writes on this worker
wait until the target has acknowledged enough of these values, or until the
session is dropped.
Expiration resumes after all source captures stop, and every abort path
releases the expiration pause and foreground gates. The native stall watchdog
uses session progress for flows that wait at these all-flow barriers or for the
answer to their cut, which needs the cuts of all flows; active transfers keep
independent progress deadlines, and a wholly stalled session still times out.
The target waits for every flow's cut, closes its own command gates, validates
every partition, drains staged storage writes, persists the new database epochs,
removes sync state, and only then becomes eligible to go online.
Each flow follows a local protocol phase machine: FULL rebuild frames
are accepted only before its cut, the first online cursor must match the
installed stable cut, and later reset/snapshot/cut frames are rejected;
CONTINUE accepts no reset/snapshot frames and requires its first cursor to
match the exact cursor requested in `LVFLOW`. A cut also rejects an unfinished
command fragment before any promotion work. The target records every flow's
stable next-LSN cut and, after storage promotion,
installs the complete cut vector into shared continuation state before it
releases the all-flow completion barrier or acknowledges any cut. Online cursor
frames must agree with that installed vector, so reconnect cannot retain a
partially updated set of flow cursors. The source's final `LVONLINE` is only a
notification: the target opens its serving generation only after every flow
has completed its cursor handoff, the FULL cut vector is installed (or the
CONTINUE population was already valid), every flow remains connected, and the
session is not cancelled. For a cluster rebuild, the same cut proof marks the
Function catalog complete, records the stable cut, initializes the live Applied
frontier, records
successful storage promotion, and publishes the boot-scoped `ReadyToken`.
Storage promotion first drains each worker's existing detached-index queue, so
successive successful destructive rebuilds cannot accumulate old index arenas
or unsettled record-block accounting. This reuses the storage engine's existing
synchronous reclaim boundary rather than adding per-attempt tracking. These
proofs are runtime state; durable Function-catalog recovery is outside this
boundary.

When an ordinary failure leaves a partial rebuild, teardown cancels the whole
session, resolves every cross-flow rendezvous, joins every detached flow and
transaction apply, and only then aborts and detaches that partial population.
Storage does not report abort complete until each worker's detached-index drain
has reclaimed detached prior-generation and candidate index RAM and settled
record live-block accounting. Value extents may continue through asynchronous
retirement after that boundary; allocator capacity excludes them as
`retired-unreclaimed` debt until their blocks are actually reusable. An
uncertain promotion, cut installation, join, proof invalidation, or abort
instead enters the current-boot terminal latch; the manager cannot safely
start another attempt in the same physical indexes.

Role transitions also fence client work with a packed serving generation.
Retiring a population advances the generation and wakes all blocking registries;
commands revalidate after acquiring ordinary database admission or draining a
self-managed exclusive database cut, so queued, blocked, scanning, and backup
requests from the previous population cannot observe or capture the rebuilt
indexes. A self-gated command that validates first retains its gate through the
point that makes its result stable, so a later replacement waits instead of
invalidating an already committed result. Replication-origin apply bypasses
this client fence while the population is closed. A transport-only Cluster
disconnect closes admission without advancing the retained population's
generation or waking blocked requests merely to invalidate their tokens.

## Online apply and rendezvous

Replicated commands wait for local database cuts, including the cut that starts
an RDB backup. Cross-database `EXEC` and `COPY` release partial database
admissions before waiting and acquire all required gates before applying any
mutation. A temporary local cut therefore delays replay without invalidating
the source history; errors from actual command execution remain fatal to the
replication session.

The target disables transport-level socket read-ahead on native flow
connections. Its application receiver nevertheless validates frame identity
and fragment order, reassembles and decodes complete LRC1 commands, and places
at most 256 commands in an owner-local FIFO. A staging coroutine consumes that
FIFO in flow order. Ordinary commands are applied there; transaction markers
are registered with the cross-flow scheduler without waiting for apply, up to
a second bounded completion FIFO of 256 entries. An ordinary command or control
barrier is a hard staging boundary and waits for the preceding transaction on
that flow, preserving its mixed-event order.

Each flow retains its previous registered transaction and submits that
predecessor with the next marker. A transaction ID deterministically selects a
target worker; registration crosses through the runtime's sender-to-owner SPSC
lane, and only that worker accesses the corresponding rendezvous table. Each
flow has at most one registration submission in flight, retaining bounded
pressure without a process-wide transaction lock. Once every marker and the
one canonical payload have arrived, a detached task on the transaction owner
waits those predecessors and applies the command. Transactions with disjoint
participant sets have no dependency and may apply concurrently across owners;
transactions sharing any flow retain source order even when their IDs select
different owners.

A separate ACK coroutine drains the completion FIFO in receive order. A
successful storage apply publishes its next-LSN to a cache-line-isolated,
lock-free atomic slot before it becomes ACK-eligible. The ordinary per-flow hot
path performs one release store and no cross-core mutex or atomic RMW. If an
ACK detects a disconnect, reconnect does not repeat an already
applied `APPEND`, `INCR`, or similar effect. An ingress, staging, ACK,
rendezvous, or apply failure cancels the whole session. Cancellation visits
each rendezvous table on its owner worker, resolves incomplete arrivals, and
joins both flow-local coroutines and every detached transaction task before
replacement, so no task can retain the old stream or storage mutation
lifetime.

An event that a closing session drops before its apply began changed nothing,
so the applied cursors still describe the dataset. It is not an apply failure:
the next session continues from these cursors, and a cluster target keeps its
ready proof. A transaction whose apply fails records the failure itself, because
after a disconnect no flow reads its result. A role change takes the session
from the node before it joins it. It therefore checks after the join whether a
write failed: a new or removed Owner and candidate recovery then give up the
ready proof and the cursors, a promotion fail-stops, and a shutdown stores no
clean proof. Only a standalone `REPLICAOF NO ONE` still promotes a dataset after
a failure during the join, as the operator asked for. After an earlier failure
the replica has no cursors, and `REPLICAOF NO ONE` is refused until a new full
sync.

Multi-participant writes carry a binary V1 `LTX1` metadata argument on every
participant flow. Its little-endian layout is the four-byte magic, transaction
ID (`u64`), payload flow (`u16`), participant-bitmap length (`u16`), and the
canonical bitmap with no trailing zero byte. The named flow carries the
canonical command as the remaining LRC1 arguments while the other flows carry
only the metadata argument. Payload-flow selection rotates across the
participants so one bounded backlog does not become a hotspot. The target
verifies and groups these markers by transaction ID, applies the command once,
and publishes all participant cursors inside one publisher sequence before any
flow ACKs. Snapshots accept a vector only when every publisher sequence is
unchanged and even, so promotion, reconnect, and heartbeat observation cannot
see half of a transaction or control barrier. Publisher sequences are
single-writer release stores rather than lock-prefixed increments; sequence or
LSN exhaustion poisons the frontier and fails closed. This representation is
shared by every cross-flow command and does not encode a Redis command kind.

Source-side cross-flow transaction and control publication uses one
process-global ordering slot so independent worker FIFOs agree on rendezvous
order. A request whose complete, concrete key set maps to one shard skips the
slot because it cannot participate in a cross-flow cycle. Requests whose
execution can discover additional participants serialize conservatively, as
does `EXEC`.

A keyed `EXEC` containing a successful Function mutation adds flow zero to the
same participant set even when no key maps there. Because the catalog is
already durable at this point, the source waits for every participant marker
to cross a publisher fence before replying; failure globally fences request
serving until restart.

A replicated standalone `MSET` completes parallel ordered publisher admission
before the publication-order slot, like other multi-participant writes. It releases
the slot as soon as every participant marker is queued rather than holding it
across storage I/O. Database-control publication uses the same ordering boundary:
`FLUSH` acquires it before closing database gates, while a full-sync cut closes
and drains snapshot-transaction admission before database gates. Every command,
including each attempt of a blocking one, therefore enters them in one order:
publisher admission, the publication-order slot, snapshot-transaction admission,
database admission, key locks. Waiting for an earlier gate while holding a later
one would keep these drains from finishing. A command returns the two transaction
gates while its database is closed, because they serve every database.

## Redis interoperability

### Following Redis

Lavik's Redis-protocol follower authenticates, sends PING, advertises its
listening port and PSYNC2 capability, and requests either its process-local
replid/offset or a fresh full synchronization. FULLRESYNC receives a
length-delimited RDB into a temporary file. Import is serialized, closes and
drains command database gates, resets the source-owned slots, validates
ownership, and restores values. Until the follower is online it sends the source
one newline per second, so a load longer than the source's `repl-timeout` does
not cost the connection. It sends the newline between two keys, while it waits
for the gates, for running commands to finish, or for the import of another
source. The source can still drop the connection if a single key, or the end of
the previous replication session, takes longer than `repl-timeout`.
Collection input is prevalidated and then consumed as admitted pages on the
key owner, with one atomic ingest decision per complete key rather than a
whole-object compact buffer. Packed collections and quicklist nodes are
measured before decoding; Hash/Set/ZSet duplicate identities are checked
across page boundaries, and ZSet input need not arrive in score order.
Unsupported self-describing Module values and Module auxiliary
records are skipped with warnings. Redis 7 `FUNCTION2` entries are instead
collected as one catalog, validated before key application begins, and
installed through the durable catalog replacement only after the RDB keys
have applied successfully. Before receiving a FULLRESYNC body, the target
durably invalidates its old population, promotion base, and catalog readiness;
that FULLRESYNC starts one group replacement generation and forces every other
registered source to request a fresh full synchronization. All source command
streams wait behind activation, and the fence clears only after every required
Cluster source has installed the same replacement generation. The pre-release
Function opcode is rejected because it is not safely skippable.

The online stream handles `SELECT`, `PING`, `REPLCONF GETACK`, `PUBLISH`,
Function mutations, keyed writes, and strict `MULTI`/`EXEC`. `PUBLISH` is
delivered locally without being forwarded again, and `SPUBLISH` is skipped
because Lavik has no sharded subscribers. Any other command, for example
`PFADD` or `SWAPDB`, ends the connection before its offset, and reconnects meet
it again: later writes do not arrive until a new full synchronization starts
after that command. `INFO replication` then names the command in
`lavik_redis_source<N>_last_error`. The offset advances only after successful
apply. While commands arrive, the follower acknowledges the offset every
second, between two commands, so a backlog does not cost the connection either.
The source can still drop the connection if a single command or transaction
takes longer than `repl-timeout` to arrive or to apply, for example because its
database is closed. The follower then reconnects at its offset, and needs a new
full synchronization only if the source's backlog no longer has it. Ordinary
commands transfer the parser's argument owner into one request retained through
source-slot validation and awaited execution. Transaction buffering owns its
commands independently until `EXEC`. In standalone Redis PSYNC compatibility
mode, one Lavik process can follow multiple masters of one Redis Cluster; these
are sources for one imported dataset, not multiple cluster-managed replication
groups. Each source must be a slot-owning master, and `ADDREPLICAOF` accepts
only a source with disjoint slots and the same master count and slot grouping.
The caller is responsible for selecting sources from the same Redis Cluster:
node identities and replica membership are not compared. The topology monitor
follows a replacement master for the same slot group without requiring the user
to add it again. The node becomes online only when registered sources cover all
16,384 slots, the source count matches the topology's master count, every
source dataset is valid, and the topology is not faulted. Two consecutive
incompatible topology observations fault the topology and return the node to
loading.

### Redis PSYNC export

A currently servable Primary accepts one authenticated Redis replica with
`REPLCONF capa eof` and `PSYNC`. Handshakes are rejected inside MULTI; RESET
clears negotiated EOF capability. It always starts a new `FULLRESYNC`; Redis
partial-resynchronization history and offsets are not retained across a
disconnect or restart. A short command-admission gate establishes an RDB
snapshot cut and fences each source worker's publisher FIFO. Managed Single
exports DB0–15; managed Cluster exports its local Group's DB0. Managed admission
requires a Ready population and current Owner lease, and consumes its existing
history. Standalone shares the native history lifecycle. The session binds
history, serving generation, role epoch and, in managed mode, population and
Owner term/lease. Each suspended admission boundary rechecks that binding.
Controlled Pause alone preserves eligible sessions and admission. Authority
loss (including same-boot lease expiry), population replacement and shutdown
cancel the transport, release only this session's retention, and join its
snapshot, disk and ACK tasks before releasing the single-session slot. A
controlled drain cancels an exporter if its retention obstructs publication;
failover never waits for RedisShake catchup. RDB readers use
the storage snapshot's before-write images and physical pins, so a later write
cannot replace a key that the snapshot has not scanned yet. A failed capture
invalidates this full sync instead of emitting a mixed image.

The connection owner reads the per-worker streams, preserving each flow's
order. Independent keys on different workers may interleave; transaction
envelopes wait for every participant and database-wide controls wait for every
worker before the owner writes a single Redis-compatible command to the disk
stream. RDB workers scan concurrently, but encoding and enqueueing hold an
exclusive entry lease so different keys cannot interleave bytes, including
across streamed collection pages. The queue holds bounded encoded fragments.
After RDB EOF, another short gate and publisher fence fix the disk stream's end
cursors.
Active expiration publishes without passing the command gates. It is paused
while the snapshot starts, so that the `DEL` of a key in the RDB follows the
first cursors. At the end it keeps running: the disk stream can go past the end
cursors, and the live stream continues from the cursors that it reached.
A nonzero FULLRESYNC initial offset and an initial ACK after EOF separate the
RDB from incremental bytes without depending on TCP packet boundaries. ACKs
may include Redis's optional FACK durability offset; it is validated but does
not advance export consumption. The
consumer drains the queue again after acquiring all-producer completion.
The owner drains and releases the temporary disk blocks, then resumes merging
the worker-local memory logs on the same Redis socket. Its retention cursors
advance only after socket writes; the configured backlog policy backpressures
a slow consumer by default or disconnects it on a revoked coverage gap.
`replication-backlog-backpressure` applies to native and Redis retention alike;
runtime changes use the same worker update and publisher wakeup path. Disk
quota or device exhaustion always cancels this export and releases its pins.
The disk quota defaults to 1 GiB, floors to whole 8 MiB blocks, and is sampled
at session start; CONFIG SET affects subsequent sessions. Storage reserves one
process-wide 8 MiB export workspace at startup, charged for the engine's lifetime.
The sole session owns it exclusively through capture and replay, draining I/O
before reuse or release to the next session. The disk quota does not change
this capacity. Stream group deltas are translated to Redis
XGROUP/XCLAIM/XACK commands; private native payloads are never a Redis wire
format. RedisShake does not make imported transactions atomically visible to
other clients, so the target remains isolated until cutover.

`INFO replication` reports `redis_export_active`, `redis_export_session_id`, `redis_export_history_id`,
`redis_export_phase`, source and sent next-LSN vectors, and
`redis_export_offset`. Source positions cross a publisher fence; sent positions
advance only after complete command writes, and never claim live catchup before
disk replay finishes. Redis offset counts disk replay, live commands and PING
bytes independently of native LSNs. A changed/invalid session invalidates its
completion evidence. During cancellation, identity evidence is withdrawn before
the session finishes joining; `redis_export_active` remains set until all cleanup
completes and the single connection slot is available again.
The [export runbook](../operations/redis-export.md) combines
these cuts with RedisShake received/sent offsets, drained writer replies and
full target validation.

### ScanReader export

RedisShake ScanReader also exports the keyspace through ordinary authenticated
INFO, SCAN, DUMP, and PTTL commands.
DUMP payloads use RDB 11, requiring Redis 7.2 or newer at the destination.
Single exposes DB0–15; Cluster exposes DB0 and discovery for its slot owners.
Managed Single database inspection uses the sole Group's read admission and
complete-population fence. Meta-managed sources retain
normal readiness and authority admission; export cannot read fenced data.

This is a one-shot keyspace export with keyspace notifications disabled. It
preserves supported key values and remaining TTLs, but does not transfer the
Function catalog, ACLs, or configuration. It has ordinary SCAN consistency,
not an atomic snapshot or continuous replication; a stable topology and
quiesced writes are required for a complete migration.

### Redis role-management surface

Lavik exposes the Redis-shaped status surface Sentinel uses. `ROLE` reports
the master or replica tuple and offsets; `INFO replication` reports downstream
replicas, upstream address and link state, link-down duration, replication
offsets, and `slave_priority`. Native and Redis link progress are mapped onto
these process-local compatibility offsets. Sentinel's named Pub/Sub
connections also appear in `CLIENT LIST` and can be selected by `CLIENT KILL
TYPE pubsub`.

In Meta-managed mode the standard role remains the actual local replication
role, independently of finite serving authority: an expired Owner can still
report `master`. `INFO replication` adds `lavik_owner_authority` (a current
keyed read is admitted as Owner) and `lavik_data_readable` (Owner or legal replica
admission plus a readable population). These instantaneous diagnostics are not
an authorization token for subsequent requests. Serving population invalidation
and primary/replica role changes retire ordinary clients; a complete
replica's same-population transport reconnect preserves its connections even
when Cluster read admission temporarily closes with the link.
Promotion preparation closes serving admission and retires client senders
before acquiring database gates and joining active database guards. This lets streamed replies release their
guards through normal disconnect cleanup without making promotion wait for a
slow client to consume output; storage work still drains before durability cuts.

Sentinel normally queues `REPLICAOF`/`SLAVEOF`, `CONFIG REWRITE`, and `CLIENT
KILL TYPE normal|pubsub` in one `MULTI`/`EXEC`. Lavik accepts these commands
as an isolated management batch, preserves their order and individual replies,
and rejects mixing ordinary commands into that batch. It does not stop
unrelated work between the management commands; the role transition itself
provides the storage admission boundary.

`CONFIG REWRITE` preserves unmanaged directives and atomically replaces the
configured Redis upstream mode plus `replica-priority` through a synced
temporary file, rename, and directory sync. It rejects multiple Redis Cluster
upstreams and a native `LAVIK.REPLICAOF` upstream because neither can be
represented by a startup config directive. These command and status shapes do
not imply external Sentinel HA support. Meta-managed native source changes
still require Meta authorization.

## Configuration and observability

| Setting or command | Current scope and behavior |
|---|---|
| `meta-seed` / `--meta-seed` | Selects Meta management and read-only mode bootstrap before storage; requires `node-id`, rejects external upstream and `load-rdb` |
| `replica-serve-stale-data` | Managed Single complete replicas remain readable during link loss by default (`yes`); file configuration and CONFIG GET/SET accept `yes` or `no` |
| Cluster control adapter | Node-controller-only source rebuild and source-less first-population admission/completion handles, population status, and source authorize/revoke APIs; Meta transport remains outside `ReplicationManager` |
| `replicaof host port` / `REPLICAOF` | Non-Meta Redis/Redis Cluster subscription with PSYNC handshake before changing roles; Lavik native upstreams are rejected |
| `LAVIK.REPLICAOF host port` | Explicit non-Meta native Lavik subscription through LVPSYNC/LVFLOW; preflight rejects replicas and non-Lavik sources without changing roles |
| `redis-replicaof host port` / `--redis-replicaof` | Explicit non-Meta startup Redis PSYNC source; uses the same handshake |
| `ADDREPLICAOF host port` | Standalone runtime addition of a disjoint master with matching slot layout; rejected in cluster-managed mode |
| `replica-read-only` | Startup write policy; `REPLICAOF NO ONE` is writable regardless |
| `replica-priority` | Startup/runtime Sentinel election priority, default 100; zero is ineligible and lower nonzero values are preferred |
| `CONFIG REWRITE` | Atomically persists a single Redis upstream mode and `replica-priority`; unavailable without a config file, with multiple Redis Cluster sources, or while following a native Lavik source |
| `tls-replication`, `masteruser`, `masterauth` | Outgoing control and every data connection; only the `default` user is supported |
| `repl-backlog-size` | Startup/CLI/runtime global memory backlog, default 1 GiB; at least one 8 MiB block per worker |
| `redis-export-disk-backlog-size` | Startup/CLI/runtime temporary export disk quota, default 1 GiB; minimum 8 MiB, rounded down to blocks, sampled per session |
| `replication-fullsync-stall-timeout-seconds` | Startup/CLI/runtime positive seconds without native FULL progress, default 30. There is no total transfer deadline. |
| `replication-ack-stall-timeout-seconds` | Startup/CLI/runtime positive seconds without pending online ACK progress, default 10. |
| `replication-backlog-backpressure` | Startup/CLI/runtime retained-history policy, default `yes`; `no` prefers primary write availability by forcing lagging consumers to full-sync at capacity |
| `replication-publish-queue-mb-per-worker` | Startup/CLI/runtime staging waterline, default 16 MiB per active worker log and per active full-sync session |
| `replication-snapshot-batch-size` | Startup/CLI/runtime scan scheduling batch, default 64 |
| `replication-snapshot-read-concurrency` | Runtime-only read concurrency, default 16 and maximum 128 |

`INFO replication` reports Redis/Sentinel-compatible role, link and offset
fields alongside group, boot and replica-incarnation IDs, upstream identity,
native session/flow counts, history IDs, local Function-catalog generation and
CRC64, downstreams, Redis sources, dataset validity, priority, and topology
fault state. The callable cluster status separately reports the local node/boot,
`NOT_READY`/`REBUILDING`/`READY`/`FAILED_STOPPED` state, a ready token only in
`READY`, and the terminal failure reason. Replica and Sentinel Pub/Sub
connections are registered in CLIENT metadata. Prometheus exposes per-worker
backlog, publisher queue, retention/backpressure, full-sync queue/session, and
connection metrics.

## Invariants, failures, and current limitations

- Role epoch, history ID, session ID, flow LSN, manifest logical epoch,
  committed partition replication epoch, database epoch, and target-local
  replication epoch are separate identity domains.
  None can substitute for another.
- A cluster-managed process accepts at most one replication-group assignment
  during one boot. Safe-source authority and readiness evidence are bound to
  the complete rebuild directive and target boot. A cluster source accepts
  only an exact authorized population handshake from its named target.
- Controlled failover authorizes preparation only after the candidate covers
  the old owner's drained stable frontier and records loss as `none`.
  An uncontrolled action selected after fencing may proceed without the old
  owner, chooses the best comparable eligible observation available to Meta,
  and records loss as `unknown`. A healthy action already authorized lossless
  by controlled failover may survive degradation with `loss=none`; every new
  or replacement uncontrolled action is `unknown`. Like Redis Cluster's
  asynchronous replication, acknowledged writes not present on the selected
  replica can be lost; no cross-node durable commit quorum is implied.
- All native flows continue together or full-sync together. A target publishes
  online only after all partitions and the all-flow cut validate.
- Applied progress is next-unapplied LSN per logical source flow. Ordinary
  event publication is lock-free and per-flow; cross-flow logical effects use
  bounded sequence validation so readers either obtain the whole vector or no
  snapshot. Heartbeat sampling revalidates the Ready context, token, and
  frontier identity after that lock-free read; a concurrent withdrawal omits
  the candidate. Transport fragments never enter candidate progress.
- A native full sync destructively resets every physical partition in place;
  it has neither a retained old active root nor a separate staging root. The
  target installs the complete all-flow cut vector before acknowledging any
  cut, never one flow cursor at a time.
- Replay never republishes itself, and a replica never performs authoritative
  active expiration.
- Runtime-only `kEphemeral` events consume normal publication and retention
  capacity but create no durable keyspace baseline. A replica may still issue a
  local `PUBLISH`; only a source forwards its PUBLISH events downstream.
- Meta-managed `PUBLISH`, including its `EXEC` form, is a slot-scoped runtime
  mutation. Controlled failover drains its authority guard and rechecks at
  replication publication before freezing the old source frontier. An `EXEC`
  capture freezes local subscriber membership, protocol encoding, and receiver
  count at each `PUBLISH` position, delays delivery until that durable or
  ephemeral publication cut succeeds, then makes one bounded enqueue attempt
  for each captured match even if authority changes while delivery is in
  flight. Later subscription commands cannot join or leave that captured
  publication; session closure and output backpressure retain their ordinary
  delivery behavior, while a rejected final check exposes neither a local
  message nor a replica-backlog event.
- Protocol size limits remain enforced. Accepted replication can exceed the
  soft memory budget and finishes every participant's effects. Retention
  pressure blocks new admission until ACK progress or, when configured not to
  backpressure, revokes a lagging consumer's coverage and forces its full sync.
  Neither policy drops an accepted mutation from otherwise valid history, and
  neither makes command replies wait for memory reclamation.
- Native cascading replication is unsupported. A node with an upstream rejects
  ordinary native downstream handshakes. Recovery-only export
  has a separate current FDS/action scope; replica apply never republishes
  upstream effects as new events.
- Meta-managed post-cutover topology asks every non-owner to follow the new
  Owner directly. It uses native CONTINUE, direct-parent HistorySwitch, or a
  destructive FULL, without a separate Meta rebuild operation. A former
  Owner freezes its source-domain cursor before retiring its old history.
- FULL storage record application relies on ReplicationManager closing and
  draining all command database gates before import, then keeping the entire
  population unreadable until the unified cut completes. It does not acquire
  those gates for each record. ONLINE command replay uses command database
  gates, preserving KEYS's two-pass response and FLUSHDB's exclusivity.
- Malformed, gapped, or divergent online command ingress, including frame
  identity/order, fragment reassembly, LRC1 decode, rendezvous, and
  command-apply failures, invalidates the whole continuation domain. Serving
  closes immediately, every flow is cancelled and joined, and a standalone
  target selects a fresh all-flow FULL; a cluster target discards the ready
  proof and waits for a fresh directive identity.
- The global publication-order slot has no fairness deadline, so one slow holder
  delays every later cross-worker write. A read-only `EXEC` with pattern keys
  needs the slot and every database at once and retries both without waiting.
- Redis PSYNC cursors and native continuation cursors do not survive restart.
  Durable target data does not imply crash-resumable replication history.
- A Meta-managed `ReplicationGroup`, its reset capability, and its ready token
  are current-boot state. Every such restart constructs a new `NOT_READY`
  group and remains LOADING. A consumed Clean Shutdown Proof permits fresh
  candidate evidence, while records alone require rebuild or explicit operator
  recovery; old directives, leases and ready tokens cannot reactivate serving.
- The callable `ReplicationManager` adapter does not receive or authenticate
  Meta messages and does not itself publish candidate state to a quorum.
  `MetaControlClientService` owns the authenticated session, while
  `NodeControlInstaller` is the sole topology/replication mutation seam.

## Verification and known gaps

`tests/replication_log_e2e_test.cpp` directly exercises source full-sync
capture, replacements and handoff, publisher admission, fragmentation,
capacity changes, retention backpressure, deterministic TTL effects, strict
replay, database barriers, and restart without backlog recovery.
`tests/meta_integration/gate_native_replication.py` exercises authorized native
FULL and Follow Owner with unequal worker counts, streamed collections, stream
consumer groups, absolute TTLs, transactions, Pub/Sub, WAIT, exact-once tails,
reconnects, tight publisher waterlines, backpressured shutdown, handoff ordering
and cancellation, and rejected corrupt or premature FULL completion. The
cluster-create and failover gates cover TLS, restart, authority withdrawal,
and recovery. Internal manager integration verifies DB15 export independently
of Meta management; the storage suite covers reset and disabled-DB recovery.
Managed Single gates verify all-DB isolation, cross-database COPY, stale reads,
FULL replacement of old database epochs, and the existing KEYS drain lifecycle.
The shared failover, Candidate Recovery and population-recovery gates carry
nonzero-DB values, copied collections and Stream consumer-group state through
restart, promotion and reparent.
`tests/cluster/README.md` inventories the model and manager safety checks.

`tests/redis_follower_smoke.py` uses real Redis for startup/command entry,
authentication, DB15 reset/import, transactions, Functions, reconnects, and
interrupted transaction replay. It verifies non-destructive native rejection,
including endpoint changes on reconnect, and ensures the initial PSYNC
connection is reused. `tests/redis_cluster_psync_e2e.sh` verifies overlapping
and incomplete slot coverage, same-generation full completion, incremental
replay, partial reconnect, replica membership changes, and master failover.
`tests/redis_scan_reader_e2e.py` runs RedisShake against authenticated Single
(DB0 and DB15) and a two-Group Meta-managed Cluster, including values and TTLs.
`tests/redis_export_e2e.sh` runs a real Redis replica through RDB overlap,
temporary disk backlog replay, online commands, transactions, Functions,
database selection, ACKs, and detach. Its fault modes verify restart reclamation
of a sealed temporary block and primary availability when the export disk
allowance fills.

Configuration and command tests cover the startup support matrix, removed
names, overrides, reporting, and independent client semantics and authority.
`tests/cluster/serving_generation_integration_test.cpp` uses a real Redis
upstream to verify that blocked commands, WATCH and KEYS cannot cross dataset
replacement. External Sentinel HA is outside the supported contract.
`tests/replication_command_test.cpp` covers legacy wire compatibility, wide
argument counts, malformed command bodies, individual argument bounds, and
streamed complete events larger than 1 GiB.

## Source map

| Claim | Repository source |
|---|---|
| Public roles, options, status, and manager boundary | `include/lavik/replication.h` |
| Single-group rebuild identity, safe-source authorization, logical/local epoch mapping, manifest/reset proof, readiness, clean recovery, and fail-stop contract | `include/lavik/replication_group.h`, `src/replication/replication_group.cpp`, `src/replication/population_recovery.h` |
| Callable cluster directive/status/source-authorization, failover prepare/activation, source pause, and follow-owner adapters; native control/data protocol, duplex online flow, role lifecycle, Function full sync, and reconnect behavior | `include/lavik/replication.h`, `src/replication/replication.cpp` |
| Redis AUTH/PSYNC consumption, RDB import, ordered replay, and slot topology coordination under the shared group owner | `src/replication/redis_replication.cpp`, `src/replication/replication_internal.h` |
| Redis PSYNC source, RDB snapshot queue, worker-stream merge, and disk-to-memory handoff | `src/replication/redis_export.cpp`, `src/storage/engine/redis_export_backlog.cpp`, `src/redis/server.cpp` |
| Lock-free live target Applied frontier and coherent cross-flow snapshots | `src/replication/replica_applied_frontier.h`, `src/replication/replica_applied_frontier.cpp` |
| Canonical command format and deterministic expiration effects | `include/lavik/replication_command.h`, `src/replication/command.cpp` |
| REPLICAOF/Sentinel commands, serving-generation fencing, blocking-wait invalidation, MSET publication admission/order, Function and PUBLISH capture, transaction/control capture, and trusted replay | `include/lavik/command.h`, `src/redis/command.cpp`, `src/redis/blocking_wait.cpp`, `src/redis/command_table.cpp` |
| Authenticated listener handoff and module construction | `src/redis/server.cpp` |
| Redis RDB Function catalog import/export and `FUNCTION2` encoding | `include/lavik/rdb.h`, `src/redis/rdb.cpp`, `src/redis/function_catalog.cpp`, `src/redis/data_worker_startup.cpp` |
| Pub/Sub delivery and connection/session state used by replicated PUBLISH and Sentinel | `include/lavik/pubsub.h`, `src/redis/pubsub.cpp`, `src/redis/server.cpp` |
| Runtime source-log and target full-sync interfaces | `include/lavik/storage/engine.h` |
| Durable catalog, full-sync invalidation, population eligibility, and promotion base | `src/storage/engine/system_state.cpp`, `src/storage/engine/init.cpp` |
| Backlog blocks, publisher/session queues, capture state, and target sync state | `src/storage/engine/impl.h` |
| Shared owner-local history block allocation, append and sparse lookup | `src/replication/log_block.h`, `src/replication/log_block.cpp` |
| Replica effect retention, origin-record export lookup, and shared worker quota | `include/lavik/replication_history.h`, `src/replication/replication_history.cpp` |
| In-memory append/read/fence/retention, capacity, invalidation, and control publication | `src/storage/engine/replication_log.cpp` |
| Manifest-filtered full-sync scanning, replacements, handoff, target reset/apply/promotion/abort, detached-index reclaim, cascade and DB-gate limitations | `src/storage/engine/replication.cpp`, `src/storage/engine/write.cpp` |
| Frame layout, event kinds, fragmentation, and checksums | `include/lavik/storage/format.h`, `src/storage/format.cpp` |
| Startup/runtime replication configuration, cluster fail-closed admission, and atomic CONFIG REWRITE | `app/lavik.cpp`, `include/lavik/server.h`, `src/config.cpp`, `src/redis/command.cpp`, `src/redis/server.cpp` |
| Native, group-model, cluster-startup/manager/generation/failure/protocol-guard/failover/follow-owner, log, MSET, Pub/Sub, Redis PSYNC/ScanReader, RDB, format, and configuration verification | `tests/replication_group_test.cpp`, `tests/cluster/cluster_invariants.cpp`, `tests/cluster/fault_harness_test.cpp`, `tests/cluster/population_integration_test.cpp`, `tests/cluster/replication_manager_integration_test.cpp`, `tests/cluster/serving_generation_integration_test.cpp`, `tests/meta_integration/gate_native_replication.py`, `tests/replication_log_e2e_test.cpp`, `tests/list_e2e_test.cpp`, `tests/multikey_e2e_test.cpp`, `tests/pubsub_e2e_test.cpp`, `tests/redis_follower_smoke.py`, `tests/redis_cluster_psync_e2e.sh`, `tests/redis_export_e2e.sh`, `tests/redis_scan_reader_e2e.py`, `tests/multi_exec_e2e_test.cpp`, `tests/rdb_test.cpp`, `tests/replication_command_test.cpp`, `tests/storage_format_test.cpp`, `tests/config_test.cpp` |
