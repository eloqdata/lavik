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

# Request and Redis serving

## Responsibility and boundary

This subsystem owns the Redis-facing connection lifecycle: incremental command
parsing, connection-level RESP2/RESP3 reply negotiation, per-connection state,
authentication and replication handoff, command classification, admission and
dispatch, Lua and Pub/Sub execution, Redis command handlers, and reply encoding
or streaming. Bycorf owns sockets and worker scheduling below the boundary.
Transaction coordination, durable records, and replication sessions remain
separate modules reached through explicit interfaces.

The RESP parser/reply builder and default-user password verifier form a small
shared library also used by Meta's Sentinel server. That server owns separate
sessions and its own command allowlist; besides connection commands, the
allowlist covers the leader-only Sentinel topology discovery verbs, answered
from Meta committed state. Sharing these primitives does not
share credentials or expose Data dispatch. Data AUTH, HELLO, and RESET remain
local connection operations, including in standalone deployments without Meta.

The implementation is split across shared protocol/session interfaces and
focused command families under `src/redis/`. `src/redis/command.cpp` is the
integration point for command admission, cross-worker routing, transactions,
storage calls, role control, and trusted replay.

## Connection lifecycle

`RedisService` is a Bycorf `TcpService`. On the Linux kernel backend, an optional
`--unixsocket PATH` adds a local RESP listener alongside TCP/TLS. One
worker accepts Unix connections and Bycorf distributes them across the data
workers. The socket has mode `0600` and belongs in a directory controlled
by the service user. The parent directory must deny group and other users
write access. Mode `0700` meets this requirement. Each accepted connection gets one
`ConnectionContext` in its serving coroutine. That context retains the selected
logical database, authentication and cluster-read state, negotiated
`RespVersion` in its reusable reply builder, `MULTI` queue, WATCH registrations,
socket and peer identity, client name, MONITOR subscription, the native
replication watermark used by `WAIT`, and optional `PubSubSession`. A
worker-local client record separately tracks data exposed by
`CLIENT`, including RESP version, client library name/version, subscription
counts, blocking state, and replication-session identity. All disconnect paths
return through one cleanup point which unregisters client, monitor, Pub/Sub, and
WATCH state. Peer EOF remains latched across asynchronous command work;
registering a blocking waiter after EOF immediately cancels it, including
waiters created by commands already buffered when the peer disconnected.

Meta-managed serving boundaries retire ordinary client connections, including
idle, blocking and Pub/Sub sessions. After authority admission closes, each
worker is notified to shut down all ordinary connections registered when it
handles the notification. Role or population replacement requests another
sweep. Recent reconnects may also be closed; no per-connection generation or
CLIENT ID cutoff is maintained. Workers inspect their current registry rather
than retaining old file descriptors. A local closing marker prevents further
buffered commands from dispatching once that worker starts cleanup. Shutdown
wakes blocked I/O and waiters; coroutine cleanup retains ownership until
in-flight work finishes, without waiting to flush replies.
Meta control and established native replication/donor sessions retain their own
lifecycles. Protocol handshakes remain ordinary clients until classified.

Connections established after a worker finishes its sweep can diagnose,
subscribe and receive ordinary
admission errors without being disconnected merely for those errors. They can
survive same-node reauthorization; a subsequent role transition retires them.
Pub/Sub reconnect/resubscribe is the client's responsibility and does not replay
lost messages. Moving subscribers away from a fenced old Owner requires its
role reconfiguration as well as reachable discovery and a serving new Owner.

`RedisService` applies one process-wide `maxclients` limit across its plaintext
and TLS endpoints before registering an accepted socket or starting TLS. The
limit and active count belong to the Redis protocol service; other Bycorf TCP
services such as the metrics HTTP endpoint do not participate. A
plaintext connection rejected at the limit receives Redis's max-clients error;
a TLS connection is closed without plaintext output or handshake work. Pending
TLS and replication handshakes consume slots because their eventual role is not
known before protocol negotiation. Every session owns its slot through TLS
setup and serving, so handshake failures and all disconnect paths release it.
An admitted socket gets TCP keepalive with a first probe after 300 idle seconds
and a close after three unanswered ones, so a client host that vanished cannot
keep its slot.
`CONFIG SET maxclients` changes admission immediately; lowering it below the
active count leaves existing connections intact and rejects new ones until the
count falls below the new limit. Lavik keeps 256 file descriptors outside the
client budget. Startup attempts to raise `RLIMIT_NOFILE` and reduces the
effective initial limit when the process hard limit is insufficient; a runtime
increase that cannot preserve the reserve fails without changing the live
limit.

Connections start in RESP2. `HELLO 2` or `HELLO 3` can combine protocol
selection with `AUTH` and `SETNAME`; validation finishes before authentication,
name, or reply-version state is changed. The selected version follows every
subsequent `CommandRequest` and `ReplyBuilder`. RESP3 handlers can therefore
emit native nulls, booleans, doubles, maps, sets, and push frames, while the same
logical replies retain their RESP2-compatible encodings on RESP2 connections.
Double replies and Lua command arguments use Redis 7.2 decimal conversion.
Replies preserve signed zero and normalize NaNs. Lua arguments use integer
zero for either sign of zero and preserve the NaN sign.
An `EXEC` retains its entry version for the outer aggregate header; a queued
`HELLO` changes later child replies and the connection version that remains
after `EXEC`.
`RESET` returns the connection to RESP2 and clears its selected database,
authentication, cluster-read, transaction, WATCH, native replication
watermark, and name state.

The service recognizes authentication and replication handshakes before
ordinary dispatch. An isolated native Lavik handshake is transferred to the
replication manager. Other authenticated traffic enters the request-drain gate
used by graceful shutdown. That gate stores a closed bit and active count in
one cache-line-isolated shard per worker. Normal traffic therefore mutates only
worker-local state; shutdown closes every shard before it waits, so an entry
racing closure is either rejected or remains visible to the drain.

## Request pipeline

1. `ReadCommandBatch` parses ordinary plaintext input directly from a Bycorf receive
   buffer on the owning worker. Command arguments own their bytes. A split
   delimiter or unparsed batch suffix moves into connection-local storage
   before the receive buffer is recycled. TLS supplies decrypted input through
   local storage. Large bulk bodies can instead receive directly into parser-owned
   argument storage after their first payload bytes arrive. The plaintext bulk
   read drains already-received buffers without waiting to fill the destination. Up to 128 parsed commands are
   retained in wire order.
   Ordinary connections collectively hold at most `maxmemory-clients`, which
   accepts an absolute byte size or a percentage of effective maxmemory and
   defaults to 5%. The effective limit is divided into fixed worker shares.
   This abuse-control quota is independent of retained-memory admission; the
   server does not reserve temporary request bytes against `maxmemory` a second
   time. Ordinary reads admit received bytes; direct bulk reads admit bounded
   destination windows before allocation. Prepaid bytes become received-byte
   charges without a second admission, and unread reservations are released
   on connection teardown. Parsed wire bytes follow their command until
   execution finishes, while blank input is retired as soon as the parser
   returns to its idle state. The
   offending connection receives an error and closes when its worker's share is
   exhausted. Zero disables this client-specific limit. As in Valkey, every
   nonzero process-wide client allowance has a 128 KiB
   floor so an intentionally tiny or already-exhausted maxmemory still permits
   administrative and shrinking commands. Commands queued by `MULTI` retain
   their charge until `EXEC`, `DISCARD`, `RESET`, or connection teardown because
   their argument storage remains connection-owned after the `QUEUED` reply.
   Independently, `client-query-buffer-limit` bounds the wire bytes retained
   while one connection incrementally assembles a command. It defaults to 1
   GiB and, like Redis, accepts an absolute value from 1 MiB through
   `LONG_MAX`. Both receive paths assemble arguments into shared command byte
   storage; offset/length entries identify individual arguments. Readers borrow
   views of completed arguments without materializing another argument array.
   Completed pipelined and `MULTI` commands remain governed by
   `maxmemory-clients` after parser ownership ends.
   `CONFIG SET client-query-buffer-limit` updates a process-wide
   atomic. Existing connections refresh it once per socket-read parsing round
   and before committing a direct read, so a partially read command is checked
   against the new limit when more bytes arrive.
   The connection embeds one fixed-address argument storage object. Parsing
   borrows it when free; commands retained concurrently by a pipeline or MULTI
   own additional independent objects. Queueing and request handoff transfer
   handles without relocating arguments. Completion or abandonment clears the
   embedded slot or deletes an additional object outright. The connection
   may retain its packed byte capacity across requests subject to its Data
   worker's retained-memory admission and its share of `resp-buffer-cache-limit`.
   The cache has its own quota independent of in-flight request bytes. A failed
   cache admission leaves the current request usable through completion.
   Worker-local maintenance samples peak demand and reclaims idle or underused
   capacity in bounded batches. A live handle keeps its bytes through completion.
   The connection outlives every handle borrowing its embedded storage,
   including queued MULTI commands. Cross-worker execution borrows the request
   until the originating worker's await completes, so releasing arguments needs
   no cross-worker return queue. Without externally supplied storage, parser
   results own their storage independently and may outlive the parser.
2. `BuildCommandRequest` resolves case-insensitive static metadata from the
   command table and copies the connection's current database ID into the
   request.
3. `DispatchCommand` handles connection-level transaction and client state,
   attaches the connection's reply version, then records legacy dispatch metrics
   and eligible slow-log entries around the dispatch result. Logical command
   results have a separate lifecycle, ending at execution completion or streamed
   reply producer completion; immediate session gates observe their own results.
4. `DispatchCommandImpl` runs the readiness and ownership admission gates.
   The replication LOADING gate rejects non-whitelisted commands while a
   standalone replica syncs or a cluster node rebuilds its Meta-authorized
   population. When cluster mode is enabled, the cluster admission gate runs
   next and independently decides from the committed `cluster::ServingState`
   whether to serve locally, serve a stale replica read, redirect with MOVED,
   or refuse with CROSSSLOT, CLUSTERDOWN, LOADING, or a controlled-failover
   `TRYAGAIN`. Cluster mode disables the
   standalone replica-MOVED shim: a population source transfers data but never
   supplies client-routing authority. The cluster gate also runs at `MULTI`
   queue time so a rejected command aborts the queued transaction. Managed
   Single uses the same Group authority without redirects. Only writes retain
   their admission snapshot and key slots for execution checks; all reads,
   including Single multi-shard reads, borrow the worker's snapshot without
   retaining it.
5. `ExecuteCommand` and `ExecuteAdmittedCommand` reserve replication publisher
   capacity for source writes before database/key work. Eligible single-key
   writes are moved directly to their owner so admission and mutation share the
   owner-local fast path.
6. `ExecuteCommandBody` enforces replica write policy and memory admission,
   manages database and replication gates, then calls the relevant local,
   storage, transaction, blocking, RDB, or administrative handler. Admitted
   reads in either managed mode never recheck authority; after DB admission
   and worker hops they revalidate only the serving-generation population
   fence. Admitted writes re-check their authority against the current
   `ServingState` after these outer admissions and before the handler runs;
   transactional writes also re-check per shard through a validator hook on
   `tx::Transaction`. Because a handler can still suspend on key/store locks,
   reads, or block allocation, every logical keyspace write carries a
   storage-neutral `MutationPrecondition`. `StorageEngine` evaluates it after
   that preparation and immediately before invalidating WATCH or changing the
   staging buffer/index; rollback, background maintenance, and replica replay
   do not depend on client authority.
7. The dispatch context selects the reply builder at compile time. Network
   handlers use the connection's RESP builder. The
   [embedded host](17-embedded-host.md) instantiates the same handlers with
   a typed destination. The network service writes a normal encoded reply,
   a direct storage-backed value,
   owned composite fragments, or bounded chunks. Composite MGET and finite
   client EXEC replies retain independently encoded frames through bounded
   vectored writes. Small contiguous pipeline replies are coalesced up to 64 KiB.
   On ordinary request/reply connections, the serve loop reads no further
   commands while a reply waits for the socket, so a peer that does not read
   holds at most one non-transactional command batch and its current reply;
   commands queued inside `MULTI` remain retained in `ctx.queued_` under
   `maxmemory-clients` accounting across batches. Subscribed RESP3 connections
   use separate reader and writer coroutines, so command reads continue while
   replies are queued. On ordinary connections, non-streamed replies have
   no write stall deadline.

## Command metadata and routing

`CommandSpec` is the central static classification for supported commands. It
records arity, key positions, write/read behavior, whether a command can span
workers, whether it fans out globally, whether it participates in a database
gate, whether key locations are argument-dependent, and whether it may block.
`DetermineKeys` validates static and movable key ranges before transaction or
owner routing.

The selected database is request data, never ambient worker state. Storage
chooses an owner from the key's Redis hash-slot partition. Commands with one
owner can execute locally or through one Bycorf cross-worker submission.
Eligible standalone disk GETs first try an admitted index snapshot and physical
read on the connection worker; contention or unsupported storage representations
fall back to owner dispatch. Transaction callbacks retain owner routing.
Commands needing atomic access to several keys build a `tx::Transaction` and
execute one or more shard callbacks. Global commands explicitly collect from or
coordinate all workers.

`LAVIK.HREPLACE key field value [field value ...]` is a Lavik-only RESP
extension: it atomically replaces the entire field set of an existing Hash,
preserves the absolute key expiry, and returns `OK`. Missing/expired keys return
RESP null without a write; another live type returns `WRONGTYPE`. At least one
field/value pair is required, duplicate fields use the last supplied value,
and field/value limits match HSET. It participates in ordinary key routing,
memory admission, WATCH, EXEC/Lua and replication. HSET/HMSET retain their
standard merge semantics. Redis SDKs can invoke the extension through a raw
command API; ordinary Redis does not recognize the command.

When cluster mode is enabled, the same hash slot is also a node-level routing
decision made before any worker routing: every key of a request must hash to
one slot (hashtags keep multi-key commands usable), that slot must belong to a
granted local group, and anything else is redirected to the owning node or
refused. Multi-key commands, `MULTI`/`EXEC` unions, and Lua declared keys all
obey the single-slot constraint. The worker mapping inside the owning node is
unchanged. See [Cluster data plane](06-cluster-data-plane.md).

Standalone collection reads can use a command-table opt-in to capture one
compact value on the connection worker before the owner hop. Their existing
handlers parse arguments and evaluate that immutable payload without accessing
owner-local state. Exclusive GET results frame their String payload in place;
shared immutable results keep per-request headers and tails through partial
vectored writes and release their handle on send completion or disconnect.
Ineligible records
fall back to the owner, while EXEC/Lua and multi-key operations keep their
transactional paths. The shared admission and physical lifetime contract is
specified in [Storage reads and pins](04-storage-and-recovery.md#reads-and-pins).

`LAVIK.PIN key` and `LAVIK.UNPIN key` change instance-local String residency.
They return one for a change and zero for a missing key or unchanged state.
PIN rejects other value types with WRONGTYPE. `LAVIK.ISPINNED key` returns
one only for a live resident String. These owner-routed commands are excluded
from scripts and transactions. They have no keyspace or replication effects.
In `INFO MEMORY`, `pinned_keys` counts all attached pins. Inline values
are accounted through the index entry arena. `pinned_memory_bytes` counts
separate resident allocations, including versions still retained by replies
or undo.

MGET acquires all requested keys in one shared-lock transaction and preserves
their argument positions in the assembled reply. Each participating shard
passes its local keys to `StorageEngine::BatchGetLocked`. Resident Strings copy directly into their result positions. Ordinary-size
compact on-disk values use bounded waves on the submitting worker, joining matching
physical reads before acquiring another arena range. The wave bounds logical
entries as well as arena usage because shared followers need no new range.
One completion barrier covers both producers and followers; each entry then
validates its own logical context. All result handles are released before a
relocation retry or the next wave can suspend. Oversized, external, in-memory,
remote-owner, and stale-location cases use the complete single-key reader,
including its bounded chunked path when a full record cannot fit the arena.

Top-level blocking List and Sorted Set writes and `XREADGROUP` release database
admission while waiting and reacquire it for each concrete attempt. In
Meta-managed mode they also re-validate authority on every attempt: the
admission proof the request carries is re-registered against the current
publication fingerprints — a few atomic loads when nothing changed — and a
fresh proof is captured only after a publication invalidated it. The in-flight
guard is released before waiter registration or sleep. A waiter woken after a
fence or role change fails this re-admission terminally, so a fenced old owner
never consumes elements; dormant waiters are not actively answered on
authority-only changes, and client-facing connection invalidation after
authority loss is handled separately. Immediate EXEC and Lua forms do not wait
and stay within their enclosing authority window. Read-only `XREAD` and keyless
`WAIT` register no mutation guard. The waiter registry and readiness events are
implemented in the Redis subsystem, while storage remains the source of truth
checked after wakeup. This attempt-scoped ownership lets fencing drain
promptly even when a client waits without a timeout.

Blocking writes reserve replication publisher capacity before taking DB/key
holds and release it before waiting for data. Once the initial lookup finds
no data and registers a waiter, a timeout, client unblock, or disconnect
interrupts a retry waiting for publisher capacity. The command checks for a
terminal wake again before starting the mutation. A completed pop keeps its
result. `XREADGROUP` also releases capacity before retrying a closed DB gate,
so a dormant consumer cannot retain a FULL snapshot's UNSTARTED partition
guard. Its refreshed authority proof reaches the outer reply finalizer, so
partial cross-worker refusal disconnects instead of reporting a retryable error.

External data commands capture the replication manager's packed
serving-generation/open token at dispatch and revalidate it after obtaining
database admission. This includes ordinary shared-gate commands and commands
that establish their own exclusive cut: FLUSH, KEYS, and SAVE/BGSAVE validate
after closing and draining their target database gates, before mutation, reply
commitment, or snapshot capture. Blocking List and Sorted Set loops and the
Stream loop repeat the check on every wake. A role transition away from a
serving population first closes and advances the generation, then broadcasts a
wake to every worker-local blocking registry. A request admitted against the
old population therefore exits with LOADING or TRYAGAIN instead of examining
the replacement population. WATCH holds shared database admission across its
cross-worker registrations and liveness reads, so reset either waits and then
dirties those registrations or wins first and makes WATCH reject its stale
generation before registering. Each registration also retains that generation;
EXEC treats a later generation mismatch as a watched-key modification even if
the replacement has identical key liveness. KEYS keeps its exclusive database
gate through both passes, counting matches and then streaming their names in
bounded batches. Both passes use one timestamp taken after active operations
drain and expiration pauses. A slow reader can delay population replacement
until the reply completes or the connection closes. Meta-managed client
retirement can disconnect the reader and release the gate.
Opening a completed population publishes the role before the open bit. Trusted
replication-origin commands bypass this client fence because they are the work
that constructs the closed population.

Worker zero owns RDB backup scheduling. `SAVE`, `BGSAVE`, and `LASTSAVE`
requests arriving on other workers submit their control step there, while an
active backup fans snapshot capture and scanning back out to every data worker.
SAVE keeps ordinary clients suspended until the RDB finishes; workers continue
servicing control and replication tasks. BGSAVE releases database gates after
snapshot capture and reports completion through LASTSAVE and INFO persistence.

The startup option `rdb-read-concurrency` (1–32, default 1) limits in-flight
small String reads per worker during file backups. It does not reserve IOPS
for clients. The default processes one key at a time. Higher limits enable
batched scans, concurrent reads, and a single queue insertion for multiple
complete entries. Each worker checks the snapshot version's type and size
under the key lock and drains all reads before releasing the batch. Large
entries and streamed collections retain exclusive output ownership across
fragments so other workers cannot interleave their bytes.

Concurrent RDB saves are rejected, including BGSAVE SCHEDULE, following Redis
7.2.14. BGSAVE in EXEC schedules one immutable request context behind the
transaction's completion, so its snapshot includes later transaction writes.
SAVE is forbidden in MULTI, and SAVE/BGSAVE are forbidden in Lua and Functions.
A captured backup retains the existing lifecycle across authority and role
changes; destructive population replacement invalidates any snapshot whose
indexes it replaces. Shutdown cancels a background save and lets SAVE finish.
The client of a SAVE that runs for more than 5 seconds after the signal still
loses its connection before the reply, like every client that waits then.
Failed and cancelled exports do not publish a partial RDB.
Configured `save <seconds> <changes>` policies are alternatives whose time and change
thresholds must both hold. If at least one policy exists, a one-second
worker-zero coroutine evaluates them using low-frequency collection of the
worker-local change counters; no timer coroutine exists when automatic saves
are disabled. Successful snapshots advance each worker's saved cut, so
mutations after the snapshot cut remain eligible for a later automatic save.
Shutdown disables new policy-driven saves and lets the background policy timer
exit at its next wakeup. It cancels an active or scheduled background job and
joins it before the storage flush.

## Session and transaction behavior

- Requests from one connection are dispatched sequentially, so `SELECT` and
  pipelined commands observe wire order.
- Successful source commands that may publish a native event invalidate the
  connection's cached replication watermark. `WAIT` lazily fences every
  worker publisher and then counts a native replica only when all of its flow
  ACK cursors cross that history-local vector. Repeated waits without another
  write reuse the cut. A blocking `WAIT` uses the keyless client-wait registry
  so deadlines, disconnect cancellation, and `CLIENT UNBLOCK` share the same
  lifecycle as collection waits. A persistent connection-close flag also
  covers disconnect or serving retirement during asynchronous fence capture,
  before registration exists. Replicas reject `WAIT`. Inside `EXEC`, `WAIT` performs only an
  immediate check; blocking on an envelope that cannot publish until the
  transaction commits would deadlock the transaction with itself.
- `MULTI` queues structurally validated `CommandRequest` objects with their
  database IDs; argument-dependent validation can remain deferred to `EXEC`.
  `EXEC` acquires database admission separately from the union of queued
  and watched keys. A command such as `RANDOMKEY` needs admission without
  contributing a lock. If the union is empty, `EXEC` runs the queue without
  a storage transaction. Both paths preserve response order.
- WATCH state is registered on key owners and is released after `UNWATCH`,
  `DISCARD`, an `EXEC` outcome that consumes the queued transaction, or
  connection close.
- Commands applied from a replication stream carry `replication_origin_`.
  They bypass client role checks where appropriate and cannot publish another
  replication event.
- The reply builder is connection-owned and valid only until the current
  socket write. Direct disk replies keep their read lease; composite replies
  own their fragments until all writes finish, and unbounded replies use a
  chunk source. On ordinary connections, the watchdog for a streamed reply
  resets its timer only when a full write segment completes. Partial writes
  within a segment do not reset it. After 30 seconds without a completed
  segment, Lavik logs a warning and shuts down the connection so teardown
  releases any database gate or snapshot.
  Negative-count random replies retain a charged, immutable command-time
  snapshot (including inside `EXEC`), without retaining DB/key locks during
  socket backpressure. Their encoder limits each output chunk to 1 MiB and
  preserves a bulk-string cursor across chunks; disconnecting destroys the
  snapshot and its retained charges.

## Lua scripts and Functions

Each Bycorf worker lazily owns one persistent `LuaWorkerRuntime`. It retains the
Lua VM, compiled script closures, and locally installed Function libraries;
source bodies and canonical metadata have process-wide ownership. `SCRIPT
LOAD`/`FLUSH` update every worker's script index. Script-cache mutations are
serialized with each other and finish their worker fan-out before replying,
but concurrent `SCRIPT EXISTS` or `EVALSHA` lookups do not join that mutation
guard and can temporarily observe the per-worker transition.

`FunctionCatalog` owns the deeper Function lifecycle. A mutation constructs a
complete hidden runtime on every worker, verifies identical metadata, commits
the canonical `FUNCTION DUMP` to storage, and only then swaps the runtime and
process-global maps. Function catalog reads, mutations, RDB installation, and
promotion capture share its guard. Startup restores and validates the
durable catalog before Redis readiness when one exists; a fresh set starts
with the canonical empty catalog without allocating a durable root. Full
ownership, persistence, replay, and failure behavior are described in the
[Function catalog](07-function-catalog.md) document.

`EVAL`, `EVALSHA`, their `_RO` variants, `FCALL`, and `FCALL_RO` derive their
key set from `numkeys`. The command layer acquires those declared keys through
one transaction before starting Lua. The `_RO` command variants use shared
holds. Ordinary `EVAL`, `EVALSHA`, and `FCALL` use exclusive holds except
when admitted as read-only calls on a disconnected Single replica.
A script declares its flags in an optional
`#!lua flags=...` first line, and they are checked before it runs exactly like
those of a Function. When a disconnected Single replica refuses stale reads,
only scripts and Functions declaring both `allow-stale` and `no-writes` may
run. All six invocation forms then use read-only admission and shared holds.
Keyed commands inside Lua still fail, and no flag permits execution while the
dataset is loading. Without a header, an EVAL script has no such exemption.

Calls made through `redis.call` or
`redis.pcall` own arguments extracted from the Lua stack and transfer that
owner into the command request for keyed execution inside those retained holds.
Argument ownership survives VM suspension and cross-worker execution.
Undeclared keys and global, administrative, nested scripting, or otherwise
unsafe commands are rejected. Blocking list and sorted-set pops
and moves reuse the transaction's locked EXEC helpers for one immediate
attempt; they never register a waiter. `XREAD` and `XREADGROUP` similarly use
one locked read when `BLOCK` is absent and reject an explicit `BLOCK` option.
`WAIT` validates its ordinary arguments but never registers a waiter: it
checks the connection's pre-script replication watermark immediately, and
returns zero after any write in the current invocation because that write's
replication envelope cannot publish until Lua returns and commits.
For the same deterministic-replication reason, `SORT` over a Set with a
constant `BY` pattern forces alphabetic ordering in scripts. SORT_RO uses the
same ordering and can read BY/GET pattern keys included in the outer script's
declared key set. Other derived keys remain rejected: the held transaction
cannot acquire additional locks without risking a dependency cycle.
For EXEC containing SORT_RO pattern reads, the command layer instead owns an
exclusive database cut across the whole transaction and quiesces expiration.
This allows patterns to observe earlier transaction writes without extending
its static key lock set. The cut trades concurrent database access for atomic
execution of this uncommon dynamic-key case; ordinary sorting and scripts
retain their keyed paths. Under sustained contention, pattern EXEC can return
TRYAGAIN before any child effects after a five-second cut-acquisition window;
this bounds admission retries, not publisher-capacity or disk I/O waits.
Unsuccessful attempts release publication order and reserved capacity so FULL
and already admitted commands can progress. Cluster SORT_RO follows Redis
7.2.14 and rejects wildcard BY and every GET option, including GET #.
Write effects, blocking notifications, durable transaction receipts, and
replication effects remain attached to the outer invocation rather than
becoming independent commands.

Cached closures share VM globals, so Lua invocations are serialized per worker
even when a script yields to execute a command on another owner. They enter the
worker's VM in arrival order, and only the next one polls for it. The persistent
global table and its lookup metatable are recursively read-only; reads of
absent globals fail instead of returning nil, matching the Redis sandbox and
preventing scripts from probing disabled libraries. Ordinary commands do not
take this worker-local Lua gate. An invocation holds its database admission
and declared keys before it waits for the worker's VM. A newly compiled script
is published to every worker under the process-wide Function guard while its
invocation owns the VM, so nothing may wait for a VM while it holds that guard.
`FCALL` does not take the guard. It resolves its Function in its worker's own
runtime and avoids only the short swap to a new catalog: it gives the VM back
until the swap has reached every worker, then queues again. A catalog change
therefore holds up neither cached scripts nor Functions. Once an invocation
exceeds
`lua-time-limit`, however, a process-wide busy flag makes ordinary non-replay
commands return `BUSY`; the matching `SCRIPT KILL` or `FUNCTION KILL` and
`FUNCTION STATS` bypass the ordinary execution gates and remain admissible.
From then on the invocation gives its worker a turn after every 100,000 Lua
instructions, so a kill can arrive on any connection. Only one long call of a C
library function, such as a slow pattern match, holds the worker until it
returns.

Lua 5.1 cannot yield below a C function, so an invocation runs on a C stack of
its own (`src/redis/script_stack.h`), which the worker reuses for the next one.
`redis.call` and the instruction hook leave that stack for the worker's. Both
therefore work at any depth of `pcall`, coroutines, library callbacks and
metamethods, and all coroutines of an invocation share its instruction hook. An
invocation that is destroyed while suspended drops its stack without unwinding
it, so nothing on that stack may own memory. A nested `load(reader)` keeps
its scanner buffer on the Lua thread until parsing finishes or the thread
is collected.

The global `pcall` follows Redis 7: a caught error table with an `err` field,
such as an error of `redis.call`, is returned as that text.

An invocation that has written or came from replication cannot be killed in a
way that would expose partial effects. Process shutdown follows the same rule
and waits for such an invocation.

## Pub/Sub mode

Channel and pattern indexes are worker-local. `PUBLISH` fans out to every
worker registry and counts live matching subscriptions after membership is
rechecked on the destination worker. Encoded RESP2 and RESP3 message bodies are
shared between recipients where possible; each session receives frames in its
negotiated version. A source-side `EXEC` that must await replication captures
the matching sessions, protocol encodings, and receiver count at the
`PUBLISH` command's position. It makes those captured frames visible only after
replication publication succeeds, so later subscription changes in the same
transaction cannot reorder delivery.

In cluster mode `PUBLISH` derives the channel's hash slot and is a runtime-only
mutation even though it writes no durable key. It therefore participates in
authority admission, in-flight draining, final publication recheck, and EXEC's
mutation union. During a controlled failover it returns `TRYAGAIN Failover in
progress`; a publication that already crossed admission either completes under
the drained old-owner generation or fails its final authority check before
replication publication and local delivery. Subscription delivery itself does
not hold mutation authority.

After the first subscription, the connection enters a two-coroutine serving
mode. A dedicated reader continues parsing allowed commands and enqueues their
replies, while the original serving coroutine is the only socket writer and
drains both command replies and published messages. On exit or failure the
writer closes the session and joins the reader before connection cleanup.
RESP2 subscribed clients are restricted to subscription management, `PING`,
`QUIT`, and `RESET`; RESP3 subscribed clients can continue issuing ordinary
commands while push messages are interleaved by the single writer.

Output is bounded rather than silently dropped: a session queue holds at most
10,000 data frames, and all sessions on one worker share a 128 MiB pending-byte
budget. Exceeding either limit closes the slow subscriber and shuts down its
socket, preventing Pub/Sub delivery from consuming unbounded worker memory.

## Administrative compatibility and observability

SLOWLOG uses one bounded, single-owner ring per worker. Command completion
records eligible non-blocking commands after dispatch, redacts credentials,
and bounds copied arguments. Unknown commands are not recorded, because their
credentials cannot be recognized. `SLOWLOG GET` merges worker snapshots by a
global entry ID. Its threshold and capacity are runtime-configurable. `CONFIG
RESETSTAT` visits every worker and clears command and input-error counters; it
does not alter data or persistence dirty state. The successful `config|resetstat` command is
recorded after the reset traversal returns, but the traversal does not globally
quiesce requests, so concurrent commands can also contribute post-reset
samples.

Online command diagnosis is independent of SLOWLOG and command statistics.
Requests own bounded trace leases through reply send completion; cancellation
retires the lease and detached work cannot outlive it with a diagnostic borrow.
Parallel workers own their mutable timing state. Completion joins foreground
work and freezes immutable snapshots before history or log publication.
Runtime selection has a deadline, sampling probability and
server-total threshold. Prometheus exposes conditional stage histograms, and
`LATENCY TRACE` exposes bounded recent records. A separate logging thread owns
the rotating diagnostic JSONL sink; output is lossy and never blocks request
workers. The consumer sleeps until records are published or shutdown is
requested. Disabling log output leaves histograms and recent history active.
The shared RESP library is independent of the diagnostic runtime. See the
[diagnostics runbook](../operations/metrics.md#online-latency-diagnostics)
for collection, retention and stage semantics.

Redis commandstats and execution time are owned by the coordinating worker and
snapshotted through `SubmitTo`. Static command/subcommand identities bound the
per-command counters. Global errorstats uses a separate fixed RESP-prefix
vocabulary; custom prefixes share `OTHER`. Reply builders classify the prefix
when constructing errors and carry outcome metadata across workers. EXEC reduces
shard work into one result per logical child, separate from its parent. Lua error
objects preserve whether the child error was already counted, so propagation
can fail the parent without duplicating global errorstats. Replication and
background work do not enter client command accounting.

Lazy reply sources retain their observation until producer completion or failure;
abandonment does not complete a call, and socket writes do not change a completed
outcome. INFO and Prometheus use the same owner-local counters. Sparse snapshots
carry observed numeric command and error identities. INFO omits histograms and
collects only the requested commandstats/errorstats fields. Prometheus emits all
four fields for observed commands and a zero baseline for its small global error
vocabulary. Reset clears command and error observations and permits in-flight
completions after each owner's reset. The legacy dispatch counters and histogram
retain their original boundary, including dispatch-time rejections and MULTI
queue replies, without additional calls for EXEC/script children. See
[metrics](../operations/metrics.md) for external counting and timing semantics.

The external replication command surface accepts only Redis/Redis Cluster
upstreams. `REPLICAOF` and `SLAVEOF host port` complete AUTH/PSYNC before changing
roles or retiring an existing subscription; `ADDREPLICAOF` additionally checks
matching master slot layouts and disjoint slots; callers select the cluster. All Meta-managed nodes reject these
commands, including `NO ONE`, independently of client mode. Lavik native
relationships are established by Meta Follow Owner.

The retained management-only `MULTI`/`EXEC` handling preserves command order and
individual replies; it never bypasses these management checks. `CONFIG REWRITE`
persists the current single-upstream configuration and priority while preserving
startup Meta seeds and identity settings. External Sentinel control of Lavik HA is
outside the supported deployment contract.

`CONFIG GET/SET maxclients` exposes the live connection limit, while `INFO clients`
reports it alongside the active client gauges. The startup
`maxclients` directive and command-line option establish the initial value.

## Failure and backpressure behavior

Parse errors are returned to the connection and end that malformed session.
Command errors are encoded as Redis errors without stopping unrelated
connections. Storage and transaction failures are converted at the command
boundary; trusted replication replay instead treats command errors as apply
failures so a flow cannot acknowledge partial work.

Managed FLUSH commands use the receiving node's Group authority without a
synthetic key or empty-slot bypass. They acquire publisher admission and the
cross-flow publication order, close the entire target DB set, drain existing
operations, then register a Group in-flight guard. Preparation allocates the
history-bound all-flow barrier before storage validates authority at the first
epoch write. The DB gates and Group guard remain held through commit, detach
and publication. Later authority changes do not replace successful completion
with a retryable refusal. After logical commit, gates and ordering/drain guards
are released before detached-index reclamation; SYNC waits for that retirement
and ASYNC only starts it. Existing storage errors propagate in both modes,
without retrying or rolling back completed clearing.

Replication publisher admission occurs before database gates and key locks so
a slow replica cannot suspend a write while holding state required by
`FLUSHDB` or a full-sync cut. Memory-growing commands use the sampled memory
guard before execution. Graceful shutdown closes admission, drains active
requests, and only then asks storage for its final durable flush. A client that
does not read its reply or waits in a blocking command, or a script that only
reads, cannot hold it back: after 5 seconds the client sockets are shut down and
such scripts end with the `SCRIPT KILL` error. A script that has written still
delays shutdown until it ends. So does an `EVAL`, `EVALSHA`, or `FCALL` that
declares keys and shares its `EXEC` with another command that may write, even if
it has not written yet: `EXEC` continues after a failed command and would commit
without the writes of the script. Another script counts as a command that may
write, unless it is a read-only variant. `SCRIPT KILL` and `FUNCTION KILL` do end
such a script as long as it has not written, and the `EXEC` then continues.
After Bycorf
has torn down a worker's I/O and coroutine frames, its native-thread service
finalizer releases that worker's remaining `StorageEngine` state; worker-owned
indexes are never destroyed from the shutdown thread.

A locally admitted write also captures the replication role epoch before
routing. After it acquires ordinary, blocking, multi-database, EXEC, or FLUSH
database admission, it revalidates that epoch before mutation. A write delayed
across demotion and promotion returns `TRYAGAIN`; it cannot enter the new child
history using the publication decision from the old role.

## Verification

Parser and version-aware reply encoding are unit-tested independently. The
command-table tests cover kind lookup, flags, arity, and movable key extraction.
E2E binaries exercise HELLO/RESP3 and Pub/Sub through the Pub/Sub suite, Lua
through the transaction suite, bounded batched MGET through the multi-key
suite, SLOWLOG, `RESETSTAT`, and command-outcome accounting through the metrics
suite, Sentinel failover,
multi-key atomicity, `MULTI`/`EXEC`/WATCH, TTL, collections, RDB
import/export/backup, replication logs, and Redis PSYNC behavior through the
real server executable.

## Source map

| Claim | Repository source |
|---|---|
| Bycorf service integration, pre-TLS connection admission, connection setup/cleanup, parsing loop, batching, reply paths, and handshake transfer | `bycorf/include/bycorf/net/tcp_service.h`, `bycorf/src/net/tcp_service.cpp`, `src/redis/server.cpp` |
| Per-connection database, authentication, reply version, MULTI, WATCH, monitor, Pub/Sub, and client identity state | `include/lavik/session.h`, `include/lavik/resp_version.h` |
| Incremental RESP parser and version-aware reusable reply builder | `include/lavik/resp.h`, `src/redis/resp.cpp` |
| Fixed argument storage, exclusive handoff, and embedded/independent ownership | `include/lavik/command_args.h`, `include/lavik/session.h`, `src/redis/server.cpp` |
| Command request/reply contracts, dispatch, replay, and gate interfaces | `include/lavik/command.h` |
| Static command classification and key extraction | `include/lavik/command_table.h`, `src/redis/command_table.cpp` |
| Admission, controlled-failover pause, role checks, database/replication gates, transaction integration, PUBLISH fencing, routing, and replay | `src/redis/command.cpp`, `src/redis/blocking_wait.cpp` |
| Cluster admission gate, CLUSTER subcommands, and discovery replies | `include/lavik/cluster/`, `src/cluster/`, `src/redis/cluster_command.cpp` |
| Final logical-mutation precondition and WATCH/publication seam | `include/lavik/storage/engine.h`, `src/storage/engine/write.cpp`, `src/storage/engine/hash_tree.cpp` |
| Type-family command handlers | `src/redis/string_command.cpp`, `src/redis/list_command.cpp`, `src/redis/hash_command.cpp`, `src/redis/set_command.cpp`, `src/redis/zset_command.cpp`, `src/redis/stream_command.cpp`, `src/redis/sort_command.cpp` |
| Blocking waiter ownership and wakeups | `src/redis/blocking_wait.h`, `src/redis/blocking_wait.cpp` |
| Worker-local Lua VM, script cache, Function runtime staging, invocation state, and command re-entry | `src/redis/lua_eval.h`, `src/redis/lua_eval.cpp`, `src/redis/script_stack.h`, `src/redis/script_stack.cpp`, `src/redis/command.cpp` |
| Durable process-global Function catalog lifecycle | `src/redis/function_catalog.h`, `src/redis/function_catalog.cpp`, `src/storage/engine/system_state.cpp` |
| Pub/Sub session queues, worker-local registries, fan-out, and subscribed connection serving | `include/lavik/pubsub.h`, `src/redis/pubsub.cpp`, `src/redis/server.cpp` |
| SLOWLOG shards, command-stat reset, and client/Sentinel administration | `include/lavik/slowlog.h`, `src/redis/slowlog.cpp`, `include/lavik/metrics.h`, `src/metrics.cpp`, `src/redis/command.cpp` |
| Redis commandstats, global errorstats, and typed error provenance | `include/lavik/command_outcome.h`, `include/lavik/error_detail.h`, `include/lavik/resp.h`, `include/lavik/metrics.h`, `src/metrics.cpp`, `src/redis/command.cpp` |
| Redis RDB import/export and backup commands | `include/lavik/rdb.h`, `src/redis/rdb.cpp`, `include/lavik/rdb_collection.h`, `src/redis/rdb_collection.cpp`, `src/redis/backup.h`, `src/redis/backup.cpp` |
| Parser, metadata, configuration, max-client admission, and end-to-end command coverage | `tests/resp_test.cpp`, `tests/command_table_test.cpp`, `tests/config_test.cpp`, `tests/multikey_e2e_test.cpp`, `tests/multi_exec_e2e_test.cpp`, `tests/pubsub_e2e_test.cpp`, `tests/metrics_e2e_test.cpp`, `tests/redis_follower_smoke.py`, `tests/list_e2e_test.cpp` |
