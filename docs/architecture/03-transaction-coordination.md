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

# Transaction coordination

## Responsibility and boundary

The transaction subsystem serializes conflicting key access across Lavik's
worker-affine storage shards. It provides shard-local shared/exclusive locking
for ordinary storage operations, a txid-ordered wait queue for contention, and
a coordinator for commands that must hold keys on several workers or across
several callback hops. Storage background work uses the same arbitration path
as client commands, so expiry, replica apply, backup, and reclamation do not
bypass foreground key locks.

This subsystem owns runtime ordering, not stored values or durable commit
decisions. A `tx::Transaction` scheduling id orders queue entries only. Atomic
multi-key writes separately use `storage::TxShardWrites`, undo journals,
durability fences, and `kTxCommit` records owned by the command and storage
subsystems. Both kinds of identifier come from `TxRuntime::next_txid_`, but
one allocation does not serve both roles. Grouped storage independently
allocates publication revisions from the same counter after logical page
preparation; those revisions do not identify commit decisions.

## Interfaces and state

Before startup, `TxRuntime` creates one `TxShard` per data worker.
Each data worker binds its shard before initializing storage. The optional
Meta control worker runs the Meta client and owns no transaction shard.
Recovery on data worker 0 later advances the shared id counter above recovered
transaction IDs, batch IDs, grouped incarnations and revisions. The shard's lock tables,
queue, WATCH table, committed-id
watermark, and counters are mutable only on its owning worker.

The caller-facing interfaces are:

- `TxShard::AcquireKey` and `AcquireKeys`, which return an RAII `Guard` for
  ordinary owner-local work. Direct key-set callers must supply a duplicate-free
  set of `(database, fingerprint)` references.
- `Transaction::AddKey`, `Seal`, `Schedule`, `Execute`, and `Release`, which
  coordinate a command-owned transaction embedded in its coroutine frame.
- `ShardCallback`, which receives the current owner's `ShardSlice` and may
  suspend on storage I/O while locks remain held.
- `SetShardEntryHook`, which runs a non-suspending hook once on each participant
  before its first callback. The command layer uses it to enqueue that shard's
  replication transaction marker before storage I/O; a guard-level hook can
  release an already-acquired publication-order slot after the final
  participant marker enters.
- `Watch`, `WatchClean`, `Unwatch`, `MarkWatched`, and `MarkAllWatched`, which
  maintain owner-local optimistic WATCH marks.

`Seal` groups keys by owner while preserving their argument order within each
owner's slice. Callback slices retain duplicate arguments and full digests.
The lock set is separately deduplicated by `(database, fingerprint)`, combining
all occurrences' requirements. Every mode subsumes IS; combining S with IX
conservatively requires X, since there is no separate SIX mode. The fingerprint
is the 64-bit storage SipHash under the runtime's random seed, which a
clean-shutdown checkpoint may retain across restart; callbacks still access
storage by digest and full key, so a collision can add contention but cannot
alias records.

Each logical database has a separate lock table on every worker. A lock entry
has two counter layers:

- intents cover both queued and executing operations and prevent a later
  conflicting operation from barging;
- holds cover callbacks that are currently executing or suspended and tell the
  queue when a conflicting predecessor has actually drained.

The lock API supports shared (S), exclusive (X), intent-shared (IS), and
intent-exclusive (IX) modes. IS is compatible with IS, S and IX; S with S;
IX with IX. All other pairs conflict. IS/IX permit partial readers and writers
to overlap; callers must separately arbitrate their sub-key conflicts. Grouped
storage provides an independent [sub-key lock API](09-grouped-collections.md#sub-key-arbitration).
Standalone bounded grouped Hash, Set and Sorted Set writes request IX and arbitrate
their affected groups separately. Partial readers and resident cardinality
queries use IS. Whole-key readers retain S; structural writes and externally
locked multi-key/EXEC/Lua commands retain their whole-key protection. Eligible
multi-operand writes acquire every affected group before preparing their atomic
publication. IS/IX are distinct from the
scheduling-intent counter layer: all modes register intents, and conflicting
queued intents prevent later arrivals from barging. In particular, a queued
S or X blocks new IX arrivals, while only a queued X blocks new IS arrivals.
After a conflicting hold or remote-reader drain clears, the compatible prefix
of single-key S/IS/IX waiters can be granted before their coroutines resume;
the first conflicting waiter stops that drain. Cancelling a queued acquisition
repolls eligibility so compatible successors need not wait for unrelated IO
to finish.

Storage binds admission hooks to each shard. For a remotely published database,
recording a key intent closes its index reader stripe before hold acquisition,
and releasing or cancelling that intent releases the closure. Before a DB's
lazy index activation is published to remote readers, storage counts intents
without allocating indexes. The first local DB intent quiescence boundary
permits remote publication; all reads use the owner until then, including when
an executing transaction creates the arrays. Closures nest across keys sharing a stripe and
structural index writers. Existing remote index readers must drain before the
callback takes its holds; the same ordered and bypass queues handle this wait.
The last reader of a closed stripe sends a worker notification that repolls
eligibility rather than resuming all transaction frames. An already pinned disk
read holds no index reader registration, so it does not delay a later writer.

The queue contains both plain acquisition waiters and persistent transaction
entries. It is sorted by scheduling id. Plain waiters are removed before their
coroutine resumes; transaction entries retain their position until a releasing
hop. Mid-queue cancellation leaves a tombstone that the queue skips when it
reaches the front.

## Single-shard lifecycle

1. The caller adds keys and seals the transaction. `Schedule` returns without
   allocating a scheduling id because only one owner participates.
2. `Execute` submits to that owner and acquires the deduplicated key set through
   `TxShard::AcquireKeys` if the transaction does not already retain a guard.
3. Acquisition records every intent. If all intents are immediately compatible and index readers have drained,
   it acquires holds and continues without touching the global id counter or
   shard queue. If an intent conflicts or readers remain, the awaiter keeps all recorded intents,
   allocates an id, inserts a plain waiter, and suspends until it is the
   hold-compatible queue head.
4. The shard entry hook runs once, then the callback runs. A releasing execution
   resets the guard after the callback; a non-releasing execution keeps the
   same guard on the owner for the next hop.

The no-scheduling-id property applies only to lock scheduling. A multi-key
write may independently allocate a durable storage transaction id even when all
of its keys share one worker.

## Multi-shard lifecycle

1. `Schedule` allocates one scheduling id and starts a non-suspending schedule
   phase on every owner through Bycorf cross-core requests, invoking the local
   owner directly when applicable.
2. Each shard rejects an id at or below its committed watermark. Otherwise it
   records the transaction's intents. A conflicting transaction also rejects
   insertion before a later live queue tail, because that later position may
   already have influenced execution. Successful participants insert their
   persistent transaction node in id order.
3. If any participant rejects the schedule, a cancel phase visits only the
   successful participants, releases their intents, removes their nodes, and
   repolls. The coordinator then retries with a fresh id. The current retry loop
   is unbounded and counted, with no explicit backoff.
4. `Execute` clears participant statuses and arms every transaction node. A
   participant whose complete intent set was granted during scheduling enters
   the owner-local `bypass_ready_` queue while retaining its txid-ordered queue
   position. Such a participant is conflict-free with every earlier registered
   operation on that shard; its intents also prevent a later conflicting
   transaction from making the same claim. `TxShard::Poll` therefore dispatches
   armed bypass entries before examining the ordered queue head, subject to a
   final hold-compatibility check. This avoids cross-shard wait cycles in which
   several otherwise independent transactions are each hidden behind a lower
   txid waiting on another shard.
5. Plain waiters and transaction participants whose intents were not fully
   granted still run through the ordered queue head. Polling stops if that head
   is unarmed, already running, or conflicts with a suspended holder. Otherwise
   it publishes the entry's id to the committed watermark, acquires holds once,
   and starts the waiter or shard callback. A bypassed transaction keeps its
   ordered position and retained intents and holds under the same rules as any
   other persistent transaction entry.
6. Every participant records its callback status and decrements the transaction
   barrier. The last participant schedules the coordinator coroutine on its
   original worker. The coordinator observes all statuses only after this
   barrier completes.
7. A non-releasing hop leaves holds, intents, and queue positions in place. A
   releasing hop drops holds and intents, removes each node, and repolls its
   shard. `Release` is a no-op callback executed as such a final releasing hop.

The coordinator awaits every round it starts. A participant's barrier
decrement is its final access to the frame-embedded transaction, which prevents
the coordinator frame from disappearing while a shard callback is suspended.

## Durable commit handoff

Transaction scheduling ends when the command has completed its logical hops
and released its locks; crash-atomic storage completion has a separate
worker-local coordinator. Successful common multi-key, keyed write-capable Lua,
and EXEC paths settle their undo state, then transfer their `TxShardWrites`
receipts to a worker-local commit queue, normally the one of the current worker.
Participant settlement uses the storage engine's common owner-local finish
boundary while key locks are still held: success publishes FULL after-images and
discards undo, while failure rolls back without publishing the attempted
effects. This logical boundary is separate from the later durability decision.
At most one drain coroutine runs
per worker, replacing a detached coroutine per accepted transaction.
New transactions can append while older transaction blocks await cleanup.
Foreground writes encounter capacity limits at write-buffer allocation,
physical-block allocation, and the worker-local commit queue. Sealed transaction
bytes do not impose a separate command-level admission gate, and opening a
grouped transaction does not join a cleaner round while holding key intents.

Multi-step commands inside EXEC or Lua have a command-local undo boundary
within the outer storage transaction. MSET and MSETNX complete their write
and settlement phases across every affected owner before a later command
can run; they are not part of a squashed keyed-command run. A failed command
appends compensation records under the same outer txid, so catching its error
and committing later commands cannot make its partial writes reappear during
recovery. Rewinding only the runtime index would not satisfy this boundary.

Set and Sorted Set multi-step writers prepare their outcome-dependent
replication arguments and capture slots before the first mutation. Capture
admission follows the recorded commands through EXEC/Lua's intermediate effect
vectors until encoding hands ownership to the replication envelope. Allocation
failure during this preparation leaves earlier effects intact; settlement
cannot publish an incomplete replacement or expiry payload.

The drain coroutine removes at most 256 ready receipts per batch. When it finds
a backlog, it merges durability fences that name the same block owner, block ID,
and allocation epoch, retaining the largest required committed boundary. It
requests all unique flush frontiers before awaiting them so different storage
owners can progress in parallel. A transaction's `kTxCommit` decision is
appended after its tagged records are durable. The batch awaits each block once,
because its decisions share a flush at the end anyway; grouped decision
publication waits for that flush. One receipt on an otherwise idle queue stays
on the direct low-latency path.
The coordinator releases each receipt's writer lease once that receipt can no
longer append, after grouped decision durability. Keeping the remaining batch
metadata alive does not keep completed writers active. The flush batch of the
commit record holds the lease too, and marks it durable when the flush
completes. After a terminal failure the worker keeps the lease, so that nobody
takes its release for a durable commit.

A transaction is pending until its commit record is durable, although its
values are visible and its locks are released earlier. A crash can still drop
it, so nothing that replaces one of its records may survive alone:

- An ordinary write that replaces such a record becomes part of the pending
  transaction. It is appended to the transaction stream with that transaction's
  ID, and recovery keeps or drops it with the rest. The write waits for nothing.
  Pages of the replaced value can belong to the version before the transaction
  too, so their space is released only after the transaction is durable.
  The write needs space in the transaction stream. While a full device keeps
  the commit record waiting, it can be refused with `out of disk space`, also
  if it is a `DEL` or `PEXPIRE`. The transaction keeps its values, and the same
  command succeeds after the commit record has found space. Writes to other
  keys can still use the open block of the ordinary stream.
- A transaction that replaces such a record notes the pending one as its
  predecessor. Its commit record is appended only when the predecessor is
  durable or when it follows the predecessor's commit record in the same block.
  A receipt whose predecessors are not ready lets later ones pass. A
  chain of transactions over contended keys commits in one queue, so it shares
  flushes instead of alternating between queues. The first successor picks the
  worker after the owner of the key, because the owner already runs every
  command on it, and later ones follow. Where chains meet, the higher worker
  wins. A queue with receipts of other workers has one flush at a time where
  separate queues would have one each, so its batches hold up to 256 receipts
  for every worker.
- Defrag copies and undo records are excluded. Defrag promotes only winners of
  durable transactions, and an undo record belongs to its own transaction.

This covers replaced records only. A client that reads a value of a pending
transaction and writes another key based on it can keep that key and lose the
transaction, as with any two acknowledged writes to different keys. The same
holds for a later transaction that only reads the value, or whose write to it
changes nothing, such as `SADD` of an existing member.

Owner-local grouped successors retain predecessor decisions in their receipts
and may publish staged versions before those predecessors become durable. The
drain appends dependent decisions in order within one physical block and
flushes them together. The block header exposes a durable contiguous prefix,
so recovering a successor also recovers its earlier decisions. The append
path rechecks the block identity and capacity after data waits; when it cannot
extend that prefix without waiting or switching blocks, the drain completes
the appended frontier before retrying the successor. Dependencies outside the
drain's appended batch still require their prior durable decision. This keeps
ancestor-before-successor recovery without a flush per dependent commit.
A terminal commit failure fail-stops
storage and fails remaining queue-owned decisions. Cross-coordinator
grouped predecessors retain their existing foreground ordering boundary.

The queue high watermark is 4096 receipts per worker. Enqueueing always
transfers an accepted receipt, but returns a backpressure indication at or above
that depth; the command waits until no queue is at the watermark before
replying. A full queue does not send receipts of its chains elsewhere, because a
chain that alternates between queues needs a flush for each step. This bounds
reply-side backlog without turning a successful reply into a synchronous
durability promise. INFO STATS exposes batch and transaction counts, input and
merged fence counts, current and peak queue depth, backpressure waits, and the
configured watermark.

All asynchronous transaction writers, including Set and Sorted Set multi-key
commands, transfer their settled receipts through this queue. If foreground
capacity prevents appending a commit record, the coordinator retains that
receipt, its grouped decisions and writer leases at the current batch cursor.
It flushes the already-appended prefix before retrying. Later commits on the
same coordinator cannot pass it; new command execution and other workers keep
their existing admission and scheduling rules. Data I/O failures, failed
predecessors and errors after commit append are terminal rather than retried.

Queued and in-flight receipts share a pending count. Terminal failure is
latched separately for the engine lifetime, so zero pending does not certify
successful durability. Closing request admission also stops commit retries
and releases reply-side capacity waits. A write that is released this way
succeeds: its receipt is already in the queue, and shutdown waits for its commit
like for the others. Shutdown may discard failed work,
reports failure and prohibits a clean certificate; it does not add a retry
drain window. Before the final storage flush, shutdown waits for unfinished
normal commits while they keep finishing or block flushes make progress. It
fails when neither happens for five seconds. Recovery drops tagged records whose
durable commit decision is absent.

## Command time

A command, a transaction and a script each use one time to decide which keys
have expired. The first shard callback of a multi-shard command reads the clock
once its shard holds the keys, and the other shards use that value. `EXEC` and
`EVAL` read the clock after all their locks are held and before the WATCH check,
and pass it to every child. It is also the base of relative TTLs and TTL
replies. So a key that a child has seen cannot expire before the last child.
Commands without key locks, such as `SCAN` and `RANDOMKEY`, and background
expiration read the clock themselves. An active-expiration delete needs the
key's exclusive lock and therefore cannot interleave.

## WATCH integration

WATCH registration is split between connection and shard state. The
connection retains each full key, digest, owner, database, fingerprint, and its
WATCH-time liveness. The owner shard retains a sticky dirty bit per connection
under `(database, fingerprint)`; it never dereferences the connection.
Sticky marks detect an intervening mutation even if a value is restored or a
tombstone is reclaimed.

Real mutation paths mark the fingerprint at the storage append funnel. Active
expiry paths that can remove a value without that append mark explicitly, and
database detach marks every registration for that database, including keys
that did not exist. Keyed `EXEC` takes its transaction locks, including shared
locks on watched-only keys, before checking that every shard entry remains
clean and every full key's liveness matches its
snapshot. `UNWATCH`, `DISCARD`, an `EXEC` outcome that consumes the queued
transaction, and connection cleanup remove the shard registrations.

Two distinct keys can share a fingerprint and one connection's shard entry.
A write to either then dirties both watches, producing a safe false abort. The
per-key liveness snapshots prevent the shared fingerprint entry from hiding a
passive expiration or creation of the other key.

## Invariants and failure behavior

- Holds are acquired only while compatible and are released before their
  corresponding intents; therefore holds remain a subset of intents.
- Lock, queue, and WATCH mutations run on the owning worker. Cross-worker work
  moves through Bycorf requests and notifications, and the coordinator resumes
  on its origin worker.
- Queued plain acquisitions and conflicting transaction participants start
  only from the ordered queue head. An uncontended plain acquisition instead
  completes through `TryFastPath` without entering the queue. A fully granted
  multi-shard participant may run from `bypass_ready_` while retaining its
  ordered position; its recorded intents prove compatibility with predecessors
  and prevent a later conflicting bypass. A suspended incompatible holder can
  still delay either queued path.
- Shard callback failures do not short-circuit an active round. All participants
  reach the barrier, after which `Execute` returns the first non-OK status in
  participant order.
- A releasing hop performs lock cleanup even when its callback fails. A failed
  non-releasing hop retains locks, so the caller must issue `Release` or another
  releasing execution. The transaction subsystem does not automatically undo
  storage changes.
- Runtime rollback and crash atomicity for multi-key writes are implemented
  above and below this module: the command layer keeps transaction locks across
  read/write/finish hops, while storage restores undo state or later validates
  tagged records against a durable commit record.
- The shared id counter supplies scheduling IDs, durable write/batch IDs and
  independently allocated grouped revisions, and is recovery-seeded;
  consequently the `tx_ids_allocated` INFO field includes all these allocations.

## Verification and known gaps

`tests/tx_lock_test.cpp` directly covers intent/hold compatibility, queue
ordering and tombstones, the no-id fast path, anti-barging, a conflicting
waiter behind suspended I/O, and progress on an unrelated key. The multi-key
end-to-end test drives many conflict-free cross-shard MSET writers under one
deadline to catch head-only scheduler cycles, and verifies that commit receipts
are neither lost nor all drained as singleton batches and that shared fences
are merged. The multi-key and MULTI/EXEC tests also cover cross-shard and
cross-database behavior, duplicate keys, single-shard hashtag commands, WATCH
invalidation, runtime rollback, and recovery. The atomicity stress test
overlaps writers with MGET and EXEC readers to detect torn snapshots.

There is no focused deterministic unit test for a multi-shard schedule
cancellation/retry, the conflict-free bypass queue, one-shot shard entry hooks,
deliberate fingerprint collisions, or a retained single-shard guard across
several hops. Those paths are implementation-backed and receive indirect
end-to-end coverage, but the specific edge behavior is not isolated by the
current test suite. The scheduler also defines no retry limit, fairness
deadline, or timeout for a slow held predecessor.

## Source map

| Claim | Repository source |
|---|---|
| Lock modes, fingerprint identity, key references, and collision boundary | `include/lavik/tx/fingerprint.h`, `include/lavik/tx/transaction.h` |
| Intent/hold compatibility and the hold-subset-of-intent invariant | `include/lavik/tx/intent_lock.h` |
| Waiter flavors, txid ordering, removal, and tombstones | `include/lavik/tx/tx_queue.h` |
| Shard-local acquisition, ordered and bypass-ready polling, WATCH tables, runtime, and metrics | `include/lavik/tx/tx_shard.h`, `src/tx/tx_shard.cpp` |
| Key grouping, schedule/cancel/arm phases, callbacks, barriers, and release | `include/lavik/tx/transaction.h`, `src/tx/transaction.cpp` |
| Runtime creation, worker binding, and recovery seeding | `src/redis/server.cpp`, `src/redis/data_worker_startup.cpp`, `src/storage/engine/recovery/startup.cpp` |
| Command construction, multi-hop use, WATCH checks, replication entry hook, and INFO fields | `include/lavik/command.h`, `include/lavik/session.h`, `src/redis/command.cpp`, `src/redis/string_command.cpp`, `src/redis/set_command.cpp`, `src/redis/list_command.cpp`, `src/redis/sort_command.cpp`, `src/redis/zset_command.cpp` |
| Owner routing and the pre-locked storage contract | `include/lavik/storage/engine.h`, `src/storage/engine/impl.h` |
| Ordinary and background storage participation in transaction locks | `src/storage/engine/read.cpp`, `src/storage/engine/write.cpp`, `src/storage/engine/expire.cpp`, `src/storage/engine/backup.cpp`, `src/storage/engine/replication.cpp`, `src/storage/engine/tomb_raider.cpp` |
| Mutation and database-wide WATCH marking | `src/storage/engine/write.cpp`, `src/storage/engine/expire.cpp`, `src/storage/engine/flush_db.cpp`, `src/storage/engine/replication.cpp` |
| Durable write ids, undo/commit boundary, worker-local commit batching and backpressure, and storage-owned crash atomicity | `include/lavik/storage/engine.h`, `src/storage/engine.cpp`, `src/storage/engine/write.cpp`, `src/redis/command.cpp`, `src/storage/engine/recovery/decisions.h`, `src/storage/engine/recovery/apply.cpp`, `src/storage/engine/tx_cleaner.cpp` |
| Direct lock tests and end-to-end transaction coverage | `tests/tx_lock_test.cpp`, `tests/multikey_e2e_test.cpp`, `tests/multi_exec_e2e_test.cpp`, `tests/atomicity_stress_e2e_test.cpp` |
