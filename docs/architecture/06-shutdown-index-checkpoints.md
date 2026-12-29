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

# Shutdown index checkpoints

## Role and authority

A shutdown index checkpoint is an optional, one-use cache of the in-memory
top-level indexes and grouped collection directories. It reduces restart disk
traffic; it does not replace ordinary records or change command durability. Checkpoint loading validates
the serialized index structure, while the referenced ordinary record body is
validated lazily when it is read. A structurally valid checkpoint can therefore
restore a location whose later value read reports media corruption even when a
cold body scan would have reported that corruption during startup.
`shutdown-checkpoint yes` enables creation at clean shutdown and use at the
next startup. The CLI spelling is `--shutdown-checkpoint`; the default is
disabled. The startup value decides whether recovery consumes an existing
checkpoint because CONFIG is not available until recovery completes. Once the
server is online, `CONFIG SET shutdown-checkpoint yes|no` atomically changes
whether the next clean shutdown creates a checkpoint; `CONFIG GET` reports the
current process-local value.

Checkpoint construction starts only after request admission has stopped,
accepted requests have drained, and the control and replication layers have
joined every task that can mutate storage. Each worker first resets every
active stream (including an otherwise empty header), seals and flushes its
records, drains storage maintenance, and reaches a shutdown barrier. Worker 0
then runs transaction cleaning to a fixed point regardless of the online
cleaner cooldown: committed transaction-tagged winners are relocated to
durable ordinary records and the transaction blocks are retired.
That work can create new staged records, so all workers perform a second
seal/drain round and meet a second barrier. A final locked check rejects the
checkpoint if expiration, flush work, or a runtime storage failure appeared
behind either freeze. There is no online checkpoint flow. The build is
therefore proportional to current index entries, group directory metadata, and
physical indirect-key references, including reading complete keys that are not
retained inline. It does not scan obsolete user-record bodies or serialize
collection values.

After request admission is closed and all accepted requests have drained, the
shutdown thread snapshots the runtime atomic once before publishing the flush
request. Every worker therefore observes the same latched decision and either
all enter or all skip the checkpoint barriers. A CONFIG update completed before
that drain affects the shutdown; no update can enter after the drain.

## Durable representation and publication

Four values at the end of mirrored epoch metadata form the checkpoint root:

- the monotonically increasing published generation;
- the highest consumed generation;
- the expected checkpoint block count;
- the expected checkpoint index-entry count.

The checkpoint root uses the version 1 epoch metadata format. Checkpoint
blocks use the same versioned A/B headers as other allocated blocks. A
checkpoint-only layout change uses a new chunk-layout discriminator so startup
can fall back to the authoritative ordinary-record scan. Each root copy participates in the existing per-page A/B
generation and CRC32C protocol on every device.

Each device also has a checkpoint bitmap parallel to its allocation bitmap,
with one bit per physical block and the same independently checksummed A/B page
scheme. It is a discovery index, not allocation authority: a set bit only asks
the loader to inspect that block, and the allocation bitmap plus the block's
own header still determine whether it is a matching candidate. The bitmap adds
fixed metadata space but does not reserve checkpoint data blocks or require a
contiguous block range. Its raw payload is `ceil(capacity_blocks / 8)` bytes;
the A/B copies consume twice that amount plus page headers (32 MiB at the
per-device 1 PiB limit).

During archived operation these same A/B pairs hold the
[archive dirty bitmap](16-record-block-objects.md#local-reconciliation-and-retirement).
Before publishing the v3 device label, startup retains each valid page and
durably initializes each unused pair with a checksummed empty page. A corrupt
pair on an older device can only describe an optional checkpoint. Startup
disables checkpoint loading, seeds that pair and falls back to a record scan.
This ordering also lets startup retry an interrupted initialization. Restore
installs an empty checkpoint page in each pair.

Startup selects the highest valid sequence across both page kinds before
interpreting any bits. Nonempty dirty pages disable checkpoint loading.
Before bitmap reset, archived startup reconciles the bound generation or
binds and publishes a new baseline. A corrupt pair on a v3 device, a read
error or a failed reset stops archived startup. Shutdown drains the dirty bitmap
before writing checkpoint pages. Unchanged zero pages can retain either kind.

Each worker serializes typed chunks into ordinary 8 MiB checkpoint blocks.
Its single capacity chunk contains the exact entry count for every owned
partition and logical-database index, including empty indexes. The complete
directory fits in one block even with one worker. Startup uses these counts to
allocate final index bucket tables before it installs keys; the directory is
also a completeness check independent of how index entries happen to be split
across blocks. The chunk also carries each partition's mutation sequence and the
last allocated transaction id. Neither can be derived from the indexed winners:
a reclaimed tombstone or a deleted grouped object leaves the index while its
records remain on disk, and a later record scan would prefer those records to
new ones that reuse a sequence or an incarnation.
Inline-key index chunks contain the complete key, record location, database,
logical type and size, expiry and shielding state, and any extent manifest.
Their 48-byte fixed entry header packs the 43-bit block id with the low 21 bits
of its allocation epoch, and packs aligned offset, aligned length, owner,
database, type, and flags into another word. The remaining epoch bits retain
the complete runtime reuse horizon. The final word packs key length, extent
count, and logical partition into 32, 18, and 14 bits. Persisting the already
validated partition lets recovery route an entry without recalculating its
Redis slot, while the chunk CRC and partition-to-shard check protect the cached
routing metadata. Entries inherit the partition replication epoch that is
already durable in mirrored epoch metadata; repeating it per key would add 8
GB of checkpoint I/O per billion keys. Entry bounds come from the chunk and
field lengths, and expiry is stored only when present. The format stores each
key's SipHash digest and the checkpoint-wide random seed that gives it meaning.
A successful clean restart adopts that seed before constructing any index and
consumes the stored digests without hashing every key again.
Successive clean checkpoints retain the seed; a cold scan without a usable
checkpoint can choose a fresh process seed because ordinary records do not
depend on it. Retaining the seed avoids restart CPU at the cost of adding eight
checkpoint bytes per key and not rotating collision-flooding entropy at every
clean restart; the seed remains local storage metadata and is never exposed in
the Redis or replication protocols.

Grouped roots and indirect keys use a length-framed metadata stream. Sequenced
fragments allow a complete key or directory to exceed one checkpoint block;
small objects share fragments. Each object carries its complete key, root
location and manifest. Grouped objects also carry the encoded root, active and
retired group coordinates, manifests, local revisions, routing links, counts,
and score bounds. Sorted Sets preserve both ordered and member directories.
Runtime pointers and collection payloads are absent. The loader reconstructs
immutable side-index views from this metadata; Stream page maxima may be
loaded lazily by normal routing.

Indirect-reference chunks retain each allocated user-record block's UUID
dependencies, including obsolete and aborted records. Startup still scans
KeyRecord bodies and key extents to rebuild the UUID registry and physical
KeyRecord copies, then attaches these dependencies before reclamation. Dropping
a deleted key from the winner index must not release a UUID needed by a future
ordinary-record scan.

Block-accounting chunks contain one entry per live ordinary record block or
value-extent block, not one entry per key. Each entry stores the block
identity, owner, aggregate live bytes, and the extra extent identity needed to
validate a manifest against its physical header. The dense runtime block table
is the authority for ordinary-block aggregates. While performing the required
index serialization pass, the builder aggregates the sparse extent manifests
because extent identity deliberately does not occupy every runtime
`BlockState`, and an extent's recovery owner can differ from its key-index
shard. Restored accounting entries resolve their current physical owner after
the block-header scan, which can reassign ordinary blocks as well as extents when
the storage backend or controller affinity changes. Persisted owners identify
the checkpoint shard, not authority over the new runtime's I/O placement.
KeyRecord blocks and key extents retain the accounting produced by UUID
recovery and are excluded from the checkpoint accounting table.
All chunk types share the checkpoint block kind,
generation, bitmap, publication lifecycle, and payload CRC; an explicit
chunk-kind field selects their entry layout.

Each shard builder borrows two 8 MiB slots from its worker's ordinary write
pool after the final shutdown drain, adding no DMA capacity. Configuration
requires at least two slots because checkpoint creation can be enabled at
runtime. Missing slots fail the optional checkpoint. The builder encodes the
next chunk while the previous write is in flight and waits before reusing a
slot. Both writes complete before the publication barrier; on failure, each
submitted slot stays owned by its completion until I/O finishes.

Publication order is:

```text
write every checkpoint block, including object metadata and UUID dependencies
write the checkpoint bitmap and synchronize data plus bitmap once per device
publish the generation and expected counts through the root on every device
```

The shard-build barrier waits for every block write completion before bitmap
publication starts. Each device's bitmap synchronization is also the durability
barrier for all checkpoint blocks written through any worker's file handle or
SPDK qpair on that device. The barrier runs even when the bitmap bytes are
unchanged because a reused block id can hold a newer checkpoint generation.

Until the final step completes, new blocks are unpublished acceleration state.
A partial or failed build never changes the published generation. Its bitmap
bits may remain as false positives, but the old root generation cannot select
the new block headers. Insufficient foreground or metadata scratch space,
transaction cleanup that cannot quiesce or relocate its winners, or I/O failure
causes this shutdown's checkpoint attempt to fail without changing the
durability of ordinary or transaction records. A tagged
winner observed by shard serialization is an invariant check for incomplete
cleanup, not a representation supported by the checkpoint. Checkpoint
allocation does not consume the defrag reserve and does not wait for online
reclamation.

After successful root publication, the production server arms a process-exit
only finalization path. Each runtime worker first drains I/O, closes its
io_uring or SPDK backend, and destroys detached coroutine frames as usual. Its
storage finalizer can then release ownership of the worker store without
walking every index entry; the process exits after the workers join and the OS
reclaims that address space in bulk through an explicit `_Exit` boundary.
AddressSanitizer builds never arm this shortcut: they retain ordinary
destruction and normal process return so LeakSanitizer still performs its
exit-time scan. The shortcut is also never armed when checkpoint publication
or the shutdown flush fails, and it cannot be used by an embedding that intends
to reuse the storage engine in the same process.

## Startup consumption and fallback

Preparation compares root copies from every device. A usable root must be
identical across the storage set, name an unconsumed generation, contain
plausible expected counts, and have valid checkpoint-bitmap pages. Before
reading the checkpoint, worker 0 persists `consumed_generation = generation`
to every device. If this startup later crashes, another startup cannot reuse a
snapshot that predates the failed process's runtime writes.

The loader requires the same worker count that created the checkpoint, then
all recovery workers walk disjoint, topology-aware stripes of its set bits.
SPDK workers touch only devices for which they own a qpair; io_uring workers
stripe the complete storage set. A false positive is ignored unless the
allocated block has a self-validating checkpoint header for the selected
generation. For matching blocks a 12 KiB prefix read validates and classifies
the block header and chunk header. Scanners then read the capacity chunks in
full and rendezvous before any key is installed. Startup requires exactly one
capacity chunk per worker, exactly one declaration per partition and database,
and a declared sum equal to the root entry count. Worker 0 distributes the
validated capacities, then all workers allocate their own index tables in
parallel. A second rendezvous publishes a uniform fallback decision before any
body can be installed if a declared capacity cannot be represented. Physical
allocator exhaustion is process-fatal rather than a fallback condition. Every
nonempty `ScanHashMap` receives the same final power-of-two bucket count and
75-percent target it would have after normal growth.

After that allocation barrier, each scanner validates the allocation epoch,
checkpoint generation, shard, bounds, entry counts, and CRC32C payload
checksums. Before those body reads, the prefix results redistribute every body
block to its durable shard and order object fragments by their stream sequence.
That owner decodes and installs the block locally, avoiding a cross-worker
decoded batch. On io_uring every worker opens every path. On SPDK, a shard
without a qpair for a checkpoint block's controller delegates that read to an
eligible worker and awaits completion before accessing the shared DMA buffer.
The original shard retains the ordered fragment stream and index ownership,
so changing storage backend or controller affinity does not invalidate an
otherwise usable checkpoint. Reads issued by the shard remain double-buffered:
after a block completes I/O it submits the next block before decoding and installing the current one. I/O, decoding, and
index construction therefore proceed concurrently across owners. After the
whole payload passes CRC32C, each inline-key index entry is bounds- and semantics-checked,
its stored partition is checked against the chunk shard, and it is installed
directly from the pinned I/O buffer. Key bytes are copied only into their final
index nodes; there is neither an owning decoded batch, a Redis-slot
recalculation, nor a second chunk pass. Because the frozen checkpoint contains
exactly one final winner per logical key, successful loading inserts those
entries without the multi-version arbitration used by the ordinary record
scan. Each owner borrows two fixed maintenance read buffers.
Startup drains all prefetch I/O, including abandoned and delegated reads, before
another checkpoint phase, cold scan, or maintenance can reuse those images.
Each completion records device errors before the drain can finish, even if
the decoder has abandoned the result. This lets the allocator quarantine
a failed block when fallback reads only its header.
The writer streams each key and directory into a shared fragment buffer.
It resumes traversal on the frozen view after each fragment write. The
loader reserves one complete metadata frame at a time. Inline keys fit in
fixed scratch, so their serialized frames can be released before directory
construction. Larger keys borrow the frame through installation. For ordered
objects the loader releases the candidate array once it has validated the
page chain, before building the resident directory. Collection value bytes
stay on disk.

Barriers reduce the per-scanner block, index-entry, accounting-entry,
capacity, and shard results. Block and
index-entry totals must exactly match the root, every worker must have
capacity, index, and accounting chunks represented, and each installed index
size must equal its capacity declaration. The published total block count makes a missing chunk
detectable without adding another root field. If a block or the final
completeness check fails, startup disables ordinary-body skipping and performs
the full record scan. Validated inline entries participate in the normal
winner merge. Each digest range takes its inline root metadata from the
detached checkpoint directories and releases those views before rebuilding. When the command sequence and any
grouped revision tie, the validated checkpoint location takes precedence
over physical relocation copies. Indirect checkpoint entries carry
complete keys before the UUID registry is available. Startup releases those
bytes after installation and discards the indirect entries on fallback.
The ordinary scan rebuilds them with verified UUID identities, along with
grouped views and physical UUID dependencies.

After the one load attempt, startup writes an all-zero checkpoint bitmap before
the parallel storage scan. Validated blocks stay allocated but are skipped
during the KeyRecord pass. For UUID dependencies, each shard keeps only the
validated block IDs and headers. Once the registry is available, the shard
rereads those chunks through the same maintenance buffers, verifies the
original identities and payload checksums, and pins the UUIDs directly in
the physical reference tables. A failure during this replay stops startup
because the checkpoint has already been accepted. The consumed root forces
an ordinary scan on the next attempt.

After all shards finish replay, each scanner clears the allocation bits of
its validated blocks and returns them to the allocator's cold-free pool.
The ordinary header scan waits for all retirements. Recovery then checks
the installed offsets against the committed bounds of each record block.
The normal header scan recognizes stale, partial, or invalid checkpoint
blocks not selected by the bitmap and root and reclaims them through the
same allocation-bitmap lifecycle. The consumed root
makes interruption of either clearing operation safe. Without archiving,
recovery logs a checkpoint-bitmap clear failure and continues because the
consumed root prevents reuse. Archived startup must clear the bitmap before
the device owner can safely publish dirty bits.

With a valid checkpoint, recovery still scans the allocation bitmap and reads
the two header pages of every remaining allocated block. It reads KeyRecord
bodies and key extents to rebuild UUID state, and extent headers for identity
validation. Transaction winners were promoted before checkpoint publication;
remaining transaction headers are stale activation remnants, which recovery
durably clears before reusing those slots. It skips ordinary record bodies and
group payload reads during startup. Its disk work is:

```text
O(allocated block headers + checkpoint bytes + KeyRecord/key-extent bytes)
```

Recovery still walks the rebuilt winner indexes once to charge live roots and
extents to physical block owners after a cold scan. A successful checkpoint
load instead restores the persisted block-accounting table after the
block-header scan establishes runtime owners. Each absolute value is installed
once; a duplicate table entry or a mismatch with the scanned block identity is
a checkpoint failure. This removes both the second winner-index walk and the
per-key hash aggregation formerly performed while decoding the checkpoint.
The speedup still does not make startup independent of index-entry or allocated
block count: every checkpoint key must be decoded and every allocated block
header must be scanned.

The version-1 chunk layout is replaced in place rather than decoded through a
compatibility path. A checkpoint with an earlier header size or layout
discriminator is rejected before any key body is installed and falls back to
the authoritative record scan; ordinary record media is unchanged.

## Source map

| Claim | Repository source |
|---|---|
| Configuration and default | `include/lavik/server.h`, `app/lavik.cpp`, `src/config.cpp`, `src/redis/server.cpp` |
| Durable generation, root, bitmap, and block kind | `include/lavik/storage/format.h`, `src/storage/format.cpp` |
| Shutdown barriers, transaction promotion, shard construction, bitmap/root publication, and best-effort failure | `src/storage/engine/flush.cpp`, `src/storage/engine/tx_cleaner.cpp`, `src/storage/engine/checkpoint.cpp` |
| Startup consumption, validation, fallback, bitmap retirement, and ordinary-body skipping | `src/storage/engine/recovery/startup.cpp`, `src/storage/engine/checkpoint.cpp`, `src/storage/engine/recovery/scan.cpp` |
